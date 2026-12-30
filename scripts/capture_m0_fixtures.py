"""P0.3 M0 Exchange WebSocket & Currency Fixture Capture and Offline Validator.

Captures real public WebSocket frames (`book_ticker` and `depth20`) and
currency/network metadata (including token contract addresses) into
`tests/fixtures/{binance,bybit,okx,gate}/` with SHA-256 integrity manifests.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import math
import os
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol

import ccxt.async_support as ccxt_async
import orjson
import websockets
from websockets.exceptions import WebSocketException

from common.m0_schemas import (
    MAX_DEPTH_LEVELS,
    SUPPORTED_EXCHANGES,
    CurrencyFixtureRecord,
    FixtureSource,
    M0FixtureManifest,
    NetworkFixtureRecord,
    SupportedExchange,
    validate_m0_frame,
)

DEFAULT_FIXTURES_DIR = Path("tests/fixtures")
DEFAULT_TARGET_CODES: tuple[str, ...] = ("USDT", "BTC", "ETH", "SOL")
PUBLIC_CURRENCY_EXCHANGES: frozenset[SupportedExchange] = frozenset({"gate"})


class WsStreamProtocol(Protocol):
    """Minimal async WebSocket stream interface for DI and offline tests."""

    async def send(self, message: str | bytes) -> None:
        """Send a text or binary WebSocket frame."""

    async def recv(self) -> str | bytes:
        """Receive the next WebSocket frame."""


class WsConnectFn(Protocol):
    """Factory protocol matching `websockets.connect` for dependency injection."""

    def __call__(
        self,
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsStreamProtocol]:
        """Open an async WebSocket connection context manager."""


class AsyncCurrencyClientProtocol(Protocol):
    """Minimal CCXT-like async client protocol for currency capture DI."""

    async def fetch_currencies(self) -> Mapping[str, object]:
        """Fetch exchange currencies and per-chain network metadata."""

    async def close(self) -> None:
        """Close underlying HTTP sessions."""


@dataclass(slots=True, frozen=True)
class ExchangeCredentials:
    """Optional read-only API credentials for authenticated currency endpoints."""

    api_key: str
    secret: str
    password: str | None = None


ExchangeFactoryFn = Callable[
    [SupportedExchange, ExchangeCredentials | None],
    AsyncCurrencyClientProtocol,
]


@dataclass(slots=True, frozen=True)
class ExchangeSpec:
    """Immutable WebSocket subscription and fixture capture specification."""

    exchange: SupportedExchange
    ws_url: str
    fallback_ws_urls: tuple[str, ...]
    canonical_symbol: str
    native_symbol: str
    ccxt_id: str


EXCHANGE_SPECS: Mapping[SupportedExchange, ExchangeSpec] = MappingProxyType(
    {
        "binance": ExchangeSpec(
            exchange="binance",
            ws_url="wss://stream.binance.com:9443/ws",
            fallback_ws_urls=("wss://data-stream.binance.vision/ws",),
            canonical_symbol="BTC/USDT",
            native_symbol="BTCUSDT",
            ccxt_id="binance",
        ),
        "bybit": ExchangeSpec(
            exchange="bybit",
            ws_url="wss://stream.bybit.com/v5/public/spot",
            fallback_ws_urls=(),
            canonical_symbol="BTC/USDT",
            native_symbol="BTCUSDT",
            ccxt_id="bybit",
        ),
        "okx": ExchangeSpec(
            exchange="okx",
            ws_url="wss://ws.okx.com/ws/v5/public",
            fallback_ws_urls=(),
            canonical_symbol="BTC/USDT",
            native_symbol="BTC-USDT",
            ccxt_id="okx",
        ),
        "gate": ExchangeSpec(
            exchange="gate",
            ws_url="wss://api.gateio.ws/ws/v4/",
            fallback_ws_urls=(),
            canonical_symbol="BTC/USDT",
            native_symbol="BTC_USDT",
            ccxt_id="gate",
        ),
    }
)


@dataclass(slots=True, frozen=True)
class CapturedWsFixtures:
    """Validated WebSocket `book_ticker` and `depth20` frames for an exchange."""

    exchange: SupportedExchange
    endpoint_used: str
    book_ticker: dict[str, object]
    depth20: dict[str, object]


@dataclass(slots=True, frozen=True)
class CurrencyCaptureResult:
    """Result of currency/network fixture capture with explicit provenance."""

    exchange: SupportedExchange
    source: FixtureSource
    status: Literal["ok", "auth_required", "network_error"]
    records: tuple[CurrencyFixtureRecord, ...]
    error: str | None = None


def _build_subscribe_messages(
    spec: ExchangeSpec,
    now_s: int,
) -> list[dict[str, object]]:
    if spec.exchange == "binance":
        lower_sym = spec.native_symbol.lower()
        return [
            {
                "method": "SUBSCRIBE",
                "params": [f"{lower_sym}@bookTicker", f"{lower_sym}@depth20@100ms"],
                "id": 1,
            }
        ]
    if spec.exchange == "bybit":
        return [
            {
                "op": "subscribe",
                "args": [
                    f"orderbook.1.{spec.native_symbol}",
                    f"orderbook.50.{spec.native_symbol}",
                ],
            }
        ]
    if spec.exchange == "okx":
        return [
            {
                "op": "subscribe",
                "args": [
                    {"channel": "bbo-tbt", "instId": spec.native_symbol},
                    {"channel": "books", "instId": spec.native_symbol},
                ],
            }
        ]
    if spec.exchange == "gate":
        return [
            {
                "time": now_s,
                "channel": "spot.book_ticker",
                "event": "subscribe",
                "payload": [spec.native_symbol],
            },
            {
                "time": now_s,
                "channel": "spot.order_book",
                "event": "subscribe",
                "payload": [spec.native_symbol, str(MAX_DEPTH_LEVELS), "100ms"],
            },
        ]
    raise ValueError(f"Unsupported exchange spec: {spec.exchange!r}")


def _truncate_bybit_depth20(frame: dict[str, object]) -> dict[str, object]:
    raw_data = frame.get("data")
    if not isinstance(raw_data, dict):
        return frame
    trimmed_data = dict(raw_data)
    bids = trimmed_data.get("b")
    asks = trimmed_data.get("a")
    if isinstance(bids, list):
        trimmed_data["b"] = bids[:MAX_DEPTH_LEVELS]
    if isinstance(asks, list):
        trimmed_data["a"] = asks[:MAX_DEPTH_LEVELS]
    result = dict(frame)
    result["data"] = trimmed_data
    return result


def _truncate_okx_depth20(frame: dict[str, object]) -> dict[str, object]:
    raw_data = frame.get("data")
    if not isinstance(raw_data, list) or not raw_data:
        return frame
    trimmed_entries: list[object] = []
    for entry in raw_data:
        if isinstance(entry, dict):
            trimmed = dict(entry)
            bids = trimmed.get("bids")
            asks = trimmed.get("asks")
            if isinstance(bids, list):
                trimmed["bids"] = bids[:MAX_DEPTH_LEVELS]
            if isinstance(asks, list):
                trimmed["asks"] = asks[:MAX_DEPTH_LEVELS]
            trimmed_entries.append(trimmed)
        else:
            trimmed_entries.append(entry)
    result = dict(frame)
    result["data"] = trimmed_entries
    return result


def _classify_ws_frame(
    spec: ExchangeSpec,
    frame: dict[str, object],
) -> tuple[Literal["book_ticker", "depth20"], dict[str, object]] | None:
    if spec.exchange == "binance":
        # Unwrap combined-stream envelope if present.
        payload: dict[str, object] = frame
        if "data" in frame and isinstance(frame["data"], dict):
            payload = frame["data"]
        if {"u", "s", "b", "B", "a", "A"}.issubset(payload.keys()):
            return ("book_ticker", payload)
        if {"lastUpdateId", "bids", "asks"}.issubset(payload.keys()):
            return ("depth20", payload)
        return None

    if spec.exchange == "bybit":
        topic = frame.get("topic")
        frame_type = frame.get("type")
        if not isinstance(topic, str) or frame_type != "snapshot":
            return None
        if topic == f"orderbook.1.{spec.native_symbol}":
            return ("book_ticker", frame)
        if topic == f"orderbook.50.{spec.native_symbol}":
            return ("depth20", _truncate_bybit_depth20(frame))
        return None

    if spec.exchange == "okx":
        event = frame.get("event")
        if event == "error":
            raise ValueError(f"OKX subscription error frame: {frame}")
        if event in {"subscribe", "unsubscribe", "notice"}:
            return None
        arg = frame.get("arg")
        if not isinstance(arg, dict) or "data" not in frame:
            return None
        channel = arg.get("channel")
        if channel == "bbo-tbt":
            return ("book_ticker", frame)
        if channel == "books" and frame.get("action") == "snapshot":
            return ("depth20", _truncate_okx_depth20(frame))
        return None

    if spec.exchange == "gate":
        if frame.get("event") != "update":
            return None
        channel = frame.get("channel")
        if channel == "spot.book_ticker":
            return ("book_ticker", frame)
        if channel == "spot.order_book":
            return ("depth20", frame)
        return None

    raise ValueError(f"Unsupported exchange spec: {spec.exchange!r}")


def _default_ws_connect(
    uri: str,
    *,
    open_timeout: float | None = None,
    close_timeout: float | None = None,
) -> AbstractAsyncContextManager[WsStreamProtocol]:
    return websockets.connect(
        uri,
        open_timeout=open_timeout,
        close_timeout=close_timeout,
    )


async def capture_ws_frames(
    spec: ExchangeSpec,
    *,
    timeout_s: float = 10.0,
    ws_connect: WsConnectFn | None = None,
    clock_s: Callable[[], float] = time.time,
) -> CapturedWsFixtures:
    """Connect to an exchange public WS endpoint and capture validated M0 frames."""
    if not math.isfinite(timeout_s) or timeout_s <= 0.0:
        raise ValueError(f"timeout_s must be finite and > 0, got {timeout_s}")
    connector: WsConnectFn = ws_connect if ws_connect is not None else _default_ws_connect
    endpoints = (spec.ws_url, *spec.fallback_ws_urls)
    last_error: Exception | None = None

    for endpoint in endpoints:
        try:
            async with connector(
                endpoint,
                open_timeout=timeout_s,
                close_timeout=timeout_s,
            ) as ws:
                for sub_msg in _build_subscribe_messages(spec, int(clock_s())):
                    await ws.send(orjson.dumps(sub_msg).decode("utf-8"))

                book_ticker: dict[str, object] | None = None
                depth20: dict[str, object] | None = None
                deadline = asyncio.get_running_loop().time() + timeout_s

                while book_ticker is None or depth20 is None:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0.0:
                        raise TimeoutError(
                            f"Timed out capturing {spec.exchange} frames from {endpoint} "
                            f"(book_ticker={book_ticker is not None}, "
                            f"depth20={depth20 is not None})"
                        )
                    raw_msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    if isinstance(raw_msg, str) and raw_msg.strip().lower() == "pong":
                        continue
                    try:
                        decoded = orjson.loads(raw_msg)
                    except orjson.JSONDecodeError:
                        continue
                    if not isinstance(decoded, dict):
                        continue
                    classified = _classify_ws_frame(spec, decoded)
                    if classified is None:
                        continue
                    channel_name, normalized_payload = classified
                    if channel_name == "book_ticker" and book_ticker is not None:
                        continue
                    if channel_name == "depth20" and depth20 is not None:
                        continue
                    validate_m0_frame(spec.exchange, channel_name, normalized_payload)
                    if channel_name == "book_ticker":
                        book_ticker = normalized_payload
                    elif channel_name == "depth20":
                        depth20 = normalized_payload

                return CapturedWsFixtures(
                    exchange=spec.exchange,
                    endpoint_used=endpoint,
                    book_ticker=book_ticker,
                    depth20=depth20,
                )
        except (OSError, TimeoutError, WebSocketException) as exc:
            last_error = exc

    raise TimeoutError(
        f"Failed to capture WS fixtures for {spec.exchange} across {endpoints}: {last_error}"
    ) from last_error


def _extract_contract_address(net_data: Mapping[str, object]) -> str | None:
    direct = net_data.get("contract_address")
    if isinstance(direct, str) and direct.strip():
        return direct.strip()
    info = net_data.get("info")
    if isinstance(info, Mapping):
        for key in ("contractAddress", "contract_address", "addr", "ctAddr"):
            candidate = info.get(key)
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip()
    return None


def _to_optional_bool(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


def _to_optional_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int | float):
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    if isinstance(value, str) and value.strip():
        try:
            parsed = float(value)
        except ValueError:
            return None
        return parsed if math.isfinite(parsed) else None
    return None


def _parse_ccxt_currencies(
    raw_currencies: Mapping[str, object],
    target_codes: Sequence[str],
) -> tuple[CurrencyFixtureRecord, ...]:
    target_set = {code.upper() for code in target_codes}
    records: list[CurrencyFixtureRecord] = []
    for code_key in sorted(raw_currencies.keys()):
        upper_code = code_key.upper()
        if upper_code not in target_set:
            continue
        raw_entry = raw_currencies[code_key]
        if not isinstance(raw_entry, Mapping):
            continue
        raw_networks = raw_entry.get("networks")
        networks: dict[str, NetworkFixtureRecord] = {}
        if isinstance(raw_networks, Mapping):
            for net_name in sorted(raw_networks.keys()):
                net_obj = raw_networks[net_name]
                if not isinstance(net_obj, Mapping):
                    continue
                networks[str(net_name)] = NetworkFixtureRecord(
                    network=str(net_name),
                    deposit=_to_optional_bool(net_obj.get("deposit")),
                    withdraw=_to_optional_bool(net_obj.get("withdraw")),
                    fee=_to_optional_float(net_obj.get("fee")),
                    active=_to_optional_bool(net_obj.get("active")),
                    contract_address=_extract_contract_address(net_obj),
                )
        records.append(
            CurrencyFixtureRecord(
                code=upper_code,
                active=_to_optional_bool(raw_entry.get("active")),
                networks=networks,
            )
        )
    return tuple(records)


def _build_contract_sample_currencies(
    exchange: SupportedExchange,
    target_codes: Sequence[str],
) -> tuple[CurrencyFixtureRecord, ...]:
    """Deterministic contract samples for auth-gated currency endpoints (never labeled `live`)."""
    usdt_networks = {
        "ERC20": NetworkFixtureRecord(
            network="ERC20",
            deposit=True,
            withdraw=True,
            fee=3.5 if exchange == "binance" else 4.0,
            active=True,
            contract_address="0xdac17f958d2ee523a2206206994597c13d831ec7",
        ),
        "TRC20": NetworkFixtureRecord(
            network="TRC20",
            deposit=True,
            withdraw=True,
            fee=1.0,
            active=True,
            contract_address="TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
        ),
    }
    catalog: dict[str, CurrencyFixtureRecord] = {
        "USDT": CurrencyFixtureRecord(code="USDT", active=True, networks=usdt_networks),
        "BTC": CurrencyFixtureRecord(
            code="BTC",
            active=True,
            networks={
                "BTC": NetworkFixtureRecord(
                    network="BTC",
                    deposit=True,
                    withdraw=True,
                    fee=0.0002,
                    active=True,
                    contract_address=None,
                )
            },
        ),
        "ETH": CurrencyFixtureRecord(
            code="ETH",
            active=True,
            networks={
                "ERC20": NetworkFixtureRecord(
                    network="ERC20",
                    deposit=True,
                    withdraw=True,
                    fee=0.001,
                    active=True,
                    contract_address=None,
                )
            },
        ),
        "SOL": CurrencyFixtureRecord(
            code="SOL",
            active=True,
            networks={
                "SOL": NetworkFixtureRecord(
                    network="SOL",
                    deposit=True,
                    withdraw=True,
                    fee=0.01,
                    active=True,
                    contract_address=None,
                )
            },
        ),
    }
    return tuple(catalog[code.upper()] for code in target_codes if code.upper() in catalog)


def _default_exchange_factory(
    exchange: SupportedExchange,
    credentials: ExchangeCredentials | None,
) -> AsyncCurrencyClientProtocol:
    spec = EXCHANGE_SPECS[exchange]
    config: dict[str, object] = {"enableRateLimit": True}
    if credentials is not None:
        config["apiKey"] = credentials.api_key
        config["secret"] = credentials.secret
        if credentials.password is not None:
            config["password"] = credentials.password
    exchange_cls = getattr(ccxt_async, spec.ccxt_id)
    return exchange_cls(config)


async def capture_currencies(
    exchange: SupportedExchange,
    *,
    target_codes: Sequence[str] = DEFAULT_TARGET_CODES,
    credentials: ExchangeCredentials | None = None,
    exchange_factory: ExchangeFactoryFn | None = None,
) -> CurrencyCaptureResult:
    """Capture currency & network contract metadata, classifying auth-gated endpoints."""
    if (
        exchange not in PUBLIC_CURRENCY_EXCHANGES
        and credentials is None
        and exchange_factory is None
    ):
        return CurrencyCaptureResult(
            exchange=exchange,
            source="contract_sample",
            status="auth_required",
            records=_build_contract_sample_currencies(exchange, target_codes),
            error=(
                f"{exchange} currencies endpoint requires read-only API credentials "
                "(classified non-retriable auth_required)"
            ),
        )

    factory: ExchangeFactoryFn = (
        exchange_factory if exchange_factory is not None else _default_exchange_factory
    )
    client = factory(exchange, credentials)
    try:
        raw_currencies = await client.fetch_currencies()
        records = _parse_ccxt_currencies(raw_currencies, target_codes)
        return CurrencyCaptureResult(
            exchange=exchange,
            source="live",
            status="ok",
            records=records,
            error=None,
        )
    except ccxt_async.AuthenticationError as exc:
        return CurrencyCaptureResult(
            exchange=exchange,
            source="contract_sample",
            status="auth_required",
            records=_build_contract_sample_currencies(exchange, target_codes),
            error=f"AuthenticationError: {exc}",
        )
    except (ccxt_async.NetworkError, ccxt_async.ExchangeError, OSError, TimeoutError) as exc:
        return CurrencyCaptureResult(
            exchange=exchange,
            source="contract_sample",
            status="network_error",
            records=_build_contract_sample_currencies(exchange, target_codes),
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        await client.close()


def _sha256_hex(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def write_exchange_fixtures(
    base_dir: Path,
    exchange: SupportedExchange,
    *,
    captured_at_utc: str,
    symbols: Sequence[str],
    ws_endpoint: str,
    book_ticker: dict[str, object],
    depth20: dict[str, object],
    currencies: Sequence[CurrencyFixtureRecord],
    ws_source: FixtureSource = "live",
    currencies_source: FixtureSource = "live",
) -> M0FixtureManifest:
    """Synchronously validate and persist M0 fixture JSON files + SHA-256 manifest."""
    validate_m0_frame(exchange, "book_ticker", book_ticker)
    validate_m0_frame(exchange, "depth20", depth20)

    exchange_dir = base_dir / exchange
    exchange_dir.mkdir(parents=True, exist_ok=True)

    json_opts = orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS
    bt_bytes = orjson.dumps(book_ticker, option=json_opts) + b"\n"
    depth_bytes = orjson.dumps(depth20, option=json_opts) + b"\n"
    currencies_payload = [record.model_dump(mode="json") for record in currencies]
    curr_bytes = orjson.dumps(currencies_payload, option=json_opts) + b"\n"

    (exchange_dir / "book_ticker.json").write_bytes(bt_bytes)
    (exchange_dir / "depth20.json").write_bytes(depth_bytes)
    (exchange_dir / "currencies.json").write_bytes(curr_bytes)

    manifest = M0FixtureManifest(
        exchange=exchange,
        captured_at_utc=captured_at_utc,
        symbols=list(symbols),
        ws_endpoints={"book_ticker": ws_endpoint, "depth20": ws_endpoint},
        sources={
            "book_ticker.json": ws_source,
            "depth20.json": ws_source,
            "currencies.json": currencies_source,
        },
        files={
            "book_ticker.json": _sha256_hex(bt_bytes),
            "depth20.json": _sha256_hex(depth_bytes),
            "currencies.json": _sha256_hex(curr_bytes),
        },
    )
    manifest_bytes = orjson.dumps(manifest.model_dump(mode="json"), option=json_opts) + b"\n"
    (exchange_dir / "manifest.json").write_bytes(manifest_bytes)
    return manifest


def validate_fixtures_dir(
    base_dir: Path,
    exchanges: Sequence[SupportedExchange] = SUPPORTED_EXCHANGES,
) -> list[M0FixtureManifest]:
    """Synchronously verify SHA-256 integrity and Pydantic schemas for all M0 fixtures."""
    manifests: list[M0FixtureManifest] = []
    for exchange in exchanges:
        exchange_dir = base_dir / exchange
        manifest_path = exchange_dir / "manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(f"Missing M0 manifest: {manifest_path}")
        manifest = M0FixtureManifest.model_validate(orjson.loads(manifest_path.read_bytes()))
        if manifest.exchange != exchange:
            raise ValueError(
                f"Manifest exchange mismatch in {manifest_path}: "
                f"expected {exchange!r}, got {manifest.exchange!r}"
            )

        for filename, expected_sha in manifest.files.items():
            file_path = exchange_dir / filename
            if not file_path.is_file():
                raise FileNotFoundError(f"Missing fixture file listed in manifest: {file_path}")
            actual_sha = _sha256_hex(file_path.read_bytes())
            if actual_sha != expected_sha:
                raise ValueError(
                    f"SHA-256 mismatch for {file_path}: expected {expected_sha}, got {actual_sha}"
                )

        bt_payload = orjson.loads((exchange_dir / "book_ticker.json").read_bytes())
        validate_m0_frame(exchange, "book_ticker", bt_payload)

        depth_payload = orjson.loads((exchange_dir / "depth20.json").read_bytes())
        validate_m0_frame(exchange, "depth20", depth_payload)

        curr_payload = orjson.loads((exchange_dir / "currencies.json").read_bytes())
        if not isinstance(curr_payload, list) or not curr_payload:
            raise ValueError(f"currencies.json must be a non-empty list: {exchange_dir}")
        for item in curr_payload:
            CurrencyFixtureRecord.model_validate(item)

        manifests.append(manifest)
    return manifests


def _load_credentials_from_env(exchange: SupportedExchange) -> ExchangeCredentials | None:
    prefix = exchange.upper()
    api_key = os.environ.get(f"{prefix}_API_KEY", "").strip()
    secret = os.environ.get(f"{prefix}_API_SECRET", "").strip()
    if not api_key or not secret:
        return None
    password = os.environ.get(f"{prefix}_API_PASSPHRASE", "").strip() or None
    return ExchangeCredentials(api_key=api_key, secret=secret, password=password)


async def _capture_all_async(
    exchanges: Sequence[SupportedExchange],
    *,
    timeout_s: float,
    credentials_map: Mapping[SupportedExchange, ExchangeCredentials | None],
) -> list[tuple[ExchangeSpec, CapturedWsFixtures, CurrencyCaptureResult]]:
    captured: list[tuple[ExchangeSpec, CapturedWsFixtures, CurrencyCaptureResult]] = []
    for exchange in exchanges:
        spec = EXCHANGE_SPECS[exchange]
        ws_fixtures = await capture_ws_frames(spec, timeout_s=timeout_s)
        currency_result = await capture_currencies(
            exchange,
            credentials=credentials_map.get(exchange),
        )
        captured.append((spec, ws_fixtures, currency_result))
    return captured


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="P0.3 M0 Exchange Fixture Capture & Offline Validator",
    )
    parser.add_argument(
        "--exchanges",
        nargs="+",
        choices=list(SUPPORTED_EXCHANGES),
        default=list(SUPPORTED_EXCHANGES),
        help="Target exchanges to capture or validate",
    )
    parser.add_argument(
        "--fixtures-dir",
        type=Path,
        default=DEFAULT_FIXTURES_DIR,
        help="Base fixtures directory (default: tests/fixtures)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="Per-exchange WebSocket capture timeout in seconds",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate existing fixtures offline without making network calls",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for M0 fixture capture and offline validation."""
    args = _build_parser().parse_args(argv)
    exchanges: tuple[SupportedExchange, ...] = tuple(args.exchanges)

    if args.validate_only:
        manifests = validate_fixtures_dir(args.fixtures_dir, exchanges)
        for manifest in manifests:
            sys.stdout.write(
                f"OK {manifest.exchange}: files={len(manifest.files)} "
                f"sources={manifest.sources}\n"
            )
        return 0

    credentials_map: dict[SupportedExchange, ExchangeCredentials | None] = {
        exchange: _load_credentials_from_env(exchange) for exchange in exchanges
    }
    captured = asyncio.run(
        _capture_all_async(
            exchanges,
            timeout_s=args.timeout,
            credentials_map=credentials_map,
        )
    )
    captured_at_utc = datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    for spec, ws_fixtures, currency_result in captured:
        manifest = write_exchange_fixtures(
            args.fixtures_dir,
            spec.exchange,
            captured_at_utc=captured_at_utc,
            symbols=[spec.canonical_symbol],
            ws_endpoint=ws_fixtures.endpoint_used,
            book_ticker=ws_fixtures.book_ticker,
            depth20=ws_fixtures.depth20,
            currencies=currency_result.records,
            ws_source="live",
            currencies_source=currency_result.source,
        )
        sys.stdout.write(
            f"CAPTURED {manifest.exchange}: endpoint={ws_fixtures.endpoint_used} "
            f"currencies_status={currency_result.status} sources={manifest.sources}\n"
        )

    validate_fixtures_dir(args.fixtures_dir, exchanges)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
