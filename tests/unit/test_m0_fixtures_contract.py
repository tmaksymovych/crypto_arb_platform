"""Atomic offline contract tests for M0 exchange fixtures and capture logic."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from types import TracebackType

import orjson
import pytest
from pydantic import ValidationError

from common.m0_schemas import (
    SUPPORTED_EXCHANGES,
    CurrencyFixtureRecord,
    M0Channel,
    M0FixtureManifest,
    NetworkFixtureRecord,
    SupportedExchange,
    validate_m0_frame,
)
from scripts.capture_m0_fixtures import (
    EXCHANGE_SPECS,
    ExchangeCredentials,
    WsStreamProtocol,
    _to_optional_float,
    capture_currencies,
    capture_ws_frames,
    validate_fixtures_dir,
)

FIXTURES_ROOT = Path("tests/fixtures")


class _MockWsStream:
    """In-memory deterministic WebSocket stream for offline capture tests."""

    def __init__(self, frames: list[str]) -> None:
        self._frames = list(frames)
        self.sent: list[str | bytes] = []

    async def send(self, message: str | bytes) -> None:
        self.sent.append(message)

    async def recv(self) -> str | bytes:
        if not self._frames:
            raise TimeoutError("Mock WS stream exhausted")
        return self._frames.pop(0)


class _MockWsStreamContext(AbstractAsyncContextManager[WsStreamProtocol]):
    def __init__(self, stream: _MockWsStream) -> None:
        self._stream = stream

    async def __aenter__(self) -> WsStreamProtocol:
        return self._stream

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        return None


class _MockCurrencyClient:
    """In-memory mock CCXT client for deterministic currency extraction tests."""

    def __init__(self, payload: Mapping[str, object]) -> None:
        self._payload = payload
        self.closed = False

    async def fetch_currencies(self) -> Mapping[str, object]:
        return self._payload

    async def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
def test_m0_fixture_manifest_sha256_matches_files_on_disk(exchange: SupportedExchange) -> None:
    # Arrange
    exchange_dir = FIXTURES_ROOT / exchange
    manifest = M0FixtureManifest.model_validate(
        orjson.loads((exchange_dir / "manifest.json").read_bytes())
    )

    # Act
    actual_digests = {
        filename: hashlib.sha256((exchange_dir / filename).read_bytes()).hexdigest()
        for filename in manifest.files
    }

    # Assert
    assert actual_digests == manifest.files


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
def test_m0_book_ticker_fixture_conforms_to_wire_schema(exchange: SupportedExchange) -> None:
    # Arrange
    payload = orjson.loads((FIXTURES_ROOT / exchange / "book_ticker.json").read_bytes())

    # Act
    validated = validate_m0_frame(exchange, "book_ticker", payload)

    # Assert
    assert validated is not None


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
def test_m0_depth20_fixture_conforms_to_wire_schema(exchange: SupportedExchange) -> None:
    # Arrange
    payload = orjson.loads((FIXTURES_ROOT / exchange / "depth20.json").read_bytes())

    # Act
    validated = validate_m0_frame(exchange, "depth20", payload)

    # Assert
    assert validated is not None


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
def test_m0_currencies_fixture_conforms_to_schema(exchange: SupportedExchange) -> None:
    # Arrange
    raw_items = orjson.loads((FIXTURES_ROOT / exchange / "currencies.json").read_bytes())

    # Act
    records = [CurrencyFixtureRecord.model_validate(item) for item in raw_items]

    # Assert
    assert len(records) >= 1


def test_validate_fixtures_dir_all_exchanges_passes_integrity_and_schema_checks() -> None:
    # Arrange & Act
    manifests = validate_fixtures_dir(FIXTURES_ROOT, SUPPORTED_EXCHANGES)

    # Assert
    assert tuple(m.exchange for m in manifests) == SUPPORTED_EXCHANGES


@pytest.mark.parametrize(
    ("exchange", "channel", "payload"),
    [
        (
            "binance",
            "book_ticker",
            {"u": 1, "s": "BTCUSDT", "b": "100.0", "B": "1.0", "a": "99.0", "A": "1.0"},
        ),
        (
            "binance",
            "depth20",
            {"lastUpdateId": 1, "bids": [], "asks": [["101.0", "1.0"]]},
        ),
        (
            "bybit",
            "depth20",
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": 1700000000000,
                "data": {"s": "BTCUSDT", "b": [["105.0", "1.0"]], "a": [["100.0", "1.0"]], "u": 1},
            },
        ),
        (
            "okx",
            "book_ticker",
            {"arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"}, "data": []},
        ),
        (
            "gate",
            "book_ticker",
            {"time": 1, "time_ms": 1000, "channel": "spot.book_ticker", "event": "update"},
        ),
    ],
)
def test_validate_m0_frame_malformed_payload_raises_validation_error(
    exchange: SupportedExchange,
    channel: M0Channel,
    payload: dict[str, object],
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValidationError):
        validate_m0_frame(exchange, channel, payload)


async def test_capture_ws_frames_skips_subscription_ack_and_returns_valid_data_frame() -> None:
    # Arrange
    stream = _MockWsStream(
        frames=[
            orjson.dumps({"event": "notice", "msg": "deprecated port"}).decode("utf-8"),
            orjson.dumps(
                {"event": "subscribe", "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"}}
            ).decode("utf-8"),
            orjson.dumps(
                {
                    "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                    "data": [
                        {
                            "asks": [["95001.0", "1.2", "0", "2"]],
                            "bids": [["95000.0", "0.8", "0", "1"]],
                            "ts": "1735590000000",
                            "seqId": 100,
                        }
                    ],
                }
            ).decode("utf-8"),
            orjson.dumps(
                {
                    "arg": {"channel": "books", "instId": "BTC-USDT"},
                    "action": "snapshot",
                    "data": [
                        {
                            "asks": [[f"{95001 + i}.0", "1.0", "0", "1"] for i in range(25)],
                            "bids": [[f"{95000 - i}.0", "1.0", "0", "1"] for i in range(25)],
                            "ts": "1735590000100",
                            "seqId": 101,
                            "prevSeqId": -1,
                        }
                    ],
                }
            ).decode("utf-8"),
        ]
    )

    def _mock_connect(
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsStreamProtocol]:
        _ = (uri, open_timeout, close_timeout)
        return _MockWsStreamContext(stream)

    # Act
    captured = await capture_ws_frames(
        EXCHANGE_SPECS["okx"],
        timeout_s=2.0,
        ws_connect=_mock_connect,
    )

    # Assert
    depth_data = captured.depth20["data"]
    assert isinstance(depth_data, list)
    first_entry = depth_data[0]
    assert isinstance(first_entry, dict)
    assert len(first_entry["bids"]) == 20
    assert len(first_entry["asks"]) == 20


async def test_capture_currencies_filters_target_codes_and_extracts_contract_address() -> None:
    # Arrange
    mock_client = _MockCurrencyClient(
        payload={
            "USDT": {
                "active": True,
                "networks": {
                    "ERC20": {
                        "deposit": True,
                        "withdraw": True,
                        "fee": 3.5,
                        "active": True,
                        "info": {
                            "contractAddress": "0xdac17f958d2ee523a2206206994597c13d831ec7",
                        },
                    }
                },
            },
            "DOGE": {
                "active": True,
                "networks": {},
            },
        }
    )

    def _factory(
        exchange: SupportedExchange,
        credentials: ExchangeCredentials | None,
    ) -> _MockCurrencyClient:
        _ = (exchange, credentials)
        return mock_client

    # Act
    result = await capture_currencies(
        "gate",
        target_codes=("USDT",),
        exchange_factory=_factory,
    )

    # Assert
    assert result.source == "live"
    assert result.status == "ok"
    assert len(result.records) == 1
    assert (
        result.records[0].networks["ERC20"].contract_address
        == "0xdac17f958d2ee523a2206206994597c13d831ec7"
    )
    assert mock_client.closed is True


@pytest.mark.parametrize("exchange", ["binance", "bybit", "okx"])
async def test_capture_currencies_without_credentials_classifies_auth_required(
    exchange: SupportedExchange,
) -> None:
    # Arrange & Act
    result = await capture_currencies(exchange, credentials=None)

    # Assert
    assert result.status == "auth_required"
    assert result.source == "contract_sample"


@pytest.mark.parametrize(
    ("exchange", "channel", "payload"),
    [
        (
            "binance",
            "book_ticker",
            {"u": 1, "s": "BTCUSDT", "b": "nan", "B": "1.0", "a": "100.0", "A": "1.0"},
        ),
        (
            "binance",
            "book_ticker",
            {"u": 1, "s": "BTCUSDT", "b": "NaN", "B": "1.0", "a": "inf", "A": "nan"},
        ),
        (
            "binance",
            "book_ticker",
            {"u": 1, "s": "BTCUSDT", "b": "99.0", "B": "inf", "a": "100.0", "A": "-inf"},
        ),
        (
            "binance",
            "depth20",
            {"lastUpdateId": 1, "bids": [["NaN", "1.0"]], "asks": [["Infinity", "1.0"]]},
        ),
        (
            "bybit",
            "depth20",
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": 1700000000000,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["100.0", "nan"]],
                    "a": [["101.0", "1.0"]],
                    "u": 1,
                    "seq": 1,
                },
            },
        ),
        (
            "okx",
            "book_ticker",
            {
                "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                "data": [
                    {
                        "bids": [["100.0", "1.0", "0", "1"]],
                        "asks": [["inf", "1.0", "0", "1"]],
                        "ts": "1735590000000",
                    }
                ],
            },
        ),
        (
            "gate",
            "book_ticker",
            {
                "time": 1,
                "time_ms": 1000,
                "channel": "spot.book_ticker",
                "event": "update",
                "result": {
                    "t": 1,
                    "u": 1,
                    "s": "BTC_USDT",
                    "b": "nan",
                    "B": "1.0",
                    "a": "-inf",
                    "A": "1.0",
                },
            },
        ),
    ],
)
def test_validate_m0_frame_non_finite_float_string_raises_validation_error(
    exchange: SupportedExchange,
    channel: M0Channel,
    payload: dict[str, object],
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValidationError):
        validate_m0_frame(exchange, channel, payload)


@pytest.mark.parametrize(
    ("exchange", "payload"),
    [
        (
            "binance",
            {
                "lastUpdateId": 1,
                "bids": [["100.0", "1.0"], ["100.0", "2.0"]],
                "asks": [["101.0", "1.0"]],
            },
        ),
        (
            "binance",
            {
                "lastUpdateId": 1,
                "bids": [["100.0", "1.0"]],
                "asks": [["101.0", "1.0"], ["101.0", "2.0"]],
            },
        ),
        (
            "bybit",
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": 1700000000000,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["100.0", "1.0"], ["100.0", "0.5"]],
                    "a": [["101.0", "1.0"]],
                    "u": 1,
                    "seq": 1,
                },
            },
        ),
        (
            "gate",
            {
                "time": 1,
                "time_ms": 1000,
                "channel": "spot.order_book",
                "event": "update",
                "result": {
                    "t": 1,
                    "lastUpdateId": 1,
                    "s": "BTC_USDT",
                    "bids": [["100.0", "1.0"]],
                    "asks": [["101.0", "1.0"], ["101.0", "3.0"]],
                },
            },
        ),
    ],
)
def test_validate_m0_frame_duplicate_l2_price_levels_raises_validation_error(
    exchange: SupportedExchange,
    payload: dict[str, object],
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValidationError):
        validate_m0_frame(exchange, "depth20", payload)


@pytest.mark.parametrize(
    "invalid_fee",
    [-1.0, -0.0001, float("nan"), float("inf"), float("-inf")],
)
def test_network_fixture_record_invalid_fee_raises_validation_error(
    invalid_fee: float,
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValidationError):
        NetworkFixtureRecord(
            network="ERC20",
            deposit=True,
            withdraw=True,
            fee=invalid_fee,
            active=True,
        )


@pytest.mark.parametrize(
    ("sources", "files"),
    [
        (
            {"depth20.json": "live", "currencies.json": "live"},
            {
                "book_ticker.json": "a" * 64,
                "depth20.json": "b" * 64,
                "currencies.json": "c" * 64,
            },
        ),
        (
            {"book_ticker.json": "live", "depth20.json": "live", "currencies.json": "live"},
            {"depth20.json": "b" * 64, "currencies.json": "c" * 64},
        ),
        (
            {
                "book_ticker.json": "live",
                "depth20.json": "live",
                "currencies.json": "live",
                "../bybit/manifest.json": "live",
            },
            {
                "book_ticker.json": "a" * 64,
                "depth20.json": "b" * 64,
                "currencies.json": "c" * 64,
            },
        ),
        (
            {"book_ticker.json": "live", "depth20.json": "live", "currencies.json": "live"},
            {
                "book_ticker.json": "a" * 64,
                "depth20.json": "b" * 64,
                "currencies.json": "c" * 64,
                "../bybit/manifest.json": "d" * 64,
            },
        ),
    ],
)
def test_m0_fixture_manifest_omitted_or_traversal_keys_raises_validation_error(
    sources: dict[str, object],
    files: dict[str, str],
) -> None:
    # Arrange
    raw_manifest: dict[str, object] = {
        "exchange": "binance",
        "captured_at_utc": "2026-12-30T00:00:00Z",
        "symbols": ["BTC/USDT"],
        "ws_endpoints": {"book_ticker": "wss://example.local", "depth20": "wss://example.local"},
        "sources": sources,
        "files": files,
    }

    # Act & Assert
    with pytest.raises(ValidationError):
        M0FixtureManifest.model_validate(raw_manifest)


@pytest.mark.parametrize(
    "raw_value",
    ["N/A", "not-a-number", "nan", "NaN", "inf", "-inf", float("nan"), float("inf"), float("-inf")],
)
def test_to_optional_float_non_numeric_or_non_finite_returns_none(raw_value: object) -> None:
    # Arrange & Act
    result = _to_optional_float(raw_value)

    # Assert
    assert result is None


async def test_capture_ws_frames_redundant_malformed_frame_on_captured_channel_is_skipped() -> None:
    # Arrange: valid book_ticker, then malformed crossed book_ticker, then valid depth20.
    stream = _MockWsStream(
        frames=[
            orjson.dumps(
                {
                    "u": 1,
                    "s": "BTCUSDT",
                    "b": "95000.0",
                    "B": "1.0",
                    "a": "95001.0",
                    "A": "1.0",
                }
            ).decode("utf-8"),
            orjson.dumps(
                {
                    "u": 2,
                    "s": "BTCUSDT",
                    "b": "96000.0",
                    "B": "1.0",
                    "a": "95000.0",
                    "A": "1.0",
                }
            ).decode("utf-8"),
            orjson.dumps(
                {
                    "lastUpdateId": 10,
                    "bids": [["95000.0", "1.0"]],
                    "asks": [["95001.0", "1.0"]],
                }
            ).decode("utf-8"),
        ]
    )

    def _mock_connect(
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsStreamProtocol]:
        _ = (uri, open_timeout, close_timeout)
        return _MockWsStreamContext(stream)

    # Act
    captured = await capture_ws_frames(
        EXCHANGE_SPECS["binance"],
        timeout_s=2.0,
        ws_connect=_mock_connect,
    )

    # Assert
    assert captured.book_ticker["u"] == 1
    assert captured.depth20["lastUpdateId"] == 10

