"""Cold-path Pydantic v2 schemas for M0 exchange WebSocket and currency fixtures.

Shared by `scripts/capture_m0_fixtures.py` and offline contract tests under
`tests/unit/test_m0_fixtures_contract.py`. Never imported on the Hot Path.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

SupportedExchange = Literal["binance", "bybit", "okx", "gate"]
M0Channel = Literal["book_ticker", "depth20"]
FixtureSource = Literal["live", "contract_sample"]

SUPPORTED_EXCHANGES: tuple[SupportedExchange, ...] = ("binance", "bybit", "okx", "gate")
REQUIRED_FIXTURE_FILES: frozenset[str] = frozenset(
    {"book_ticker.json", "depth20.json", "currencies.json"}
)
MAX_DEPTH_LEVELS = 20


def _parse_positive_float(raw: str, field_name: str) -> float:
    value = float(raw)
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be finite and > 0, got {raw!r}")
    return value


def _parse_non_negative_float(raw: str, field_name: str) -> float:
    value = float(raw)
    if not math.isfinite(value) or value < 0.0:
        raise ValueError(f"{field_name} must be finite and >= 0, got {raw!r}")
    return value


def _validate_orderbook_levels(
    bids: Sequence[Sequence[str]],
    asks: Sequence[Sequence[str]],
    *,
    max_levels: int = MAX_DEPTH_LEVELS,
) -> None:
    if not bids:
        raise ValueError("bids must not be empty")
    if not asks:
        raise ValueError("asks must not be empty")
    if len(bids) > max_levels:
        raise ValueError(f"bids exceeds max depth {max_levels}: got {len(bids)}")
    if len(asks) > max_levels:
        raise ValueError(f"asks exceeds max depth {max_levels}: got {len(asks)}")

    prev_bid: float | None = None
    for idx, level in enumerate(bids):
        if len(level) < 2:
            raise ValueError(f"bids[{idx}] must contain at least [price, qty]")
        price = _parse_positive_float(level[0], f"bids[{idx}].price")
        _parse_non_negative_float(level[1], f"bids[{idx}].qty")
        if prev_bid is not None and price >= prev_bid:
            raise ValueError(
                f"bids not strictly descending at index {idx}: {price} >= {prev_bid}"
            )
        prev_bid = price

    prev_ask: float | None = None
    for idx, level in enumerate(asks):
        if len(level) < 2:
            raise ValueError(f"asks[{idx}] must contain at least [price, qty]")
        price = _parse_positive_float(level[0], f"asks[{idx}].price")
        _parse_non_negative_float(level[1], f"asks[{idx}].qty")
        if prev_ask is not None and price <= prev_ask:
            raise ValueError(
                f"asks not strictly ascending at index {idx}: {price} <= {prev_ask}"
            )
        prev_ask = price

    best_bid = float(bids[0][0])
    best_ask = float(asks[0][0])
    if best_bid >= best_ask:
        raise ValueError(f"Crossed book: best_bid ({best_bid}) >= best_ask ({best_ask})")


class BinanceBookTickerFrame(BaseModel):
    """Binance Spot `<symbol>@bookTicker` WebSocket payload."""

    u: int
    s: str = Field(min_length=1)
    b: str
    B: str
    a: str
    A: str

    @model_validator(mode="after")
    def validate_bbo(self) -> BinanceBookTickerFrame:
        bid = _parse_positive_float(self.b, "b")
        ask = _parse_positive_float(self.a, "a")
        _parse_non_negative_float(self.B, "B")
        _parse_non_negative_float(self.A, "A")
        if bid >= ask:
            raise ValueError(f"Crossed book: bid ({bid}) >= ask ({ask})")
        return self


class BinanceDepth20Frame(BaseModel):
    """Binance Spot `<symbol>@depth20@100ms` partial book depth payload."""

    lastUpdateId: int
    bids: list[tuple[str, str]]
    asks: list[tuple[str, str]]

    @model_validator(mode="after")
    def validate_levels(self) -> BinanceDepth20Frame:
        _validate_orderbook_levels(self.bids, self.asks)
        return self


class BybitOrderbookData(BaseModel):
    """Inner `data` object for Bybit V5 Spot `orderbook.{1,50}` frames."""

    s: str = Field(min_length=1)
    b: list[tuple[str, str]]
    a: list[tuple[str, str]]
    u: int
    seq: int

    @model_validator(mode="after")
    def validate_levels(self) -> BybitOrderbookData:
        _validate_orderbook_levels(self.b, self.a)
        return self


class BybitOrderbookFrame(BaseModel):
    """Bybit V5 Spot `orderbook.1` / `orderbook.50` (top-20 truncated) payload."""

    topic: str = Field(min_length=1)
    type: Literal["snapshot", "delta"]
    ts: int
    data: BybitOrderbookData
    cts: int | None = None


class OkxArg(BaseModel):
    """OKX V5 subscription descriptor (`arg`)."""

    channel: str = Field(min_length=1)
    instId: str = Field(min_length=1)


class OkxOrderbookEntry(BaseModel):
    """Single orderbook snapshot/update entry in OKX V5 `data[]`."""

    asks: list[list[str]]
    bids: list[list[str]]
    ts: str = Field(min_length=1)
    seqId: int | None = None
    prevSeqId: int | None = None
    checksum: int | None = None

    @model_validator(mode="after")
    def validate_levels(self) -> OkxOrderbookEntry:
        _validate_orderbook_levels(self.bids, self.asks)
        return self


class OkxOrderbookFrame(BaseModel):
    """OKX V5 Spot `bbo-tbt` / `books` (top-20 truncated) payload."""

    arg: OkxArg
    action: Literal["snapshot", "update"] | None = None
    data: list[OkxOrderbookEntry] = Field(min_length=1)


class GateBookTickerResult(BaseModel):
    """Inner `result` object for Gate.io V4 `spot.book_ticker` payload."""

    t: int
    u: int
    s: str = Field(min_length=1)
    b: str
    B: str
    a: str
    A: str

    @model_validator(mode="after")
    def validate_bbo(self) -> GateBookTickerResult:
        bid = _parse_positive_float(self.b, "b")
        ask = _parse_positive_float(self.a, "a")
        _parse_non_negative_float(self.B, "B")
        _parse_non_negative_float(self.A, "A")
        if bid >= ask:
            raise ValueError(f"Crossed book: bid ({bid}) >= ask ({ask})")
        return self


class GateBookTickerFrame(BaseModel):
    """Gate.io V4 Spot `spot.book_ticker` WebSocket payload."""

    time: int
    time_ms: int
    channel: Literal["spot.book_ticker"]
    event: Literal["update"]
    result: GateBookTickerResult


class GateOrderbookResult(BaseModel):
    """Inner `result` object for Gate.io V4 `spot.order_book` payload."""

    t: int
    lastUpdateId: int
    s: str = Field(min_length=1)
    bids: list[tuple[str, str]]
    asks: list[tuple[str, str]]

    @model_validator(mode="after")
    def validate_levels(self) -> GateOrderbookResult:
        _validate_orderbook_levels(self.bids, self.asks)
        return self


class GateOrderbookFrame(BaseModel):
    """Gate.io V4 Spot `spot.order_book` (top-20) WebSocket payload."""

    time: int
    time_ms: int
    channel: Literal["spot.order_book"]
    event: Literal["update"]
    result: GateOrderbookResult


class NetworkFixtureRecord(BaseModel):
    """Normalized currency-network record including token contract address."""

    network: str = Field(min_length=1)
    deposit: bool | None
    withdraw: bool | None
    fee: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    active: bool | None
    contract_address: str | None = None


class CurrencyFixtureRecord(BaseModel):
    """Normalized exchange currency fixture with per-chain status and contract addresses."""

    code: str = Field(min_length=1)
    active: bool | None
    networks: dict[str, NetworkFixtureRecord]


class M0FixtureManifest(BaseModel):
    """Integrity manifest for a single exchange's M0 fixture directory."""

    exchange: SupportedExchange
    captured_at_utc: str = Field(min_length=1)
    symbols: list[str] = Field(min_length=1)
    ws_endpoints: dict[str, str]
    sources: dict[str, FixtureSource]
    files: dict[str, str]

    @field_validator("sources")
    @classmethod
    def validate_required_sources(
        cls, sources: dict[str, FixtureSource]
    ) -> dict[str, FixtureSource]:
        if set(sources.keys()) != REQUIRED_FIXTURE_FILES:
            raise ValueError(
                f"sources keys must equal {sorted(REQUIRED_FIXTURE_FILES)}, "
                f"got {sorted(sources.keys())}"
            )
        return sources

    @field_validator("files")
    @classmethod
    def validate_sha256_digests(cls, files: dict[str, str]) -> dict[str, str]:
        if set(files.keys()) != REQUIRED_FIXTURE_FILES:
            raise ValueError(
                f"files keys must equal {sorted(REQUIRED_FIXTURE_FILES)}, "
                f"got {sorted(files.keys())}"
            )
        for filename, digest in files.items():
            if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
                raise ValueError(f"Invalid SHA-256 hex digest for {filename!r}: {digest!r}")
        return files


_FRAME_SCHEMA_REGISTRY: Mapping[tuple[SupportedExchange, M0Channel], type[BaseModel]] = (
    MappingProxyType(
        {
            ("binance", "book_ticker"): BinanceBookTickerFrame,
            ("binance", "depth20"): BinanceDepth20Frame,
            ("bybit", "book_ticker"): BybitOrderbookFrame,
            ("bybit", "depth20"): BybitOrderbookFrame,
            ("okx", "book_ticker"): OkxOrderbookFrame,
            ("okx", "depth20"): OkxOrderbookFrame,
            ("gate", "book_ticker"): GateBookTickerFrame,
            ("gate", "depth20"): GateOrderbookFrame,
        }
    )
)


def validate_m0_frame(
    exchange: SupportedExchange,
    channel: M0Channel,
    payload: dict[str, object],
) -> BaseModel:
    """Validate a raw exchange WebSocket frame against its Cold-Path M0 Pydantic schema."""
    key = (exchange, channel)
    model_cls = _FRAME_SCHEMA_REGISTRY.get(key)
    if model_cls is None:
        raise ValueError(f"Unsupported M0 schema key: exchange={exchange!r}, channel={channel!r}")
    return model_cls.model_validate(payload)
