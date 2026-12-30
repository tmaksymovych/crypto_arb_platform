"""P0.2 Baseline Latency & WebSocket RTT Benchmark.

Measures the legacy pipeline cost (symbol normalization, Pydantic v2 Ticker
serialization/deserialization, O(S * E^2) pairwise scan, plus structural
`sleep(2) * 2` and Redis N+1 GET/EXISTS overhead) and optionally probes live
WebSocket handshake + PING/PONG RTT to Binance, Bybit, OKX, and Gate.io.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import math
import platform
import sys
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol, TypedDict

import orjson
import websockets
from websockets.exceptions import WebSocketException

from common.mapper import normalize_symbol
from common.schemas import Ticker

NS_PER_MS = 1_000_000.0
DEFAULT_EXCHANGES: tuple[str, ...] = ("binance", "bybit", "okx", "gate")
DEFAULT_WS_ENDPOINTS: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "binance": (
            "wss://stream.binance.com:9443/ws",
            "wss://data-stream.binance.vision/ws",
        ),
        "bybit": ("wss://stream.bybit.com/v5/public/spot",),
        "okx": ("wss://ws.okx.com/ws/v5/public",),
        "gate": ("wss://api.gateio.ws/ws/v4/",),
    }
)


class WsClientProtocol(Protocol):
    """Minimal WebSocket client protocol required for RTT ping probes."""

    async def ping(self) -> Awaitable[float | None]:
        """Send a WebSocket PING frame and return a waiter for the PONG."""


class WsConnectFn(Protocol):
    """Factory protocol matching `websockets.connect` for dependency injection."""

    def __call__(
        self,
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsClientProtocol]:
        """Open an async WebSocket connection context manager."""


@dataclass(slots=True, frozen=True)
class LatencyStats:
    """Summary percentiles for a non-empty latency sample sequence (in ms)."""

    count: int
    min_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    mean_ms: float


@dataclass(slots=True, frozen=True)
class LegacyStageBreakdown:
    """Measured CPU stages plus structural Redis/sleep floor of legacy `services/`."""

    collector_serialize_ms: LatencyStats
    analyzer_deserialize_ms: LatencyStats
    analyzer_pairwise_scan_ms: LatencyStats
    simulated_sleep_floor_ms: float
    simulated_redis_n_plus_1_ms: float
    estimated_e2e_p95_ms: float


@dataclass(slots=True, frozen=True)
class ExchangeWsRttResult:
    """WebSocket handshake and PING/PONG RTT probe result for a single exchange."""

    exchange: str
    endpoint: str
    status: Literal["ok", "error"]
    handshake_ms: float | None
    rtt_ms: LatencyStats | None
    error: str | None


@dataclass(slots=True, frozen=True)
class BaselineReport:
    """Complete P0.2 baseline benchmark report DTO."""

    generated_at_utc: str
    python_version: str
    symbol_count: int
    exchange_count: int
    iterations: int
    legacy: LegacyStageBreakdown
    ws_rtt: tuple[ExchangeWsRttResult, ...]


class SyntheticTickerRow(TypedDict):
    """Typed synthetic CCXT-shaped ticker row for legacy pipeline benchmarking."""

    exchange: str
    symbol: str
    bid: float
    ask: float
    baseVolume: float
    quoteVolume: float


def _nearest_rank_percentile(sorted_values: Sequence[float], pct: float) -> float:
    count = len(sorted_values)
    index = max(0, min(count - 1, math.ceil((pct / 100.0) * count) - 1))
    return sorted_values[index]


def _elapsed_ms(start_ns: int, end_ns: int) -> float:
    if end_ns < start_ns:
        raise ValueError(
            f"clock_ns must be monotonic: end_ns ({end_ns}) < start_ns ({start_ns})"
        )
    return (end_ns - start_ns) / NS_PER_MS


def compute_latency_stats(samples_ms: Sequence[float]) -> LatencyStats:
    """Compute deterministic nearest-rank latency statistics in milliseconds."""
    if not samples_ms:
        raise ValueError("samples_ms must not be empty")
    values: list[float] = []
    for raw in samples_ms:
        value = float(raw)
        if not math.isfinite(value) or value < 0.0:
            raise ValueError(f"Latency sample must be finite and >= 0, got {raw!r}")
        values.append(value)
    ordered = sorted(values)
    count = len(ordered)
    return LatencyStats(
        count=count,
        min_ms=ordered[0],
        p50_ms=_nearest_rank_percentile(ordered, 50.0),
        p95_ms=_nearest_rank_percentile(ordered, 95.0),
        p99_ms=_nearest_rank_percentile(ordered, 99.0),
        max_ms=ordered[-1],
        mean_ms=sum(ordered) / count,
    )


def generate_synthetic_tickers(
    symbol_count: int,
    exchange_count: int,
) -> list[SyntheticTickerRow]:
    """Generate deterministic CCXT-shaped ticker dicts for legacy pipeline benchmarking."""
    if symbol_count <= 0:
        raise ValueError(f"symbol_count must be > 0, got {symbol_count}")
    if exchange_count <= 0:
        raise ValueError(f"exchange_count must be > 0, got {exchange_count}")

    exchanges = [
        DEFAULT_EXCHANGES[idx] if idx < len(DEFAULT_EXCHANGES) else f"exchange_{idx}"
        for idx in range(exchange_count)
    ]
    rows: list[SyntheticTickerRow] = []
    for sym_idx in range(symbol_count):
        base_price = 10.0 + (sym_idx % 250) * 1.37
        for ex_idx, exchange in enumerate(exchanges):
            if exchange == "gate" and sym_idx == 0:
                raw_symbol = "BCC/USDT"
            else:
                raw_symbol = f"SYM{sym_idx:04d}/USDT"
            # Deterministic cross-venue price offset (~0.05% per exchange index).
            venue_multiplier = 1.0 + (ex_idx - 1) * 0.0005
            bid = round(base_price * venue_multiplier, 6)
            ask = round(bid * 1.0004, 6)
            rows.append(
                {
                    "exchange": exchange,
                    "symbol": raw_symbol,
                    "bid": bid,
                    "ask": ask,
                    "baseVolume": 5000.0 + sym_idx * 10.0,
                    "quoteVolume": 150_000.0 + sym_idx * 250.0,
                }
            )
    return rows


def benchmark_legacy_pipeline(
    symbol_count: int,
    exchange_count: int,
    iterations: int,
    *,
    redis_rtt_ms: float = 0.25,
    sleep_floor_ms: float = 4000.0,
    clock_ns: Callable[[], int] = time.perf_counter_ns,
) -> LegacyStageBreakdown:
    """Benchmark the legacy collector + analyzer CPU stages and structural E2E floor."""
    if iterations <= 0:
        raise ValueError(f"iterations must be > 0, got {iterations}")
    if not math.isfinite(redis_rtt_ms) or redis_rtt_ms < 0.0:
        raise ValueError(f"redis_rtt_ms must be finite and >= 0, got {redis_rtt_ms}")
    if not math.isfinite(sleep_floor_ms) or sleep_floor_ms < 0.0:
        raise ValueError(f"sleep_floor_ms must be finite and >= 0, got {sleep_floor_ms}")

    synthetic_rows = generate_synthetic_tickers(symbol_count, exchange_count)
    collector_samples: list[float] = []
    deser_samples: list[float] = []
    scan_samples: list[float] = []

    for _ in range(iterations):
        # Stage 1: Legacy collector (`services/collector/src/main.py:44-58`)
        t0 = clock_ns()
        serialized_payloads: list[str] = []
        for row in synthetic_rows:
            exchange = row["exchange"]
            norm_sym = normalize_symbol(row["symbol"], exchange)
            ticker = Ticker(
                symbol=norm_sym,
                exchange=exchange,
                bid=row["bid"],
                ask=row["ask"],
                volume=row["baseVolume"],
                quoteVolume=row["quoteVolume"],
            )
            serialized_payloads.append(ticker.model_dump_json())
        t1 = clock_ns()
        collector_samples.append(_elapsed_ms(t0, t1))

        # Stage 2: Legacy analyzer deserialization (`services/analyzer/src/main.py:94`)
        t2 = clock_ns()
        grouped: dict[str, dict[str, Ticker]] = {}
        for raw_json in serialized_payloads:
            parsed = Ticker.model_validate_json(raw_json)
            grouped.setdefault(parsed.symbol, {})[parsed.exchange] = parsed
        t3 = clock_ns()
        deser_samples.append(_elapsed_ms(t2, t3))

        # Stage 3: Legacy analyzer O(S * E^2) pairwise scan (`services/analyzer/src/main.py:98-117`)
        t4 = clock_ns()
        opportunities = 0
        for venues in grouped.values():
            ex_list = list(venues.keys())
            ex_len = len(ex_list)
            for i in range(ex_len):
                ex_a = venues[ex_list[i]]
                for j in range(i + 1, ex_len):
                    ex_b = venues[ex_list[j]]
                    if ex_a.ask > 0.0 and ((ex_b.bid - ex_a.ask) / ex_a.ask) * 100.0 >= 0.75:
                        opportunities += 1
                    if ex_b.ask > 0.0 and ((ex_a.bid - ex_b.ask) / ex_b.ask) * 100.0 >= 0.75:
                        opportunities += 1
        _ = opportunities
        t5 = clock_ns()
        scan_samples.append(_elapsed_ms(t4, t5))

    collector_stats = compute_latency_stats(collector_samples)
    deser_stats = compute_latency_stats(deser_samples)
    scan_stats = compute_latency_stats(scan_samples)

    # Legacy Redis N+1 GETs (S * E) + per-pair EXISTS checks (S * E * (E - 1))
    redis_ops = symbol_count * exchange_count + symbol_count * exchange_count * max(
        exchange_count - 1, 0
    )
    simulated_redis_ms = redis_ops * redis_rtt_ms
    estimated_e2e_p95_ms = (
        sleep_floor_ms
        + simulated_redis_ms
        + collector_stats.p95_ms
        + deser_stats.p95_ms
        + scan_stats.p95_ms
    )

    return LegacyStageBreakdown(
        collector_serialize_ms=collector_stats,
        analyzer_deserialize_ms=deser_stats,
        analyzer_pairwise_scan_ms=scan_stats,
        simulated_sleep_floor_ms=sleep_floor_ms,
        simulated_redis_n_plus_1_ms=simulated_redis_ms,
        estimated_e2e_p95_ms=estimated_e2e_p95_ms,
    )


def _default_ws_connect(
    uri: str,
    *,
    open_timeout: float | None = None,
    close_timeout: float | None = None,
) -> AbstractAsyncContextManager[WsClientProtocol]:
    return websockets.connect(
        uri,
        open_timeout=open_timeout,
        close_timeout=close_timeout,
    )


async def probe_exchange_ws_rtt(
    exchange: str,
    endpoint: str,
    *,
    probes: int = 5,
    timeout_s: float = 5.0,
    clock_ns: Callable[[], int] = time.perf_counter_ns,
    ws_connect: WsConnectFn | None = None,
    fallback_endpoints: Sequence[str] = (),
) -> ExchangeWsRttResult:
    """Probe WebSocket handshake and PING/PONG RTT for a single exchange."""
    if probes <= 0:
        raise ValueError(f"probes must be > 0, got {probes}")
    if not math.isfinite(timeout_s) or timeout_s <= 0.0:
        raise ValueError(f"timeout_s must be finite and > 0, got {timeout_s}")
    connector: WsConnectFn = ws_connect if ws_connect is not None else _default_ws_connect
    candidates = (endpoint, *fallback_endpoints)
    last_error = "No endpoints attempted"
    last_endpoint = endpoint

    for candidate in candidates:
        last_endpoint = candidate
        try:
            t_connect_start = clock_ns()
            async with connector(
                candidate,
                open_timeout=timeout_s,
                close_timeout=timeout_s,
            ) as ws:
                handshake_ms = _elapsed_ms(t_connect_start, clock_ns())
                rtt_samples: list[float] = []
                for _ in range(probes):
                    t_ping_start = clock_ns()
                    pong_waiter = await ws.ping()
                    await asyncio.wait_for(pong_waiter, timeout=timeout_s)
                    rtt_samples.append(_elapsed_ms(t_ping_start, clock_ns()))
                return ExchangeWsRttResult(
                    exchange=exchange,
                    endpoint=candidate,
                    status="ok",
                    handshake_ms=handshake_ms,
                    rtt_ms=compute_latency_stats(rtt_samples),
                    error=None,
                )
        except (OSError, TimeoutError, WebSocketException) as exc:
            last_error = f"{type(exc).__name__}: {exc}"

    return ExchangeWsRttResult(
        exchange=exchange,
        endpoint=last_endpoint,
        status="error",
        handshake_ms=None,
        rtt_ms=None,
        error=last_error,
    )


async def probe_all_exchanges_ws_rtt(
    exchanges: Sequence[str] = DEFAULT_EXCHANGES,
    *,
    probes: int = 5,
    timeout_s: float = 5.0,
    clock_ns: Callable[[], int] = time.perf_counter_ns,
    ws_connect: WsConnectFn | None = None,
) -> tuple[ExchangeWsRttResult, ...]:
    """Run WebSocket RTT probes concurrently across all requested exchanges."""
    tasks = []
    for exchange in exchanges:
        endpoints = DEFAULT_WS_ENDPOINTS.get(exchange)
        if not endpoints:
            raise ValueError(f"Unknown exchange for WS RTT probe: {exchange!r}")
        tasks.append(
            probe_exchange_ws_rtt(
                exchange,
                endpoints[0],
                probes=probes,
                timeout_s=timeout_s,
                clock_ns=clock_ns,
                ws_connect=ws_connect,
                fallback_endpoints=endpoints[1:],
            )
        )
    results = await asyncio.gather(*tasks)
    return tuple(results)


def render_report_json(report: BaselineReport) -> bytes:
    """Serialize a `BaselineReport` to pretty-printed UTF-8 JSON bytes via `orjson`."""
    payload = dataclasses.asdict(report)
    return orjson.dumps(payload, option=orjson.OPT_INDENT_2)


def render_report_markdown(report: BaselineReport) -> str:
    """Render a human-readable Markdown report comparing legacy baseline vs. targets."""
    leg = report.legacy
    lines = [
        "# P0.2 Baseline Benchmark Report",
        "",
        f"- **Generated (UTC):** `{report.generated_at_utc}`",
        f"- **Python:** `{report.python_version}`",
        f"- **Workload:** `{report.symbol_count}` symbols x `{report.exchange_count}` exchanges "
        f"(`{report.symbol_count * report.exchange_count}` tickers/cycle, "
        f"`{report.iterations}` iterations)",
        "",
        "## 1. Legacy Pipeline Latency Breakdown",
        "",
        "| Stage | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Mean (ms) |",
        "|---|---:|---:|---:|---:|---:|---:|",
        (
            f"| Collector (`normalize_symbol` + `Ticker` + JSON) | "
            f"{leg.collector_serialize_ms.min_ms:.3f} | "
            f"{leg.collector_serialize_ms.p50_ms:.3f} | "
            f"{leg.collector_serialize_ms.p95_ms:.3f} | "
            f"{leg.collector_serialize_ms.p99_ms:.3f} | "
            f"{leg.collector_serialize_ms.max_ms:.3f} | "
            f"{leg.collector_serialize_ms.mean_ms:.3f} |"
        ),
        (
            f"| Analyzer (`Ticker.model_validate_json`) | "
            f"{leg.analyzer_deserialize_ms.min_ms:.3f} | "
            f"{leg.analyzer_deserialize_ms.p50_ms:.3f} | "
            f"{leg.analyzer_deserialize_ms.p95_ms:.3f} | "
            f"{leg.analyzer_deserialize_ms.p99_ms:.3f} | "
            f"{leg.analyzer_deserialize_ms.max_ms:.3f} | "
            f"{leg.analyzer_deserialize_ms.mean_ms:.3f} |"
        ),
        (
            f"| Analyzer (`O(S * E^2)` Pairwise Scan) | "
            f"{leg.analyzer_pairwise_scan_ms.min_ms:.3f} | "
            f"{leg.analyzer_pairwise_scan_ms.p50_ms:.3f} | "
            f"{leg.analyzer_pairwise_scan_ms.p95_ms:.3f} | "
            f"{leg.analyzer_pairwise_scan_ms.p99_ms:.3f} | "
            f"{leg.analyzer_pairwise_scan_ms.max_ms:.3f} | "
            f"{leg.analyzer_pairwise_scan_ms.mean_ms:.3f} |"
        ),
        "",
        "### Structural Legacy E2E Floor vs. Acceleration Targets",
        "",
        "| Metric / Milestone Target | Latency (ms) | Notes |",
        "|---|---:|---|",
        (
            f"| Legacy `sleep(2) x 2` polling floor | {leg.simulated_sleep_floor_ms:.2f} | "
            "Collector + Analyzer unconditional sleeps |"
        ),
        (
            f"| Legacy Redis N+1 `GET` + `EXISTS` penalty | "
            f"{leg.simulated_redis_n_plus_1_ms:.2f} | "
            "Sequential per-key GET + per-pair EXISTS |"
        ),
        (
            f"| **Estimated Legacy E2E p95** | **{leg.estimated_e2e_p95_ms:.2f}** | "
            "Matches 4,000-7,000 ms baseline floor |"
        ),
        (
            "| Phase 1 Target (In-Process Hot Path p99) | < 0.50 | "
            "Direct WS + `orjson` + dense arrays |"
        ),
        "| Phase 1 Target (E2E p95) | 15.00 - 50.00 | Zero-Redis Hot Path |",
        "| Phase 2 Target (E2E p95 + L2 VWAP) | 10.00 - 30.00 | Compact L2 + O(1) Wallet Gate |",
        "| Phase 3 Target (Tick-to-Trade p95) | 5.00 - 30.00 | Tokyo VPS + WS Order Entry |",
        "",
        "## 2. Direct WebSocket Handshake & PING/PONG RTT",
        "",
    ]

    if not report.ws_rtt:
        lines.append("_Live WS probes skipped (run with `--live-ws` to measure exchange RTT)._")
    else:
        lines.extend(
            [
                "| Exchange | Endpoint | Status | Handshake (ms) | p50 (ms) | p95 (ms) | "
                "p99 (ms) | Max (ms) | Error |",
                "|---|---|---|---:|---:|---:|---:|---:|---|",
            ]
        )
        for item in report.ws_rtt:
            hs = f"{item.handshake_ms:.2f}" if item.handshake_ms is not None else "-"
            if item.rtt_ms is not None:
                p50 = f"{item.rtt_ms.p50_ms:.2f}"
                p95 = f"{item.rtt_ms.p95_ms:.2f}"
                p99 = f"{item.rtt_ms.p99_ms:.2f}"
                mx = f"{item.rtt_ms.max_ms:.2f}"
            else:
                p50 = p95 = p99 = mx = "-"
            err = item.error or "-"
            lines.append(
                f"| `{item.exchange}` | `{item.endpoint}` | `{item.status}` | "
                f"{hs} | {p50} | {p95} | {p99} | {mx} | {err} |"
            )

    lines.append("")
    return "\n".join(lines)


def write_report_files(
    report: BaselineReport,
    *,
    json_out: Path | None = None,
    md_out: Path | None = None,
) -> None:
    """Synchronously persist JSON and/or Markdown baseline reports to disk."""
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_bytes(render_report_json(report))
    if md_out is not None:
        md_out.parent.mkdir(parents=True, exist_ok=True)
        md_out.write_text(render_report_markdown(report), encoding="utf-8")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="P0.2 Baseline Legacy Pipeline & Exchange WebSocket RTT Benchmark",
    )
    parser.add_argument("--symbols", type=int, default=200, help="Number of symbols per cycle")
    parser.add_argument("--exchanges", type=int, default=4, help="Number of exchanges per cycle")
    parser.add_argument("--iterations", type=int, default=10, help="Benchmark iterations")
    parser.add_argument(
        "--live-ws",
        action="store_true",
        help="Run live WebSocket handshake and PING/PONG RTT probes",
    )
    parser.add_argument("--probes", type=int, default=5, help="PING/PONG probes per exchange")
    parser.add_argument("--timeout", type=float, default=5.0, help="WS timeout in seconds")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON output path")
    parser.add_argument("--md-out", type=Path, default=None, help="Optional Markdown output path")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for P0.2 baseline benchmark."""
    args = _build_parser().parse_args(argv)
    legacy = benchmark_legacy_pipeline(
        symbol_count=args.symbols,
        exchange_count=args.exchanges,
        iterations=args.iterations,
    )
    ws_results: tuple[ExchangeWsRttResult, ...] = ()
    if args.live_ws:
        ws_results = asyncio.run(
            probe_all_exchanges_ws_rtt(
                exchanges=DEFAULT_EXCHANGES,
                probes=args.probes,
                timeout_s=args.timeout,
            )
        )

    report = BaselineReport(
        generated_at_utc=datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        python_version=platform.python_version(),
        symbol_count=args.symbols,
        exchange_count=args.exchanges,
        iterations=args.iterations,
        legacy=legacy,
        ws_rtt=ws_results,
    )
    write_report_files(report, json_out=args.json_out, md_out=args.md_out)
    sys.stdout.write(render_report_markdown(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
