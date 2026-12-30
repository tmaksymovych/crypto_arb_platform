"""Atomic offline unit tests for P0.2 baseline benchmark (`scripts.benchmark_baseline`)."""

from __future__ import annotations

from collections.abc import Awaitable
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from types import TracebackType

import orjson
import pytest

from scripts.benchmark_baseline import (
    BaselineReport,
    ExchangeWsRttResult,
    LatencyStats,
    LegacyStageBreakdown,
    WsClientProtocol,
    benchmark_legacy_pipeline,
    compute_latency_stats,
    generate_synthetic_tickers,
    probe_exchange_ws_rtt,
    render_report_json,
    render_report_markdown,
    write_report_files,
)


class _StepClockNs:
    """Deterministic monotonic nanosecond clock advancing by a fixed step per call."""

    def __init__(self, step_ns: int) -> None:
        self._current_ns = 1_000_000_000
        self._step_ns = step_ns

    def __call__(self) -> int:
        value = self._current_ns
        self._current_ns += self._step_ns
        return value


class _MockWsClient:
    """In-memory mock WebSocket client whose ping resolves immediately."""

    async def ping(self) -> Awaitable[float | None]:
        async def _pong() -> float | None:
            return 0.0

        return _pong()


class _MockWsContext(AbstractAsyncContextManager[WsClientProtocol]):
    """Async context manager yielding `_MockWsClient` or raising an error on enter."""

    def __init__(self, error: Exception | None = None) -> None:
        self._error = error

    async def __aenter__(self) -> WsClientProtocol:
        if self._error is not None:
            raise self._error
        return _MockWsClient()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        return None


def _build_sample_report() -> BaselineReport:
    stats = LatencyStats(
        count=3,
        min_ms=1.0,
        p50_ms=2.0,
        p95_ms=3.0,
        p99_ms=3.0,
        max_ms=3.0,
        mean_ms=2.0,
    )
    legacy = LegacyStageBreakdown(
        collector_serialize_ms=stats,
        analyzer_deserialize_ms=stats,
        analyzer_pairwise_scan_ms=stats,
        simulated_sleep_floor_ms=4000.0,
        simulated_redis_n_plus_1_ms=100.0,
        estimated_e2e_p95_ms=4109.0,
    )
    ws_result = ExchangeWsRttResult(
        exchange="binance",
        endpoint="wss://stream.binance.com:9443/ws",
        status="ok",
        handshake_ms=12.5,
        rtt_ms=stats,
        error=None,
    )
    return BaselineReport(
        generated_at_utc="2026-12-30T00:00:00Z",
        python_version="3.11.9",
        symbol_count=20,
        exchange_count=4,
        iterations=3,
        legacy=legacy,
        ws_rtt=(ws_result,),
    )


@pytest.mark.parametrize(
    ("samples", "expected_min", "expected_p50", "expected_p95", "expected_p99", "expected_max"),
    [
        ([5.0], 5.0, 5.0, 5.0, 5.0, 5.0),
        ([10.0, 20.0, 30.0, 40.0, 50.0], 10.0, 30.0, 50.0, 50.0, 50.0),
        (
            [100.0, 1.0, 50.0, 25.0, 75.0, 10.0, 20.0, 30.0, 40.0, 60.0],
            1.0,
            30.0,
            100.0,
            100.0,
            100.0,
        ),
    ],
)
def test_compute_latency_stats_valid_samples_returns_expected_percentiles(
    samples: list[float],
    expected_min: float,
    expected_p50: float,
    expected_p95: float,
    expected_p99: float,
    expected_max: float,
) -> None:
    # Arrange & Act
    result = compute_latency_stats(samples)

    # Assert
    assert (
        result.count,
        result.min_ms,
        result.p50_ms,
        result.p95_ms,
        result.p99_ms,
        result.max_ms,
    ) == (len(samples), expected_min, expected_p50, expected_p95, expected_p99, expected_max)


def test_compute_latency_stats_empty_sequence_raises_value_error() -> None:
    # Arrange
    empty_samples: list[float] = []

    # Act & Assert
    with pytest.raises(ValueError, match="must not be empty"):
        compute_latency_stats(empty_samples)


def test_generate_synthetic_tickers_valid_counts_returns_deterministic_product_count() -> None:
    # Arrange & Act
    rows = generate_synthetic_tickers(symbol_count=5, exchange_count=4)

    # Assert
    assert len(rows) == 20


def test_benchmark_legacy_pipeline_deterministic_clock_computes_expected_floor() -> None:
    # Arrange: 1 ms per clock_ns call -> each of 3 stages measures exactly 1.0 ms.
    clock = _StepClockNs(step_ns=1_000_000)

    # Act
    breakdown = benchmark_legacy_pipeline(
        symbol_count=10,
        exchange_count=4,
        iterations=2,
        redis_rtt_ms=0.25,
        sleep_floor_ms=4000.0,
        clock_ns=clock,
    )

    # Assert: 40 GETs + 120 EXISTS = 160 * 0.25 ms = 40.0 ms + 3.0 ms CPU + 4000.0 ms
    assert breakdown.simulated_redis_n_plus_1_ms == pytest.approx(40.0)
    assert breakdown.estimated_e2e_p95_ms == pytest.approx(4043.0)


async def test_probe_exchange_ws_rtt_mock_transport_returns_ok_stats() -> None:
    # Arrange
    clock = _StepClockNs(step_ns=2_000_000)

    def _mock_connect(
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsClientProtocol]:
        _ = (uri, open_timeout, close_timeout)
        return _MockWsContext()

    # Act
    result = await probe_exchange_ws_rtt(
        "binance",
        "wss://mock.local/ws",
        probes=3,
        timeout_s=1.0,
        clock_ns=clock,
        ws_connect=_mock_connect,
    )

    # Assert
    assert result.status == "ok"
    assert result.handshake_ms == pytest.approx(2.0)
    assert result.rtt_ms is not None
    assert result.rtt_ms.count == 3
    assert result.rtt_ms.p50_ms == pytest.approx(2.0)


@pytest.mark.parametrize(
    "error",
    [
        OSError("connection refused"),
        TimeoutError("handshake timed out"),
    ],
)
async def test_probe_exchange_ws_rtt_connection_error_returns_error_status(
    error: Exception,
) -> None:
    # Arrange
    def _failing_connect(
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsClientProtocol]:
        _ = (uri, open_timeout, close_timeout)
        return _MockWsContext(error=error)

    # Act
    result = await probe_exchange_ws_rtt(
        "bybit",
        "wss://mock.local/v5/public/spot",
        probes=2,
        timeout_s=1.0,
        ws_connect=_failing_connect,
    )

    # Assert
    assert result.status == "error"
    assert result.rtt_ms is None
    assert result.error is not None
    assert type(error).__name__ in result.error


def test_render_report_json_valid_report_round_trips_orjson() -> None:
    # Arrange
    report = _build_sample_report()

    # Act
    encoded = render_report_json(report)
    decoded = orjson.loads(encoded)

    # Assert
    assert decoded["symbol_count"] == 20
    assert decoded["legacy"]["estimated_e2e_p95_ms"] == pytest.approx(4109.0)


def test_render_report_markdown_valid_report_includes_exchange_rows() -> None:
    # Arrange
    report = _build_sample_report()

    # Act
    markdown = render_report_markdown(report)

    # Assert
    assert "| `binance` | `wss://stream.binance.com:9443/ws` | `ok` |" in markdown


def test_write_report_files_valid_paths_persists_json_and_markdown(tmp_path: Path) -> None:
    # Arrange
    report = _build_sample_report()
    json_path = tmp_path / "out" / "baseline.json"
    md_path = tmp_path / "out" / "baseline.md"

    # Act
    write_report_files(report, json_out=json_path, md_out=md_path)

    # Assert
    assert json_path.is_file()
    assert md_path.is_file()


@pytest.mark.parametrize(
    "invalid_samples",
    [
        [10.0, float("nan"), 1.0],
        [1.0, float("inf")],
        [float("-inf"), 1.0],
        [-5.0, 1.0, 2.0],
    ],
)
def test_compute_latency_stats_invalid_sample_raises_value_error(
    invalid_samples: list[float],
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValueError, match="must be finite and >= 0"):
        compute_latency_stats(invalid_samples)


def test_benchmark_legacy_pipeline_backwards_clock_raises_value_error() -> None:
    # Arrange
    backwards_clock = _StepClockNs(step_ns=-1_000_000)

    # Act & Assert
    with pytest.raises(ValueError, match="clock_ns must be monotonic"):
        benchmark_legacy_pipeline(
            symbol_count=2,
            exchange_count=2,
            iterations=1,
            redis_rtt_ms=0.0,
            sleep_floor_ms=0.0,
            clock_ns=backwards_clock,
        )


@pytest.mark.parametrize(
    ("redis_rtt_ms", "sleep_floor_ms"),
    [
        (float("nan"), 0.0),
        (float("inf"), 0.0),
        (float("-inf"), 0.0),
        (-0.1, 0.0),
        (0.0, float("nan")),
        (0.0, float("inf")),
        (0.0, float("-inf")),
        (0.0, -1.0),
    ],
)
def test_benchmark_legacy_pipeline_invalid_float_params_raises_value_error(
    redis_rtt_ms: float,
    sleep_floor_ms: float,
) -> None:
    # Arrange
    clock = _StepClockNs(step_ns=1_000_000)

    # Act & Assert
    with pytest.raises(ValueError, match="must be finite and >= 0"):
        benchmark_legacy_pipeline(
            symbol_count=2,
            exchange_count=2,
            iterations=1,
            redis_rtt_ms=redis_rtt_ms,
            sleep_floor_ms=sleep_floor_ms,
            clock_ns=clock,
        )


@pytest.mark.parametrize(
    "clock_ticks",
    [
        [100_000_000, 95_000_000],
        [100_000_000, 102_000_000, 105_000_000, 101_000_000],
    ],
)
async def test_probe_exchange_ws_rtt_backwards_clock_raises_value_error(
    clock_ticks: list[int],
) -> None:
    # Arrange
    ticks = iter(clock_ticks)

    def _mock_connect(
        uri: str,
        *,
        open_timeout: float | None = None,
        close_timeout: float | None = None,
    ) -> AbstractAsyncContextManager[WsClientProtocol]:
        _ = (uri, open_timeout, close_timeout)
        return _MockWsContext()

    # Act & Assert
    with pytest.raises(ValueError, match="clock_ns must be monotonic"):
        await probe_exchange_ws_rtt(
            "binance",
            "wss://mock.local/ws",
            probes=1,
            timeout_s=1.0,
            clock_ns=lambda: next(ticks),
            ws_connect=_mock_connect,
        )


@pytest.mark.parametrize(
    "invalid_timeout_s",
    [0.0, -1.0, float("nan"), float("inf"), float("-inf")],
)
async def test_probe_exchange_ws_rtt_invalid_timeout_raises_value_error(
    invalid_timeout_s: float,
) -> None:
    # Arrange & Act & Assert
    with pytest.raises(ValueError, match="timeout_s must be finite and > 0"):
        await probe_exchange_ws_rtt(
            "binance",
            "wss://mock.local/ws",
            probes=1,
            timeout_s=invalid_timeout_s,
        )

