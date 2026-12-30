"""Live network smoke tests for P0.2 WS RTT and P0.3 M0 fixture capture.

Strictly gated behind `CRYPTO_ARB_LIVE_SMOKE=1` per `AGENTS.md §6.5`.
"""

from __future__ import annotations

import os

import pytest

from common.m0_schemas import SUPPORTED_EXCHANGES, SupportedExchange
from scripts.benchmark_baseline import DEFAULT_WS_ENDPOINTS, probe_exchange_ws_rtt
from scripts.capture_m0_fixtures import EXCHANGE_SPECS, capture_ws_frames

LIVE_SMOKE_ENABLED = os.getenv("CRYPTO_ARB_LIVE_SMOKE") == "1"

pytestmark = pytest.mark.skipif(
    not LIVE_SMOKE_ENABLED,
    reason="Set CRYPTO_ARB_LIVE_SMOKE=1 for live network smoke tests",
)


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
async def test_live_smoke_ws_rtt_probe_returns_ok(exchange: SupportedExchange) -> None:
    # Arrange
    endpoints = DEFAULT_WS_ENDPOINTS[exchange]

    # Act
    result = await probe_exchange_ws_rtt(
        exchange,
        endpoints[0],
        probes=2,
        timeout_s=10.0,
        fallback_endpoints=endpoints[1:],
    )

    # Assert
    assert result.status == "ok"
    assert result.rtt_ms is not None


@pytest.mark.parametrize("exchange", SUPPORTED_EXCHANGES)
async def test_live_smoke_capture_ws_frames_returns_valid_m0_payloads(
    exchange: SupportedExchange,
) -> None:
    # Arrange
    spec = EXCHANGE_SPECS[exchange]

    # Act
    captured = await capture_ws_frames(spec, timeout_s=15.0)

    # Assert
    assert captured.exchange == exchange
    assert bool(captured.book_ticker)
    assert bool(captured.depth20)
