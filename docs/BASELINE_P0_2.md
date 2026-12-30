# P0.2 Baseline Benchmark Report

- **Generated (UTC):** `2026-12-30T21:39:56Z`
- **Python:** `3.12.16`
- **Workload:** `200` symbols x `4` exchanges (`800` tickers/cycle, `10` iterations)

## 1. Legacy Pipeline Latency Breakdown

| Stage | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Mean (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Collector (`normalize_symbol` + `Ticker` + JSON) | 8.570 | 8.644 | 11.183 | 11.183 | 11.183 | 9.024 |
| Analyzer (`Ticker.model_validate_json`) | 4.020 | 4.038 | 15.981 | 15.981 | 15.981 | 5.324 |
| Analyzer (`O(S * E^2)` Pairwise Scan) | 0.659 | 0.707 | 0.762 | 0.762 | 0.762 | 0.713 |

### Structural Legacy E2E Floor vs. Acceleration Targets

| Metric / Milestone Target | Latency (ms) | Notes |
|---|---:|---|
| Legacy `sleep(2) x 2` polling floor | 4000.00 | Collector + Analyzer unconditional sleeps |
| Legacy Redis N+1 `GET` + `EXISTS` penalty | 800.00 | Sequential per-key GET + per-pair EXISTS |
| **Estimated Legacy E2E p95** | **4827.93** | Matches 4,000-7,000 ms baseline floor |
| Phase 1 Target (In-Process Hot Path p99) | < 0.50 | Direct WS + `orjson` + dense arrays |
| Phase 1 Target (E2E p95) | 15.00 - 50.00 | Zero-Redis Hot Path |
| Phase 2 Target (E2E p95 + L2 VWAP) | 10.00 - 30.00 | Compact L2 + O(1) Wallet Gate |
| Phase 3 Target (Tick-to-Trade p95) | 5.00 - 30.00 | Tokyo VPS + WS Order Entry |

## 2. Direct WebSocket Handshake & PING/PONG RTT

| Exchange | Endpoint | Status | Handshake (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Error |
|---|---|---|---:|---:|---:|---:|---:|---|
| `binance` | `wss://stream.binance.com:9443/ws` | `ok` | 740.95 | 300.27 | 300.51 | 300.51 | 300.51 | - |
| `bybit` | `wss://stream.bybit.com/v5/public/spot` | `ok` | 768.55 | 221.00 | 221.63 | 221.63 | 221.63 | - |
| `okx` | `wss://ws.okx.com/ws/v5/public` | `ok` | 851.39 | 245.43 | 246.10 | 246.10 | 246.10 | - |
| `gate` | `wss://api.gateio.ws/ws/v4/` | `ok` | 988.19 | 228.68 | 230.17 | 230.17 | 230.17 | - |
