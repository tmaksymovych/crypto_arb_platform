# 00. План ускорения и переработки `crypto_arb_platform` (Фазы 0–4)

> **Цель:** Перевести `crypto_arb_platform` с задержки **4–7 секунд** (REST `fetch_tickers` + `sleep(2)` + Redis `KEYS *`/`N×GET` + Pydantic) на архитектуру уровня **TAUTO** с задержкой **5–30 мс (Tick-to-Trade)**, честным L2 VWAP, проверкой кошельков/контрактов и валидацией реальной доходности на исторических и живых данных.

---

## 1. Целевой бюджет задержки

| Этап | Задержка (p95) | Главный источник ускорения |
| :--- | :---: | :--- |
| **Baseline (legacy)** | `4 000 – 7 000 мс` | REST polling, `sleep(2)` × 2, Redis `KEYS *` + цикл `GET`, Pydantic на тике |
| **После Фазы 1** | `15 – 50 мс` *(ядро `< 0.5 мс`)* | Прямые WebSocket, Single-Process `uvloop`, Zero-Redis Hot Path, `orjson`, event-driven расчёт |
| **После Фазы 2** | `10 – 30 мс` *(+ правда по PnL)* | Компактный L2 OrderBook, Stage 1 Fast Reject (`< 1 µs`), `O(1)` Wallet/Contract Gate, Paper-Trade симулятор |
| **После Фазы 3** | `5 – 30 мс` *(Tick-to-Trade)* | VPS в Токио (`ap-northeast-1`), `TCP_NODELAY`, GC-тюнинг, WebSocket Order Entry + Pre-funded / Hedge |
| **После Фазы 4** *(опц.)* | `< 1 – 3 мс` *(ядро `< 50 µs`)* | Вынос WS-ингеста и L2-ядра в Rust (`tokio` + `simd-json` + PyO3) |

---

## 2. Фазы и контрольные ворота (Stage-Gates)

### Фаза 0. Инфраструктура, Baseline-замеры и M0-фикстуры (1–2 дня)
* **P0.1:** Перенос правил репозитория из TAUTO (`AGENTS.md`, `docs/GIT_WORKFLOW.md`, CI `Code Quality & Automated Tests`, `pyproject.toml`, PostgreSQL 16 Docker, Atomic Testing).
* **P0.2:** Скрипт `scripts/benchmark_baseline.py` — замер текущей задержки legacy-кода и WS RTT до стартовых бирж.
* **P0.3:** Скрипт `scripts/capture_m0_fixtures.py` — захват реальных WS-фреймов (`bookTicker`, `depth20`) и ответов `fetch_currencies` в `tests/fixtures/{exchange}/`, фиксация протоколов.
* **Gate 0:** Зелёный CI, зафиксированный Baseline, записанные M0-фикстуры.

### Фаза 1. Перестройка Hot Path: WS + In-Memory + Event-Driven (3–5 дней)
* **P1.1:** `core/engine/registry.py` — плотная индексация `symbol_id: int`, `ex_id: int`, 2D-матрицы состояния без строковых операций на тике.
* **P1.2:** Прямые шардированные WS-коннекторы (`connectors/{binance,bybit,okx,gate}/`) с `orjson`, `monotonic_ns`, sequence fencing и `PING/PONG`.
* **P1.3:** `core/engine/dispatcher.py` — event-driven пересчёт только грязного символа ($O(E)$) + Stage 1 Fast Reject (`< 1 µs`).
* **P1.4:** Офлайн-бенчмарк 100k кадров из M0 + 1-часовой live soak-тест.
* **Gate 1:** `p99 < 0.5 мс` внутри процесса, 0 обращений к Redis/DB/Pydantic на Hot Path, чистый soak-тест.

### Фаза 2. L2 OrderBook, Wallet/Contract Gate, Телеметрия и Симулятор (4–6 дней)
* **P2.1:** `core/engine/orderbook.py` — компактный L2-стакан (топ-20 уровней, `is_valid`, gap → async REST resync).
* **P2.2:** `core/engine/calculator.py` и `sizer.py` — Stage 2 L2 VWAP под сетку бюджетов (\$100 / \$500 / \$2 000) с учётом комиссий и `withdraw_fee`.
* **P2.3:** `connectors/cold/wallet_sync.py` — проверка пересечения сетей (`withdraw` + `deposit`) и **contract address** токенов, атомарное обновление `route_matrix`.
* **P2.4:** `freshness.py` (`CrossVenueFreshnessGate` + `EventLoopWatchdog`), `window_tracker.py`, `deduplicator.py` (+ `min_persistence_ms`), `bankroll.py`.
* **P2.5:** PostgreSQL 16 (`arbitrage_logs`, `paper_trades`, `wallet_routes_audit`) через `AsyncBatchWriter`, параллельный Paper-Trade симулятор (профили `150 мс`, `60 с`, `180 с`), Telegram-бот (`aiogram 3.x`).
* **P2.6:** 3–7 дней live-замера и аналитика (`scripts/analyze_arb_report.py`).
* **Gate 2 (Decision Gate):** Go / Pivot / Stop на основе реального Net PnL по профилям.

### Фаза 3. Сетевое ускорение, VPS в Токио и Fast Execution (3–5 дней)
* **P3.1:** Деплой в регион с минимальным RTT (`ap-northeast-1` / `ap-southeast-1`), Terraform + `systemd`.
* **P3.2:** `TCP_NODELAY`, `taskset`, вынос Telegram/UI в отдельный процесс, управление GC.
* **P3.3:** Авторизованные WS Trade API (Binance/Bybit/OKX) + предподготовленные подписанты.
* **P3.4:** Параллельная отправка IOC/FOK ног (`asyncio.gather`) + **Unhedged Leg Recovery** + Hard Risk Kill-Switch + Inventory Rebalancer.
* **Gate 3:** Tick-to-Trade `p95 < 30 мс`, 100% прохождение chaos-тестов отказов, микро-тест на реальных \$10–\$20.

### Фаза 4. Ультра-низкая задержка: Rust / PyO3 Hot Path (опционально, 5–10 дней)
* **Условие входа:** Только если профайлер Фазы 3 доказал потерю сделок на 1–5 мс Python CPU/GC.
* **P4.1–P4.2:** Вынос WS-ингеста, `simd-json` и L2-ядра в Rust (`PyO3`) с 100% паритет-тестами на M0-фикстурах (`p99 < 50 µs`).
