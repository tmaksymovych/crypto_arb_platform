# Project Guidelines: Git & Version Control (crypto_arb_platform)

These rules apply strictly to this repository and govern all version control, branch management, testing, architecture, and GitHub collaboration operations for developers and AI agents.

---

## 1. Branch Architecture: Trunk-Based Flow

* **`main` is the ONLY permanent branch:**
  * Must always remain deployable, clean, and green in CI.
  * **Direct pushes to `main` are strictly forbidden.**
  * Never commit directly to `main` under any circumstances.
  * Long-lived branches (`develop`, `dev/*`, `release/*`) are deprecated and prohibited unless an explicit workflow requires them.

---

## 2. Temporary Task Branches (`work/*`)

* Every task, feature, bugfix, or refactoring must be developed on an isolated short-lived branch created directly from an up-to-date `main`.
* **Naming Convention:**
  ```text
  work/<phase-or-issue>-<short-description>
  ```
  *Examples:*
  * `work/P0-1-repo-rules-and-ci`
  * `work/P0-2-baseline-and-m0-fixtures`
  * `work/P1-1-ws-hot-path`
  * `work/P2-1-l2-orderbook-and-wallet-gate`

---

## 3. Human + AI Agent Collaboration Protocol

* **Rule of Single Ownership:**
  * **1 Task = 1 Branch = 1 Agent Session.**
  * Each developer + AI agent session works strictly on its assigned `work/*` branch.
  * AI agents must **NEVER** edit or commit to the same branch simultaneously. This prevents concurrent race conditions and merge conflicts.
* **Peer Code Review:**
  * Every Pull Request to `main` should be audited by a human before integration.

---

## 4. Pull Request & Merge Policy

* **Automated CI Enforcement:**
  * All Pull Requests targeting `main` must pass the automated GitHub Actions CI pipeline (`Code Quality & Automated Tests`), enforcing Python 3.11, Ruff linting, Mypy type checking, and Pytest suites.
* **Squash and Merge Only:**
  * All pull requests must be merged using **Squash and Merge**.
  * Keep `main` history linear: 1 merged PR = 1 atomic, clean commit.
* **Immediate Branch Deletion:**
  * Delete temporary `work/*` branches immediately upon successful merge.

---

## 5. Working Tree & Git Safety Net

* **Destructive Operations Blocked:**
  * Never execute destructive Git commands (`git reset --hard`, `git checkout -- .`, `git clean -fd`, `git restore .`) without explicit, unambiguous user confirmation.
* **Pre-Commit Verification:**
  * Always inspect `git status` and `git diff` before staging and committing changes.

---

## 6. Atomic Testing Policy (Single Reason to Fail)

All tests written in this repository (by humans or AI agents/subagents) must follow a single, unified algorithm so that **every test has only one reason to fail**:

1. **One Behavior = One Test = One Reason to Fail (SRP for Tests):**
   * Each test function must verify **strictly one** behavioral invariant, edge case, or state transition.
   * Prohibits multi-stage "combo tests" (`Act -> Assert -> Act -> Assert`) that test multiple features in one function.
2. **Strict `AAA` (`Arrange — Act — Assert`) Algorithm:**
   * **Arrange**: Prepare the minimal state using reusable fixtures/factories (`tests/fixtures/`). Do not assert preconditions inside the test body.
   * **Act**: Perform **exactly one** target operation (method call, frame processing, or HTTP request).
   * **Assert**: Assert only the direct outcome of that single operation.
3. **`@pytest.mark.parametrize` Instead of Loops:**
   * Never use `for` loops inside a test to check multiple inputs, exchanges, fee tiers, or HTTP status codes.
   * Always use `@pytest.mark.parametrize` so each input combination is isolated and reported independently by Pytest.
4. **Explicit Naming Convention (`test_<unit>_<scenario>_<expected_outcome>`):**
   * The test name alone must tell the engineer what broke without opening the file (e.g., `test_orderbook_sequence_gap_invalidates_book`, `test_wallet_gate_contract_mismatch_blocks_route`).
5. **Deterministic Offline Execution & Clock Control:**
   * Unit and integration tests must run 100% offline using recorded M0 fixtures (`tests/fixtures/`) and in-memory mock transports. Live network smoke tests must be gated behind `CRYPTO_ARB_LIVE_SMOKE=1`.
   * Never rely on wall-clock `asyncio.sleep` races in unit tests; use injectable monotonic clocks (`_clock`) or explicit `asyncio.Event` barriers.

---

## 7. Code & Architecture Policy (Low-Latency & Clean Design)

All production code in this repository must adhere to strict architectural constraints rather than generic OOP abstractions:

1. **Hot Path vs. Cold Path Separation:**
   * **Hot Path** (WebSocket frame ingestion, L2 orderbook updates, Stage 1 Fast Reject, Stage 2 VWAP/spread calculation): Zero DB/Redis calls, zero Pydantic instantiation, zero `Decimal` conversions, zero dynamic string splitting or unnecessary `dict` allocations inside tight loops. Use `orjson`, integer IDs (`symbol_id`, `ex_id`), pre-allocated structures, and `__slots__`.
   * **Cold Path** (bootstrapping, config loading, CCXT discovery, `wallet_sync`, non-critical REST calls, logging): Enforce strict schema validation via Pydantic v2.
2. **Strict Data Contracts & Typing:**
   * Mandatory type annotations for all function signatures, return values, and class attributes.
   * Never pass unstructured `dict[str, Any]` across module boundaries; use `@dataclass(slots=True, frozen=True)` or `TypedDict` for internal DTOs.
3. **Asyncio Hygiene:**
   * Zero blocking calls (synchronous file/network I/O, `time.sleep`, unthrottled CPU-bound loops) on the event loop thread.
   * Every background task (`asyncio.create_task`) must be managed via `asyncio.TaskGroup` or stored in a strong-reference collection with explicit `cancel()` and `await` cleanup on shutdown.
4. **Explicit Error Semantics (No Silent Failures):**
   * Strictly prohibit bare `except:` or `except Exception: pass` or returning `None` to mask broken invariants.
   * Explicitly distinguish **retriable** faults (network timeouts, HTTP 429/5xx, WS disconnects) from **non-retriable** faults (HTTP 400/401/404, schema violations, crossed/desynced orderbooks, contract mismatches).
5. **Zero Hidden State (Explicit Dependency Injection):**
   * No mutable global singletons, direct `os.environ` reads inside domain logic, or hardcoded `time.time()` / `time.monotonic()` calls. Pass clocks (`_clock`), HTTP/WS transports, and configs explicitly via `__init__`.
