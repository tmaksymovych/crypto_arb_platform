# Git Workflow & Branching Strategy: Developers + AI Agents

## Overview

This repository uses a streamlined **Trunk-Based / GitHub Flow** development strategy ported from **TAUTO**, tailored for human developers assisted by autonomous AI coding agents.

The core objective is to prevent state desynchronization, eliminate merge conflicts, and ensure that the production branch remains strictly deployable, verified, and protected at all times.

---

## 1. Single Permanent Branch: `main`

* **`main` is the only permanent branch.**
* Direct pushes to `main` are strictly blocked by GitHub branch protection rulesets.
* Long-lived branches (`develop`, `dev/*`, `release/*`) are prohibited.
* Every change enters `main` exclusively through a Pull Request that passes CI checks (`Code Quality & Automated Tests`).

---

## 2. Temporary Work Branches (`work/*`)

Every feature, bugfix, research spike, or refactoring task must take place in an isolated, short-lived branch created directly from an up-to-date `main`.

### Naming Convention
```text
work/<phase-or-issue>-<short-description>
```

### Examples
* `work/P0-1-repo-rules-and-ci`
* `work/P0-2-baseline-and-m0-fixtures`
* `work/P1-1-ws-connectors-hot-path`
* `work/P2-1-l2-orderbook-and-wallet-gate`

---

## 3. Human + AI Agent Collaboration Protocol

```text
                        ┌────────────────────────────────────────┐
                        │   main (Single Protected Trunk Branch) │
                        │          Always Deployable & CI-Green  │
                        └────────────────────────────────────────┘
                                      ▲              ▲
                Squash Merge (PR #1)  │              │ Squash Merge (PR #2)
                          (CI Pass)   │              │ (CI Pass)
                                      │              │
       ┌──────────────────────────────┴──┐        ┌──┴──────────────────────────────┐
       │   work/P0-1-repo-rules-and-ci   │        │   work/P1-1-ws-hot-path         │
       │   Developer + AI Agent A        │        │   Developer + AI Agent B        │
       └─────────────────────────────────┘        └─────────────────────────────────┘
```

### Key Operating Rules
1. **One Task = One Branch = One Agent Session:**
   * Each task runs strictly in its own `work/*` branch.
   * AI agents must **never** operate concurrently on the same branch.
2. **Short Lifecycle:**
   * Branches live for hours or days, not weeks. Once phase/task acceptance criteria are met, open a PR immediately.
3. **Human Audit:**
   * Every PR is reviewed before Squash & Merge into `main`.

---

## 4. Pull Request & CI Gates

To merge any code into `main`, the Pull Request must satisfy:

1. **Automated CI Pipeline (`Code Quality & Automated Tests`):**
   * Configured in `.github/workflows/ci.yml`.
   * Sets up Python 3.11 environment.
   * Runs `ruff check .` for lint and style verification.
   * Runs `mypy` for strict static type checking.
   * Boots PostgreSQL 16 Alpine via Docker Compose.
   * Executes the full `pytest` suite (`tests/`).
2. **Squash and Merge:**
   * Always merge using **Squash and Merge** (1 merged PR = 1 clean atomic commit in `main`).
   * Delete the temporary `work/*` branch immediately after merging.

---

## 5. Daily Developer Cheat-Sheet

### Starting a new task
```bash
git checkout main
git pull origin main
git checkout -b work/<task-id>-<brief-title>
git push -u origin work/<task-id>-<brief-title>
```

### Local Pre-PR Verification
```bash
ruff check .
mypy common core connectors storage notifications tests scripts
pytest tests -v
```

### Cleaning up after merge
```bash
git checkout main
git pull origin main
git branch -d work/<task-id>-<brief-title>
git fetch --prune
```
