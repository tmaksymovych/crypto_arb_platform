# Subagent Roles & Multi-Agent Architecture (Teamwork Framework)

This document specifies the organizational structure, division of responsibilities, and verification protocols ported from **TAUTO** for milestone execution in **`crypto_arb_platform`**.

> **Note:** Role assignments are based purely on functional responsibilities, filesystem access rights (`Write Ownership`), and independent audit protocols.

---

## 1. Hierarchy & Control Loop

The system operates under a **four-tier separation of powers** (Governance → Architecture/Exploration → Implementation → Independent Verification):

```mermaid
flowchart TD
    User["User / Lead Agent"] --> Sentinel["1. Sentinel (Supervisor & Victory Auditor)"]
    Sentinel --> Orchestrator["2. Project Orchestrator (Technical Milestone Lead)"]

    subgraph MilestoneLoop["Milestone Execution Loop"]
        Orchestrator --> Explorers["3. Explorers / Spec Miners (Architects & Researchers)"]
        Explorers -.->|"Blueprint / Strategy / Patches"| Orchestrator
        Orchestrator --> Workers["4. Workers (Implementation Engineers)"]
        Workers -.->|"Code + Tests + Handoff"| Gate["Milestone Verification Gate"]

        subgraph Gate["5. Independent Verification Gate"]
            Reviewers["Reviewers x2 (Static Code & Contract Auditors)"]
            Challengers["Challengers x2 (Adversarial & Stress Testers)"]
            Auditor["Forensic Auditor x1 (Integrity & Anti-Cheat Auditor)"]
        end

        Gate -.->|"Unanimous PASS or REQUEST_CHANGES"| Orchestrator
    end
```

---

## 2. Core Operating Invariants

1. **Exclusive Write Ownership:** At any point in time, each production or test file belongs to **exactly one worker**, preventing concurrent write races and merge conflicts.
2. **Blueprint First:** Explorers analyze wire protocols, rate limits, fencing invariants, and test matrices before Workers edit production code.
3. **Adversarial Verification:** Challengers write standalone stress/chaos scripts (corrupted frames, sequence gaps, socket drops, wallet contract mismatches, event loop stalls) rather than relying solely on worker unit tests.
4. **Forensic Integrity Gate:** Binary veto against hardcoded fixture IDs, stubs (`pass`, `TODO`), swallowed exceptions (`except Exception: pass`), or weakened assertions.
5. **Definition of Done per Phase:** `ruff check .` (0 errors), `mypy` (0 errors), `pytest tests -v` (100% pass offline), plus passing the phase-specific Gate criteria in `plans/00_acceleration_plan.md`.
