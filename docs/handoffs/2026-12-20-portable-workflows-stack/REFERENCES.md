# References: portable workflows stack (v4.2.0)

State on 2026-12-20. Every path below is relative to this `handoff/` folder unless it starts with a repository path or a URL.
Start with [HANDOFF.md](HANDOFF.md) for what to do next. [task-status.md](task-status.md) has the status of the 57 tasks with evidence.

## 1. Design and plan

| Document | Revision | Where |
|---|---|---|
| Design: "The Bifrost engineering convention and portable workflows" | 13 | [original/design-r13-at-execution-start.md](original/design-r13-at-execution-start.md): the text when execution started on 2026-12-17 |
| Plan: "Implementation plan: the engineering convention and portable workflows in v4.2.0" | 6 | [original/plan-r6-at-execution-start.md](original/plan-r6-at-execution-start.md): the text when execution started |
| Design, current | 13 with build-time additions | [current/design-at-7c2326e8.md](current/design-at-7c2326e8.md). In the repository: `docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md` |
| Plan, current | 6 with two edits | [current/plan-at-7c2326e8.md](current/plan-at-7c2326e8.md). In the repository: `docs/plans/2026-12-17-portable-workflows-dotnet-runtime.md` |

On GitHub, both files enter the repository in [#642](https://github.com/lvlup-sw/bifrost/pull/642). Their newest text is on branch `portable/5-serve-sdk`:
- [design on portable/5-serve-sdk](https://github.com/lvlup-sw/bifrost/blob/portable/5-serve-sdk/docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md)
- [plan on portable/5-serve-sdk](https://github.com/lvlup-sw/bifrost/blob/portable/5-serve-sdk/docs/plans/2026-12-17-portable-workflows-dotnet-runtime.md)

What changed in the design during the build:
- DR-3: the `member` expression kind, and the members of an `if` of two objects.
- The measured limits, the static rules and the one-pass input check (task 2.7).
- The lock order.
- DR-8 composition decisions (a) to (f): child sets, non-dispatch first positions, arms that end at entry, failed arms, rollback steps, the lost lease.
- Defect rows B-15, B-16 and B-17.
- "Open after PR 3" and "Closed in PR 5".

What changed in the plan: the "Done when" lines of 4.1 (defect B-17, the database-clock instant) and of 4.4 (the embedded review resolution).

## 2. Sources of the design

- Charter proposal `art_D14HPABMNZBMZ2B76ZYTYJ7WJM`, revision 8 (`sha256:26d3b906`). The `charter` CLI reads it: `charter show art_D14HPABMNZBMZ2B76ZYTYJ7WJM`.
- [#615](https://github.com/lvlup-sw/bifrost/pull/615), closed, the first implementation plan. Its text is in [source/pr615-plan-closed.md](source/pr615-plan-closed.md).
- Issues [#593](https://github.com/lvlup-sw/bifrost/issues/593), [#395](https://github.com/lvlup-sw/bifrost/issues/395) and [#616](https://github.com/lvlup-sw/bifrost/issues/616), and the review of [#591](https://github.com/lvlup-sw/bifrost/pull/591).
- The compile-time correctness proposal of 2026-12-17, not merged. Part I of the design replaces it and keeps its full text.
- The design audit that produced revision 13 is in [audit/](audit/):
  - `audit-compiler.md`, `audit-contract.md`, `audit-kernel.md`, `audit-registry.md` and `audit-sdk.md`: the findings for each area;
  - `challenge.md`: the runtime defects;
  - `breaks.md`: the simplification draft;
  - `ledger.md`: the kept optimizations;
  - `packing.md`: the CI cost of the stack.

## 3. Published pull requests

Stack #648 on `main` at `0e2d22d7`. All six PRs are open and ready for review. No `/bk` is posted.

| PR | Layer | Branch | Head on GitHub | Files |
|---|---|---|---|---|
| [#642](https://github.com/lvlup-sw/bifrost/pull/642) | 0, convention and stale-lease writes | `portable/0-convention` | `97c30e1d` | 86 |
| [#643](https://github.com/lvlup-sw/bifrost/pull/643) | 1, format 4 contract (contracts 0.32.0) | `portable/1-contract` | `a4229b76` | 111 |
| [#644](https://github.com/lvlup-sw/bifrost/pull/644) | 2, planner and evaluator | `portable/2-plan` | `1fa8508d` | 91 |
| [#645](https://github.com/lvlup-sw/bifrost/pull/645) | 3, one kernel protocol | `portable/3-kernel` | `1da28816` | 122 |
| [#646](https://github.com/lvlup-sw/bifrost/pull/646) | 4, carrier pools, recovery hosts, history | `portable/4-all-kernel` | `503e77c6` | 80 |
| [#647](https://github.com/lvlup-sw/bifrost/pull/647) | 5, server and TypeScript SDK | `portable/5-serve-sdk` | `0f7831b6` | 114 |

**Merged before it:** stack 608, which is [#591](https://github.com/lvlup-sw/bifrost/pull/591), [#606](https://github.com/lvlup-sw/bifrost/pull/606), [#607](https://github.com/lvlup-sw/bifrost/pull/607), [#609](https://github.com/lvlup-sw/bifrost/pull/609), [#633](https://github.com/lvlup-sw/bifrost/pull/633), [#634](https://github.com/lvlup-sw/bifrost/pull/634), [#635](https://github.com/lvlup-sw/bifrost/pull/635) and [#637](https://github.com/lvlup-sw/bifrost/pull/637). It merged into `main`, and the stack was replayed onto it.

**Not on the PRs yet:** the heads `c5c44daf` (#645), `c16aec2d` (#646) and `7c2326e8` (#647), pushed as `portable/3-kernel-next`, `portable/4-all-kernel-next` and `portable/5-serve-sdk-next`. They carry the lock-wait gate fix (`40277a64`) and the count-gate fix. The force-push waits for the owner's approval.

## 4. Current blockers

| Item | State | Evidence |
|---|---|---|
| 4.1 | Partly done: resumable handlers, operation bindings, inference evidence, custom effect reconcilers, later-generation and deadline starts, and some compensation and stop forms still use the document path | [reports/pr4-fifth-results.json](reports/pr4-fifth-results.json), last entry, "remaining"; [reports/pr4-notes.md](reports/pr4-notes.md) |
| 4.4 | Blocked on 4.1; also needs its own layer (154 files name the document path) | [reports/pr4-fourth-results.json](reports/pr4-fourth-results.json), "4.4 delete the document path" |
| 4.5 | Blocked on 4.4 | same file, "4.5 remove the exceptions" |
| 5.1 | Partly done: no server fork, join, subworkflow, compensation or emission | [reports/pr5-server-results.json](reports/pr5-server-results.json) and [reports/pr5-finish-results.json](reports/pr5-finish-results.json), review and repair |
| 5.12 | EX-116 to EX-120 expire at 4.2.0; the tag check fails | `eng/conventions/exceptions.json`; [reports/pr5-finish-results.json](reports/pr5-finish-results.json) |
| 5.4, 5.5, 5.10 | One clause open each: default-address fallback, unserved pool, adoption before Kestrel | [reports/pr5-finish-results.json](reports/pr5-finish-results.json), repair round |
| 3.11 | Samples cannot move to format 4 (by design) | [reports/pr3-rest-results.json](reports/pr3-rest-results.json), review |
| 3.14 | Build cost needs a quiet-host measurement | same file |
| DR-15 window gates | Intermittent in grouped runs; cause known (timed loops in the window) | [task-status.md](task-status.md), "Count gates" |
| Force-push | Waits for the owner | [HANDOFF.md](HANDOFF.md) |
| Usage | All models at 83% and Fable at 100%; reset 2026-12-21 14:00 UTC | `get_usage` |

## 5. Repository references

- **Convention:** `AGENTS.md`, `CLAUDE.md`, `docs/architecture/invariants/` and `.exarchos/invariants.md` (U-1 to U-19).
- **Analyzer and its configuration:** `eng/Bifrost.Analyzers/` (README, `scopes.json`), `eng/conventions/exceptions.json` and `eng/diagnostics/bf-catalog.json`.
- **Lock-wait cases:** `tests/Shared/LockWaitHarness.cs`, `scripts/ci/lock-wait-cases.tsv` and `scripts/ci/durable-validation.sh` (`verify_lock_wait_cases`).
- **Count gates:** `tests/Shared/ExchangeCounter.cs`, `tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CountGates.cs` and `tests/Bifrost.Server.Tests/BifrostServerTests.CountGates.cs`.
- **Workflow SQL:** `src/Bifrost.Schema/Workflow/Migrations/` (migrations 4 to 8, edited in place), with the shape digests in `src/Bifrost.Schema/StoreDefinition.cs`.
- **Contracts:** `src/Bifrost.Platform.Contracts/` and `fixtures/service-definition-v4/cases.json`.
- **TypeScript SDK:** `contracts/sdk/`.
- **Golden traces:** `tests/Bifrost.Services.Tests/Traces/golden-traces.json`.

## 6. Build records

- **Agent reports, in order:** [reports/](reports/):
  - `pr2-finish-results.md`;
  - `pr3-first` to `pr3-fifth-results.md`, then `pr3-rest-results.json`, which holds the PR 3 review and repair;
  - `pr4-results.json`, `pr4-second`, `pr4-third`, `pr4-fourth` and `pr4-fifth-results.json`;
  - `pr5-early-results.md`, `pr5-server-results.json` and `pr5-finish-results.json`, which holds the PR 5 review and repair;
  - `pr4-notes.md` and `pr5-notes.md`: the running notes of the agents and the orchestrator.
- **Workflow scripts and journals:** session `eb924309-8bfe-4d81-85dc-c818531a3b4e`, under `~/.claude/projects/-home-<user>-Documents-code-lvlup-sw-strategos--claude-worktrees-charter-library-design-plan-0f8f13/eb924309-8bfe-4d81-85dc-c818531a3b4e/` (`workflows/scripts/` and `subagents/workflows/<run>/journal.jsonl`).
- **Memory:** `~/.claude/projects/-home-<user>-Documents-code-lvlup-sw-strategos/memory/project_portable_stack_execution_state.md` and `feedback_model_tiering_usage_limits.md`.
