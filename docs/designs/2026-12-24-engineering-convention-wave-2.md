# Engineering convention wave 2: closed-world enrollment and zero-exception construction

**Revision 2 · Proposed · 2026-12-24**
Extends Part I of [portable workflows on .NET and PostgreSQL](2026-12-17-portable-workflows-dotnet-runtime.md) (revision 13 `97c30e1d` and revision 14 `51fb9d07`), absorbs the deferred second-stack (`v4.3.0`) rollout recorded across [`docs/architecture/invariants/U-10-*.md`](../architecture/invariants/U-10-only-a-current-owner-mutates-protected-state.md) through [`U-19-*.md`](../architecture/invariants/U-19-state-determines-available-operations.md), and closes the structural, concurrency, SQL, transport, and enrollment gaps exposed across all **250 review findings** (`147` Round 1 + `103` Round 2) on stack `#654` (`#642`–`#653`).

**Decision in brief.** Wave 1 proved that the three-answer triad (**Construction**, **Compilation**, **Conformance with broken controls**) eliminates entire bug classes wherever a boundary is enrolled, and fails silently wherever enrollment is opt-in, partial, subset-checked, or restricted to C# product assemblies. Wave 2 replaces opt-in symbol and project lists with **closed-world repository discovery** and **bidirectional exact-equivalence ratchets** across all 129 `.csproj` projects, all 7 `package.json` roots, all 8 `bifrost_*` PostgreSQL schemas plus operational alert SQL (`docs/operations/*.json`), and all mapped HTTP/2 routes; activates the five deferred catalog rules (`BFI002`, `BFI003`, `BFI006`, `BFI008`, `BFI010`); widens `BFI004` (banning lossy 32-bit `TimeSpan` millisecond narrowing) and `BFI008` (requiring per-item isolated, telemetry-bearing batch drains); adds eight zero-overhead C# rules (`BFI011`–`BFI018`), four TypeScript AST rules (`BFT001`–`BFT004`), and seven PostgreSQL and operational SQL catalog checks (`PG001`–`PG007`); burns down all 120 recorded exceptions in [`eng/conventions/exceptions.json`](../../eng/conventions/exceptions.json) (`14` expiring at `4.2.0` and `106` expiring at `4.3.0`) to zero; and locks the empty exception baseline so no new unenrolled surface can enter the tree.

| Design question | Sections |
| --- | --- |
| What existed in wave 1, what was deferred to `v4.3.0`, and what escaped across Rounds 1 and 2 of stack `#654`? | [1. Lineage and empirical audit](#1-lineage-and-empirical-audit) · [2. Wiring and enrollment audit](#2-wiring-and-enrollment-audit) |
| How do we guarantee zero unenrolled projects, languages, SQL queries, routes, or stale allowlist entries? | [3. Closed-world enrollment architecture](#3-closed-world-enrollment-architecture) |
| Which type shapes, analyzer rules, and broken controls eliminate Patterns A–E and the Round 2 blind spots? | [4. Systemic patterns to by-construction guarantees](#4-systemic-patterns-to-by-construction-guarantees) · [5. Rule and gate catalog](#5-rule-and-gate-catalog) |
| How do we verify requirements, protect hot-path bounds, and stage the PR stack? | [6. Requirements (`DR-20` to `DR-32`)](#6-requirements) · [7. Performance and build-time bounds](#7-performance-and-build-time-bounds) · [8. Rollout stack and exception burn-down](#8-rollout-stack-and-exception-burn-down) |

---

## 1. Lineage and empirical audit

### 1.1 Wave 1 baseline (PR `#642`, `v4.2.0` workflow path)

Wave 1 originated from the 65 review findings on PR `#591` (36 on ownership, atomicity, recovery, identity, or capacity; 8 on API, lifecycle, or execution semantics; 21 on evidence, examples, or documentation). Layer 0 (`#642`) established four foundations:

1. **Registered invariants (`DR-16`):** [`U-10`](../architecture/invariants/U-10-only-a-current-owner-mutates-protected-state.md) through [`U-19`](../architecture/invariants/U-19-state-determines-available-operations.md) entered the prose catalog, [`.exarchos/invariants.md`](../../.exarchos/invariants.md), and [`deterministic-checks.md`](../architecture/invariants/deterministic-checks.md), paired by [`ConventionRegistrationTests`](../../tests/Bifrost.Architecture.Tests/ConventionRegistrationTests.cs).
2. **Stale-lease closure and lock-wait harness (`DR-17`, `DR-19`):** [`LockWaitHarness`](../../tests/Shared/LockWaitHarness.cs), [`lock-wait-cases.tsv`](../../scripts/ci/lock-wait-cases.tsv), and [`LockWaitGateTests`](../../tests/Bifrost.Architecture.Tests/LockWaitGateTests.cs) closed the six stale-lease writes (`B-12` to `B-14` plus effect permit and observation in [`ServerStepStore`](../../src/Bifrost.Server/ServerStepStore.cs)) with mandatory broken controls.
3. **Internal Roslyn analyzer (`DR-18`):** [`eng/Bifrost.Analyzers/`](../../eng/Bifrost.Analyzers/BfiCatalog.cs) shipped ten rule slots (`BFI001`–`BFI010`) plus the un-suppressible configuration guard (`BFI000`). Five rules were implemented and activated on the workflow path (`BFI001`, `BFI004`, `BFI005`, `BFI007`, `BFI009`); five were cataloged with `implemented: false` for a planned second stack.
4. **Npgsql boundary inventory (`Checks 10.2–10.5`):** [`NpgsqlBoundaryInventoryTests`](../../tests/Bifrost.Architecture.Tests/NpgsqlBoundaryInventoryTests.cs) reads restored `obj/project.assets.json` closures across `src/` and requires every project using Npgsql to be converted or listed in [`eng/conventions/exceptions.json`](../../eng/conventions/exceptions.json) with an owner, compensating check, and release expiry.

### 1.2 Convention work already planned before wave 2

Two bodies of convention work were explicitly deferred during wave 1:

1. **Pre-`v4.2.0`-tag workflow-path remainders (`14` entries in [`exceptions.json`](../../eng/conventions/exceptions.json) with `"expires": "4.2.0"`):**
   - `EX-009` to `EX-017` (`9` entries, `12,500` lines across `DurableCoordinator*.cs`, `DurableStartBatch.cs`, `WorkflowAdmission.cs`, `WorkflowRunCancellation.cs`, `DurableRecordStore.cs`, and `WorkflowActivationStore.cs`): legacy document-path coordinator files left when plan tasks `4.4` and `4.5` were deferred out of `#646`.
   - `EX-116` to `EX-120` (`5` entries across `ServerWorkflowRuntime*.cs`): raw SQL for legacy worker-graph start, signal, group-commit, operator verbs, lease recovery, and wait registration left outside [`WorkflowKernel`](../../src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.cs) and the three server stores.
   - Because [`NpgsqlBoundaryInventoryTests.Exceptions_NoneExpiredAtTheCurrentVersion`](../../tests/Bifrost.Architecture.Tests/NpgsqlBoundaryInventoryTests.cs) compares `"expires"` against the highest `v*` tag via MinVer ordering, all 14 entries pass while `v4.1.0` is the latest tag and **fail CI the instant `v4.2.0` is tagged**.
2. **The planned "second stack" (`v4.3.0`, `106` entries in [`exceptions.json`](../../eng/conventions/exceptions.json) with `"expires": "4.3.0"`):**
   - Implementing and activating `BFI002` ([`U-11`](../architecture/invariants/U-11-only-committed-changes-escape.md), enlisted transaction commit/extraction), `BFI003` ([`U-11`](../architecture/invariants/U-11-only-committed-changes-escape.md), direct publication from staging), `BFI006` ([`U-14`](../architecture/invariants/U-14-admission-conserves-resources.md), bounded-writer bypass), `BFI008` ([`U-18`](../architecture/invariants/U-18-lifecycle-owners-control-background-work.md), detached background launch), and `BFI010` ([`U-15`](../architecture/invariants/U-15-providers-conform-to-advertised-capabilities.md), provider capability and test-scenario bindings).
   - Converting the remaining Npgsql boundaries outside the workflow kernel: [`Bifrost.Agents.AgentFramework.Npgsql`](../../src/Bifrost.Agents.AgentFramework.Npgsql) (`EX-001`), [`Bifrost.Durable.EntityFrameworkCore`](../../src/Bifrost.Durable.EntityFrameworkCore) (`EX-002`), [`Bifrost.Ontology.Npgsql`](../../src/Bifrost.Ontology.Npgsql) (`EX-003`), [`Bifrost.Schema`](../../src/Bifrost.Schema) (`EX-004`), [`Bifrost.Quartz`](../../src/Bifrost.Quartz) (`EX-005`), [`Bifrost.Durable.Wolverine`](../../src/Bifrost.Durable.Wolverine) (`EX-006`), [`Bifrost.Durable.RabbitMQ`](../../src/Bifrost.Durable.RabbitMQ) (`EX-007`), [`Bifrost.Schema.Tool`](../../src/Bifrost.Schema.Tool) (`EX-008`), and the 98 allocator, health, scaling, belief-store, effect-journal, recovery-snapshot, schedule-journal, supervisor, and history files inside [`src/Bifrost.Durable/`](../../src/Bifrost.Durable) (`EX-018` to `EX-115`).
   - Completing the remaining behavioral conformance suites (`Ontology`, `Delivery` on Wolverine and RabbitMQ, `Scheduling` on local and Quartz, `Session` beyond lease cases, `Admission` on local pools, budgets, and caches, and `Lifecycle` on local pools, schedule loops, subscriptions, session renewal, and worker launchers).

No GitHub epic issue had been opened yet for that second stack; Part I noted only that it would receive its own plan after `v4.2.0`.

### 1.3 Empirical validation from stack `#654` (250 review findings across Rounds 1 and 2)

Across two full review rounds on the six code-heavy pull requests of stack `#654` (`147` Round 1 + `103` Round 2 = `250` total: `#642`: `15`, `#644`: `57`, `#645`: `53`, `#646`: `39`, `#653`: `24`, `#647`: `62`), **zero** findings occurred inside boundaries already governed by wave 1's active triad:

- **0** stale-lease writes on the 6 SQL boundaries enrolled in [`lock-wait-cases.tsv`](../../scripts/ci/lock-wait-cases.tsv).
- **0** swapped primitive identifiers on the 11 kernel boundaries enrolled in `BFI004` ([`scopes.json`](../../eng/Bifrost.Analyzers/scopes.json)).
- **0** ambient clock or random reads in the 13 planner/evaluator types enrolled in `BFI005`.
- **0** catch-all switch consumers on the 13 outcome types enrolled in `BFI009`.

Conversely, all 250 findings clustered into **five systemic patterns** (plus convention gate self-hardening). In Round 2 (`103` items), `~74` items re-confirmed Wave 2's initial five patterns on unenrolled code, while `~29` items exposed **six additional blind spots** (route authentication/tenant totality, SQL counter conservation & `plan_cache_mode` / operational alert SQL, lock-free flag/cache CAS & deterministic map selection, 32-bit `TimeSpan` millisecond narrowing & silent/non-isolated drain loops, server-side `ServerHttp2Stream` lifecycle framing, and subset-only allowlist ratchets):

| Pattern | R1 | R2 | Total | Representative defect classes across Rounds 1 & 2 | Why wave 1 + planned `v4.3.0` missed it |
| --- | ---: | ---: | ---: | --- | --- |
| **A. Replay, lock-before-clock, SQL counter conservation & multi-store phase ordering** | `26` | `22` | `48` | PK-only replay skipping target/payload digest (`#61`, `#102`, `#113`, `#121`) or dropping receipt columns (`#99`, `#136`); `clock_timestamp()` before `FOR UPDATE` (`#90`, `#91`, `#101`, `#107`, `#645-I5`); target gate opened on rejected/uncommitted CAS or stranded after `Decided` crash (`#115`, `#116`, `#647-I5`); partial multi-cell resize commits (`#653-I5`); non-atomic `ExpectedActivationId` read-then-write; double pool/carrier counter mutations & limit bypasses (`#646-I2`, `#646-I14`, `#646-I15`); missing `plan_cache_mode = force_custom_plan` (`#645-I10`); operational alert SQL missing `(generation, revision, status)` `workflow_run` join ([`portable-alerts.json`](../../docs/operations/portable-alerts.json)) | Roslyn `BFI*` does not inspect PL/pgSQL locks, counter conservation, `plan_cache_mode`, `$N` arity, or `docs/operations/*.json` SQL; `U-11` `CommitReceipt` was not generalized to multi-DB phase witnesses |
| **B. "Hot-path first, cold-path forgotten" parity, closed discriminators & non-lossy durations** | `23` | `15` | `38` | `signal-with-start` / `AdditionalPool` dropping `Pool`, `SideRecords`, or `Failure` (`#122`, `#123`, `#129`); `"program:"` runs omitted in retirement (`#120`), recovery snapshots (`#78`), and wait-table reconstruction on restart/resume (`#645-I11`, `#647` operators); `"TimedOut"` string status mapped via catch-all; 30-day `TimeSpan` sleeps clamped to 32-bit `int` ms (`~24.86` days, `#647-I8`); compensable effects on kernel-carried steps (`#646-I4`); initial/failure/compensation state skipping schema checks (`#644-I8`–`I11`) | Optional `{ init; }` side-channels on transitions; string-prefix discriminators (`"program:"`, `"sub:"`, `"arm:"`) instead of `[ClosedOutcome]` unions; `BFI004` checked IDs but not lossy `TimeSpan` ms narrowing; `BFI006`/`BFI010` inactive |
| **C. Resource lifecycle, lock-free CAS/cache fences, drain isolation & post-`await` ownership** | `24` | `18` | `42` | Leaked dispatcher slots on cancellation/failure (`#45`, `#51`, `#646-I1`); nested `OpenConnectionAsync` pool self-deadlocks (`#48`, `#119`); boolean dirty-flag `ClearQueuedCarrierStarts()` ABA race (`#646-I6`); stale epoch-1 cache-aside stampede after epoch-2 invalidation (`#653-I2`); split `TryGetValue` + `Remove` race (`#646-I12`); incidental map-order deployment selection vs `RegisteredAt` (`#647-I7`); non-isolated relay batch loops & non-advancing retry cursors (`#645-I12`, `#646-I10`, `#647-I6`); `_ = ex;` discard catches swallowing operational telemetry (`#645-I9`, `#647`); TS post-`await` lease loss & listener leaks (`#127`, `#128`, `#140`) | `out object?` instead of RAII `SlotReservation`; no shared `MonotonicWakeSignal` or `EpochStampedCache`; no ban on split concurrent-map remove, unordered map tie-breaking, or discard-only catches; TS SDK lacked AST rules |
| **D. Compiler/serializer corner cases, HTTP/2 stream lifecycles & endpoint auth/tenant totality** | `37` | `25` | `62` | Schema/expression divergence on `byte[]`, `int?`, lifted `!`, nullable relational patterns, `[Flags]` & `ulong` enums, converter precedence, source-schema migrations, format-4 emission validation, and pre-quadratic cost limits (`#9`, `#12`, `#20`, `#22`, `#40`, `#644-I1`–`I7`, `#644-I14`–`I18`); unauthenticated / un-scoped `POST /bifrost/v1/domains/invocations` (`#647-I3`) and `TransportSigningKeyId` booting without a signing key (`#647-I2`); HTTP/2 fallback/redirects/`500`s (`#114`, `#117`, `#131`, `#135`); TS `for await (stream)` premature destroy, un-drained `413` streams, and `respond(500)` after `headersSent` ([`transport.ts`](../../contracts/sdk/src/transport.ts), [`worker.ts`](../../contracts/sdk/src/worker.ts)) | Hand-written serializer unit tests instead of STJ/CLR differential fuzzing; raw `endpoints.MapPost` allowed without mandatory auth/tenant policy; `ValidateOnStart()` key-ring totality untested; TS server-stream lifecycle unencapsulated |
| **E. Test determinism, teardown, vacuous assertions & `!` discipline** | `30` | `15` | `45` | `Task.Delay` / polling races (`#27`, `#63`, `#82`, `#137`, `#645-I17`, `#647` TS event snapshots); sync-over-async waits (`#60`, `#66`, `#645-I18`); partial DB/fixture teardown leaks (`#5`, `#68`, `#141`, `#645-I14`, `#645-I16`, `#653-I7`); unchecked `.Zip` (`#25`), silent skips (`#108`), and vacuous assertions (`#645-I19`, `#646-I16`); unexplained `!` (`#7`, `#28`, `#94`, `#143`, `#642-I4`) | `Directory.Build.targets` excludes `tests/` from `Bifrost.Analyzers` and suppresses `VSTHRD002`, `VSTHRD103`, `CS8604`; `!` justification ran only in `lvlup-policy`, not `dotnet build` |
| **F. Convention ratchet, fail-closed symbol resolution & release gates** | `7` | `8` | `15` | Subset-only allowlists (`Except(allowed).IsEmpty()`) hiding stale allowances in [`ScopeFileTests`](../../tests/Bifrost.Analyzers.Tests/ScopeFileTests.cs) and [`ReleaseContractTests`](../../tests/Bifrost.Architecture.Tests/ReleaseContractTests.cs); unresolved `scopes.json` symbol names passing silently (`#642-I2`); blanket `#pragma warning disable` bypassing `BFI000` (`#642-I3`); file-scoped exception accounting (`#642-I5`); promoted changelog headers (`#647-I9`) | Allowlists checked containment (`⊆`) rather than bidirectional exact set equality (`=`); `scopes.json` lookups failed open on missing symbols |

---

## 2. Wiring and enrollment audit

Auditing the entire repository tree on `codex/bifrost-revision-14` (`51fb9d07`) reveals **six concrete wiring gaps** where enforcement tools exist on disk or partially cover a boundary without closed-world completeness:

1. **C# MSBuild enrollment covers only `36` of `129` `.csproj` files — and `scopes.json` activates rules on only `3` of those `36`:**
   - [`Directory.Build.targets`](../../Directory.Build.targets) imports [`eng/Bifrost.Analyzers/Bifrost.Analyzers.targets`](../../eng/Bifrost.Analyzers/Bifrost.Analyzers.targets) under `Condition="$(_BifrostProjectPath.StartsWith('src/'))"`.
   - Within `src/`, [`eng/Bifrost.Analyzers/scopes.json`](../../eng/Bifrost.Analyzers/scopes.json) activates rules on `Bifrost` (`BFI005`), `Bifrost.Durable` (`BFI001`, `BFI004`, `BFI007`, `BFI009`), and `Bifrost.Server` (`BFI001`, `BFI004`, `BFI007`, `BFI009`). The remaining **33 `src/` projects** load `Bifrost.Analyzers.dll` on every build and execute zero `BFI` rules.
   - Outside `src/`, **93 `.csproj` projects** (`43` under `tests/`, `7` under `eng/`, `17` under `samples/`, `15` under `templates/`, `1` under `contracts/`, `4` under `scripts/`, `6` under `verification/`) never load `Bifrost.Analyzers.targets`.
   - [`Directory.Build.targets`](../../Directory.Build.targets) line 26 globally adds `<NoWarn>$(NoWarn);VSTHRD103;VSTHRD002;CS8604;...</NoWarn>` to every test and benchmark project, silencing synchronous blocking (`VSTHRD002`, `VSTHRD103`) and nullable reference argument warnings (`CS8604`) across all 43 test projects.

2. **TypeScript `conventions:check` (`oxlint` + typed `tsrs` + `oxfmt`) is wired in `package.json` but never executed by `npm test` or CI:**
   - [`tools/conventions/enrollment.json`](../../tools/conventions/enrollment.json) enrolls `bifrost-wire` and `bifrost-sdk` with `capabilities: ["syntax", "typed", "format"]`, and both [`contracts/package.json`](../../contracts/package.json) and [`contracts/sdk/package.json`](../../contracts/sdk/package.json) define `"conventions:check"`.
   - Neither package's `"test"` script calls `conventions:check` (both call only `conventions:comments`), [`scripts/ci/contracts.sh`](../../scripts/ci/contracts.sh) calls only `npm test`, and [`scripts/ci/conventions.sh`](../../scripts/ci/conventions.sh) calls only `conventions:comments:all` (never [`tools/conventions/typescript/ci.sh`](../../tools/conventions/typescript/ci.sh) or `conventions:check`).
   - [`verification/policy/repository.json`](../../verification/policy/repository.json) lists `"languages": ["csharp"]` only, leaving 664 non-C# files outside `lvlup-policy`.
   - Tracked `.mjs` and `.ts` files in `contracts/scripts/`, `contracts/tests/`, `contracts/sdk/test/`, `src/Bifrost.Platform.Contracts/scripts/`, `docs/`, `benchmarks/`, and `verification/` are absent from `tools/conventions/enrollment.json`, with no inventory test detecting unenrolled JS/TS files.

3. **Non-Npgsql C# subsystems have no boundary inventory gate:**
   - [`NpgsqlBoundaryInventoryTests`](../../tests/Bifrost.Architecture.Tests/NpgsqlBoundaryInventoryTests.cs) (`Check 10.2`) discovers projects via `"Npgsql/"` in `project.assets.json`. Pure in-memory, HTTP, Redis, MCP, caching, and hosting projects (`Bifrost.Infrastructure`, `Bifrost.Caching.Fusion`, `Bifrost.Agents`, `Bifrost.Agents.Mcp`, `Bifrost.Client`, `Bifrost.Server.Sdk`, `Bifrost.AspNetCore`, `Bifrost.Durable.Redis`, `Bifrost.Ontology*`, `Bifrost.Rag`, `Bifrost.WorkerRunner.Docker`, `Bifrost.WorkerRunner.Hosting`, `Bifrost.Aspire`) can add background loops (`U-18`), bounded pools/caches (`U-14`), HTTP routes/clients (`U-15`), or closed outcomes (`U-19`) without triggering any enrollment failure.

4. **Opt-in symbol allowlists and subset-checked ratchets drift silently:**
   - `BFI004` (`boundaries`), `BFI005` (`deterministic`), `BFI007` (`catalogs`), and `BFI009` (`closedOutcomes`) rely on manually maintained type-name arrays in [`scopes.json`](../../eng/Bifrost.Analyzers/scopes.json), while subset-only tests (`observed.Except(allowed).IsEmpty()`) leave stale debt entries alive after code moves (as surfaced when tightening [`ScopeFileTests`](../../tests/Bifrost.Analyzers.Tests/ScopeFileTests.cs) exposed a stale `workflow_queue` allowance).

5. **PostgreSQL functions (`Bifrost.Schema`), operational SQL (`docs/operations/*.json`), and conformance ledgers lack closed-world catalog checks:**
   - [`LockWaitGateTests`](../../tests/Bifrost.Architecture.Tests/LockWaitGateTests.cs) proves that every row listed in [`scripts/ci/lock-wait-cases.tsv`](../../scripts/ci/lock-wait-cases.tsv) ran, but no test scans installed `pg_proc` functions and inline SQL writes to verify that *every* lease-checking SQL statement in the repository has an entry in `lock-wait-cases.tsv`.
   - No catalog gate verifies `FOR [NO KEY] UPDATE` before `clock_timestamp()`, `$1..$N` parameter parity, materialized counter conservation (`pool_count` / `tenant_count` / `carrier_count`), `SET plan_cache_mode = force_custom_plan` on variable-cardinality batch functions, or `(generation, revision, status)` `workflow_run` joins on operational alert SQL in [`docs/operations/portable-alerts.json`](../../docs/operations/portable-alerts.json).

6. **Mapped HTTP/2 endpoints and key-ring options lack closed-world authentication, tenant-isolation, and startup-validation audits:**
   - Raw `endpoints.MapPost(...)` calls can register routes without declaring peer/worker HMAC authentication or `SingleTenant` enforcement (`#647-I3`), and transport options can accept key IDs or verification rings without an active signing key unless `ValidateOnStart()` totality is tested (`#647-I2`).

---

## 3. Closed-world enrollment architecture

Wave 2 adopts two paired meta-invariants across every language and artifact surface in the repository:

> **1. Closed-world enrollment principle:** Enforcement scope is derived by discovering every project, source file, SQL function, operational query, HTTP route, option validator, and outcome type in the repository tree and subtracting an explicit, expiring, shrink-only exception set. No check may define its scope by a hand-maintained allowlist of targets.
>
> **2. Bidirectional exact-equivalence & fail-closed principle ("ratchet, never subset"):** Every temporary allowlist, capability manifest, required-check set, and `scopes.json` symbol binding must resolve 100% of its named targets (failing closed on unresolved type/member names or blanket `#pragma warning disable`) and assert bidirectional exact set equality (`missing == 0 && stale == 0`). Whenever underlying debt is removed, any leftover allowance fails CI immediately.

```mermaid
flowchart TB
  Repo["Repository working tree & restored closures"]
  Repo --> CS["129 .csproj projects"]
  Repo --> TS["7 package.json roots & all tracked *.ts/*.mjs/*.js"]
  Repo --> PG["8 bifrost_* schemas (StoreDefinition + pg_proc) & docs/operations/*.json"]
  Repo --> HTTP["Mapped Bifrost.Server & SDK HTTP/2 endpoints & IValidateOptions"]

  CS --> RingGate["RepositoryEnrollmentInventoryTests"]
  TS --> TsGate["TypeScriptEnrollmentInventoryTests"]
  PG --> PgGate["PlPgSqlProtocolChecksTests (PG001–PG007)"]
  HTTP --> RouteGate["ServerIngressFuzzTests & ServerEndpointSecurityTests (BFI012, BFI017)"]

  RingGate -->|108 first-party projects| BFI["BFI000–BFI018 at dotnet build"]
  RingGate -->|14 template payloads + 1 template pack wrapper| TplGate["Bifrost.Templates.Tests instantiated build"]
  RingGate -->|4 external consumer probes + 1 analyzer self + 1 external scheduler bench| Isolated["Classified structural exclusions (exact-set-pinned)"]

  TsGate --> Oxlint["conventions:check (oxlint + tsrs + oxfmt + BFT001–BFT004)"]
  PgGate --> Ledgers["lock-wait-cases.tsv, replay-cases.tsv & counter conservation"]
```

### 3.1 Partition of all 129 `.csproj` projects

Every `.csproj` file discovered under the repository root must belong to exactly one of four disjoint rings verified by `RepositoryEnrollmentInventoryTests` (with a broken control that injects an unclassified `.csproj` and asserts failure):

| Ring | Count | Projects | `Bifrost.Analyzers` load | Active universal rules | Capability-triggered rules |
| --- | ---: | --- | --- | --- | --- |
| **1. Product (`src/`)** | `36` | All `src/Bifrost*/*.csproj` | Mandatory via [`Directory.Build.targets`](../../Directory.Build.targets) (never packed; `BFI000` blocks `NoWarn`, `.globalconfig`, and blanket `#pragma warning disable`) | `BFI009` (all `[ClosedOutcome]` types), `BFI014` (justified `!`), `BFI015` (outcome & transition shape hygiene), `BFI018` (lock-free CAS & deterministic map selection) | `BFI001`–`BFI008`, `BFI010`–`BFI012`, `BFI016`–`BFI017` auto-required whenever restored closure or AST uses governed symbols |
| **2. First-party tests (`tests/`, `samples/*.Tests`)** | `42` | `39` `tests/Bifrost.*.Tests` (plus `Rehearsal`, `Verification`, `Scenarios`) and `3` `samples/*.Tests` | Mandatory via [`Directory.Build.targets`](../../Directory.Build.targets); remove `VSTHRD002`, `VSTHRD103`, `CS8604` from test `<NoWarn>` | `BFI009`, `BFI013` (test determinism, RAII cleanup, non-vacuous assertions), `BFI014` | `BFI010` test-scenario binding verification across referenced providers |
| **3. First-party apps, tools & benchmarks** | `30` | `6` `eng/*` (excluding `eng/Bifrost.Analyzers`), `14` `samples/*` non-test projects, `1` `contracts/Bifrost.Contracts.csproj`, `4` `scripts/benchmarks/*`, `5` `verification/benchmarks/*` Bifrost harnesses | Mandatory via [`Directory.Build.targets`](../../Directory.Build.targets) | `BFI009`, `BFI014` | `BFI001`, `BFI008`, `BFI011` on `eng/Bifrost.Recovery`, `eng/Bifrost.Release`, and `src/Bifrost.Schema.Tool` |
| **4. Structural exclusions (exact-pinned)** | `21` | `1` `eng/Bifrost.Analyzers` (self), `4` isolated NuGet consumer probes (`tests/basileus-smoke`, `tests/bifrost-primitive-roles`, `tests/bifrost-queue-smoke`, `tests/package-consumers`), `1` pack-only template container (`templates/Bifrost.Templates`) + `14` `templates/Bifrost.Templates/content/**` payload `.csproj` files, `1` external comparison harness (`ExternalSchedulersBench`) | Excluded from direct MSBuild self-import; all `14` template payloads compile under analyzer rules during `Bifrost.Templates.Tests` | Consumer probes test published NuGet surface without internal analyzers | Exact path set pinned (`missing == 0 && stale == 0`); adding or removing any project fails `RepositoryEnrollmentInventoryTests` |

### 3.2 Automatic capability-to-rule trigger matrix (eliminating `scopes.json` blindness)

Instead of trusting `scopes.json` to remember which projects need which rules, `RepositoryEnrollmentInventoryTests` inspects each Ring 1 project's `obj/project.assets.json` dependency closure and public/internal symbol declarations, requiring activation of the corresponding `BFI` rule whenever the trigger holds:

| Trigger discovered in project closure or AST | Required active rules | Projects brought under mechanical enforcement in Wave 2 |
| --- | --- | --- |
| References `Npgsql` or `Microsoft.EntityFrameworkCore` | `BFI001`, `BFI002`, `BFI003`, `BFI004`, `BFI011`, `BFI016` | `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Schema`, `Bifrost.Schema.Tool`, `Bifrost.Agents.AgentFramework.Npgsql`, `Bifrost.Ontology.Npgsql`, `Bifrost.Durable.EntityFrameworkCore`, `Bifrost.Durable.Wolverine`, `Bifrost.Durable.RabbitMQ`, `Bifrost.Quartz` |
| References `StackExchange.Redis`, `Wolverine`, or `RabbitMQ.Client` | `BFI002`, `BFI003`, `BFI004`, `BFI008`, `BFI016` | `Bifrost.Durable.Redis`, `Bifrost.Durable.Wolverine`, `Bifrost.Durable.RabbitMQ` |
| Declares `IHostedService`, `BackgroundService`, `PeriodicTimer`, `Timer`, or `Task.Run` | `BFI008`, `BFI018` | `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Quartz`, `Bifrost.WorkerRunner.Docker`, `Bifrost.WorkerRunner.Hosting`, `Bifrost.Agents.AgentFramework`, `Bifrost.Durable.RabbitMQ`, `Bifrost.Durable.Redis` |
| Declares capacity pools, semaphores, channels, `BudgetGuard`, or bounded/epoch caches | `BFI006`, `BFI011`, `BFI018` | `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Infrastructure`, `Bifrost.Caching.Fusion`, `Bifrost.Durable.EntityFrameworkCore`, `Bifrost.WorkerRunner.Docker` |
| References `Microsoft.AspNetCore.App` or `System.Net.Http` in transport/client/server | `BFI012`, `BFI017` | `Bifrost.Server`, `Bifrost.AspNetCore`, `Bifrost.Client`, `Bifrost.Server.Sdk`, `Bifrost.Inspector`, `Bifrost.Ontology.MCP.Hosting` |
| Compiles, lowers, evaluates, or hashes deterministic plans, ontologies, or contracts | `BFI005` | `Bifrost`, `Bifrost.Generators`, `Bifrost.Ontology`, `Bifrost.Ontology.Generators`, `Bifrost.Contracts.Codegen` |
| Implements an advertised provider/host/backend interface (`I*Provider`, `I*Store`, `I*Transport`, `I*Runner`) | `BFI010` | All storage, transport, schedule, agent-session, ontology, embedding, rag, and worker-runner providers |

`scopes.json` remains the configuration file read by `Bifrost.Analyzers` during single-project compilation (keeping `dotnet build` fast and self-contained), while every rule fails closed if any configured type or member name in `scopes.json` fails to resolve, and `RepositoryEnrollmentInventoryTests` fails CI whenever `scopes.json` diverges from the exact set demanded by the trigger matrix above.

### 3.3 Complete TypeScript and JavaScript wiring

1. **Execute `conventions:check` everywhere TypeScript builds or gates run:**
   - Update `"test"` in [`contracts/package.json`](../../contracts/package.json) and [`contracts/sdk/package.json`](../../contracts/sdk/package.json) to run `npm run conventions:check && npm run conventions:comments && ...`.
   - Update [`scripts/ci/conventions.sh`](../../scripts/ci/conventions.sh) so any diff touching JS/TS, `package*.json`, or `tools/conventions/**` runs `conventions:check` across every enrolled TypeScript project in addition to `conventions:comments:all`.
   - Enroll `"typescript"` in [`verification/policy/repository.json`](../../verification/policy/repository.json) alongside `"csharp"`.
2. **Closed-world JS/TS file discovery (`TypeScriptEnrollmentInventoryTests`):**
   - Enumerate every tracked `*.{ts,tsx,mts,cts,js,jsx,mjs,cjs}` file in git.
   - Require every file to belong either to an enrolled project's `sources` in [`tools/conventions/enrollment.json`](../../tools/conventions/enrollment.json) (expanding enrollment to cover `contracts/scripts`, `contracts/tests`, `contracts/sdk/test`, `src/Bifrost.Platform.Contracts/scripts`, and `docs/src`) or to an explicit generated/vendored `excluded` path (`contracts/typescript/generated.ts`, `src/Bifrost.Platform.Contracts/Generated/zod/**`, `tools/conventions/typescript/**`, external benchmark harnesses) checked with bidirectional exact set equality.

### 3.4 Closed-world PostgreSQL and operational SQL catalog discovery

`PlPgSqlProtocolChecksTests` discovers every SQL function, table, and operational query from three authoritative sources — static migration ASTs in [`src/Bifrost.Schema/`](../../src/Bifrost.Schema) (`StoreDefinition`), live `pg_proc` / `pg_class` metadata on installed schemas (`bifrost_server`, `bifrost_allocation`, `bifrost_effects`, `bifrost_recovery_control`, `bifrost_producer`, `bifrost_schedule`, `bifrost_ontology`, `bifrost_diagnostics`), and operational SQL definitions in [`docs/operations/*.json`](../../docs/operations/portable-alerts.json) — plus every inline SQL string in Ring 1 assemblies. No SQL function or alert rule can evade `PG001`–`PG007` by living in `Bifrost.Schema`, an inline command constant, or an operations JSON catalog.

---

## 4. Systemic patterns to by-construction guarantees

Every structural addition below uses zero-cost compile-time value types (`readonly struct`, `readonly record struct`, closed sum classes with private nested constructors) or build/CI static checks. None adds heap allocations, reflection on hot paths, or extra PostgreSQL round trips.

### 4.1 Pattern A — Linear phase witnesses, content-bound replay envelopes, and PL/pgSQL protocol & counter discipline

#### Construction

1. **Distinct authority transaction handles, linear phase-witness structs, and crash-resumable decisions (`U-10`, `U-11`):**
   Multi-database protocols ([`WorkflowKernel.BucketMoves.cs`](../../src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.BucketMoves.cs) and [`WorkflowKernel.CapacityEscrow.cs`](../../src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.CapacityEscrow.cs)) never accept raw `NpgsqlTransaction` parameters. Two distinct `readonly struct` wrappers — `DirectoryTransaction` and `CellTransaction` — prevent passing a cell transaction where directory authority is required (`#96`). Phase transitions mint private-constructor witness structs that the next phase consumes, and re-entrant drivers rehydrate `CommittedMoveReceipt` / `CommittedResizeDecision` from already-committed `Decided` rows so mid-move cancellations or partial cell commits converge forward (`#653-I5`, `#647-I5`):

   ```csharp
   internal readonly struct SealedBucketWitness
   {
       internal BucketId Bucket { get; }
       internal BucketEpoch SourceEpoch { get; }
       internal CanonicalDigest SnapshotDigest { get; }
       // Minted exclusively by SealSourceBucketAsync after directory + source cell commit.
   }

   internal readonly struct CopiedBucketWitness
   {
       internal SealedBucketWitness Sealed { get; }
       internal CellId TargetCell { get; }
       // Minted exclusively by CopySealedBucketAsync after target staging commit (carrying forward prior charges, #653-I1).
   }

   internal readonly struct CommittedMoveReceipt
   {
       internal BucketId Bucket { get; }
       internal BucketEpoch TargetEpoch { get; }
       internal CellId TargetCell { get; }
       // Minted exclusively after directory CAS commits — or rehydrated from a persisted Decided row at SourceEpoch + 1 (#647-I5).
   }

   // Cannot compile without a committed directory CAS receipt:
   internal static ValueTask EnableBucketTargetAsync(
       CellTransaction targetTx,
       CommittedMoveReceipt receipt,
       CancellationToken cancellationToken);
   ```

   Opening a target gate on a rejected CAS (`#115`) or before the directory decision commits (`#116`) is a C# type error (`CS1503`).

2. **Content-bound replay envelopes, atomic pointer CAS, and unified receipt projections (`U-17`):**
   Content-checked store operations never accept a bare `string? operationKey`, split optimistic precondition checks across C# read-then-write round trips (`ExpectedActivationId` in `activate_program_v1`), or reconstruct a partial result on replay. Callers pass one codec-minted `readonly record struct ContentCheckedOperation<TDecision>(OperationScope Scope, OperationKey Key, ProtocolVersion Version, CanonicalDigest SemanticFingerprint)` where `SemanticFingerprint` hashes *every* semantic input (initial state, target program digest in review migration `#113`, callback payload in wait delivery `#61`, policy revision and delta units in escrow `#101`–`#105`). The receipt table stores and returns the complete `TDecision` projection (`parent_released` `#136`, `uncertain_work_charges` `#99`), and legacy pre-`v4.2.0` identity-only rows reconcile through an explicit `ReplayCompatibilityMode` case rather than an unvalidated null digest (`#121`).

#### Compilation

- Activate `BFI002` (forbids `CommitAsync`, `RollbackAsync`, or native transaction extraction on enlisted views) and `BFI003` (forbids gate activation, outbox dispatch, wake publication, or HTTP acknowledgement without a `CommitReceipt` / `CommittedMoveReceipt`).
- Add `BFI016` (`ContentCheckedReplayEnvelope`): rejects any replayable store entrypoint accepting a bare `string` or `Guid` idempotency key instead of `ContentCheckedOperation<T>` or `IdentityOnlyOperation`.
- Add `PG001` (`LockBeforeClock`), `PG002` (`SqlCallArityAndTypeParity`), `PG006` (`PlPgSqlFunctionSettingsDiscipline`), and `PG007` (`OperationalSqlEnrollment`) in `PlPgSqlProtocolChecksTests`:
  - `PG001` parses every PL/pgSQL body and inline mutation statement; any read of `clock_timestamp()`, `statement_timestamp()`, or `now()` that precedes the authoritative `FOR [NO KEY] UPDATE` lock (or computes eligibility splits from unlocked rows `#87`, `#90`, `#91`, `#101`, `#107`, `#645-I5`) fails the gate.
  - `PG002` parses every `SELECT * FROM <schema>.<fn>($1, ..., $N)` call head in C# and verifies exact `$1..$N` arity and PostgreSQL parameter type compatibility against both `Bifrost.Schema` migrations (`pg_proc`) and every C# `NpgsqlCommand` binder.
  - `PG006` inspects `pg_proc.proconfig` across all 8 `bifrost_*` schemas and requires explicit `SET search_path` plus `SET plan_cache_mode = force_custom_plan` on every set-returning, array-unnesting, or cursor-advancing batch function (`#645-I10`), unless explicitly classified `[StaticGenericPlanSafe]`.
  - `PG007` parses every SQL query in [`docs/operations/*.json`](../../docs/operations/portable-alerts.json) against installed schemas and requires every query touching child artifact tables (`workflow_timer`, `workflow_approval`, `workflow_slot`, `workflow_child_wait`) to join `workflow_run` on `(tenant, workflow_name, workflow_version, scope, generation, revision)` and current `status`.

#### Conformance

- `PG003` (`LockWaitManifestCompleteness`) scans `pg_proc` + inline SQL for every lease-expiry predicate and fails if any lease write lacks a live + broken-control pair in [`scripts/ci/lock-wait-cases.tsv`](../../scripts/ci/lock-wait-cases.tsv).
- `PG004` (`ReplayManifestCompleteness`) pairs every idempotency/receipt table in `bifrost_*` with `scripts/ci/replay-cases.tsv` and runs the universal 3-way replay harness:
  1. `(same key, identical fingerprint)` → `Duplicate` with field-for-field `TDecision` equality (`#99`, `#136`).
  2. `(same key, 1-bit altered semantic input)` → `Conflict` with zero row/counter mutation (`#61`, `#113`).
  3. `(two concurrent first-inserts synchronized on barrier)` → `1 Applied + 1 Duplicate`, zero unhandled `23505` exceptions (`#106`).
- `PG005` (`SqlCounterConservationOracle`) asserts after SQL lane, allocator, and recovery transitions that materialized counter tables (`pool_count`, `tenant_count`, `carrier_count`) equal exact `COUNT(*)` aggregates over live `workflow_slot`, `workflow_run`, and `allocation` rows and never exceed configured `Pool` or `PerTenant` ceilings (`#646-I2`, `#646-I14`, `#646-I15`), paired with superseded-generation negative controls for every operational alert rule in `PG007`.

---

### 4.2 Pattern B — Canonical required-field transitions, closed discriminators, non-lossy durations, and cross-product matrices

#### Construction

1. **Single canonical transition plan without optional `{ init; }` routing/evidence properties (`U-12`, `U-14`):**
   Replace multi-constructor `ServerTransition` and optional `{ init; }` properties (`Pool`, `WaitPool`, `SideRecords`, `Failure`) with one sealed record whose primary constructor requires every routing and durability dimension (`TargetPool`, `PoolLimits`, `SideRecords`, `FailureEvidence`, `Successor`, `LeaseClaim`), and route `start`, `signal-with-start`, signal delivery, operator `restart`/`abandon`, resting composition, lapsed-carrier failure edges, and deadline-sweeper expiry through **one** kernel commit funnel (`#42`, `#49`, `#77`, `#80`, `#122`, `#123`, `#129`), validating state schemas on initial admission, terminal failure edges, compensation outputs, and portable step replies (`#644-I8`–`I11`, `InvalidStepResult`). Omitting `TargetPool` or `FailureEvidence` on a cold path becomes `CS7036` at compile time.

2. **`[ClosedOutcome]` domain unions replacing string-prefix discriminators and string statuses (`U-13`, `U-19`):**
   Ban string-prefix protocol branching (`deploymentId.StartsWith("program:")`, `scope.StartsWith("sub:")`, `scope.StartsWith("arm:")`) and raw string status fallthroughs (`"TimedOut"`). Parse once at storage/wire ingress into `[ClosedOutcome]` sum types:
   - `RunArtifactOrigin`: `WorkerDeployment(DeploymentId)` | `PublishedProgram(ProgramDigest, ActivationId)`
   - `RunScopeKind`: `Root(ScopeKey)` | `Subworkflow(ParentRunKey, ChildCallId)` | `ForkArm(ParentRunKey, JoinBarrierId, ArmOrdinal)`
   Every consumer — deployment retirement (`#120`), recovery snapshot census (`#78`), wait-table reconstruction across restart/resume/recovery (`#645-I11`, `#647`), operator `abandon` (`#124`), and start-view caching (`#54`, `#55`) — must invoke `.Match(...)`.

3. **Unclamped `TimeSpan` / 64-bit `LogicalDuration` end-to-end (`U-13`):**
   Carry sleep durations and lease/wait deadlines as unclamped `TimeSpan` (or 64-bit microsecond `LogicalDuration`) from portable AST evaluation through `ServerTransition`, `WorkflowKernel.Checkpoint`, and PostgreSQL `interval` parameters — eliminating 32-bit `int` millisecond narrowing (`int.MaxValue` = `24.855` days, `#647-I8`).

#### Compilation

- Widen `BFI004` (`DomainIdentityAndQuantity`) to reject lossy 32-bit millisecond narrowing (`(int)ts.TotalMilliseconds`, `Convert.ToInt32(ts.TotalMilliseconds)`, `Math.Min(..., int.MaxValue)` on duration/deadline values) across Ring 1 in addition to primitive identifier parameters.
- Activate `BFI006` (`BoundedWriter`): requires every capacity-consuming execution or queue transition (including `signal-with-start`, wake claims `#50`, and same-pool fairness-key handoffs `#75`) to pass a pool-matched `SlotReservation` or `AllocatorAdmissionReceipt`.
- Add `BFI015` (`ClosedOutcomeAndTransitionHygiene`):
  1. Flags any store/planner/ingress outcome enum or hierarchy in Ring 1 that lacks `[ClosedOutcome]` (unless explicitly annotated `[OpenProtocolValue(Reason = "...")]`), closing the `scopes.json` opt-in loophole for `BFI009`.
  2. Flags optional `{ init; }` or defaulted parameters on `[CanonicalTransition]` types so cold paths cannot silently inherit `default` pool/evidence values.
- Activate `BFI010` (`ProviderCapability`) and extend `BFI007` across the full workflow verb matrix: every `[WorkflowVerb]` (`Start`, `SignalWithStart`, `Signal`, `Approve`, `Pause`, `Resume`, `Restart`, `Abandon`, `Migrate`, `Retire`, `SnapshotRecover`) must bind total handlers across `RunArtifactOrigin × RunScopeKind × LeaseForm`.

#### Conformance

- **Generated cross-product conformance matrix (`WorkflowCapabilityMatrixTests`):** Driven directly from the `BFI010` axis catalog (`{Local, Embedded, Server} × RunArtifactOrigin × RunScopeKind × {DefaultPool, AdditionalPool} × {KernelLease, CarrierLease} × NodeKind`, including >30-day sleeps and compensable carried effects `#646-I4`, `#647-I8`). Any combination neither supported-and-tested against the independent oracle nor explicitly rejected at registration/startup (`U-15`) fails the suite.

---

### 4.3 Pattern C — RAII reservation tokens, lock-free CAS/cache primitives, isolated drains, and post-`await` fences

#### Construction

1. **RAII `SlotReservation` (`readonly struct : IDisposable`, replacing `out object?`):**
   Replace `int TryReserveDirectSlots(..., out object? token)` with `SlotReservation` wrapping an atomic state cell (`Reserved` → `Committed` | `Transferred` | `Released`). If an exception, cancellation, or early return exits scope before `Commit()` or `TransferToHandoff()` is called, `Dispose()` releases the reserved permits once (`#45`, `#51`, `#646-I1`). Double-dispose or post-commit dispose is a no-op via `Interlocked.CompareExchange`.

2. **Connection-witness signatures and `AsyncLocal` pool re-entrancy trap:**
   Internal helpers called from sweepers or synchronization paths ([`WorkflowPendingDeadlineSweeper`](../../src/Bifrost.Durable/Workflow/WorkflowPendingDeadlineSweeper.cs) `#48`, [`ServerDeploymentRegistry`](../../src/Bifrost.Server/ServerDeploymentRegistry.cs) `#119`) accept an open `WorkflowConnectionScope` rather than `NpgsqlDataSource` when sharing a connection, or explicitly close the outer scope before synchronizing. In debug and test builds, Bifrost's data-source wrapper tracks an `AsyncLocal<PoolHoldStack>` per physical connection pool and throws `PoolReentrancyException` the instant an async fiber holding one pooled connection calls `OpenConnectionAsync` a second time on the same pool.

3. **Zero-allocation lock-free coordination primitives (`src/Shared/`):**
   - `MonotonicWakeSignal`: wraps a 64-bit monotonic `publishedSeq` and `drainedSeq` pair (`Publish()` increments; `TryCompleteDrain(observedSeq)` clears only via `Interlocked.CompareExchange` if `publishedSeq == observedSeq`), making boolean dirty-flag `Clear()` ABA loss impossible (`#646-I6`).
   - `EpochStampedCache<TKey, TValue>`: samples a 64-bit invalidation epoch *before* computing/loading a miss and publishes the entry only while the bucket/global epoch matches, preventing in-flight readers from caching stale claims across a concurrent invalidation (`#653-I2`).
   - `BatchDrainRunner.ForEachIsolatedAsync`: standardizes outbox, relay, signal, and recovery cursor loops so per-item failures are isolated rather than poisoning the remaining batch (`#647-I6`), cursors always advance past non-claimable or already-tried items (`#645-I12`, `#646-I10`), and caught exceptions emit structured operation-ID `ILogger` warnings without leaking payloads or secrets (`#645-I9`, `#647`).
   - Copy-on-write transactional overlays in in-memory evaluators ([`PortableFrame`](../../src/Bifrost/Execution/Portable/PortableFrame.cs) `#644-I12`, `#644-I13`): sequential assignments stage into a speculative overlay validated parent-first and published only after every assignment succeeds.

4. **TypeScript `AttemptController.runFenced` and listener scopes ([`contracts/sdk/src/worker.ts`](../../contracts/sdk/src/worker.ts), [`transport.ts`](../../contracts/sdk/src/transport.ts)):**
   Encapsulate raw callback transport and user `job.run` invocation inside `#private` fields of `AttemptController`, reachable only through:

   ```ts
   async runFenced<T>(operation: (signal: AbortSignal) => Promise<T>): Promise<T> {
     this.#throwIfEndedOrAborted();
     const value = await operation(this.#controller.signal);
     this.#throwIfEndedOrAborted();
     return value;
   }
   ```

   Pre-aborted attempts never invoke `job.run` (`#128`), lease loss during an earlier `await` blocks subsequent `effect` or `memo` writes (`#127`), in-flight memo computations coalesce by key (`#138`), and session event listeners bind via `DisposableStack` / `{ signal }` so replacement sessions detach immediately on idle (`#140`).

5. **Composable `AsyncResourceStack` for test fixtures (`tests/Shared/AsyncResourceStack.cs`):**
   Provides `CreateDatabaseAsync`, `CreateWorkloadRoleAsync`, `StartProcess`, and `StartWebApplicationAsync` helpers that push cleanup callbacks onto an `IAsyncDisposable` stack *before* running migrations, grants, or health waits (`#5`, `#8`, `#68`, `#109`, `#141`, `#142`, `#645-I14`, `#645-I16`, `#653-I7`).

#### Compilation

- Activate and widen `BFI008` (`DetachedLaunchAndDrainDiscipline`) across all Ring 1 and Ring 3 projects:
  1. Bans `Task.Run`, `_ = ...`, `new Timer`, `new PeriodicTimer`, and unbounded drain loops (`#70`) outside registered lifecycle owners (`DurableHostResources`, `TrackedLoopOwner`, `BatchDrainRunner`).
  2. Bans discard-only `_ = ex;` catch blocks in Ring 1 IO, listener, and background paths unless paired with structured `ILogger` emission or `[ExpectedTransientException(Reason = "...")]` (`#645-I9`, `#647`).
- Add `BFI011` (`ReservationAndConnectionScope`):
  1. Rejects any call returning `SlotReservation` or `[MustScopeResource]` (`FencedReader` `#646-I9`) that is neither bound to `using` / `await using` nor passed directly to a consuming transfer constructor.
  2. Rejects calling `OpenConnectionAsync` inside a method or lambda where an outer `NpgsqlConnection` local from the same data source is still live across the `await`.
- Add `BFI018` (`ConcurrentMutationAndOrderingDiscipline`, active across Ring 1):
  1. Rejects split two-step `TryGetValue` + single-key `Remove`/`TryRemove(key)` on concurrent dictionaries/tables; requires atomic value-comparing `TryRemove(KeyValuePair.Create(key, expected))` (`#646-I12`).
  2. Rejects cross-thread boolean dirty/wake fields (`volatile bool`, `Interlocked` 0/1 flags) outside `MonotonicWakeSignal` (`#646-I6`).
  3. Rejects `.First`, `.FirstOrDefault`, or first-match `foreach` tie-breaking over unordered `Dictionary`, `HashSet`, or `ConcurrentDictionary` collections without an explicit ordering key (`MaxBy`/`MinBy`/`OrderBy`, `#647-I7`).
- Add TypeScript AST rules `BFT002` (forbids calling worker callback endpoints or `job.run` outside `runFenced`) and `BFT003` (forbids `.on(...)` on `ClientHttp2Session` without a paired `AbortSignal` or `Disposable` disposer).

#### Conformance

- Enable the `AsyncLocal` pool-reentrancy detector unconditionally across all integration test runs (`durable-validation.sh` and `coverage.sh`), plus a broken-control test verifying that a nested `OpenConnectionAsync` throws `PoolReentrancyException` even when `MaxPoolSize = 64`.
- Lifecycle drain and poison-isolation suite (`U-18`): inject a throwing first envelope into a multi-envelope relay batch (`#647-I6`), an unclaimable head item into a paged recovery/signal cursor (`#645-I12`, `#646-I10`), and a `StopAsync` during an in-flight callback (`#47`, `#70`), asserting subsequent items drain cleanly, structured operation-ID warnings are recorded without payload/secret leakage, and shutdown completes within the drain budget.

---

### 4.4 Pattern D — Property-based STJ/CLR differential oracles, authenticated route builders, and HTTP/2 stream chokepoints

#### Construction

1. **Typed authenticated route builders, `BoundedIngress`, and `Http2RelayClient` in [`Bifrost.Server`](../../src/Bifrost.Server) and [`Bifrost.Server.Sdk`](../../src/Bifrost.Server.Sdk):**
   - `MapPeerAuthenticatedPost`, `MapWorkerAuthenticatedPost`, `MapOperatorRoute`, and `MapExplicitlyPublicHealth` are the **only** endpoint registration entrypoints. Every non-health route builder verifies its HMAC / `X-Bifrost-Key-Id` verification ring and enforces `options.SingleTenant` (`401`/`403`) *before* touching PostgreSQL or invoking the route handler (`#647-I3`), while resolving coordinators lazily from request/runtime services so `MapBifrostServer()` never triggers premature key resolution prior to `StartAsync()`.
   - Dedicated `IValidateOptions<T>` validators on both server and worker SDK options enforce full key-ring totality at `StartAsync()` / registration (`TransportSigningKeyId` requires non-empty `TransportSigningKey` `#647-I2`; non-empty verification rings require an ID on the active key `#647-I1`; empty verification entries are rejected).
   - `BoundedIngress.ReadAsync<T>(HttpContext, ByteSizeLimit, HeaderContract)` is the **only** JSON body + protocol-header reader for server endpoints, returning `[ClosedOutcome]` `IngressReadResult<T>` (`Accepted` | `BadRequest` | `PayloadTooLarge`, `#130`, `#131`, `#135`).
   - `Http2RelayClient` is the **only** outbound client for internal cell-to-cell and worker HTTP/2 calls (`HttpVersion.Version20`, `RequestVersionExact` `#117`, automatic outbound peer-HMAC signing, empty-body status preservation `#134`, per-attempt timeout retries `#133`, and recursive `InnerHandler` redirect disabling `#114`).

2. **`BoundedUtf8StreamReader`, `Http2Responder`, and root-safe `routePath` in [`contracts/sdk/src/transport.ts`](../../contracts/sdk/src/transport.ts) and [`worker.ts`](../../contracts/sdk/src/worker.ts):**
   - `BoundedUtf8StreamReader` iterates streams exclusively via `stream.iterator({ destroyOnReturn: false })` (so early breaks never destroy the response stream), enforces `maxInboundBytes` before chunk accumulation (`#125`), and decodes UTF-8 frames through Node's streaming `StringDecoder` (`#126`).
   - `Http2Responder` is the single server-side `ServerHttp2Stream` response owner: it drains (`stream.resume()`) inbound request streams on early `413` or session-refusal responses, serializes JSON payloads inside the guarded handler *before* committing response headers, and on uncaught errors branches on `stream.headersSent` (`stream.close(NGHTTP2_INTERNAL_ERROR)` vs. `500` response).
   - `routePath(baseUrl, suffix)` normalizes `"/"` and subpath mounts through one pure function tested against root and nested prefixes (`#139`).

#### Compilation

- Add `BFI012` (`RawHttpIngressOrEgress`): bans `HttpRequestJsonExtensions.ReadFromJsonAsync`, `JsonSerializer.DeserializeAsync(HttpContext.Request.Body, ...)`, `new HttpRequestMessage`, and `new HttpClient` outside `BoundedIngress` and `Http2RelayClient` across `Bifrost.Server`, `Bifrost.AspNetCore`, `Bifrost.Client`, `Bifrost.Server.Sdk`, `Bifrost.Inspector`, and `Bifrost.Ontology.MCP.Hosting`.
- Add `BFI017` (`RawEndpointMapping`): bans raw `EndpointRouteBuilderExtensions.MapGet/MapPost/MapPut/MapDelete/MapMethods` outside the typed authenticated route builders across `Bifrost.Server`, `Bifrost.Server.Sdk`, `Bifrost.AspNetCore`, `Bifrost.Inspector`, and `Bifrost.Ontology.MCP.Hosting`.
- Add TypeScript AST rules `BFT001` (bans `.on("data", ...)`, `Buffer.concat`, and chunk `.toString("utf8")` on `Http2Stream` outside `BoundedUtf8StreamReader`) and `BFT004` (bans raw `for await (... of stream)`, `stream.respond`, `stream.end`, and `stream.close` on `ServerHttp2Stream` outside `BoundedUtf8StreamReader` and `Http2Responder`).

#### Conformance

- **Property-based compiler, serializer & cost-model differential fuzzer (`SerializerAndExpressionDifferentialTests`):**
  1. *Schema vs. `System.Text.Json` oracle:* Generates 1,000 seeded arbitrary CLR contract graphs combining `byte[]` (`#12`), `Nullable<T>`, `[Flags]` bitmask enums and `ulong`-backed enum refusals (`#644-I5`, `#644-I6`), `[JsonIgnore]` and converter-before-default-shape precedence (`#20`, `#24`, `#40`, `#644-I1`, `#644-I4`), escaped string defaults (`#31`), open vs. closed record shapes and compatible branch-shape merges (`#37`, `#644-I15`), and canceling decimal exponents (`#22`). Asserts `JsonSerializer.SerializeToUtf8Bytes` output validates against `SerializedContractWalker`'s schema, round-trips through `CanonicalGraphJson`, and passes format-4 emission self-validation (`PortableProgram.Validate`, `#644-I7`).
  2. *Portable expression, migration & cost-model oracle:* Evaluates generated checked arithmetic, nullable unary/lifted-`!` and relational patterns (`#9`, `#10`, `#644-I2`, `#644-I3`), `distinct` member-path identity (`#644-I18`), and two-version source→target state-schema migrations (`#644-I14`) against Roslyn-compiled C# delegates, and feeds oversized adversarial ASTs into [`PortableCostModel`](../../src/Bifrost/Services/Compilation/PortableCostModel.cs) asserting $O(\text{limit})$ node-cap rejection prior to quadratic size analysis (`#644-I17`).
- **Reflective route ingress, authentication & key-ring totality suites (`ServerIngressFuzzTests`, `ServerEndpointSecurityTests`, `OptionsValidationTotalityTests`):**
  - `ServerIngressFuzzTests` sends truncated JSON, oversized bodies, 1-byte-chunked UTF-8, and invalid headers to every mapped endpoint and asserts zero `500` responses.
  - `ServerEndpointSecurityTests` reflects 100% of `EndpointDataSource` endpoints and asserts every non-health route rejects unsigned, bad-MAC, unknown-`X-Bifrost-Key-Id`, and cross-tenant (`SingleTenant`) requests with `401`/`403` before touching PostgreSQL.
  - `OptionsValidationTotalityTests` exercises every `BifrostServerOptions` and `BifrostHandlerSdkOptions` signing/verification key combination across `Map*` and `StartAsync()`.

---

### 4.5 Pattern E — Compile-time test determinism, resource hygiene, and `!` justification

#### Construction

- Standardize deterministic coordination helpers in `tests/Shared/`:
  - `AsyncResourceStack` for database, role, container, child-process, and `WebApplication` teardown.
  - `DeterministicLatch` / `ObserveUntil` event hooks (replacing `Task.Delay` sleeps and racy cross-process event-count snapshots `#647`).
  - `RunScopedExchangeCounter` tagging SQL commands by logical run/correlation scope so background sweeper or supervisor ticks never pollute DR-15 count-gate windows.
  - `StrictSequenceAssert.Equal` checking count equality before element-wise comparison (replacing raw `Enumerable.Zip`, `#25`).

#### Compilation

- Remove `VSTHRD002`, `VSTHRD103`, and `CS8604` from the test `<NoWarn>` list in [`Directory.Build.targets`](../../Directory.Build.targets) and load `Bifrost.Analyzers` across all Ring 2 and Ring 3 projects.
- Add `BFI013` (`TestDeterminismAndHygiene`, active on all Ring 2 `IsTestProject` compilations):
  1. Bans `Task.Delay` and `Thread.Sleep` unless taking an injected `FakeTimeProvider` or inside an explicitly attributed `[LockWaitTimingControl]` harness method (`#27`, `#63`, `#67`, `#82`, `#137`).
  2. Bans `.Wait()`, `.Result`, and `.GetAwaiter().GetResult()` (`#60`, `#66`, `#645-I18`).
  3. Bans raw `Enumerable.Zip` inside test methods without `StrictSequenceAssert` (`#25`).
  4. Bans early `return;` before assertions or dynamic skip patterns in PostgreSQL, Docker, and Node conformance suites (`#108`).
  5. Bans raw `CREATE DATABASE`, `CREATE ROLE`, `Process.Start`, and `WebApplication.StartAsync` outside `AsyncResourceStack` (`#5`, `#8`, `#68`, `#141`, `#142`, `#645-I14`, `#653-I7`).
- Add `BFI014` (`JustifiedNullForgivingOperator`, active on all Ring 1, Ring 2, and Ring 3 projects): enforces `lvlup-policy`'s postfix-`!` justification rule directly in Roslyn during `dotnet build` so unexplained `!` suppressions fail compilation immediately in local builds (`#7`, `#28`, `#32`, `#33`, `#57`, `#94`, `#132`, `#143`, `#145`, `#642-I4`).

#### Conformance

- Positive and negative `AnalyzerHarness` fixtures in [`tests/Bifrost.Analyzers.Tests/`](../../tests/Bifrost.Analyzers.Tests) for every sub-case of `BFI013` and `BFI014`, plus [`AnalyzerWiringTests`](../../tests/Bifrost.Analyzers.Tests/AnalyzerWiringTests.cs) verifying via `dotnet msbuild -getItem:ProjectReference` that every Ring 1, Ring 2, and Ring 3 project loads `Bifrost.Analyzers` with `BFI000` active.

---

## 5. Rule and gate catalog

### 5.1 Complete `BFI` Roslyn diagnostic catalog (`eng/Bifrost.Analyzers/BfiCatalog.cs`)

| Id | Invariant | Status in Wave 2 | Build must reject | Permitted alternative |
| --- | --- | --- | --- | --- |
| `BFI000` | `U-10` | Active (widened across Rings 1–3) | Missing/invalid `scopes.json` or `exceptions.json`, unresolved `scopes.json` symbol names, `NoWarn`/`.globalconfig` severity downgrades, or blanket `#pragma warning disable` | Valid configuration, resolved symbol names, and active `Error` severity |
| `BFI001` | `U-10`, `U-17` | Active across all 10 SQL projects (`0` exceptions) | Raw persistence executor (`NpgsqlCommand`, `DbCommand`, EF raw SQL) outside its declared table owner | Typed conditional command on the owning store |
| `BFI002` | `U-11` | **Activated** (was `implemented: false`) | Commit, rollback, native transaction extraction, or authority conversion (`CellTransaction` ↔ `DirectoryTransaction`) by an enlisted participant | Stage through the enlisted view and return to transaction owner |
| `BFI003` | `U-11` | **Activated** (was `implemented: false`) | Outbox/wake publication, target gate opening, or external dispatch without a post-commit receipt (`CommitReceipt`, `CommittedMoveReceipt`) | Durable intent or receipt-consuming publisher |
| `BFI004` | `U-13`, `U-17` | Active & widened across Ring 1 | Primitive (`string`, `Guid`, `int`, `long`) or `default` domain identity at any store/kernel boundary, or lossy 32-bit `int` millisecond narrowing (`(int)ts.TotalMilliseconds`, `int.MaxValue` clamping) on `TimeSpan`/deadline values | Validated domain identity value type and unclamped `TimeSpan` / 64-bit `LogicalDuration` |
| `BFI005` | `U-16` | Active across all 5 compiler/planner/ontology projects | Ambient wall clock, `Stopwatch`, `Guid.NewGuid`, or `Random` in deterministic planning, lowering, evaluation, or canonical hashing | Recorded logical facts or designated domain clock |
| `BFI006` | `U-14` | **Activated** (was `implemented: false`) | Capacity-consuming execution, direct lane dispatch, or bounded writer call without a pool-matched `SlotReservation` or admission receipt | Reservation-taking executor or owner-internal transition |
| `BFI007` | `U-12` | Active across workflow, schedule, and delivery positions | Durable nonterminal position or successor lacking committed evidence, startup/periodic discovery, or revision-bound recovery | Complete `[DurablePosition]` and `[DurableSuccessorMatrix]` bindings |
| `BFI008` | `U-18` | **Activated & widened** (was `implemented: false`) | `Task.Run`, fire-and-forget task discard, `Timer`, `PeriodicTimer`, non-isolated batch drain loops outside `TrackedLoopOwner` / `BatchDrainRunner`, or discard-only `_ = ex;` catch blocks in Ring 1 IO/background paths | `TrackedLoopOwner` / `BatchDrainRunner.ForEachIsolatedAsync` with structured `ILogger` operation-ID emission |
| `BFI009` | `U-19` | Active across Rings 1–3 | Discard `_`, `default:`, empty property pattern `{}`, or constant-true `when` guard over a `[ClosedOutcome]` type | Exhaustive `.Match(...)` or total case arms with at most a throwing unnamed-enum guard |
| `BFI010` | `U-15` | **Activated** (was `implemented: false`) | Provider, host, or `[WorkflowVerb]` implementation missing a declared capability member, unique mapping, or independent oracle test binding | Complete capability interface implementation and cross-product test binding |
| `BFI011` | `U-14`, `U-18` | **New** | Un-`using`ed `SlotReservation`/`[MustScopeResource]` return value, or lexical nested `OpenConnectionAsync` while holding a pooled connection | `using var reservation = ...` (or immediate transfer) and single-connection scope passing |
| `BFI012` | `U-15`, `U-19` | **New** | Raw `ReadFromJsonAsync`, `Request.Body` deserialization, `new HttpRequestMessage`, or `new HttpClient` outside `BoundedIngress` and `Http2RelayClient` | `BoundedIngress.ReadAsync<T>` and `Http2RelayClient` |
| `BFI013` | `DR-19` | **New** (Ring 2 test projects) | `Task.Delay` without `FakeTimeProvider`, `.Wait()`/`.Result`/`.GetAwaiter().GetResult()`, raw `.Zip`, silent DB/Docker test skips, or raw `CREATE DATABASE`/`Process.Start`/`WebApplication.StartAsync` | `DeterministicLatch`, `await`, `StrictSequenceAssert`, mandatory fixtures, and `AsyncResourceStack` |
| `BFI014` | `U-8`, `U-9` | **New** (Rings 1–3) | Unexplained postfix `!` null-forgiving operator during C# compilation | Pattern match / null guard, or adjacent rationale comment satisfying repository policy |
| `BFI015` | `U-19` | **New** (Ring 1) | Store/planner/ingress multi-case outcome lacking `[ClosedOutcome]`, or `[CanonicalTransition]` record with optional `{ init; }` routing/evidence fields | `[ClosedOutcome]` sum type and required primary-constructor parameters |
| `BFI016` | `U-17` | **New** (Ring 1 stores) | Content-checked replayable store command accepting bare `string`/`Guid` key or returning a truncated replay receipt type | `ContentCheckedOperation<TDecision>` with unified `TDecision` receipt storage |
| `BFI017` | `U-10`, `U-15` | **New** (Ring 1 HTTP hosts/SDKs) | Raw `EndpointRouteBuilderExtensions.MapGet/MapPost/MapPut/MapDelete/MapMethods` outside typed authenticated route builders | `MapPeerAuthenticatedPost`, `MapWorkerAuthenticatedPost`, `MapOperatorRoute`, or `MapExplicitlyPublicHealth` |
| `BFI018` | `U-10`, `U-16` | **New** (Ring 1) | Split `TryGetValue` + single-key `Remove`/`TryRemove` on concurrent maps, cross-thread boolean dirty/wake flags, or unordered `.First`/`.FirstOrDefault`/first-match `foreach` tie-breaking over `Dictionary`/`HashSet`/`ConcurrentDictionary` | Value-comparing `TryRemove(KeyValuePair.Create(k, expected))`, `MonotonicWakeSignal`, `EpochStampedCache`, and explicit `MaxBy`/`MinBy`/`OrderBy` keys |

### 5.2 TypeScript (`BFT`) and PostgreSQL (`PG`) static gates

| Id | Surface | Enforced by | Failure mode eliminated by construction |
| --- | --- | --- | --- |
| `BFT001` | `contracts/sdk/src/**` | `tools/conventions/bifrost-ts-rules.mjs` via `conventions:check` | Raw `Http2Stream` chunk buffering without `maxInboundBytes` (`#125`) or UTF-8 decoding without `StringDecoder` (`#126`) |
| `BFT002` | `contracts/sdk/src/**` | `tools/conventions/bifrost-ts-rules.mjs` via `conventions:check` | Executing `job.run`, `effect`, or `memo` callbacks outside `AttemptController.runFenced` before/after `await` (`#127`, `#128`) |
| `BFT003` | `contracts/sdk/src/**` | `tools/conventions/bifrost-ts-rules.mjs` via `conventions:check` | Attaching persistent event listeners to pooled `ClientHttp2Session` instances without `AbortSignal` / disposer cleanup (`#140`) |
| `BFT004` | `contracts/sdk/src/**` | `tools/conventions/bifrost-ts-rules.mjs` via `conventions:check` | Raw `for await (... of stream)` destroying `ServerHttp2Stream`, un-drained `413`/refused streams, unguarded response serialization, or `respond(500)` after `headersSent` (`#647`) |
| `PG001` | `Bifrost.Schema` + inline SQL (`pg_proc`) | `PlPgSqlProtocolChecksTests` | Sampling `clock_timestamp()` / `now()` or computing eligibility counts before `FOR [NO KEY] UPDATE` (`#87`, `#90`, `#91`, `#101`, `#107`, `#645-I5`) |
| `PG002` | `Bifrost.Schema` + Ring 1 SQL callers | `PlPgSqlProtocolChecksTests` | Positional `$1..$N` count or PostgreSQL type mismatch between `pg_proc` and C# `NpgsqlCommand` parameter binders (`08P01`) |
| `PG003` | `pg_proc` + `scripts/ci/lock-wait-cases.tsv` | `LockWaitGateTests` | Adding a lease-checking SQL write without a live lock-wait test and broken control (`U-10`, `DR-17`) |
| `PG004` | `pg_class` / `pg_proc` + `scripts/ci/replay-cases.tsv` | `ReplayGateTests` | Adding an idempotency/receipt table or function without 3-way replay conformance (`exact`, `conflicting`, `concurrent first-insert`) |
| `PG005` | `bifrost_server` + `bifrost_allocation` tables | `PlPgSqlProtocolChecksTests` + store suites | Materialized counter drift (`pool_count`, `tenant_count`, `carrier_count`) or `Pool`/`PerTenant` ceiling bypass across lane and recovery claims (`#646-I2`, `#646-I14`, `#646-I15`) |
| `PG006` | `pg_proc.proconfig` across `bifrost_*` | `PlPgSqlProtocolChecksTests` | Missing `SET search_path` or missing `SET plan_cache_mode = force_custom_plan` on variable-cardinality / skew-sensitive batch cursor functions (`#645-I10`) |
| `PG007` | `docs/operations/*.json` + `bifrost_*` | `PlPgSqlProtocolChecksTests` + alert suite | Operational alert SQL reading child tables (`workflow_timer`, `workflow_approval`, `workflow_slot`) without joining current `(generation, revision, status)` on `workflow_run` (`#647`) |

---

## 6. Requirements

Each requirement states its **Construction**, **Compilation**, and **Conformance** answers (`DR-16` completion rule).

### DR-20: Closed-world repository enrollment and bidirectional exact-equivalence ratchets
- **Construction** — Shared MSBuild targets (`Directory.Build.targets`) load `Bifrost.Analyzers` across Rings 1, 2, and 3; `package.json` `test` scripts and `scripts/ci/conventions.sh` invoke `conventions:check`; `StoreDefinition` and `docs/operations/*.json` register every PostgreSQL object and operational query; every allowlist and manifest asserts bidirectional exact set equality (`missing == 0 && stale == 0`).
- **Compilation** — `BFI000` rejects missing additional files, unresolved `scopes.json` symbol names, severity downgrades, or blanket `#pragma warning disable` in any ring; `oxlint`/`tsrs`/`oxfmt` + `BFT001`–`BFT004` fail `npm test` on violations.
- **Conformance** — `RepositoryEnrollmentInventoryTests`, `TypeScriptEnrollmentInventoryTests`, and `PlPgSqlProtocolChecksTests` enumerate all 129 `.csproj` files, all tracked JS/TS files, all installed `pg_proc` functions, and all `docs/operations/*.json` queries, each with broken controls injecting both an unclassified target and a stale allowance that must fail.

### DR-21: Zero recorded convention exceptions (`exceptions.json` empty and locked)
- **Construction** — Move every raw SQL command in `ServerWorkflowRuntime*.cs` (`EX-116`–`EX-120`), legacy document-path coordinator files (`EX-009`–`EX-017`), durable subsystems (`EX-018`–`EX-115`), and external Npgsql packages (`EX-001`–`EX-008`) behind classified store owners, tracking both project-scoped and file-scoped entries accurately during burn-down (`#642-I5`).
- **Compilation** — `BFI001`–`BFI018` run with `"exceptions": []` in `eng/conventions/exceptions.json`.
- **Conformance** — `NpgsqlBoundaryInventoryTests.Exceptions_DidNotGrowAgainstTheLastRelease` (`allowNew: false`) locks the empty baseline permanently; adding any `EX-*` entry fails CI.

### DR-22: Linear phase witnesses and crash-resumable decisions for multi-store protocols
- **Construction** — Separate `DirectoryTransaction` from `CellTransaction`; mint private-constructor `SealedBucketWitness`, `CopiedBucketWitness`, `CommittedMoveReceipt`, and `AuthorizedEscrowCertificate` structs only after their owning commit succeeds (or rehydrate from persisted `Decided` rows on crash recovery `#653-I5`, `#647-I5`).
- **Compilation** — `CS1503`/`CS0122` on out-of-order or uncommitted calls, backed by `BFI002` and `BFI003`.
- **Conformance** — Fault injection and cancellation between every phase (`Seal`, `Copy`, `DecideCAS`, `OpenGate`, `Freeze`, `Borrow`, `Resize`) plus TLA+/Lean trace correspondence in `verification/distributed-workflows/verify.py`.

### DR-23: Content-bound replay envelopes, atomic pointer CAS, and complete receipts
- **Construction** — Every content-checked operation accepts `ContentCheckedOperation<TDecision>`, evaluates optimistic preconditions (`ExpectedActivationId`) inside the database pointer lock, and persists the full `TDecision` receipt atomically with its effects.
- **Compilation** — `BFI016` rejects bare idempotency keys and mismatched receipt projections.
- **Conformance** — `PG004` + `scripts/ci/replay-cases.tsv` runs the 3-way replay matrix (`exact`, `1-bit conflict`, `concurrent first-insert`) with broken controls across every receipt table.

### DR-24: PL/pgSQL lock-before-clock, counter conservation, plan discipline, and operational SQL parity
- **Construction** — Every ownership, admission, and escrow function locks target rows in canonical key order (`FOR [NO KEY] UPDATE`) before sampling `clock_timestamp()` once, pins `SET search_path` and `SET plan_cache_mode = force_custom_plan` on skew-sensitive batch functions, and joins current `(generation, revision, status)` on operational alert queries.
- **Compilation** — `PG001` rejects pre-lock clock reads; `PG002` rejects `$1..$N` arity/type drift; `PG006` enforces `pg_proc.proconfig` settings; `PG007` validates `docs/operations/*.json` queries.
- **Conformance** — `PG003` pairs every lease write with `LockWaitHarness` and a broken control; `PG005` verifies exact counter conservation (`pool_count`, `tenant_count`, `carrier_count`) and ceiling enforcement after transitions; `PG007` verifies superseded-generation alert silence.

### DR-25: Canonical transitions, closed domain discriminators, and non-lossy durations
- **Construction** — `[CanonicalTransition]` records require all routing, limit, side-record, and failure-evidence fields in one primary constructor; `RunArtifactOrigin` and `RunScopeKind` replace `"program:"`, `"sub:"`, and `"arm:"` string prefixes as `[ClosedOutcome]` sum types; sleep and wait durations propagate as unclamped `TimeSpan` / 64-bit `LogicalDuration`.
- **Compilation** — `BFI004` rejects 32-bit `int` millisecond narrowing of `TimeSpan`; `BFI009` and `BFI015` reject catch-all switches, un-annotated outcome hierarchies, and optional `{ init; }` transition properties; `BFI010` binds total verb handlers.
- **Conformance** — `WorkflowCapabilityMatrixTests` exercises every `RunArtifactOrigin × RunScopeKind × LeaseForm` arm (including >30-day portable sleeps, published-program approval restarts, and compensable carried effects) against the independent oracle.

### DR-26: RAII capacity conservation and non-reentrant connection scopes
- **Construction** — `SlotReservation` (`readonly struct : IDisposable`) auto-releases unconsumed permits on scope exit or cancellation (`#646-I1`); internal store helpers take `WorkflowConnectionScope` when called under an open connection.
- **Compilation** — `BFI006` requires a reservation at every bounded writer; `BFI011` rejects un-scoped `SlotReservation` / `[MustScopeResource]` values (`FencedReader`) and lexical nested `OpenConnectionAsync` calls.
- **Conformance** — `AsyncLocal<PoolHoldStack>` re-entrancy trap runs across all PostgreSQL suites (with a `MaxPoolSize = 64` broken control), paired with 2-producer 1-slot cancellation/failure conservation tests.

### DR-27: Generation-fenced lifecycle ownership and isolated telemetry-bearing batch drains
- **Construction** — `DurableHostResources`, `TrackedLoopOwner`, and `BatchDrainRunner.ForEachIsolatedAsync` own every timer, listener, relay, outbox, and cursor loop — isolating per-envelope failures (`#647-I6`), advancing cursors past unclaimable rows (`#645-I12`, `#646-I10`), and logging structured operation IDs without payload/secret leakage.
- **Compilation** — `BFI008` rejects `Task.Run`, `Timer`, `PeriodicTimer`, non-isolated drain loops, and discard-only `_ = ex;` catch blocks in Ring 1 IO/background paths.
- **Conformance** — Inject poison envelopes, unclaimable head rows, and mid-callback `StopAsync` across generation replacement; verify subsequent items drain, structured warnings fire, and stale generations cannot mutate state.

### DR-28: Fenced, bounded, and responder-safe TypeScript SDK runtime
- **Construction** — `AttemptController.runFenced` gates `job.run`, `effect`, and `memo` calls across every `await`; `BoundedUtf8StreamReader` uses `stream.iterator({ destroyOnReturn: false })` with `maxInboundBytes` and `StringDecoder`; `Http2Responder` drains refused streams, serializes payloads inside guarded handlers before header commit, and resets post-header failures via `NGHTTP2_INTERNAL_ERROR`; session listeners bind to disposable signals.
- **Compilation** — `BFT001`, `BFT002`, `BFT003`, and `BFT004` run in `conventions:check` alongside strict `tsc`, `oxlint`, and `tsrs`.
- **Conformance** — Node 22 and Node 24 suites inject 1-byte split multi-byte UTF-8 frames, oversized still-uploading `413` streams, post-header handler errors, pre-aborted signals, mid-`await` `409` lease losses, and repeated session turnovers.

### DR-29: Authenticated route builders, key-ring startup totality, and single-chokepoint HTTP/2 in .NET
- **Construction** — Typed route builders (`MapPeerAuthenticatedPost`, `MapWorkerAuthenticatedPost`, `MapOperatorRoute`, `MapExplicitlyPublicHealth`) enforce peer/worker HMAC + `X-Bifrost-Key-Id` rings and `SingleTenant` isolation before handler execution without eager key resolution during `Map*`; `IValidateOptions<T>` enforces key-ring totality at `StartAsync()`; `BoundedIngress.ReadAsync<T>` and `Http2RelayClient` own ingress deserialization and HTTP/2 egress.
- **Compilation** — `BFI012` rejects raw `ReadFromJsonAsync`, `new HttpRequestMessage`, and `new HttpClient`; `BFI017` rejects raw `endpoints.Map*` outside the typed authenticated route builders.
- **Conformance** — `ServerIngressFuzzTests` asserts zero `500`s on malformed wire input; `ServerEndpointSecurityTests` reflects 100% of `EndpointDataSource` endpoints and asserts `401`/`403` on unsigned, bad-MAC, unknown-key-ID, and cross-tenant requests; `OptionsValidationTotalityTests` verifies every half-configured key-ring state fails `StartAsync()`.

### DR-30: Property-based differential verification for compilers, codecs, migrations, and cost bounds
- **Construction** — Keep `SerializedContractWalker`, `SerializerContractValidation`, `CanonicalGraphJson`, `CheckedInlineExpression`, and `PortableCostModel` deterministic (`BFI005`) over shared primitive codecs, validating every format-4 artifact before emission and checking AST node caps before quadratic size analysis.
- **Compilation** — `BFI005` and `BFI009` enforce deterministic inputs and total AST node matching.
- **Conformance** — 1,000-seed property-based differential fuzzers compare inferred JSON Schema against live `System.Text.Json` output (covering `[Flags]` / `ulong` enums, converter precedence, and branch-shape merges), portable expressions and source→target migrations against compiled C# delegates, and adversarial oversized ASTs against $O(\text{limit})$ cost-model rejection.

### DR-31: Compile-time test determinism, teardown, and `!` discipline
- **Construction** — `AsyncResourceStack`, `DeterministicLatch`, `RunScopedExchangeCounter`, and `StrictSequenceAssert` in `tests/Shared/`.
- **Compilation** — Re-enable `VSTHRD002`, `VSTHRD103`, and `CS8604` in `tests/`; activate `BFI013` and `BFI014` across all test and tool compilations.
- **Conformance** — Invalid test fixtures in `Bifrost.Analyzers.Tests` fail compilation for each banned pattern; CI count gates pass under 32-thread background CPU load with zero window flakes.

### DR-32: Lock-free state coordination, epoch-stamped caches, and deterministic map selection
- **Construction** — `MonotonicWakeSignal` replaces boolean dirty/wake flags (`#646-I6`), `EpochStampedCache<TKey, TValue>` prevents post-invalidation stale cache population (`#653-I2`), copy-on-write overlays roll back failed assignments atomically (`#644-I13`), and registry/router lookups order candidates explicitly (`MaxBy(d => d.RegisteredAt)`, `#647-I7`).
- **Compilation** — `BFI018` rejects split `TryGetValue` + single-key `Remove`/`TryRemove` on concurrent maps (`#646-I12`), cross-thread boolean wake flags, and unordered `.First`/`.FirstOrDefault`/first-match `foreach` tie-breaking over hash-based collections.
- **Conformance** — Forced-interleaving unit tests interpose invalidations and overflow publications across reader/drain yield points (`MonotonicWakeSignal`, `EpochStampedCache`, `KernelRecoveryFence`) and permute dictionary insertion orders in `ServerDeploymentRegistry` routing tests.

### Summary of the convention triad across `DR-20` to `DR-32`

| Requirement | Construction | Compilation | Conformance |
| --- | --- | --- | --- |
| `DR-20` | MSBuild Rings 1–3, `conventions:check` wiring, `StoreDefinition`, exact-set ratchets | `BFI000`, `oxlint`/`tsrs`/`oxfmt` | `RepositoryEnrollmentInventoryTests`, `TypeScriptEnrollmentInventoryTests`, `PlPgSqlProtocolChecksTests` |
| `DR-21` | All SQL behind store owners; project + file exception tracking | `BFI001` with `exceptions: []` | `Exceptions_DidNotGrowAgainstTheLastRelease` (`allowNew: false`) |
| `DR-22` | `DirectoryTransaction`, `CellTransaction`, `CommittedMoveReceipt` + `Decided` rehydration | `CS1503`, `BFI002`, `BFI003` | Inter-phase fault/cancel injection + `verify.py` negative mutants |
| `DR-23` | `ContentCheckedOperation<TDecision>`, pointer-lock CAS + full receipt | `BFI016` | `PG004` + 3-way replay matrix over `replay-cases.tsv` |
| `DR-24` | Lock CTE before `clock_timestamp()`, `force_custom_plan`, `(gen, rev)` alert joins | `PG001`, `PG002`, `PG006`, `PG007` | `PG003` (`LockWaitHarness`), `PG005` counter conservation, superseded-gen alert tests |
| `DR-25` | `[CanonicalTransition]`, `RunArtifactOrigin`, `RunScopeKind`, unclamped `TimeSpan` | `BFI004`, `BFI009`, `BFI015`, `BFI010` | `WorkflowCapabilityMatrixTests` (incl. >30d sleeps & carried compensations) |
| `DR-26` | `SlotReservation : IDisposable`, `WorkflowConnectionScope` | `BFI006`, `BFI011` | `AsyncLocal` pool-reentrancy detector + 1-slot cancellation race suite |
| `DR-27` | `DurableHostResources`, `TrackedLoopOwner`, `BatchDrainRunner` | `BFI008` (incl. discard-catch ban) | Poison-envelope isolation, cursor paging & generation drain suite |
| `DR-28` | `AttemptController.runFenced`, `BoundedUtf8StreamReader`, `Http2Responder` | `BFT001`–`BFT004` | Node 22 & 24 chunk, `413` drain, post-header reset, abort & `409` tests |
| `DR-29` | Authenticated `Map*` builders, `IValidateOptions`, `BoundedIngress`, `Http2RelayClient` | `BFI012`, `BFI017` | `ServerIngressFuzzTests`, `ServerEndpointSecurityTests`, `OptionsValidationTotalityTests` |
| `DR-30` | Deterministic schema/expression/cost rules + format-4 pre-emit check | `BFI005`, `BFI009` | 1,000-seed STJ, migration & $O(\text{limit})$ cost-model differential fuzzers |
| `DR-31` | `AsyncResourceStack`, `DeterministicLatch`, `StrictSequenceAssert` | `BFI013`, `BFI014`, `VSTHRD002`/`103`, `CS8604` | `AnalyzerWiringTests` across Rings 1–3 + loaded count gates |
| `DR-32` | `MonotonicWakeSignal`, `EpochStampedCache`, copy-on-write overlays | `BFI018` | Interleaved wake/cache/fence race tests + permuted-order routing tests |

---

## 7. Performance and build-time bounds

Structural safety may never trade away runtime optimality or CI feedback speed:

1. **Zero hot-path allocation and round-trip overhead:**
   - Every linear phase witness (`SealedBucketWitness`, `CopiedBucketWitness`, `CommittedMoveReceipt`), domain identity, replay envelope (`ContentCheckedOperation<T>`), `MonotonicWakeSignal` observation token, and `SlotReservation` is a `readonly struct` or `readonly record struct` passed by value (or `in` reference where > 24 bytes), and `EpochStampedCache` uses lock-free `Interlocked` epoch reads on hits.
   - Paired ABBA `ab.py` benchmarks (`emb:2048`, `srv:2048`, `srvdrain:20000`, `drain:hosted:Fifo:2048`) and DR-15 count/WAL/HOT-update gates (`>= 0.99` HOT ratio, `<= 0.20` statements/run batched) remain mandatory promotion gates on every runtime-touching layer.
   - The `AsyncLocal<PoolHoldStack>` pool-reentrancy detector is compiled out or gated behind `PoolDiagnosticsOptions.TrackReentrancy` (default `false` in production `Release`, `true` in all test hosts) so steady-state `NpgsqlDataSource.OpenConnectionAsync` pays zero `AsyncLocal` write cost in production.
2. **Analyzer and CI budget:**
   - All 19 `BFI` rules (`BFI000`–`BFI018`) share one `CompilationStartAction` symbol cache inside [`eng/Bifrost.Analyzers/`](../../eng/Bifrost.Analyzers) (O(1) `INamedTypeSymbol` resolution per compilation, zero syntax-tree re-walks).
   - Enrolling Rings 1–3 must keep clean and incremental `dotnet build` overhead within `<= 10%` of the pre-wave-2 baseline on a quiet host.
   - All new gates (`RepositoryEnrollmentInventoryTests`, `TypeScriptEnrollmentInventoryTests`, `PlPgSqlProtocolChecksTests`, `SerializerAndExpressionDifferentialTests`, `ServerIngressFuzzTests`, `ServerEndpointSecurityTests`, `OptionsValidationTotalityTests`, and `conventions:check`) execute inside the existing CI scripts (`scripts/ci/conventions.sh`, `scripts/ci/contracts.sh`, `scripts/ci/coverage.sh`, `scripts/ci/durable-validation.sh`). **Do not edit `.buildkite/pipeline.yml` or add new CI jobs.**

---

## 8. Rollout stack and exception burn-down

Wave 2 ships as a **7-PR stack** after stack `#654` merges, keeping every layer strictly below 135 changed files (under the 150-file repository limit) and independently green under `scripts/ci/local.sh --base <previous-layer>`:

| Layer | Title | Scope and exception burn-down | Active gates added | Est. files |
| --- | --- | --- | --- | ---: |
| **0** | Wire closed-world enrollment, exact-set ratchets, and static catalog gates | Enroll Rings 1–3 in `Directory.Build.targets` (with temporary exact-pinned rule switches until Layer 6), wire `conventions:check` into `package.json` + `scripts/ci/conventions.sh` + `"typescript"` in `repository.json`, implement `BFI011`–`BFI018` (plus widened `BFI000`/`BFI004`/`BFI008`), `BFT001`–`BFT004`, `PG001`–`PG007`, `MonotonicWakeSignal`, `EpochStampedCache`, `AsyncResourceStack`, `RepositoryEnrollmentInventoryTests`, and `TypeScriptEnrollmentInventoryTests` | `PG001`, `PG002`, `PG006`, `PG007`, `conventions:check`, exact-equivalence & fail-closed broken controls | ~90 |
| **1** | Close `v4.2.0` workflow-path exceptions and harden server/SDK boundaries | Move remaining `ServerWorkflowRuntime*.cs` SQL into `WorkflowKernel` and server stores (**removes `EX-116`–`EX-120`**); finish remaining document-path migrations and delete `DurableCoordinator*.cs` document remnants (**removes `EX-009`–`EX-017`**); introduce `[CanonicalTransition]` `ServerTransition`, `[ClosedOutcome]` `RunArtifactOrigin` & `RunScopeKind`, typed authenticated `Map*` route builders, `IValidateOptions` key-ring validators, `BoundedIngress`, `Http2RelayClient`, and TS `runFenced` + `BoundedUtf8StreamReader` + `Http2Responder` | `BFI004` (durations), `BFI012`, `BFI015`, `BFI017`, `BFI018`, `BFT001`–`BFT004`, `ServerIngressFuzzTests`, `ServerEndpointSecurityTests`, `OptionsValidationTotalityTests`; **0 `4.2.0` exceptions remain** | ~134 |
| **2** | Enforce linear phase witnesses, content-bound replays, and transaction adapters | Add `DirectoryTransaction`/`CellTransaction`, `CommittedMoveReceipt` (with `Decided` crash-resume rehydration), and `ContentCheckedOperation<T>` across bucket moves, escrow, program activation, review migration, and waits; convert `Bifrost.Durable.EntityFrameworkCore`, `Bifrost.Durable.Wolverine`, and `Bifrost.Durable.RabbitMQ` (**removes `EX-002`, `EX-006`, `EX-007`**) | `BFI002`, `BFI003`, `BFI016`, `PG004` + `replay-cases.tsv` 3-way matrix | ~95 |
| **3** | Enforce RAII capacity conservation, SQL counter oracles, and allocator/effect/recovery stores | Replace `out object?` with `SlotReservation : IDisposable`; adopt `MonotonicWakeSignal` and `EpochStampedCache` across kernel/allocator queues; convert `PostgresAllocator*`, `WorkflowEffectJournal*`, `RecoveryPostgresSnapshot*`, and `WorkflowHistory*` (**removes `EX-018`–`EX-090`, `EX-110`–`EX-115`**); convert `Bifrost.Infrastructure` and `Bifrost.Caching.Fusion` | `BFI006`, `BFI011`, `PG003` lock-wait completeness, `PG005` SQL counter conservation oracle | ~128 |
| **4** | Enforce generation-fenced lifecycles and isolated drains across schedules, supervisors, and runners | Route relay, outbox, and cursor loops through `BatchDrainRunner.ForEachIsolatedAsync`; convert `PostgresWorkflowScheduleJournal*`, `Bifrost.Quartz`, `SupervisorStore*`, `WorkerRunner*`, and `Bifrost.Durable.Redis` (**removes `EX-005`, `EX-091`–`EX-109`**); move remaining loops in `WorkerRunner.Docker` and `WorkerRunner.Hosting` under `TrackedLoopOwner` | `BFI008` (incl. discard-only catch ban) across all Ring 1 & Ring 3 projects + poison-isolation & drain suite | ~112 |
| **5** | Convert agents, ontology, and schema tooling; activate `BFI010` and expanded differential fuzzers | Convert `Bifrost.Agents.AgentFramework.Npgsql`, `Bifrost.Ontology.Npgsql`, `Bifrost.Schema`, and `Bifrost.Schema.Tool` (**removes `EX-001`, `EX-003`, `EX-004`, `EX-008` — `exceptions.json` reaches `0` entries**); activate `BFI010` cross-product host/provider matrix and 1,000-seed `SerializerAndExpressionDifferentialTests` (incl. `[Flags]`/`ulong`, source-schema migrations, format-4 self-validation, and $O(\text{limit})$ cost-model bounds) | `BFI010`, `exceptions.json == []` locked permanently, STJ/CLR/cost-model differential fuzzers | ~108 |
| **6** | Burn down test-ring debt and lock `BFI013`/`BFI014` across all non-product rings | Remove `VSTHRD002`, `VSTHRD103`, and `CS8604` from test `<NoWarn>`; replace remaining `Task.Delay` waits, sync-over-async blocks, raw DB/process/app teardowns, unchecked `.Zip` calls, and unexplained `!` operators across all 42 test projects and 30 tool/sample/benchmark projects | `BFI013` and `BFI014` active globally across Rings 1–3; `RunScopedExchangeCounter` eliminates count-gate window noise | ~120 |

### Exit criteria for wave 2

1. `eng/conventions/exceptions.json` contains `"exceptions": []`, and `NpgsqlBoundaryInventoryTests` rejects any new entry.
2. `RepositoryEnrollmentInventoryTests` accounts for 100% of `.csproj` files (`108` directly running `Bifrost.Analyzers` with `BFI000` active, `14` template payloads built under analyzer rules in `Bifrost.Templates.Tests`, `1` pack-only template container, and `6` exact-set-pinned structural exclusions), and every temporary allowlist or `scopes.json` binding asserts bidirectional exact set equality (`missing == 0 && stale == 0`).
3. `TypeScriptEnrollmentInventoryTests` accounts for 100% of tracked JS/TS files, and `conventions:check` (`oxlint`, `tsrs`, `oxfmt`, `BFT001`–`BFT004`) runs in `npm test`, `scripts/ci/conventions.sh`, and `scripts/ci/contracts.sh`.
4. `PlPgSqlProtocolChecksTests` validates `PG001`–`PG007` across 100% of `pg_proc` functions in all 8 `bifrost_*` schemas and 100% of operational queries in `docs/operations/*.json`, pairing every lease check with `lock-wait-cases.tsv`, every receipt store with `replay-cases.tsv`, and every materialized counter table with `PG005`.
5. `ServerIngressFuzzTests`, `ServerEndpointSecurityTests`, and `OptionsValidationTotalityTests` verify 100% of mapped HTTP/2 endpoints and transport key-ring configurations.
6. All 19 `BFI` rules (`BFI000`–`BFI018`), 4 `BFT` rules (`BFT001`–`BFT004`), and 7 `PG` checks (`PG001`–`PG007`) have passing valid fixtures and failing broken-control fixtures, while clean/incremental build times remain within `<= 10%` of baseline and paired ABBA `ab.py` runtime benchmarks meet all v4.2.0 throughput, p99, WAL, and HOT-update bounds.
