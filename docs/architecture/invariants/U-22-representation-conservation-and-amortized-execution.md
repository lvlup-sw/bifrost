# U-22: Representation conservation and amortized execution

Hot-path workflow data crosses each boundary once in its canonical UTF-8 or typed representation, topology and digests are precomputed once at compile or load time, and PostgreSQL OLTP mutations amortize shared contention rows in set-based batches under generic plans. Violations are closed by construction through Roslyn analyzers (`BFI005`, `BFI021`, `BFI022`, `BFI028`–`BFI031`, `BFI036`) and SQL protocol gates (`PG006`, `PG014`–`PG016`), with zero entries in `eng/conventions/exceptions.json`.

Source: the v4.2.0-rc2 runtime and PostgreSQL kernel profiling campaign of December 2026 and the January 2027 caching hot-path profiling campaign, which traced CPU, GC allocation, L1 clone overhead, and WAL/Redis IOPS across kernel, caching, and execution failure classes. Rule family: tightened `BFI005`, `BFI021`, `BFI022`, `BFI028`, new `BFI029`–`BFI031`, `BFI036`, and SQL gates `PG006`, `PG014`–`PG016`.

## Owner

- **Representation and precomputed topology:** `src/Bifrost/`, `src/Bifrost.Durable/`, `src/Bifrost.Server/`, `src/Bifrost.Infrastructure/`, `src/Bifrost.Caching.Fusion/`, `src/Bifrost.Generators/`, and `src/Shared/Collections/EnumMap.cs`.
- **PostgreSQL kernel amortization:** `src/Bifrost.Schema/` (`Workflow/Migrations` and `Allocator/Migrations`) and `src/Bifrost.Durable/Workflow/Kernel/`.
- **Enforcement:** `eng/Bifrost.Analyzers/` (`BFI005`, `BFI021`, `BFI022`, `BFI028`–`BFI031`, `BFI036`) and `tests/Bifrost.Architecture.Tests/` (`DeterministicChecksTests`, `PlPgSqlProtocolChecksTests`).

## Three answers

- **Construction** — Carry validated UTF-8 bytes (`DetachedJson` / `ReadOnlyMemory<byte>` / `bytea` / `text COLLATE "C"`), sealed `[ImmutableObject(true)]` `HybridCache` L1 reference records, and live typed `TState` across fused steps without intermediate UTF-16 string, `Encoding.UTF8.GetBytes`, `SerializeToUtf8Bytes`, or per-hit defensive binary-clone round-trips. Precompute `FrozenDictionary` tables, `ConditionalWeakTable<Type, FrozenDictionary<...>>` type maps, `EnumMap<TEnum, TValue>` arrays, `JsonEncodedText` tables, and contract-scoped digests once. Group hot PostgreSQL mutations through `GroupCommitLane<TIn, TOut>` and `UNNEST` batch functions that aggregate shared pool and barrier deltas once per distinct key.
- **Compilation** — Tightened `BFI005`, `BFI021`, `BFI022`, `BFI028` and new `BFI029`–`BFI031` and `BFI036` report representation churn, mutable or unsealed `HybridCache` reference payloads, unowned `DisableUnderlyingData | DisableLocalCacheWrite` read-only probe flags, ad-hoc identifier loops, `ImmutableDictionary` / enum-`Dictionary` cloning on hot paths, unconditional yields, hot `private async Task<T>` helpers, unguarded `Activity.SetTag` boxing, and string-comparing digest checks as build errors.
- **Conformance** — `PG006` and `PG014`–`PG016` scan every active PostgreSQL function and trigger in chronological migration order, `DeterministicChecksTests` runs Checks `22.1`–`22.5`, and `SerializationBoundaryConservationTests` verifies end-to-end conversion and parse budgets.

## Enforcement scope

- **Ring 1 (`src/`)** — `BFI005` is active across `Bifrost`, `Bifrost.Infrastructure`, `Bifrost.Durable`, and `Bifrost.Server` (auto-classifying `IWorkflowBudget`, `IResourceBudget`, and `[CanonicalTransition]` types as deterministic). `BFI021`, `BFI022`, `BFI028`, `BFI029`, `BFI030`, `BFI031`, and `BFI036` are active as build errors with exact owner lists in `eng/Bifrost.Analyzers/scopes.json`.
- **PostgreSQL schema (`src/Bifrost.Schema/`)** — `PG006`, `PG014`, `PG015`, and `PG016` evaluate the live schema obtained by replaying `Workflow/Migrations` and `Allocator/Migrations` in chronological order, honoring `CREATE OR REPLACE FUNCTION`, `ALTER FUNCTION`, `DROP FUNCTION`, `CREATE TRIGGER`, and `DROP TRIGGER`.
- **Exceptions** — [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) remains empty (`allowNew: false`).

## Rationale

Repeated UTF-16/JSONB serialization, per-hit L1 defensive binary cloning on `HybridCache` reference types missing `[ImmutableObject(true)]`, L1-bypassing `DisableLocalCacheWrite` read-only L2 probes, per-call reflection or graph walks, unbatched single-row PostgreSQL calls, per-row trigger firings on unchanged status columns, and `force_custom_plan` replanning on high-frequency OLTP functions multiply CPU, GC pressure, lock contention, Redis IOPS, and WAL volume without changing semantics. Fixing a single hot path once leaves the codebase open to silent regressions. Encoding each failure class as a compiler diagnostic or SQL schema gate ensures that representation conservation and batch amortization remain invariant properties of the build.

## Rule family

| Rule | Enforces | Canonical owners / entry points |
|---|---|---|
| `BFI005` (tightened) | No ambient time or entropy in `IWorkflowBudget`, `IResourceBudget`, `[CanonicalTransition]`, or declared deterministic types across `Bifrost`, `Bifrost.Infrastructure`, `Bifrost.Durable`, and `Bifrost.Server` | Explicit `TimeProvider`, recorded inputs, monotonic `RunScopedSequence` |
| `BFI021` (tightened) | No `[ThreadStatic]` or `ThreadLocal<T>` memoization fields outside `threadScratchOwners`; no `AddStackExchangeRedisCache`; no `JsonSerializer.SerializeToUtf8Bytes` feeding SHA-256 digests; no unbounded static `ConcurrentDictionary` type/string caches outside `staticMapOwners` in Ring 1 | `PooledJsonWriterScope` + `Utf8Sha256`, `BoundedCache`, `ConditionalWeakTable<Type, ...>`, `AddBifrostFusionCache` |
| `BFI022` (tightened) | Zero `Utf8JsonReader.GetString()` on property names in `zeroAllocTargets`; no Ring 1 UTF-16 `JsonDocument.Parse(string)` / `DetachedJson.ParseElement(string)` or `Encoding.UTF8.GetBytes`->JSON reader/parser outside `utf16ParseOwners`; no raw-JSON extract + re-parse in the same callable | `DetachedJson`, `PooledJsonWriterScope`, `ValueByteBuffer`, `CanonicalJsonDigest`, `PortableFrame` |
| `BFI028` (hardened) | No unbatched single-row persistence reachable from configured `hotRoots` and no unscoped batch fences | `GroupCommitLane<TIn, TOut>`, `PooledUnnestBatch`, `EnterFenceAsync(ct, tenants, scopes)` |
| `BFI029` | No ad-hoc char-by-char identifier validation loops outside `PortableIdentity`; no `ImmutableDictionary<,>` fields in compilation/continuation types; no `new Dictionary<TEnum, TValue>(...)` cloning in `record` `With*` methods for closed enums ($\le 16$ members) | `PortableIdentity`, `FrozenDictionary<,>`, `EnumMap<TEnum, TValue>` |
| `BFI030` | No `ConfigureAwaitOptions.ForceYielding` or `Task.Yield()` outside scheduler/sleep owners; no `private async Task<T>` helpers in configured hot runner/kernel types; no unguarded value-type boxing in `Activity.SetTag` | `ValueTask<T>`, `private static` sync helpers, `if (activity is { IsAllDataRequested: true })` |
| `BFI031` | No string equality comparison over `CanonicalJsonDigest.ComputeHex` / `CanonicalGraphJson.ComputeDigest`; no re-validation of members of `WorkflowRunIdentity`, `VersionedKey`, or `OperationKey` through `PortableIdentity.RequireIdentifier` or `new OperationKey(string)` | `CanonicalJsonDigest.MatchesHex`, `Manifest.HasContractScopedDigest`, typed identity accessors |
| `BFI036` | Every closed concrete reference type (other than `string`) cached in `HybridCache.GetOrCreateAsync` / `SetAsync` is `sealed` and decorated with `[ImmutableObject(true)]`; `HybridCacheEntryFlags.DisableUnderlyingData | DisableLocalCacheWrite` is forbidden outside `dualL1Owners` | Sealed `[ImmutableObject(true)]` cache records (`ImmutableCacheBytes`, `AgentBelief`, etc.) and L1-populating read-only L2 probe options |
| `PG006` (rewired) | Every active PL/pgSQL function in `Workflow/Migrations` and `Allocator/Migrations` pins `enable_seqscan = off`, `jit = off`, and explicit `plan_cache_mode` (`force_generic_plan`, `MATERIALIZED` `unnest` CTEs, and index-pinned `workflow_run` lookups on hot OLTP functions) | Migration `#24` and subsequent schema migrations |
| `PG014` | Every active `FOR EACH ROW` `UPDATE` trigger on hot runtime tables carries a SQL-level `WHEN (... IS DISTINCT FROM ...)` guard | Split `AFTER INSERT` / guarded `AFTER UPDATE` triggers |
| `PG015` | Zero `::jsonb`, `jsonb_build_object`, or `jsonb_agg` in active write-path PL/pgSQL functions on `bifrost_server` and `bifrost_allocation.work_result`/`visit_record` | UTF-8 `text COLLATE "C"` / `bytea` storage and tabular `RETURN QUERY` rows |
| `PG016` | Active PL/pgSQL functions that lock or update shared contention tables (`pool`, `pool_tenant_active`, `workflow_pool*_pending_count`, `workflow_join_barrier`) take array `unnest` batch inputs and aggregate deltas with `GROUP BY` | Set-based `*_batch_v1` / `*_v2` kernel functions |

## Acceptance questions

- Does a new execution or server path parse or serialize the same JSON payload more than once?
- Does every closed reference type stored in `HybridCache` carry `sealed` and `[ImmutableObject(true)]`, and do non-dual-L1 read-only L2 probes populate L1 on hits?
- Does a new hot-path lookup use `FrozenDictionary` or `EnumMap` instead of rebuilding or traversing `ImmutableDictionary` / `Dictionary<TEnum, TValue>`?
- Does a new PostgreSQL OLTP mutation flow through `GroupCommitLane<TIn, TOut>` and a `force_generic_plan` `UNNEST` batch function that aggregates shared pool or join-barrier deltas once per distinct key?
- Does every new `FOR EACH ROW` `UPDATE` trigger on a hot table carry a `WHEN (... IS DISTINCT FROM ...)` guard?
- Does any hot write-path SQL function reintroduce `::jsonb`, `jsonb_build_object`, `jsonb_agg`, or `CREATE TEMP TABLE`?

## Repo-grounded checks

- `eng/Bifrost.Analyzers/BfiCatalog.cs`: `BFI029`–`BFI031` and `BFI036` bound to `U-22`
- `eng/Bifrost.Analyzers/scopes.json`: active blocks for `BFI005`, `BFI021`, `BFI022`, `BFI028`–`BFI031`, `BFI036`
- `tests/Bifrost.Analyzers.Tests/`: unit tests for tightened `BFI005`, `BFI021`, `BFI022`, `BFI028` and new `BFI029`–`BFI031`, `BFI036`
- `tests/Bifrost.Architecture.Tests/PlPgSqlProtocolChecksTests.cs`: `PG006`, `PG014`–`PG016` with broken controls
- `tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs`: Checks `22.1`–`22.5`
- `tests/Bifrost.Services.Tests/SerializationBoundaryConservationTests.cs`: runtime conversion, parse, and property-advance conservation assertions
- [`deterministic-checks.md`](deterministic-checks.md): Checks 22.1 to 22.5

## Severity guide

- **HIGH:** A hot write path reintroduces `::jsonb` / `jsonb_agg` / unbatched shared-row updates, a hot-table `UPDATE` trigger lacks a `WHEN` guard, an analyzer suppression or exception is added, or a digest comparison allocates a hex string instead of using `MatchesHex`.
- **MEDIUM:** A hot execution path adds a redundant JSON parse, UTF-16 parse, `private async Task<T>` helper, unconditional `Task.Yield()`, or unguarded `Activity.SetTag` boxing.
- **LOW:** A new optimization or gate lacks a broken-control or conservation test proving the budget holds.
