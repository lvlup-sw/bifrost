# Optimal FusionCache 2.11.0 Architecture for `Bifrost.Server`

- **Date:** 2027-01-01
- **Status:** Approved design record for implementation after PR Stack #791 merges into `main`
- **Implementation plan:** [`docs/plans/2027-01-01-fusioncache-2-11-server-cutover.md`](../plans/2027-01-01-fusioncache-2-11-server-cutover.md)
- **Governing invariants:** U-1, U-7, U-9, U-10, U-11, U-12, U-13, U-17, U-21 (`BFI019`, `BFI021`), U-22 (`BFI022`, `BFI030`), U-23 (`BFI032`–`BFI034`)

## Physical Regimes

Caching in Bifrost spans three distinct latency and allocation tiers measured in [`docs/architecture/benchmarks/cache-policy/README.md`](../architecture/benchmarks/cache-policy/README.md) and [`docs/designs/2026-12-09-bifrost-state-ownership.md`](2026-12-09-bifrost-state-ownership.md):

| Tier | Canonical Owner | Lookup Latency & Allocation Profile | Scope & Consistency |
| :--- | :--- | :--- | :--- |
| **Tier 0: In-Process Typed L1** | [`BoundedCache`](../../src/Shared/Caching/BoundedCache.cs) (`BitFaster.Caching` LRU / W-TinyLFU) & [`PortableProgramCache`](../../src/Bifrost/Execution/Portable/PortableProgramCache.cs) | `21–101 ns` hit, `0 B` hit allocation, `0` boxing (generic `TKey`/`TValue`), synchronous, live CLR references/structs | Single process; bounded count or byte quota; value-checked `TryRemove(KeyValuePair)` |
| **Tier 1: Distributed L1/L2 + Backplane** | [`AddBifrostFusionCache`](../../src/Bifrost.Caching.Fusion/FusionCacheServiceCollectionExtensions.cs) (`IFusionCache` 2.11.0 via `.AsHybridCache()`) | `~100–250 ns` L1 (`IMemoryCache`), `~0.25–1.0 ms` RESP L2 (`~200k ops/s`/mux), pooled `IBufferDistributedCache` L2 I/O | Multi-replica shared L2, pub/sub L1 invalidation backplane, stampede single-flight, optional distributed lock |
| **Tier 2: System of Record** | PostgreSQL store owners (`BFI001`) + `GroupCommitLane` (`U-22`) | `~0.5–1.8 ms` single commit, `0.03` WAL syncs/item batched | Linearizable durability (**U-1**), lease-generation fencing (**U-10**), crash recovery (**U-12**) |

`BoundedCache` and `FusionCache` (`HybridCache`) are orthogonal tiers rather than substitutes. Paying string key formatting, `IMemoryCache` `object` indirection, and L2 serialization for a `60 ns` local hint degrades hot-path throughput (**U-22**); conversely, an isolated `BoundedCache` cannot share content-addressed artifacts across autoscaled replicas or broadcast cross-node invalidations.

---

## 1. End-to-End Dual-Dimension Topology

![Bifrost.Server + FusionCache Dual-Dimension Caching Topology](../images/fusioncache-dual-dimension-topology.svg)

---

## 2. Dimension 1: Optimal External Architecture

### A. HTTP/2 Handler Fleet (`LevelUp.Bifrost.Server.Sdk`)

1. **Keep per-attempt retry & side-effect fencing off Redis:**
   [`RemoteAttemptStepMemoizer`](../../src/Bifrost.Server.Sdk/RemoteAttemptStepMemoizer.cs) performs zero network read RPCs on retry because `Bifrost.Server` hydrates `StepExecuteRequestV1.MemoSnapshot` inline with the step push, and fences new sub-step writes via `POST /bifrost/v1/memos:write` against the signed lease token (**U-10**, **U-17**). Putting FusionCache in front of `RemoteAttemptStepMemoizer` would add latency on happy-path writes and risk serving unfenced zombie outputs.
2. **Use `HybridCache` (`AddBifrostFusionCache`) for cross-run, content-addressed compute:**
   - **Embeddings ([`CachingEmbeddingProvider`](../../src/Bifrost.Ontology.Embeddings/CachingEmbeddingProvider.cs)):** Hot vectors hit `BoundedCache.Lfu` (`Half[]`, `~48 ns` at 4 workers with `CacheMaintenance.ThreadPool`), local bursts coalesce in `_inflight`, and misses read/write `HybridCache` L2 (keyed by `XxHash128(model, dims, NFC(text))`, 7-day L2 TTL, 1-minute `HybridCache` L1 cap).
   - **Pure deterministic sub-computations ([`HybridStepExecutionLedger`](../../src/Bifrost.Infrastructure/ExecutionLedgers/HybridStepExecutionLedger.cs)):** Shares `(stepName, Utf8Sha256(input))` across distinct workflow runs and worker pods.
   - **Split Distributed Locker profiles by miss cost:** `EnableDistributedLocker` adds a Redis lock RTT on every miss (`~380 ms` under contention). Keep `EnableDistributedLocker = false` on the default `HybridCache` (serving embeddings and `<50 ms` lookups), and use a dedicated named `IFusionCache` with `EnableDistributedLocker = true` and `AllowBackgroundDistributedCacheOperations = false` strictly for multi-second deterministic LLM/API syntheses so the winner's L2 write finishes before releasing the lock.
3. **Keep multi-pod mutable counters in PostgreSQL:**
   For multi-replica Thompson-sampling agent selection, use `AddPostgresBeliefStore` instead of [`HybridBeliefStore`](../../src/Bifrost.Infrastructure/Selection/HybridBeliefStore.cs), which is single-node last-writer-wins because `HybridCache` lacks atomic compare-and-swap.

### B. Ephemeral RESP Backend & Shared Multiplexer Plane

- **Pure cache profile:** Deploy Dragonfly 2.1 (`--cache_mode=true --dbfilename=`) or Valkey 8 / Redis 8 (`maxmemory-policy allkeys-lfu`, snapshots disabled). Losing the RESP cluster costs only temporary L2 misses and zero workflow state (**U-1**).
- **Single multiplexer per host, isolated backplane prefixes:** Pass one host-managed connection factory via `BifrostFusionCacheOptions.ConnectionMultiplexerFactory` (and `RedisWakeOptions.ConnectionMultiplexerFactory` when `Bifrost.Durable.Redis` is active on >64-node clusters). Namespace `BackplaneChannelPrefix` per logical fleet (`bifrost:server:{env}` vs. `bifrost:worker:{service}`).

### C. Read-Edge / BFF Coalescing

When external clients or operator UIs poll run status or inspection endpoints at high fan-out, fronting the read facade with FusionCache (`Duration = 100–500 ms`, `EnableFailSafe = false` for run state, `EnableFailSafe = true` for aggregate operator dashboards) collapses stampedes of concurrent identical GETs into a single `Bifrost.Server` query.

---

## 3. Dimension 2: Optimal Internal `Bifrost.Server` Architecture

Every internal `Bifrost.Server` data class maps to one of four strict caching policies:

| Class | Internal `Bifrost.Server` Data | Optimal Substrate | L2 Redis? | `FailSafe` | Invalidation / Safety Rule |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Class A: Fenced OLTP** | Leases, `ServerStepStore` memos, `bifrost_effects` permits, queue claims, operator CAS | **None** (PostgreSQL + `GroupCommitLane` `UNNEST` only) | No | N/A | **U-10 / U-12:** Must take DB lock, check lease/generation, and sample DB clock in one SQL op |
| **Class B: Local Hints & Live CLR State** | `ensuredGenerationScopes`, `knownStartedRuns`, `ensuredAttemptReadiness`, `versionedKeys`, [`PortableProgramCache`](../../src/Bifrost/Execution/Portable/PortableProgramCache.cs) | **[`BoundedCache`](../../src/Shared/Caching/BoundedCache.cs) / Ref-Counted Byte Quota Only** | No | N/A | `20–100 ns` sync hits; compiled CLR delegates cannot serialize; hints are verified by SQL (**U-17**) |
| **Class C: Immutable Digest Artifacts** | Published Format-4 program bytes & schema adapters ([`ProgramDigest`](../../src/Bifrost.Durable/Workflow/Registry/ProgramRegistry.cs)); large U-7 `StateDigest` UTF-8 blobs | **`BoundedCache` / `PortableProgramCache` L1 + Optional `HybridCache` L2 (`ImmutableCacheBytes`)** | **Yes** (raw UTF-8) | **On** (`true`) | Content-addressed by SHA-256: immutable forever, zero invalidation, zero JSON re-parse (**U-22**) |
| **Class D: Mutable Pointers & `:query` Snapshots** | Service activation pointers ([`WorkflowProgramResolver`](../../src/Bifrost.Durable/Workflow/Registry/WorkflowProgramResolver.cs)), deployment catalogs, external `:query` snapshot (`B9`) | **FusionCache L1 + Redis Backplane Invalidation** (`DisableDistributedCache` on high-rate step snapshots) | Pointers: Yes; Hot run cursors: **No** (L1 + Backplane only) | **Off** (`false`) | **U-11 / U-13:** Populate/evict strictly post-commit; `(Generation, Revision)` guard; **never** feed to internal commands |

1. **Class C (Cold Scale-Out Acceleration with Zero Double-L1 Residency):**
   Autoscaled `Bifrost.Server` pods pull published Format-4 program bytes and schema adapters by SHA-256 digest from Redis L2 in `<0.3 ms` instead of hitting PostgreSQL, then compile once into `PortableProgramCache`. Capping `HybridCacheEntryOptions.LocalCacheExpiration` at `1 min` prevents `IMemoryCache` from holding duplicate raw bytes alongside `PortableProgramCache`'s `256 MiB` compiled budget.
2. **Class D.1 (Sub-Millisecond Activation & Deployment Pointer Convergence):**
   Publishing a post-commit `HybridCache.RemoveAsync` on `programs:activate`, `programs:retire`, and `POST /deployments` broadcasts invalidations over FusionCache's pub/sub backplane in `<1 ms`.
3. **Class D.2 (Lock-Free External `:query` Without Step-Loop L2 Write Amplification):**
   - **Strict U-13 / U-17 split:** Internal operator verbs (`Pause`, `Resume`, `Restart`, `Migrate`), wait resolutions, and content-checked start replay (`QueryStartedRunAsync`) must continue calling `ServerWorkflowRuntime.ReadRunAsync` directly against PostgreSQL. Only the external observer route `GET /workflows/{workflowName}/{version:int}:query` reads through the Class D.2 cache (`ObserveWorkflowStateAsync`).
   - **L1 + Backplane (`DisableDistributedCache`):** Keeping `:query` snapshots in FusionCache L1 (`FailSafe = false`, `SkipDistributedCache = true`) with post-commit local update / backplane `RemoveAsync` serves external polls in `<0.1 ms` with zero Redis L2 write amplification on `GroupCommitLane` step commits.

---

## 4. Zero-Allocation Serialization (`FusionCache 2.11.0` + `IBufferDistributedCache` + `MemoryPack`) & Boxing Elimination

![Eliminating Serialization Churn, Base64 Inflation & Boxing with FusionCache 2.11.0](../images/fusioncache-zero-alloc-buffer-pipeline.svg)

### A. Upgrading FusionCache `2.10.0` → `2.11.0` (`IBufferDistributedCache` + `IBufferFusionCacheSerializer`)

`Microsoft.Extensions.Caching.StackExchangeRedis` (`11.0.1` in `Directory.Packages.props`) implements `IBufferDistributedCache`. Upgrading `ZiggyCreatures.FusionCache*` to `2.11.0` activates FusionCache's pooled `ArrayPoolBufferWriter` + ref-counted `BufferWriterLease` pipeline whenever the serializer implements `IBufferFusionCacheSerializer`:
- **L2 Write:** Serializes directly into rented `ArrayPool<byte>` slabs and passes `ReadOnlySequence<byte>` to `IBufferDistributedCache.SetAsync` → StackExchange.Redis socket pipe.
- **L2 Read:** `RedisCache.TryGetAsync(key, IBufferWriter<byte>)` copies the Redis `HGET` lease into FusionCache's pooled writer, and `IBufferFusionCacheSerializer.Deserialize<T>(in ReadOnlySequence<byte>)` hydrates `T` before returning the slabs. Transient `byte[]` and Large Object Heap (`> 85 KB`) allocations drop to zero.

### B. Three-Lane `IBufferFusionCacheSerializer` (Removing the Base64 Trap Without Leaking `MemoryPack`)

With `FusionCacheSystemTextJsonSerializer` alone, caching `byte[]` (as [`CachingEmbeddingProvider`](../../src/Bifrost.Ontology.Embeddings/CachingEmbeddingProvider.cs) and [`InMemoryStepExecutionLedger`](../../src/Bifrost.Infrastructure/ExecutionLedgers/InMemoryStepExecutionLedger.cs) do) wraps `FusionCacheDistributedEntry<byte[]>` in JSON, Base64-encoding the bytes (`+33%` Redis memory/wire inflation + Base64 CPU). Conversely, a global `MemoryPack`-only serializer would fail on unannotated records and violate [`PackageBoundaryInventoryTests.cs`](../../tests/Bifrost.Architecture.Tests/PackageBoundaryInventoryTests.cs) (**U-21**: core `Bifrost`, `Bifrost.Contracts`, `Bifrost.Durable`, and `Bifrost.Server` carry zero `[MemoryPackable]` attributes).

`BifrostBufferFusionCacheSerializer` classifies `T` once per closed generic type (`TypeLane<T>`) and prepends a 1-byte wire tag into the pooled `IBufferWriter<byte>`:
- **Lane A (`0x01` — Raw Binary / Canonical UTF-8 Passthrough):** Matches `FusionCacheDistributedEntry<TBinary>` and direct `TBinary` for `byte[]`, `ReadOnlyMemory<byte>`, `ImmutableArray<byte>`, and `ImmutableCacheBytes`. Writes fixed little-endian metadata (`BinaryPrimitives`) + raw `Span<byte>` payload copy directly into `IBufferWriter<byte>` (`0` Base64, `0` JSON/MemoryPack parsing, **U-22** representation conservation).
- **Lane B (`0x02` — `MemoryPack` over `IBufferWriter<byte>`):** Selected when the unwrapped payload type is supported by `MemoryPack` (recursively verifying generic type arguments and array element types against `MemoryPackFormatterProvider.IsRegistered` so generic containers like `List<UnannotatedRecord>` never false-positive). Delegates to `FusionCacheCysharpMemoryPackSerializer`.
- **Lane C (`0x03` — `Utf8JsonWriter` over `IBufferWriter<byte>`):** Fallback for unannotated records and `Bifrost.Contracts` wire DTOs via `FusionCacheSystemTextJsonSerializer`.

### C. Five Boxing & Hidden Heap Allocation Mitigations

1. **`IMemoryCache` `object` Key/Value Boxing:** Keep value-type keys (`readonly record struct` implementing `IEquatable<TKey>`) and `struct` values in generic [`BoundedCache`](../../src/Shared/Caching/BoundedCache.cs) (`0 B` hit allocation).
2. **`HybridCache` Per-Hit L1 Defensive Cloning:** `byte[]` and unannotated classes are cloned on every `HybridCache` L1 hit. Wrapping raw UTF-8/binary payloads in `public sealed class ImmutableCacheBytes` annotated with `[System.ComponentModel.ImmutableObject(true)]` causes both `FusionHybridCache` (`SkipAutoCloneForImmutableObjects = true`) and `DefaultHybridCache` to share the L1 reference with `0 B` cloning.
3. **Closure Capture & `object` State Boxing:** Pass a `readonly record struct TState` into `GetOrCreateAsync<TState, T>(key, state, static (s, ct) => ...)` (`BFI019` zero-capturing-closure compliance).
4. **Double Key-Prefix `string.Concat` (`"bifrost:bifrost:..."`):** Default `BifrostFusionCacheOptions.CacheKeyPrefix` to `null` (L1 is already isolated via `SizeLimitedMemoryCacheKey`, and `RedisInstanceName = "bifrost:"` writes `RedisKey.WithPrefix` directly to the RESP socket buffer with `0 B` C# string allocation).
5. **Async `Task<T>` State-Machine Boxing (`BFI030`):** Forward `ValueTask<T>` synchronously on L1 hit paths without `async Task<T>` wrappers.

---

## 5. Optimal FusionCache 2.11.0 Settings & Workload Profiles

![Optimal FusionCache 2.11.0 Settings, Workload Profiles & Rollout Plan](../images/fusioncache-optimal-settings-and-plan.svg)

### A. Global Defaults (`BifrostFusionCacheOptions`)

- **`MemoryCacheSizeLimit`:** `10_000` (`entry.Size = 1`, private keyed `IMemoryCache`).
- **`MemoryCacheCompactionPercentage`:** `0.10` (trims 10% instead of `.NET`'s 25% default, cutting synchronous compaction p99 spikes by `2.5×`).
- **`CacheKeyPrefix`:** `null` (`RedisInstanceName = "bifrost:"` + `BackplaneChannelPrefix = "bifrost:{service}"`).
- **`PreferSyncSerialization` / `SkipAutoCloneForImmutableObjects`:** `true` / `true`.
- **`DistributedCacheCircuitBreakerDuration` / `BackplaneCircuitBreakerDuration`:** `2 s` / `2 s` (prevents every miss from waiting on socket timeouts during a Redis outage).
- **`EnableAutoRecovery` / `AutoRecoveryMaxItems` / `AutoRecoveryDelay`:** `true` / `10_000` (bounds memory during prolonged outages) / `2.5 s`.
- **`LocalCacheDuration`:** `null` globally (inherits `DefaultDuration = 15 min`), while two-tier L2 seams cap their own `HybridCache` L1 at `1 min`.
- **`DisableTagging`:** `false` default, exposed as opt-in `true` for hosts that never call `RemoveByTagAsync` (eliminates FusionCache's global `*` tag check on reads).

### B. Key-Prefix Workload Profiles via `DefaultEntryOptionsProvider`

Configuring `FusionCacheOptions.DefaultEntryOptionsProvider` in `AddBifrostFusionCache` gives `HybridCache`-only consumers full per-workload FusionCache semantics:
- **Content-Addressed Immutable Prefixes (`"imm:"`, `"emb:"`, `"step-json:"`, `"step-mp:"`):** `SkipBackplaneNotifications = true`, `IsFailSafeEnabled = true` (`0` wasted cluster-wide pub/sub traffic when populating immutable SHA-256/`XxHash128` entries).
- **Mutable Server Pointer Prefix (`"ptr:"`):** `IsFailSafeEnabled = false`, `DistributedCacheSoftTimeout = Timeout.InfiniteTimeSpan`, `DistributedCacheHardTimeout = 250 ms`, `EnableBackplaneNotifications = true`.
- **External `:query` Run Snapshot Prefix (`"qry:"`):** `IsFailSafeEnabled = false`, `SkipDistributedCache = true`, `MemoryCacheDuration = 10 s`, `JitterMaxDuration = 500 ms`, `EnableBackplaneNotifications = true`.

---

## 6. Impact on the `BoundedCache` Invariant (`U-21`, `U-22`, `U-23`)

![Fenced Commit, Post-Commit Backplane Lifecycle & BoundedCache Decision Tree](../images/fusioncache-commit-query-sequence.svg)

1. **`BFI021` Tightening:** `BoundedBufferAndArrayPoolRule` continues banning raw `new BitFaster.Caching.*` outside `BoundedCache`, and adds a Ring 1 ban on raw `new MemoryCache(...)` and `new FusionCache(...)` outside `Bifrost.Caching.Fusion.FusionCacheServiceCollectionExtensions` so no product project can bypass `MemoryCacheSizeLimit`.
2. **`PackageBoundaryInventoryTests`:** Only `src/Bifrost.Caching.Fusion/Bifrost.Caching.Fusion.csproj` joins `MemoryPackProjects`; `Bifrost.Server` references only `Microsoft.Extensions.Caching.Hybrid`.
3. **`U-23` (`BFI034`):** Zero `Use*Cache` or `Enable*Cache` boolean opt-out flags; distributed behavior activates structurally when `HybridCache` is registered in DI.
4. **Closing Unbounded Dictionaries in `Bifrost.Durable`:** `WorkflowProgramResolver` (`published`, `pointers`, `retirements`) and `ServerProgramPlanner` (`programs`, `owners`) move from unbounded `ConcurrentDictionary` instances to `BoundedCache.Lru`.
