# Implementation Plan: FusionCache 2.11.0 Pooled Buffer Substrate & `Bifrost.Server` Caching Cutover

1 January 2027 · Implementation plan · Baseline: `main` after PR Stack #791 (up to PR #802, `U-22` + `U-23` `BFI032`–`BFI034`) merges · Design record: [`docs/designs/2027-01-01-fusioncache-server-architecture.md`](../designs/2027-01-01-fusioncache-server-architecture.md)

## Overview & Stack Shape

This plan implements the full external and internal FusionCache `2.11.0` architecture across `Bifrost.Caching.Fusion`, `Bifrost.Ontology.Embeddings`, `Bifrost.Infrastructure`, `eng/Bifrost.Analyzers`, `Bifrost.Durable`, and `Bifrost.Server`.

Following [`.agents/skills/write-pr/SKILL.md`](../../.agents/skills/write-pr/SKILL.md) (*fewer, larger PRs to minimize Buildkite cost; split only when a foundation layer must merge first; every PR `<= 150` changed files; docs ship in the code layer they describe*), the entire scope lands as a **2-PR `gh stack`** (~19–22 files per PR):

| Layer | Branch | Base | Scope | Est. Files |
| :---: | :--- | :--- | :--- | :---: |
| **1** | `perf/fusioncache-1-buffer-substrate-and-guard` | `main` | FusionCache `2.11.0` upgrade, `ImmutableCacheBytes`, 3-lane `IBufferFusionCacheSerializer` (`0x01` Binary/UTF-8, `0x02` `MemoryPack`, `0x03` `Utf8JsonWriter`), optimal resilience/compaction/prefix defaults, `DefaultEntryOptionsProvider` key-prefix routing, `MemoryPackProjects` enrollment, `BFI021` raw `MemoryCache`/`FusionCache` construction ban, `PublicAPI.Unshipped.txt`, design/plan/SVG docs, and substrate/analyzer tests | ~22 |
| **2** | `perf/fusioncache-2-server-program-and-query-seams` | `perf/fusioncache-1-buffer-substrate-and-guard` | `U-21` `BoundedCache.Lru` migration of `WorkflowProgramResolver` & `ServerProgramPlanner` dictionaries, `Bifrost.Server` optional `HybridCache?` DI seam for Class C `ProgramDigest`/`AdapterDigest` UTF-8 bytes, Class D.1 post-commit activation & deployment pointer invalidation, and Class D.2 external-only `:query` lock-free snapshot caching (`FailSafe = false`, `SkipDistributedCache = true`, isolated from `ReadRunAsync` per **U-13**/**U-17**), plus server/durable tests & guide docs | ~17 |

---

## Pre-Flight Checklist (Run Before Editing Code)

1. **Confirm PR Stack #791 is on `origin/main`:**
   ```bash
   git fetch origin main
   git log origin/main -n 5 --oneline
   ```
   Verify `BFI032`–`BFI034` (`eng/Bifrost.Analyzers/Rules/OptimalDefaultsRule.cs` and `tests/Bifrost.Architecture.Tests/DefaultConfigurationParityTests.cs`) are present on `origin/main`.
2. **Start Layer 1 from `origin/main` and bring forward the design/plan docs from `origin/plan/fusioncache-2-11-server-cutover`:**
   ```bash
   git checkout -b perf/fusioncache-1-buffer-substrate-and-guard origin/main
   git checkout origin/plan/fusioncache-2-11-server-cutover -- \
     docs/designs/2027-01-01-fusioncache-server-architecture.md \
     docs/plans/2027-01-01-fusioncache-2-11-server-cutover.md \
     docs/images/fusioncache-dual-dimension-topology.svg \
     docs/images/fusioncache-zero-alloc-buffer-pipeline.svg \
     docs/images/fusioncache-commit-query-sequence.svg \
     docs/images/fusioncache-optimal-settings-and-plan.svg
   ```
3. **Remit Governance:** If `remit` is configured in the execution harness, run `remit prepare` before code edits, attach `Remit-Capsule: <digest>` trailers to commits if required by the active capsule, and run `remit settle` before pushing.
4. **Hard Coding Constraints (`AGENTS.md`):**
   - Zero `//` comments inside method/function bodies (`lvlup-policy` strict profile). Put rationale in `///` XML docs on declarations.
   - `BFI019` zero-arrow geometry: max control-flow depth `2` per callable, guard clauses first, no `else` after a jump, no staircase `if`, no tail-wrapping `if`, and zero capturing lambdas/local functions in `Bifrost`, `Bifrost.Durable`, and `Bifrost.Server`.
   - `eng/conventions/exceptions.json` stays empty.

---

## Layer 1: `perf/fusioncache-1-buffer-substrate-and-guard`

### 1.1 Package Versions & `MemoryPack` Boundary Enrollment

1. **`Directory.Packages.props`:**
   - Update `ZiggyCreatures.FusionCache`, `ZiggyCreatures.FusionCache.Backplane.StackExchangeRedis`, `ZiggyCreatures.FusionCache.Locking.Distributed.Redis`, and `ZiggyCreatures.FusionCache.Serialization.SystemTextJson` from `2.10.0` to `2.11.0`.
   - Add `<PackageVersion Include="ZiggyCreatures.FusionCache.Serialization.CysharpMemoryPack" Version="2.11.0" />`.
2. **`src/Bifrost.Caching.Fusion/Bifrost.Caching.Fusion.csproj`:**
   - Add `<Compile Include="../Shared/Buffers/PooledByteBufferWriter.cs" Link="Shared/Buffers/PooledByteBufferWriter.cs" />`.
   - Add `<PackageReference Include="MemoryPack" />` and `<PackageReference Include="ZiggyCreatures.FusionCache.Serialization.CysharpMemoryPack" />`.
3. **`tests/Bifrost.Architecture.Tests/PackageBoundaryInventoryTests.cs`:**
   - Add `"src/Bifrost.Caching.Fusion/Bifrost.Caching.Fusion.csproj"` (in ordinal order) to `MemoryPackProjects`.

### 1.2 Zero-Clone Immutable Byte Envelope (`ImmutableCacheBytes`)

Create `src/Bifrost.Caching.Fusion/ImmutableCacheBytes.cs`:
- `namespace Bifrost.Caching.Fusion;`
- `[System.ComponentModel.ImmutableObject(true)] public sealed class ImmutableCacheBytes`
- Members:
  - `public static ImmutableCacheBytes Empty { get; } = new(ReadOnlyMemory<byte>.Empty);`
  - `[System.Text.Json.Serialization.JsonConstructor] public ImmutableCacheBytes(ReadOnlyMemory<byte> bytes)` — copies `bytes.Span` into a private owned `byte[]` (`Array.Empty<byte>()` when empty) so callers cannot mutate the backing array after construction, and `DefaultHybridCache` (`services.AddHybridCache()`) can round-trip it via `System.Text.Json` when FusionCache is not registered.
  - `public static ImmutableCacheBytes CopyFrom(ReadOnlySpan<byte> source)` — returns `Empty` when `source.IsEmpty`, otherwise wraps `source.ToArray()` via private constructor `ImmutableCacheBytes(byte[] owned, bool _)`.
  - `internal static ImmutableCacheBytes WrapOwned(byte[] owned)` — wraps a freshly allocated internal `byte[]` without a second copy.
  - `public ReadOnlyMemory<byte> Bytes => _bytes;`
  - `public int Length => _bytes.Length;`
  - `internal ReadOnlySpan<byte> Span => _bytes;`

### 1.3 Three-Lane Pooled Buffer Serializer (`BifrostBufferFusionCacheSerializer`)

Create `src/Bifrost.Caching.Fusion/BifrostBufferFusionCacheSerializer.cs`:
- `internal sealed class BifrostBufferFusionCacheSerializer : IBufferFusionCacheSerializer`
- Constructor instantiates:
  - `private readonly FusionCacheCysharpMemoryPackSerializer _memoryPack = new();` (must run before `TypeLane<T>` classification so `FusionCacheDistributedEntry<>` formatters are registered in `MemoryPackFormatterProvider`).
  - `private readonly FusionCacheSystemTextJsonSerializer _json;` (constructed with `jsonSerializerOptions`).
- **Wire framing (1-byte leading format tag written directly into `IBufferWriter<byte>`):**
  - `0x01` (**Lane A — Raw Binary Passthrough**):
    - Matches `FusionCacheDistributedEntry<byte[]>`, `FusionCacheDistributedEntry<ReadOnlyMemory<byte>>`, `FusionCacheDistributedEntry<ImmutableArray<byte>>`, `FusionCacheDistributedEntry<ImmutableCacheBytes>`, and direct `byte[]`, `ReadOnlyMemory<byte>`, `ImmutableArray<byte>`, `ImmutableCacheBytes`.
    - For `FusionCacheDistributedEntry<TBinary>`: writes `Timestamp` (`int64` LE), `LogicalExpirationTimestamp` (`int64` LE), `entryFlags` (`byte`: `Bit0 = HasValue`, `Bit1 = HasTags`, `Bit2 = HasMetadata`), optional length-prefixed UTF-8 `Tags` (`int32` count + `int32` byteLen + UTF-8 bytes), optional `FusionCacheEntryMetadata` (`byte` metaFlags for `IsStale`, `EagerExpirationTimestamp`, `ETag`, `LastModifiedTimestamp`, `Size`, `Priority` + present fields), and when `HasValue` is set: `int32` byteLength + raw `Span<byte>` payload blit directly into `target`.
    - Deserializes directly from `ReadOnlySequence<byte>` via `SequenceReader<byte>` with zero intermediate array allocation, reconstructing `FusionCacheDistributedEntry<TBinary>` (`ImmutableCacheBytes.WrapOwned(bytes)` for `ImmutableCacheBytes`, `ImmutableCollectionsMarshal.AsImmutableArray(bytes)` for `ImmutableArray<byte>`).
  - `0x02` (**Lane B — `MemoryPack`**):
    - Selected in `static TypeLane<T>` when `IsMemoryPackSupported(unwrappedPayloadType)` returns `true`.
    - `IsMemoryPackSupported(Type type)` must check `MemoryPackFormatterProvider.IsRegistered(type)` **and**, when `type.IsArray`, recursively require `IsMemoryPackSupported(type.GetElementType()!)`; when `type.IsGenericType`, recursively require all `type.GetGenericArguments()` to satisfy `IsMemoryPackSupported` (preventing open-generic collection formatters like `List<UnannotatedRecord>` from false-positiving and throwing at runtime).
    - Writes `0x02` then calls `_memoryPack.Serialize(obj, target)`. On read of `0x02`, slices `var body = data.Slice(1);` and calls `_memoryPack.Deserialize<T>(in body)`.
  - `0x03` (**Lane C — `System.Text.Json`**):
    - Writes `0x03` then calls `_json.Serialize(obj, target)`. On read of `0x03`, slices `var body = data.Slice(1);` and calls `_json.Deserialize<T>(in body)`.
- **Non-buffer `IFusionCacheSerializer` fallback methods (used only by non-`IBufferDistributedCache` `IDistributedCache` test/custom stores):**
  - `byte[] Serialize<T>(T? obj)`: `using var writer = new PooledByteBufferWriter(); Serialize(obj, writer); return writer.WrittenSpan.ToArray();`
  - `T? Deserialize<T>(byte[] data)`: `var sequence = new ReadOnlySequence<byte>(data); return Deserialize<T>(in sequence);`
  - `SerializeAsync` / `DeserializeAsync`: wrap sync calls in `new ValueTask<...>(...)`.

### 1.4 Optimal Options, Resilience Knobs & `DefaultEntryOptionsProvider`

1. **`src/Bifrost.Caching.Fusion/BifrostFusionCacheOptions.cs`:**
   - Change `CacheKeyPrefix` default from `"bifrost:"` to `null` (keep `RedisInstanceName = "bifrost:"`).
   - Add constants & validated properties:
     - `public const int DefaultAutoRecoveryMaxItems = 10_000;`
     - `public const double DefaultMemoryCacheCompactionPercentage = 0.10;`
     - `public double MemoryCacheCompactionPercentage { get; set; }` (default `0.10`; throws `ArgumentOutOfRangeException` when `<= 0.0` or `>= 1.0` or `!double.IsFinite(value)`).
     - `public TimeSpan? DistributedCacheCircuitBreakerDuration { get; set; }` (default `TimeSpan.FromSeconds(2)`; throws `ArgumentOutOfRangeException` when non-null and `< TimeSpan.Zero`).
     - `public TimeSpan? BackplaneCircuitBreakerDuration { get; set; }` (default `TimeSpan.FromSeconds(2)`; throws `ArgumentOutOfRangeException` when non-null and `< TimeSpan.Zero`).
     - `public int AutoRecoveryMaxItems { get; set; }` (default `DefaultAutoRecoveryMaxItems`; throws `ArgumentOutOfRangeException.ThrowIfNegativeOrZero`).
     - `public TimeSpan AutoRecoveryDelay { get; set; }` (default `TimeSpan.FromMilliseconds(2500)`; throws `ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero)`).
     - `public bool DisableTagging { get; set; }` (default `false`).
   - Keep `LocalCacheDuration` default `null` globally so existing 15-minute L1 expectations remain intact while per-seam options cap L1 where Tier 0 caches exist.
2. **`src/Bifrost.Caching.Fusion/FusionCacheServiceCollectionExtensions.cs`:**
   - Pass `CompactionPercentage = options.MemoryCacheCompactionPercentage` into `new MemoryCacheOptions { SizeLimit = limit, CompactionPercentage = compaction }`.
   - In `.WithOptions(fc => ...)`:
     - Set `fc.PreferSyncSerialization = true;`
     - Set `fc.SkipAutoCloneForImmutableObjects = true;`
     - Set `fc.DistributedCacheCircuitBreakerDuration = options.DistributedCacheCircuitBreakerDuration ?? TimeSpan.Zero;`
     - Set `fc.BackplaneCircuitBreakerDuration = options.BackplaneCircuitBreakerDuration ?? TimeSpan.Zero;`
     - Set `fc.AutoRecoveryMaxItems = options.AutoRecoveryMaxItems;`
     - Set `fc.AutoRecoveryDelay = options.AutoRecoveryDelay;`
     - Set `fc.DisableTagging = options.DisableTagging;`
     - Set `fc.DefaultEntryOptionsProvider = CreateEntryOptionsProvider(options);` before `options.ConfigureFusionCache?.Invoke(fc);` so host overrides still win:
       - Keys starting with `"imm:"`, `"emb:"`, `"step-json:"`, or `"step-mp:"` (ordinal): duplicate `fc.DefaultEntryOptions` with `SkipBackplaneNotifications = true`.
       - Keys starting with `"ptr:"` (ordinal): duplicate `fc.DefaultEntryOptions` with `IsFailSafeEnabled = false`, `DistributedCacheSoftTimeout = Timeout.InfiniteTimeSpan`, `DistributedCacheHardTimeout = TimeSpan.FromMilliseconds(250)`.
       - Keys starting with `"qry:"` (ordinal): duplicate `fc.DefaultEntryOptions` with `IsFailSafeEnabled = false`, `SkipDistributedCache = true`, `MemoryCacheDuration = TimeSpan.FromSeconds(10)`, `JitterMaxDuration = TimeSpan.FromMilliseconds(500)`.
       - All other keys: return `null` (uses `fc.DefaultEntryOptions` with zero extra allocation!).
   - Replace `.WithSystemTextJsonSerializer(options.JsonSerializerOptions)` with `.WithSerializer(new BifrostBufferFusionCacheSerializer(options.JsonSerializerOptions))`.
3. **Public API Baselines (`U-9`):**
   - Add all new `ImmutableCacheBytes` and `BifrostFusionCacheOptions` members to both:
     - `src/Bifrost.Caching.Fusion/PublicAPI/net10.0/PublicAPI.Unshipped.txt`
     - `src/Bifrost.Caching.Fusion/PublicAPI/net11.0/PublicAPI.Unshipped.txt`
4. **Verify `CachingEmbeddingProvider` Key Prefix:**
   - Check `FormatL2Key` in `src/Bifrost.Ontology.Embeddings/CachingEmbeddingProvider.cs` — confirm its key starts with `"emb:"` (if it currently uses another prefix such as `"embedding:"`, align `DefaultEntryOptionsProvider` to match that exact prefix so zero existing keys break and `SkipBackplaneNotifications = true` engages out of the box!).

### 1.5 `BFI021` Analyzer Guard Against Unowned `MemoryCache` / `FusionCache` Construction

1. **`eng/Bifrost.Analyzers/Rules/BoundedBufferNames.cs` & `BoundedBufferAndArrayPoolRule.cs` / `BoundedBufferChecks.cs`:**
   - Extend `IsCachePackageType(ITypeSymbol? type)` (or add a companion check in the `cacheOwners` clause of `BFI021`) to also detect `new Microsoft.Extensions.Caching.Memory.MemoryCache(...)` and `new ZiggyCreatures.Caching.Fusion.FusionCache(...)` in Ring 1 product projects, permitting `Bifrost.Caching.Fusion.FusionCacheServiceCollectionExtensions` in `cacheOwners` of `eng/Bifrost.Analyzers/scopes.json`.
   - Update `BfiCatalog.cs` message/description only if needed so the diagnostic names `BoundedCache` or `AddBifrostFusionCache`.
   - Add positive and negative analyzer unit tests in `tests/Bifrost.Analyzers.Tests/`.

### 1.6 Layer 1 Tests & Docs

- **`tests/Bifrost.Caching.Fusion.Tests/BifrostFusionCacheTests.cs`:**
  - `CountingBufferDistributedCache : IBufferDistributedCache` spy verifying `IBufferDistributedCache.SetAsync` / `TryGetAsync` are invoked (`> 0`) and `IDistributedCache.SetAsync(byte[])` / `GetAsync` receive `0` calls.
  - Lane A (`0x01`) test: `3,072 B` `byte[]` and `ImmutableCacheBytes` round-trip across L2 with total serialized wire length `< 3,130 B` (proving zero Base64 `+33%` inflation), and `ImmutableCacheBytes` returns `IsSameReferenceAs` across `HybridCache` L1 hits (proving zero `AutoClone`).
  - Lane B (`0x02`) test: `[MemoryPackable]` type round-trips with `0x02` leading tag via `IBufferDistributedCache`.
  - Lane C (`0x03`) test: unannotated `SamplePayload` and `List<SamplePayload>` round-trip with `0x03` leading tag without `MemoryPackSerializationException`.
  - Backplane suppression test: fake `IFusionCacheBackplane` recording published messages proves `"imm:..."`, embedding L2 keys, and `"step-json:..."` publish `0` backplane messages on `SetAsync`, while `"ptr:..."` and regular keys publish normally.
  - Options validation & defaults tests for `CacheKeyPrefix == null`, `MemoryCacheCompactionPercentage == 0.10`, `DistributedCacheCircuitBreakerDuration == 2s`, `BackplaneCircuitBreakerDuration == 2s`, `AutoRecoveryMaxItems == 10_000`.
- **`tests/Bifrost.Architecture.Tests/DefaultConfigurationParityTests.cs`:** Assert the new `BifrostFusionCacheOptions` optimal defaults (`CacheKeyPrefix is null`, `AutoRecoveryMaxItems >= 1_000`, `DistributedCacheCircuitBreakerDuration > TimeSpan.Zero`).
- **Docs:** Update `src/Bifrost.Caching.Fusion/README.md` and `docs/src/content/docs/guide/caching.md` defaults tables.

---

## Layer 2: `perf/fusioncache-2-server-program-and-query-seams`

Branch from `perf/fusioncache-1-buffer-substrate-and-guard` once Layer 1 builds and passes all local checks.

### 2.1 Close `U-21` Unbounded Dictionary Gaps in `Bifrost.Durable`

1. **`src/Bifrost.Durable/Workflow/Registry/WorkflowProgramResolver.cs`:**
   - Replace `ConcurrentDictionary<(string Tenant, string Digest), ResolvedProgram.Published> published`, `ConcurrentDictionary<(string Tenant, ProgramService Service), StartView> pointers`, and `ConcurrentDictionary<(string Tenant, string Digest), StartView> retirements` with `BoundedCache.Lru` (`ICache<TKey, TValue>`, e.g., capacity `4_096` for `published` and `retirements`, `4_096` for `pointers`).
   - Use `GetOrAdd` / `AddOrUpdate` on `ICache` and value-comparing `cache.TryRemove(KeyValuePair.Create(key, view))` on invalidation races (per `AGENTS.md` cache removal rule).
2. **`src/Bifrost.Durable/Workflow/Registry/ServerProgramPlanner.cs`:**
   - Replace `ConcurrentDictionary<(string Tenant, string Digest), ServerProgram> programs` and `ConcurrentDictionary<(string Tenant, string Workflow), OwnerView> owners` with `BoundedCache.Lru` (capacity `4_096`).

### 2.2 Class C & Class D.1 — `IProgramArtifactCache` Seam (`Bifrost.Durable` ↔ `Bifrost.Server`)

1. **`src/Bifrost.Durable/Workflow/Registry/IProgramArtifactCache.cs` (new internal interface):**
   - `ValueTask<byte[]?> TryGetProgramBytesAsync(string tenant, string graphDigest, CancellationToken cancellationToken);`
   - `ValueTask SetProgramBytesAsync(string tenant, string graphDigest, byte[] utf8Bytes, CancellationToken cancellationToken);`
   - `ValueTask<byte[]?> TryGetAdapterBytesAsync(string tenant, string sourceDigest, string targetDigest, CancellationToken cancellationToken);`
   - `ValueTask SetAdapterBytesAsync(string tenant, string sourceDigest, string targetDigest, byte[] utf8Bytes, CancellationToken cancellationToken);`
   - `ValueTask<string?> TryGetWorkflowOwnerKeyAsync(string tenant, string workflowName, CancellationToken cancellationToken);`
   - `ValueTask SetWorkflowOwnerKeyAsync(string tenant, string workflowName, ProgramService? owner, CancellationToken cancellationToken);`
   - `ValueTask InvalidateWorkflowOwnersAsync(string tenant, ReadOnlyMemory<string> workflowNames, CancellationToken cancellationToken);`
2. **Integrate in `ProgramRegistry` / `WorkflowProgramResolver` / `ServerProgramPlanner`:**
   - **Class C (`ProgramDigest` & `AdapterDigest` UTF-8 bytes):**
     - On `PublishAsync` / `PublishAdapterAsync` post-commit (`Published` or `Duplicate`) and after a database read in `ResolvePinnedAsync` / `ReadAdapterAsync`, store verified canonical UTF-8 `byte[]` in `IProgramArtifactCache` (`"imm:prog:v4:{tenant.Length}:{tenant}:{graphDigest}"` and `"imm:adap:v4:{tenant.Length}:{tenant}:{sourceDigest}:{targetDigest}"`).
     - In `WorkflowProgramResolver.ResolvePinnedAsync` (and `ProgramRegistry.ReadAdapterAsync`), probe `IProgramArtifactCache` on a local `BoundedCache` miss **before** hitting PostgreSQL; pass retrieved bytes through `this.Admit(tenant, graphDigest, bytes)` so SHA-256 digest verification (`service.Digest == graphDigest`) always holds!
   - **Class D.1 (Post-Commit Pointer & Owner Invalidation — `U-11`):**
     - On `ActivateAsync` (`Activated`) and `RetireAsync` (`Retired`), invoke `InvalidateWorkflowOwnersAsync` **after** the SQL command commits so peer `Bifrost.Server` replicas receive backplane eviction of `"ptr:owner:v4:{tenant.Length}:{tenant}:{workflowName}"`.
3. **`src/Bifrost.Server/Bifrost.Server.csproj` & `HybridProgramArtifactCache.cs`:**
   - Add `<PackageReference Include="Microsoft.Extensions.Caching.Hybrid" />` to `Bifrost.Server.csproj` (no FusionCache or Redis reference in `Bifrost.Server`).
   - Implement `internal sealed class HybridProgramArtifactCache(HybridCache cache) : IProgramArtifactCache` using `LocalCacheExpiration = TimeSpan.FromMinutes(1)` and `Expiration = TimeSpan.FromHours(24)` on `"imm:..."` entries, and `Expiration = TimeSpan.FromMinutes(5)` on `"ptr:..."` entries (with `static` lambdas and `readonly record struct` state so `BFI019` zero-closure rule passes!).

### 2.3 Class D.2 — External-Only `:query` Lock-Free Snapshot Seam (`U-13` & `U-17` Safe)

1. **Strict Separation from `QueryWorkflowStateAsync` / `ReadRunAsync`:**
   - Keep `ServerWorkflowRuntime.QueryWorkflowStateAsync` and all internal callers (`QueryStartedRunAsync`, operator verbs, conflict checks, wait resolutions) reading directly from PostgreSQL (`this.ReadRunAsync(...)`) so a cached snapshot **never** drives an active command or replay check (**U-13**, **U-17**).
   - Add `internal ValueTask<ServerWorkflowSnapshot?> ObserveWorkflowStateAsync(string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken)` on `ServerWorkflowRuntime`, called **only** by the external HTTP `GET /workflows/{workflowName}/{version:int}:query` endpoint in `src/Bifrost.Server/BifrostServerRegistration.cs`.
   - When `HybridCache?` is null, `ObserveWorkflowStateAsync` forwards directly to `QueryWorkflowStateAsync`.
   - When `HybridCache` is present:
     - Key: `"qry:wf:v1:{tenant.Length}:{tenant}:{workflowName.Length}:{workflowName}:{workflowVersion}:{scope}"` (matches `"qry:"` in `DefaultEntryOptionsProvider` → `IsFailSafeEnabled = false`, `SkipDistributedCache = true`, `10 s` L1 + `500 ms` jitter).
     - Wrap `ServerWorkflowSnapshot` in `[System.ComponentModel.ImmutableObject(true)] private sealed class CachedWorkflowSnapshot(ServerWorkflowSnapshot? Snapshot)` so `HybridCache` shares the immutable `U-7` snapshot across concurrent `:query` readers with `0 B` L1 cloning.
     - **Post-Commit Monotonic Eviction Hook (`U-11`):** Call `EvictObservedSnapshotAsync(tenant, workflowName, workflowVersion, scope)` (invoking `HybridCache.RemoveAsync(key, CancellationToken.None)` so FusionCache evicts local L1 synchronously and publishes backplane invalidation) after committed run mutations in `ServerWorkflowRuntime` (start, signal, signal-with-start, step/continuation group commit, wait/awakeable/approval completion, and pause/resume/restart/migrate/abandon). This guarantees read-your-writes consistency even when `:query` is called immediately after a mutation in tests and production!

### 2.4 Live Production Wiring (`BFI033` & `BFI034`) & Layer 2 Tests

- Wire `provider.GetService<HybridCache>()` in `src/Bifrost.Server/BifrostServerRegistration.Services.cs` into `ProgramRegistry`, `ServerProgramPlanner`, and `ServerWorkflowRuntime` with **zero** `Use*Cache` or `Enable*` boolean options (`BFI034`).
- Add unit & integration tests in `tests/Bifrost.Durable.Tests/` and `tests/Bifrost.Server.Tests/`:
  - Two server/resolver instances sharing one `AddBifrostFusionCache()` instance: publishing/resolving a Format-4 program on Instance 1 serves `ResolvePinnedAsync` on cold Instance 2 with **`0` extra PostgreSQL catalog reads**.
  - Activating a new program digest on Instance 1 invalidates Instance 2's cached workflow owner pointer post-commit.
  - External `GET /workflows/{name}/{version}:query` coalesces repeated polls in L1 while immediately reflecting committed `signal`, step, and operator transitions with zero stale reads.
- Update `docs/src/content/docs/guide/server.md` with a brief paragraph documenting automatic `AddBifrostFusionCache` wiring when registered in a `Bifrost.Server` host.

---

## Validation & `gh stack` Submission Procedure

Run checks once per layer when ready to push (never run `fast-gates.sh` and `dotnet build` concurrently in the same worktree):

```bash
# 1. Repository & quality gates
bash scripts/ci/fast-gates.sh

# 2. Solution restore + build (warnings as errors, BFI000-BFI034 active)
dotnet restore bifrost.slnx
dotnet build bifrost.slnx

# 3. Affected unit, analyzer, and architecture suites
dotnet run --project tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj
dotnet run --project tests/Bifrost.Caching.Fusion.Tests/Bifrost.Caching.Fusion.Tests.csproj
dotnet run --project tests/Bifrost.Ontology.Embeddings.Tests/Bifrost.Ontology.Embeddings.Tests.csproj
dotnet run --project tests/Bifrost.Infrastructure.Tests/Bifrost.Infrastructure.Tests.csproj

# 4. For Layer 2 (with PostgreSQL + RESP test services running)
eval "$(scripts/ci/test-services.sh)"
dotnet run --project tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj
dotnet run --project tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj

# 5. Public API baselines check
bash scripts/check-unshipped-against-tag.sh
```

### Submitting the 2-PR Stack

Follow [`.agents/skills/write-pr/SKILL.md`](../../.agents/skills/write-pr/SKILL.md) strictly on both PR bodies (exact five headings: `Background`, `Design Decisions`, `Changes`, `Verification Performed`, `Post-Merge Operations`; `< 250` words; Simple English; ready for review, not draft; do **not** post `/bk` or ask for approval):

- **If `gh stack` CLI is installed in the environment:**
  ```bash
  gh stack submit
  ```
- **If `gh stack` CLI is not installed in the VM, push both stacked branches and create the stacked PR chain via `gh pr create` (or `gh api repos/lvlup-sw/bifrost/pulls` if GraphQL egress returns 403):**
  ```bash
  git push -u origin perf/fusioncache-1-buffer-substrate-and-guard
  git push -u origin perf/fusioncache-2-server-program-and-query-seams

  gh pr create -R lvlup-sw/bifrost \
    --base main \
    --head perf/fusioncache-1-buffer-substrate-and-guard \
    --title "perf(caching): Upgrade FusionCache to 2.11.0 with pooled buffer serializer" \
    --body-file /tmp/pr-layer1.md

  gh pr create -R lvlup-sw/bifrost \
    --base perf/fusioncache-1-buffer-substrate-and-guard \
    --head perf/fusioncache-2-server-program-and-query-seams \
    --title "perf(server,durable): Bound program caches and wire HybridCache seams" \
    --body-file /tmp/pr-layer2.md
  ```
