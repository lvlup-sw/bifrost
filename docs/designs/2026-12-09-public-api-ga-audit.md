# Public API Fixes Before 4.1.0 GA

- **Date:** 2026-12-09
- **Issue:** [#441](https://github.com/lvlup-sw/bifrost/issues/441), builds on [#423](https://github.com/lvlup-sw/bifrost/issues/423) and the [idiomatic API audit](2026-12-08-idiomatic-api-audit.md)
- **Status:** Accepted 2026-12-09. Reed delegated the forks. F-A to F-D each take Option A, with the reasons under [Decisions](#decisions)

## Summary

v4.1.0-rc.6 shipped on 2026-12-08. Issue #441 lists twelve public API defects that a README scenario found and the U-9 gates did not. U-9 forbids `[Obsolete]` shims, so every breaking fix must ship before GA. After GA, each one costs a major version.

This design fixes the twelve findings and the same defects that a sweep of all 36 `PublicAPI` baselines found elsewhere. It is one feature and one PR. The process half of #441 (scenario samples, the FDG checklist, the audit skill, analyzer review) changes no shipped behavior. It goes in a second PR without a Remit workflow. See [Out of scope](#out-of-scope).

## Constraints

| Invariant | What it requires here |
|---|---|
| U-9 | Clean breaks. Update `PublicAPI.Unshipped.txt` and `CHANGELOG.md`. No `[Obsolete]`. Each new seam names the BCL or Microsoft.Extensions API it mirrors |
| U-6 | New options and declaration types are `sealed` |
| U-7 | Declaration types stay immutable after construction (`init` setters, not `set`) |
| U-1 | `Routes.Job` and `PendingCapacity` are read by `Bifrost.Generators` (`DeclarationInterpreter.Catalog.cs`). The generator must read the new shape and keep the same graph digest for the same catalog |
| U-5 | A missing required declaration value stays a compile-time `BF*`/`AGWF*` diagnostic, not a runtime throw |
| Contracts | `IJobClient`, `JobClient` and `IJobResultTransport` live in `contracts/` (package version 0.21.3). A change to them advances the minor while pre-1.0. The wire schemas (`main.tsp`) do not change in the recommended options |

## Findings and fixes

Severity uses the scale of the 2026-12-08 design. Every row is a binary and source break unless it says additive.

### Declarations (generator-visible)

| # | Finding | Fix | Fork |
|---|---|---|---|
| 1 | `Routes.Job<TRequest,TResult>(string key, int version, string inputSchema, string resultSchema)`: the two schema ids swap and still compile | `Job(string key, int version)` stays positional (distinct types). `InputSchema` and `ResultSchema` become `required init` properties. The generator reads them from the object initializer | F-A |
| 2 | `HandlerKey` is `required` even when `.For(handle).Use<T>()` names the handler | Optional. When it is not set, the generator uses the job key. The digest input is the resolved value, so an explicit `HandlerKey = Key` and an omitted one give the same digest | delegated |
| 6b | `Routes.PendingCapacity(int Default, int Minimum, int Maximum)` | `required init` properties `Default`, `Minimum`, `Maximum`. Generator reads the initializer | delegated |

### Local execution registration

| # | Finding | Fix | Fork |
|---|---|---|---|
| 4 | `UseLocalExecution` takes four optional parameters; pool limits are keyed by pool string | `UseLocalExecution(Action<LocalExecutionOptions>? configure = null)`. `LocalExecutionOptions` is sealed, parameterless, settable: `Receipts`, `Schedules`, `Capabilities`, and `SetPoolLimits(Pool pool, Action<LocalPoolLimits> configure)`. Mirrors `AddHttpClient(name, Action<HttpClient>)` and options callbacks under check 9.6 | delegated |
| 5 | `[CallerFilePath]`/`[CallerLineNumber]` on `UseLocalExecution`, `AddBifrostLocalExecution`, `AddBifrostKeyedLocalExecution`, `AddBifrostHostProfile` (sweep) | Remove from all four. The host-profile diagnostic uses the registration method name as the source label. `HostConfigurationSource.CSharp(file, line)` keeps its caller-info parameters, because capturing a source location is what that factory is for. Record it as a reviewed exception | delegated |
| 6a | `LocalPoolLimits(int, int, int, TimeSpan)` and `LocalReceiptOptions(int, TimeSpan)` | Parameterless sealed classes with settable properties and defaults, configured through the options callback | delegated |
| 3 | `ScopedJobBinding.Use<T>()` and `ScopedDurableJobBinding.Use<T>()` do not register `T` | Both call `TryAddScoped<TWorker>()`. Mirrors `AddHttpClient<TClient>` and `AddHostedService<T>`. An application registration made earlier still wins | delegated |
| 8a | Local admission needs an application `IJobStartPolicy` and a scoped `RemoteJobPrincipal`, with no local default | Allow-all local default, see F-C | F-C |
| 8b | `Bind` and `BindPipeline` default the work class to `Batch` | Decline. `Batch` gets no interactive boost, so it is the safe default. `Interactive` stays opt-in through the explicit overload. Document the default in the XML doc | declined |
| 7 | `AddBifrost(CompiledService, JsonSerializerOptions)` cannot take a `JsonSerializerContext` | Additive overload `AddBifrost(CompiledService, JsonSerializerContext)` that uses `context.Options`. Mirrors `ConfigureHttpJsonOptions` taking a resolver | delegated |

### Standalone job client

| # | Finding | Fix | Fork |
|---|---|---|---|
| 9 | `ReceiptV1.WorkId` is a `string`; `GetStatusAsync`/`GetResultAsync` take a `Guid` | Typed `JobTicket`, see F-B | F-B |
| 10 | Read methods ask again for the handle the receipt already identifies | Typed `JobTicket`, see F-B | F-B |
| 12 | Read methods are generic over an unused `TRequest` | Typed `JobTicket`, see F-B | F-B |
| 11 | `JobClient.GetResultAsync` throws `NotSupportedException` when the transport lacks `IJobResultTransport` | Every shipped carrier implements results (`BifrostClient`, `ScopedJobTransport` over the local and durable stores). Fold `GetResultAsync` into `IJobStartTransport` and `IStandaloneJobResults` into `IStandaloneJobStore`, then delete the two capability interfaces. The failure becomes a compile error for a third-party carrier | delegated |

### Sweep findings beyond the twelve

The sweep ran the #441 dimensions against every baseline. The same-type-parameter rule applies to types that the application constructs (options, declarations, requests). It does not apply to read models and snapshots that Bifrost constructs and the application only reads (`Inspector*Snapshot`, `LegacyQuartz*`, `WorkflowHistoryEntry`), because nobody writes those argument lists.

| # | Finding | Fix |
|---|---|---|
| 13 | `WorkerScalingOptions(int minWorkers, int maxWorkers, int resourceCapacity, …)` and `WorkerScalingPolicy` with the same shape | Parameterless options with `required` settable properties (also closes the 2026-12-08 D4 note) |
| 14 | `SupervisorLimits(string, int, int, long, long, int, TimeSpan, TimeSpan, TimeSpan)` | Same |
| 15 | `SupervisorPollingPolicy(TimeSpan, int maxOwned, int scanBatch)` | Same |
| 16 | `AgentLimits(int evidenceItems, int evidenceBytes, int toolCalls, …)` | Same |

The builder works package by package through the remaining baselines with the same dimensions and adds rows here before settle. A new row that is a behavioral fork goes to Reed through `remit propose-decision`.

## Decisions

Each fork takes Option A. The reason for each is in its **Decision** line.

### F-A: How `Routes.Job` names its schemas

- **Option A (recommended).** `required init` properties `InputSchema` and `ResultSchema`, key and version stay in the constructor. Matches `Pool` (key in the constructor, the rest `init`). Small generator change.
- **Option B.** A strong `SchemaId` type for both. Still swappable, because both parameters have the same new type. Rejected unless paired with A.
- **Decision: A.** It removes the swap with the smallest change to the authoring surface and the generator. A strong type alone does not stop the swap.

### F-B: How the client reads a started job (findings 9, 10, 12)

- **Option A (recommended).** `StartJobAsync` and `RecoverAsync` return a typed `JobTicket<TResult>` in the accepted result, which carries the job key, the result schema and a `Guid WorkId`. `GetStatusAsync(JobTicket ticket)` and `GetResultAsync<TResult>(JobTicket<TResult> ticket)` take it. `JobHandle.Ticket(Guid workId)` rebuilds a ticket from a stored work id. No wire change: `ReceiptV1` stays as it is and the ticket parses `WorkId` once.
- **Option B.** Change `ReceiptV1.workId` in `main.tsp` to a UUID format so the generated record has a `Guid`, and drop `TRequest` from the read methods. A wire break: Contracts minor, allowlist entry, and the Zod projection that exarchos pins changes.
- **Decision: A.** It fixes 9, 10 and 12 with no wire break, so exarchos and the Contracts schema diff are not affected. `JobHandle.Ticket(Guid)` covers a caller that stores only the work id.

### F-C: Local admission defaults (finding 8a)

- **Option A (recommended).** `UseLocalExecution` registers, with `TryAdd*`, an allow-all `IJobStartPolicy` and a fixed local `RemoteJobPrincipal`. An application registration wins. `Bifrost.AspNetCore` endpoint mapping fails at startup when the allow-all default is the active policy, so the default never reaches a network caller.
- **Option B.** Keep both explicit. Ship a public `AllowAllJobStartPolicy` and a one-line `UseLocalPrincipal()` that the application opts into, and move the missing-policy error from the first admission to startup validation.
- **Decision: A.** #441 asks that the local path work out of the box. The AspNetCore startup guard keeps the allow-all default away from network callers, so the risk stays in process.

### F-D: Scope of this PR

- **Option A (recommended).** The fixes above in one Remit-gated PR. The process half of #441 in a separate PR.
- **Option B.** Everything in #441 in one PR.
- **Decision: A.** The project rule is one Remit workflow for one behavioral feature. The process half changes no shipped behavior, so it goes in its own PR.

## Out of scope

The second PR, with no Remit workflow because it changes no shipped behavior:

- Compiled scenario samples per packable package, modeled on `tests/basileus-smoke`, with README snippets taken from them.
- `docs/architecture/api-review-checklist.md` restructured by FDG chapter, with the #441 dimensions added.
- The whole-surface audit skill under `.agents/skills/`.
- Review of the CA rules that `eng/analyzers/api-conventions.globalconfig` leaves off, and of RS0026/RS0027.
- New 9.x checks for the mechanical rules this PR fixes: public caller-info parameters, and `Use<T>` that does not register `T`.

## Verification

- `dotnet build bifrost.slnx` (warnings are errors, so RS0016/RS0017 and the CA profile gate the baselines).
- `Bifrost.Tests`, `Bifrost.Generators.Tests`, `Bifrost.Durable.Tests`, `Bifrost.Architecture.Tests`, `Bifrost.AspNetCore.Tests`, `Bifrost.Client.Tests` with `--treenode-filter` on the touched classes, then each project in full.
- A generator test that the same catalog gives the same digest with and without an explicit `HandlerKey`.
- A registration test per finding: `Use<T>` resolves `T` with no manual registration; a carrier without results does not compile; F-C behavior.
- `bash scripts/check-unshipped-against-tag.sh`, `bash scripts/verify-basileus-smoke.sh` against a local feed, and `bash scripts/contracts-codegen.sh` with a clean tree.
