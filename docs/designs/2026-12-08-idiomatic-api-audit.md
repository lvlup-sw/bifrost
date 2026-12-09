# Idiomatic .NET API Audit

- **Date:** 2026-12-08
- **Issue:** builds on [#423](https://github.com/lvlup-sw/bifrost/issues/423)
- **Status:** Accepted 2026-12-08. Implemented in [#433](https://github.com/lvlup-sw/bifrost/pull/433): complete baselines, invariant U-9, the stock analyzer profile, baseline checks 9.5 to 9.8 and the review checklist. The package-by-package review pass is the remaining work

## Summary

Issue #423 found host integration gaps one consumer report at a time, then swept the tree for each gap's pattern. This design turns that into a repeatable audit with a fixed goal: every public Bifrost API reads like a Microsoft.Extensions or BCL API to a .NET developer who has never seen Bifrost.

The audit has eleven domains. Each domain names its source of truth (the Framework Design Guidelines, a Microsoft.Extensions pattern, or an ecosystem API Bifrost sits next to), the criteria a public member must meet, how violations are found across the whole tree, and the gate that keeps a fixed class from coming back. Findings use one severity scale and one break class, so they can be batched into PRs the way #430 batched #426 to #429.

Detection runs in four layers, cheapest first, and each layer is a tool the .NET ecosystem already ships:

1. **Inventory.** The PublicAPI baselines are the complete list of what ships. They were not before [Gate 1](#gate-1-complete-baselines).
2. **Stock analyzers.** About 50 FDG-mapped CA rules apply to the public and protected surface of every packable library, through one global analyzer config. The build fails on any of them.
3. **Baseline checks.** Conventions no CA rule covers are checked in `Bifrost.Architecture.Tests` against the baseline text, so the check reads exactly what ships: token naming and placement, how registrations take options, extension receivers, and data-source seams.
4. **Review.** A per-domain checklist for what tools cannot judge, used in the audit and on every PR that changes a `PublicAPI.Unshipped.txt`.

The pilot on `Bifrost.Quartz` (2,462 lines, 48 public types) produced 8 findings that need a change, 6 of them in the DI and options domains, which no CA rule covers. Raw CA output was mostly noise: 167 of 192 warnings were CA2007, which Lvlup.Build's ConfigureAwait rewriter already handles. Hand-picked rules plus custom checks are worth more than turning everything on.

## Background

### What #423 established

#423 grouped the RC consumer report into eight kinds of gap and gave each a "what to look for" pattern. Its section 9 added four criteria for what counts as a gap: reachable, no workaround without forking, silent or late failure, and design-rule boundary. This audit keeps those criteria for severity and widens the scope from "the host cannot do X" to "the host can do X, but not the way .NET does it."

The clearest example is #419. PostgreSQL sign-in took only a connection string. The fix did not invent a Bifrost shape. It copied two shapes that hosts already know: Npgsql's `AddNpgsqlDataSource(connectionString, Action<IServiceProvider, NpgsqlDataSourceBuilder>)` and Wolverine's `...UsingDataSourceFromContainer` factory. The rule behind it, "find the API this one sits next to and mirror it," is the core of domain D5 below and applies well beyond credentials.

### What the repository enforces today

| Mechanism | State |
|---|---|
| `Nullable`, `TreatWarningsAsErrors`, `EnableNETAnalyzers`, `AnalysisLevel=latest` | On for every project (`Directory.Build.props`) |
| `AnalysisMode` | Not set, so the default. Most design, naming and usage CA rules (CA10xx, CA17xx, CA1062, CA1068) are off |
| Lvlup.Build 2.0.1 globalconfig | 99 severities: 84 StyleCop, 9 VSTHRD, 3 IDE, 2 CA (both silenced: CA1860, CA2254) |
| ConfigureAwait | Rewritten into IL by Lvlup.Build (`LvlupConfigureAwait`), so CA2007 and VSTHRD111 are not relevant |
| PublicApiAnalyzers | In 15 of 28 `src/` projects. RS0026 and RS0027 (optional-parameter overload rules) are suppressed in all 15. RS0041 (oblivious types) is suppressed in Durable and Agents |
| Grep gates | `check-catch-discipline.sh` (Agents only), `check-builder-api-stability.sh`, `check-unshipped-against-tag.sh` |
| Architecture tests | Invariant catalog pairing, service-role dependencies, telemetry names, cache bounding |

### Baseline coverage

The audit needs a complete inventory, and the baselines are the cheapest one: a flat, diffable list of every public member with nullability. Three gaps stop them from serving that role.

These gaps were closed with Gate 1 (see [Gate 1](#gate-1-complete-baselines)).

- **The core package is partly tracked.** `Bifrost` declares about 392 public types. Its baseline lists 36. `PublicApi.globalconfig` silences the analyzer globally and re-enables it for an allowlist, because in-memory generator output once leaked into the surface (INV-1 scoping). The first allowlist section names ten builder files that #365 deleted, so the gate now covers five files.
- **Three packable projects have no baseline:** `LevelUp.Bifrost.Knowledge.Npgsql` (12 public types), `LevelUp.Bifrost.Knowledge.Embeddings` (5) and `LevelUp.Bifrost.Inspector` (20). `Bifrost.Schema.Tool` is a dotnet tool and needs none.
- **Oblivious entries.** RS0041 is suppressed in Durable and Agents, so members such as `SupervisorWireContext` (29 entries) are recorded with `~` and have no nullable contract in the baseline.

## Domains and criteria

Each domain lists its source, the criteria, and how violations are found. "Detection" names the layer: **A** analyzer rule (built-in), **C** custom analyzer or convention test, **G** baseline or source query, **R** review checklist.

### D1. Naming

Source: FDG naming guidelines; the [options library-author guidance](https://learn.microsoft.com/dotnet/core/extensions/options-library-authors).

- Types, members and parameters follow FDG casing and avoid abbreviations, type-name stutter and reserved words (CA1707, CA1710, CA1711, CA1715, CA1716, CA1720, CA1724, CA1725).
- Async methods end in `Async` (VSTHRD200), and nothing that is not awaitable does.
- Registration methods are `Add{Feature}` on `IServiceCollection` and `Use{Feature}` or `Add{Feature}` on the builder their ecosystem uses. Static classes holding them are named `{Feature}ServiceCollectionExtensions` or `{Type}Extensions`.
- Registration extensions live in a Bifrost namespace, never in `Microsoft.Extensions.DependencyInjection` (the guidance says so explicitly for non-Microsoft packages).
- Type names in a `Bifrost.*` namespace do not repeat `Bifrost` (`BifrostAgentFrameworkExtensions` → `AgentFrameworkExtensions`), except where the name would collide with the type it extends.

Detection: A (CA17xx), G (baseline regex for `Bifrost` prefixes and registration class names), R.

### D2. Type design and versionability

Source: FDG type design and "member overloading"; U-6.

- Public classes are sealed unless they are designed for inheritance (U-6). Records and structs are `sealed`/`readonly` where they can be.
- Enums have a zero member that means "none" or "unknown" (CA1008), use `int` storage unless a wire format needs otherwise (CA1028), and `[Flags]` enums are plural with power-of-two values (CA1027, CA2217).
- Public collections are `IReadOnlyList<T>`, `IReadOnlyCollection<T>` or `IEnumerable<T>`, never `List<T>` (CA1002) or array properties (CA1819).
- No public nested types (CA1034), empty marker interfaces (CA1040), or generic static members that need explicit type arguments (CA1000).
- **Positional records** in public API with more than four parameters are a versioning hazard: adding a field changes the constructor and `Deconstruct`, which is a binary break. Prefer `required init` properties for data that will grow.
- Optional parameters are not mixed with overloads (RS0026), and the overload with the most parameters is the one with optional parameters (RS0027). Adding a parameter to a shipped method adds an overload, not an optional parameter.
- Value types override equality (CA1815). Operator overloads have named alternatives (CA2225).

Detection: A (CA1000–CA1070, CA1815, CA1819, CA2225), check 9.6 for positional options records, R. RS0026/RS0027 stay suppressed (see Gate 2).

### D3. Dependency injection registration

Source: [DI guidelines](https://learn.microsoft.com/dotnet/core/extensions/dependency-injection-guidelines); the patterns in `Microsoft.Extensions.Http` (`IHttpClientBuilder`), health checks (`IHealthChecksBuilder`) and Npgsql (`AddNpgsqlDataSource`).

- A registration method returns its receiver or a feature builder, so calls chain.
- Calling it twice is safe: services are added with `TryAdd*` and singletons are not duplicated. Where more than one instance makes sense, the method takes a name or key and uses named options or keyed services instead of throwing.
- It does not depend on call order. It does not inspect `IServiceCollection` for other registrations to decide whether to throw. That check moves to startup validation (`ValidateOnStart`, an `IStartupValidator`, or a hosted service's `StartingAsync`), where the whole container is known.
- Anything a host may need to supply has a `Func<IServiceProvider, T>` or keyed-service path, not only a value.
- The container passes `ValidateScopes` and `ValidateOnBuild` with every public registration method applied.
- Third-party types are extended only at the extension point their owner designates for it: `IServiceCollection`, `IHostApplicationBuilder`, `IHealthChecksBuilder`, `IHttpClientBuilder`, `IEndpointRouteBuilder`, `ChatClientBuilder` and `AIAgentBuilder` (Microsoft.Extensions.AI and Agent Framework middleware), and `WolverineOptions` and `StoreOptions` (Wolverine and Marten integrations). Extensions on contract or value types (`IChatClient`, `AITool`, `NpgsqlDataSourceBuilder`, `string`) are not added. This is the rule #419 applied when it removed Bifrost-named extensions on third-party types.

Detection: check 9.7 (extension receivers), check 9.6 (registration shape), R.

### D4. Options and configuration

Source: [options pattern](https://learn.microsoft.com/dotnet/core/extensions/options) and the [library-author guidance](https://learn.microsoft.com/dotnet/core/extensions/options-library-authors).

- An options type has a public parameterless constructor and `get; set;` properties, so `Configure`, `PostConfigure` and `BindConfiguration` can populate it. Required values are `required` properties validated at startup, not constructor parameters.
- A feature with options offers `Add{Feature}(Action<TOptions>)`. Where hosts configure from files, it also offers a configuration-section overload that uses `BindConfiguration`, so `IOptionsMonitor<T>` reload works. An overload taking an options instance is fine, but it routes through `AddOptions<T>().Configure(...)` and is never registered as a raw singleton.
- Runtime code consumes `IOptions<T>`, `IOptionsMonitor<T>` or `IOptionsSnapshot<T>`, not the options class from the container.
- Validation runs through `IValidateOptions<T>` or the `[OptionsValidator]` source generator with `ValidateOnStart()`, not `ArgumentException` inside the registration method.
- Mutually exclusive settings (a builder callback and a factory, say) are separate overloads, as in #419, not two nullable properties checked at runtime.

Detection: check 9.6 (options shape), R.

### D5. External resource and credential seams

Source: #423 section 1; Npgsql, Wolverine, `IHttpClientFactory`, Azure.Core `TokenCredential`, StackExchange.Redis, `TimeProvider`.

- Every public seam that takes a connection string, endpoint or credential also takes the shape its ecosystem uses for the non-string case: an `NpgsqlDataSource` factory or builder callback, an `HttpClient` from `IHttpClientFactory` (or a named or typed client), an `IConnectionMultiplexer` factory, a `TokenCredential`.
- For each seam, the PR or finding names the reference API it mirrors, and the parameter order and names match it.
- Ownership is stated and follows the reference: Bifrost disposes what it builds and never what the host supplied.
- Time comes from an injected `TimeProvider`, not `DateTime.UtcNow`, `DateTimeOffset.UtcNow` or `TimeProvider.System` inside library code (unless the comment says real time is required).

Detection: check 9.8 (string-only seams), G (`string! connectionString` in baselines; `UtcNow` and `TimeProvider.System` in `src/`), R.

### D6. Hosting and lifecycle

Source: [generic host](https://learn.microsoft.com/dotnet/core/extensions/generic-host), `IHostedLifecycleService`, `BackgroundService`; #423 sections 3 and 5.

- Long-running work runs in `BackgroundService` or `IHostedLifecycleService`. Constructors and registration methods do no I/O.
- `StopAsync` honors its token and does not wait past it.
- Types holding unmanaged or pooled resources implement `IAsyncDisposable` (and `IDisposable` where sync disposal is possible), and own disposable fields are disposed (CA1001, CA2000, CA2213).
- Health contributions are `IHealthChecksBuilder` extensions.
- Every suspended or terminal state has an exit path covered by a test (#423 section 5).

Detection: A (CA1001, CA2000, CA2213), G, R.

### D7. Async and cancellation

Source: FDG async guidance; [Task-based asynchronous pattern](https://learn.microsoft.com/dotnet/standard/asynchronous-programming-patterns/task-based-asynchronous-pattern-tap).

- Every public method that returns `Task`, `ValueTask` or `IAsyncEnumerable<T>` takes a `CancellationToken` as its last parameter, defaulted on public members (CA1068). Exceptions: `DisposeAsync`, interface members whose shape a third party fixes (Quartz `IJob`), and property getters.
- Tokens are forwarded to every callee that accepts one (CA2016).
- `IAsyncEnumerable<T>` iterators mark the token `[EnumeratorCancellation]`.
- No sync over async (VSTHRD002), no `async void` outside event handlers (VSTHRD100), no `ValueTask` consumed twice (CA2012), no null returned from a `Task` method (VSTHRD114).

Detection: A (CA1068, CA2016, CA2012, VSTHRD), check 9.5 (token name and position), G.

### D8. Nullability and argument validation

Source: [nullable reference types for library authors](https://learn.microsoft.com/dotnet/csharp/nullable-references); FDG argument validation.

- No oblivious public members: RS0041 is not suppressed, and the baseline has no `~` entries.
- Nullability attributes (`[NotNullWhen]`, `[MaybeNullWhen]`, `[MemberNotNull]`) describe Try-pattern and lazily set members.
- Public methods guard reference parameters with `ArgumentNullException.ThrowIfNull` and the other throw helpers (CA1062, CA1510–CA1513), and throw the matching exception type (CA2208).

Detection: A (CA1062, CA1510–CA1513, CA2208, RS0036/RS0037/RS0041), G (`~` in baselines).

### D9. Diagnostics: logging, tracing, metrics, exceptions

Source: [high-performance logging](https://learn.microsoft.com/dotnet/core/extensions/high-performance-logging), `IMeterFactory`, OpenTelemetry semantic conventions; FDG exception guidelines.

- Libraries log through injected `ILogger<T>` with `[LoggerMessage]` source-generated methods and stable event ids (CA1848, CA1873). `src/` has 16 `[LoggerMessage]` methods and 45 direct `Log*` calls today.
- Meters come from `IMeterFactory`. Activity and meter names follow the existing `TelemetryNameTests`.
- Public exception types derive from a Bifrost base, have the standard constructors (CA1032) and are public if thrown across the boundary (CA1064). Broad catches rethrow or translate (CA1031), extending the Agents-only `check-catch-discipline.sh` rule to every package.

Detection: A (CA1031, CA1032, CA1064, CA1848, CA1873), G, existing tests.

### D10. Topology and cross-package consistency

Source: #423 section 3 (B8); this design.

- **Per-route services.** If a launcher, verifier, store or credential can be chosen per job, everything that consumes its output is chosen per job the same way (B8, #425).
- **One seam, one spelling.** The same capability is configured the same way in every package. If Durable takes a data source through overloads, Quartz, Redis and Ontology.Npgsql do too.
- Roles that can be combined say so with an opt-in, not a registration that throws.

Detection: R. A convention test that lists every keyed registration whose unkeyed service type is also consumed as a singleton is worth adding once the review pass finds a second B8 case.

### D11. Public API documentation

Source: FDG; #423 section 8.

- Every public member has XML docs (CS1591, with `GenerateDocumentationFile` on for packable projects).
- Each package README shows the idiomatic registration for each seam, including the non-connection-string path.
- Docs name only mechanisms the runtime still uses.

Detection: A (CS1591), R.

## Severity and break class

Severity reuses #423's criteria.

| Severity | Meaning | Examples |
|---|---|---|
| **S1** | A supported host configuration cannot work without forking, or fails silently or late | String-only credential seam (#419). Per-route verifier resolving a host-wide one (B8). Token not forwarded, so a stop hangs |
| **S2** | It works, but not the way a .NET developer expects, and the fix changes public shape | Options type with constructor parameters. Registration that throws on a second call. Extension on `IChatClient` instead of `ChatClientBuilder` |
| **S3** | Convention drift with no behavioral effect | Naming, missing enum zero member, `string.Contains(char)` without a comparison |
| **Info** | A rule hit to triage, often a false positive | CA1812 on DI-activated types. CA2100 on SQL built from validated identifiers |

Each finding also gets a **break class** from the baseline diff: *none*, *source* (callers recompile and edit), or *binary* (callers recompile). The break class sizes the CHANGELOG entry. It does not decide whether a fix ships: Bifrost has no external consumers, so every fix is a clean break. The shape is replaced, and the old one is not kept behind `[Obsolete]`, before or after 4.1.0 GA. Fixes are batched into one PR per package. Anything that crosses a design-rule boundary (U-1..U-8, a BF/AGWF/AONT rule, persisted identity) is flagged with a proposal, not changed.

**Timing.** No deprecation window. A fix lands when its package is audited.

## Running the audit

The audit runs per package, in dependency order (`Bifrost` → `Durable` → host packages → Ontology line → Agents line). For each package:

1. **Inventory.** The baseline pair is complete (check 9.1 fails otherwise). Read the current API as `Shipped` plus `Unshipped`, less the `*REMOVED*` lines.
2. **Analyzer pass.** A normal build runs the enforced profile. To look past it, build once with `-p:AnalysisMode=All -p:TreatWarningsAsErrors=false` and triage what the profile leaves out (most of it is CA2007, which Lvlup.Build's ConfigureAwait rewriter already handles).
3. **Baseline checks.** `dotnet run --project tests/Bifrost.Architecture.Tests` runs U-9's checks over every baseline.
4. **Review pass.** Walk [the checklist](../architecture/api-review-checklist.md) over the public types the first three passes did not cover, with the reference API for each seam open next to it.
5. **Record and fix.** One table per domain in the tracking issue, as in #423: finding, severity, break class, reference API, proposed shape. Fix with clean breaks. A class of finding that a tool can catch gets its check in the same PR.

## Keeping it from regressing

The design first proposed a SARIF ratchet, a repository analyzer (`BFAPI001`–`005`), reflection-driven registration tests and an agent skill. Building it showed that the stock analyzers, enforced outright once their violations were fixed, and a few regular expressions over the baselines cover the same ground with no custom machinery. Those four pieces were dropped.

### Gate 1: complete baselines

- Add baselines to `Knowledge.Npgsql`, `Knowledge.Embeddings` and `Inspector`.
- Replace the core package's allowlist scoping with full tracking, and keep generated code out. PublicApiAnalyzers reports generated code, and in-memory generated files have no path an `.editorconfig` glob or `generated_code = true` can match, so generated code is kept out at the source instead: the only generated public members were the two source-generated JSON contexts, which are now `internal` (Durable and WorkerRunner.Hosting reach them through `InternalsVisibleTo`). MemoryPack and `[LoggerMessage]` add no public members of their own. `contracts/` is exempt because it is generated from TypeSpec and has its own schema-diff gate.
- Stop suppressing RS0041 and remove the `~` entries.
- Every package uses the core convention: `Shipped` holds the API at the newest `v*` tag and `Unshipped` holds the changes since. All baselines were rolled to `v4.1.0-rc.5`, and `scripts/check-unshipped-against-tag.sh` now checks every package. The three new baselines had no tag state, so their members stay in `Unshipped` until the next release.
- U-9 checks 9.1 to 9.4: every packable library has net10.0 and net11.0 baselines and the analyzer reference, no tracking rule is silenced, no `JsonSerializerContext` is public, and the current API has no `~` member.

### Gate 2: the stock analyzer profile

`eng/analyzers/api-conventions.globalconfig` sets `dotnet_code_quality.api_surface = public, protected` and turns on about 50 CA rules at `warning`, which `TreatWarningsAsErrors` makes errors. `Directory.Build.props` applies it to every `src/` project that packs as a library (not tools, tests, samples or generators). Every violation was fixed in #433, so there is no ratchet and no suppression file. The few local suppressions carry a reason: CA1510 in sources also compiled into the netstandard2.0 generators, CA1819 on the two embedding-vector properties, and CA2208 on one helper that names its public caller's argument.

Rules left out, with the reason:

- CA2007: Lvlup.Build rewrites `ConfigureAwait` in IL.
- CA1068: it does not allow a token before a `params` array. Check 9.5 replaces it.
- CA1031, CA1812, CA2100 and the globalization rules: noise in the pilot or not about public API shape. They can join after their own triage.
- RS0026 and RS0027: still suppressed. Turning them on is a separate API change across many optional-parameter overloads.

Once the profile has run through a release, its general parts move into Lvlup.Build as an opt-in property (lvlup-sw/hierophant#886).

### Gate 3: baseline checks

`Bifrost.Architecture.Tests` reads the current API from every baseline pair:

| Check | Domain | Rule |
|---|---|---|
| 9.5 | D7 | A `CancellationToken` parameter is named `cancellationToken` and comes last, or just before a `params` array |
| 9.6 | D3, D4 | An `Add*` or `Use*` registration on `IServiceCollection` or `WolverineOptions` takes `Action<TOptions>`, never an options instance, and each options type it configures has a public parameterless constructor and no `init`-only property |
| 9.7 | D3 | An extension method extends a Bifrost type or a receiver on the check's reviewed list. A new receiver is a design decision made in the same PR |
| 9.8 | D5 | A method that takes `string connectionString` has an overload of the same name that takes `Func<IServiceProvider, NpgsqlDataSource>` |

Value-shaped settings that are not registration options were renamed or left alone: `WorkerScalingOptions` became `WorkerScalingPolicy`, and options records passed to a constructor (`LocalReceiptOptions`, `BlastRadiusOptions`) are values, not options-pattern types.

### Gate 4: review

- [`docs/architecture/api-review-checklist.md`](../architecture/api-review-checklist.md), one short section per domain.
- A CodeRabbit path instruction on `**/PublicAPI.Unshipped.txt` that asks for the checklist. `.coderabbit.yaml` is managed in lvlup-sw/.github, so the instruction goes there.
- U-9 names each gate, so removing one is a design-rule change that the catalog tests surface.

## Pilot: `Bifrost.Quartz`

`Bifrost.Quartz` was picked because it is small, it is a host integration, and #430 just changed its data-source seam.

**Analyzer pass.** A build with `AnalysisMode=All` gave 192 warnings: 167 CA2007 (handled by the rewriter), 15 CA2100, 3 CA1307, 2 CA1870, 2 CA1812, 2 CA1062, 1 CA1008. CA1812 flagged the DI-activated `WorkflowQuartzWakeJob` and `WorkflowQuartzPollRegistration`, both false positives. CA2100 flags SQL that interpolates the table prefix, which `ValidPrefix` checks first. Both go to Info triage. The same build covered the dependencies: `Bifrost.Durable` had 2,460 warnings (192 outside CA2007, led by CA1062 at 44 and CA1031 at 25) and `Bifrost` had 200 (109 outside CA2007). All 17 CA1068 hits in those two were on internal hot-path methods, so the public-surface filter matters.

**Findings.**

| # | Domain | Finding | Sev | Break | Proposed shape |
|---|---|---|---|---|---|
| Q1 | D4 | `QuartzWakeOptions(string service, string connectionString)` takes required values as constructor parameters and exposes `init`-only properties, so `Configure`, `BindConfiguration` and `IOptionsMonitor` cannot populate it | S2 | binary | Parameterless constructor, `required` settable properties, validated at startup |
| Q2 | D4 | `AddBifrostQuartzWake(QuartzWakeOptions)` is the only overload. No `Action<QuartzWakeOptions>` or configuration-section overload | S2 | none (additive) | Add both. Keep the instance overload, routed through `AddOptions<T>().Configure` |
| Q3 | D4 | The options instance is registered with `services.AddSingleton(options)` and resolved directly by the job and the poll registration | S2 | none | Register through `AddOptions<QuartzWakeOptions>()` and consume `IOptions<QuartzWakeOptions>` |
| Q4 | D4 | Validation (wake interval, limit, table prefix, fence and provisioning conflict) throws `ArgumentException` inside the registration method | S2 | none | An `IValidateOptions<QuartzWakeOptions>` (or `[OptionsValidator]`) with `ValidateOnStart()` |
| Q5 | D4, D10 | `ConfigureDataSource` and `DataSourceFactory` are two nullable properties checked for mutual exclusion at runtime. Durable (#419) offers the same two choices as overloads | S2 | binary | Overloads matching Durable: `(string, Action<IServiceProvider, NpgsqlDataSourceBuilder>)` and `(Func<IServiceProvider, NpgsqlDataSource>)` |
| Q6 | D3 | Registration throws unless exactly one `IWorkflowScheduleJournal` was registered before it, and throws on a second call, so it depends on call order and is not idempotent | S2 | none | Move the journal check to startup validation. Make a second identical call a no-op |
| Q7 | D8 | `PostgresQuartzRecoveryFence.EnrollAsync` dereferences `recovery` and `owner` without guards (CA1062) | S3 | none | `ArgumentNullException.ThrowIfNull` |
| Q8 | D2 | `LegacyQuartzOccurrence` (13 parameters), `PortableScheduleDeliveryEvidence` (14) and others are positional records, so any new field is a binary break | S3 | binary (if changed) | `required init` properties. Lowest priority: these are read models that change rarely |

Three more hits were S3 conventions: CA1307 (three `string.Contains`/`IndexOf(char)` calls) and CA1008 on `PortableScheduleRejectionOutcome`. `LegacyQuartzInboxWorkState.Unknown = -1` mirrors a stored value and stays.

**What the pilot showed about the method.**

- The analyzer pass found 3 of the 8 findings. The query and review passes found the 6 DI and options findings. Check 9.6 now covers the two that show in a signature, Q1 and Q2, which supports regular expressions over the baselines in addition to the CA rules. Q3 (the raw options singleton), Q4 (validation at registration) and Q6 (order-dependent registration) are behavior that no baseline shows, and Q5 is a cross-package comparison, so those four stay review items under D3 and D4 of the API review checklist.
- Q5 is a cross-package inconsistency introduced weeks after #419 set the pattern. Nothing would have caught it in review except a reviewer who remembered #419. That is the case for the "one seam, one spelling" criterion and for naming a reference API in every seam PR.
- The same queries across all baselines found one more S2 registration method that takes an options instance (`AddBifrostPostgresScheduleDelivery`, whose `PostgresScheduleDeliveryOptions(string Service)` is a positional record), four more options types with constructor parameters (`BlastRadiusOptions`, `DispatchExternalWorkOptions`, `WorkerScalingOptions`, `PostgresScheduleDeliveryOptions`), and no `ValidateOnStart` or `IValidateOptions` anywhere in `src/`. D4 is likely the largest domain.
- Other cross-tree signals for the full audit: `UseBifrostStepMemoization(this IChatClient)` and `WithBifrostStepMemoization(this AITool)` (D3 extension targets; Microsoft.Extensions.AI middleware goes on `ChatClientBuilder`), `UseBifrostDurableWorkflow`'s three positional schema strings plus `params` roles (D2 and D4: an options object), and `ActionCalculus.AnalyzeSequential(…, CancellationToken, params …)` with the token before the `params` array (D7).

## Rollout

1. **Gates 1 to 4.** Done in #433, with every violation the gates found fixed.
2. **Pilot findings.** Q1, Q2, Q7 and the CA1008 hit are fixed. Q6 is not: `AddBifrostQuartzWake` still throws unless exactly one schedule journal was registered before it and throws on a second call, so do not rely on order-independent or repeatable registration until the review pass moves that check to startup. Q3 and Q4 (`IOptions<T>` and `ValidateOnStart`) were not taken: the Quartz scheduler is configured at registration, so the options are validated eagerly when the callback runs, as Npgsql's `AddNpgsqlDataSource` does. Q5 stays as two properties on the options, which 9.6 now allows. Q8 is deferred to the review pass.
3. **Review pass, package by package.** Record findings in a tracking issue linked to #423 and fix them with clean breaks.
4. **Lvlup.Build.** Move the general profile into Lvlup.Build after one release (lvlup-sw/hierophant#886).

## Decisions (resolved 2026-12-08)

| Item | Decision |
|---|---|
| Breaking-change window | Clean breaks only, before and after 4.1.0 GA. Bifrost has no real consumers, so no `[Obsolete]` shims or deprecation cycles |
| Core baseline scoping | Track the whole `Bifrost` surface except generated code. Done in Gate 1 |
| U-9 | Add it following the existing invariant conventions (prose file, catalog entry, README row, deterministic checks). Done in Gate 1 |
| Lvlup.Build | Tune the API profile and analyzers in this repository, then move the general parts into Lvlup.Build |
