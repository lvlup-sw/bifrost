# Bifrost.Analyzers

The internal `BFI` analyzer of DR-18. It enforces the engineering convention (U-10 to U-19) and the canonical substrate and zero-arrow invariant (U-21) in this repository only. It is not a package, and no package contains it.

## How it loads

`Directory.Build.targets` imports `Bifrost.Analyzers.targets` for every Ring 1, Ring 2 and Ring 3 project: `src/`, `tests/`, `samples/`, `eng/`, `scripts/`, `verification/` and `benchmarks/`. Only the Ring 4 exclusions do not load it, which are this project, the templates, the consumers that build outside the repository, and `benchmarks/engines/postgres-dispatch/ExternalSchedulersBench`; `RepositoryEnrollmentInventoryTests` holds their exact list. The targets file adds:

- a `ProjectReference` to `Bifrost.Analyzers.csproj` with `OutputItemType="Analyzer"`, `ReferenceOutputAssembly="false"` and `PrivateAssets="all"`, so the analyzer runs in the compiler and never enters `lib/` or the package dependencies;
- `scopes.json` and `eng/conventions/exceptions.json` as `AdditionalFiles`;
- `AD0001`, `CS8032` and `CS8034` in `WarningsAsErrors`, so an analyzer that throws, cannot be created or cannot be loaded fails the build.

An enrolled project must not replace, remove or silence this reference. `RepositoryEnrollmentInventoryTests` checks the text of each enrolled project. `AnalyzerWiringTests` checks that each project under `src/` evaluates the reference and both files and does not set `RunAnalyzers` or `RunAnalyzersDuringBuild` to `false`, that no project names the analyzer to opt out, that a packed product project does not contain the analyzer, that a build with a broken analyzer fails while the intact build passes, and that a probe built with `NoWarn` or a `.globalconfig` severity for a `BFI` id fails with BFI000.

## Rules

`BfiCatalog.cs` is the only source of the `BFI` ids, titles, messages, permitted alternatives and invariants. No other code quotes an id. Each message names the forbidden symbol, the correct entry point and the invariant.

| Rule | Invariant | Rejects | Keys on |
|---|---|---|---|
| BFI000 | U-10 | A missing or invalid `scopes.json` or `exceptions.json`, an active rule whose symbols do not resolve, or a source suppression of a `BFI` id | The two files and the source |
| BFI001 | U-10 | A restricted persistence symbol used outside its owner | `restrictions`: exact symbols, owner types and the `tables` of each owner |
| BFI002 | U-11 | A commit, a rollback or a transaction extraction by an enlisted participant | `participants` |
| BFI003 | U-11 | A direct dispatch, acknowledgement or publication from a staging path | `symbols` and `receipts` |
| BFI004 | U-13 | An identity parameter typed as a string, an integer or a `Guid`, or a default typed identity, at a protected boundary | `boundaries` and `identityTypes` |
| BFI005 | U-16 | Ambient time or entropy in deterministic code | `deterministic` types and `symbols` |
| BFI006 | U-14 | Direct execution or a bypass of a bounded writer in a capacity-managed component | `symbols`, `owners` and `receipts` |
| BFI007 | U-12 | A durable position without its evidence, discovery or recovery binding, a binding with an empty body, an empty catalog, or a successor matrix that names a position outside its catalog or leaves a position unreached | `[DurablePositionCatalog]`, `[DurablePosition]`, `[DurableSuccessorMatrix]`, `[DurableSuccessor]` and `catalogs` |
| BFI008 | U-18 | Padding a wake deadline outside `WakeHorizonPolicy`, a direct timer, a detached launch, a discard catch or sync-over-async blocking outside the lifecycle owner | `owners` |
| BFI009 | U-19 | A discard, `default` or catch-all arm over a closed outcome | `[ClosedOutcome]` and `closedOutcomes` |
| BFI010 | U-15 | A static provider with a missing capability implementation, a duplicate mapping or a missing test binding | `[ProviderCapability]` and `[WorkflowVerb]` |

The catalog also has BFI011 to BFI018, which `scopes.json` activates in the same way, and BFI027 (U-12), which restricts direct workflow-code invocation outside `WorkflowCodeGateway` and `DurableWorkflowCodeGateway`. `BfiCatalog.cs` describes each one, and [deterministic-checks.md](../../docs/architecture/invariants/deterministic-checks.md) lists the restrictions that U-21 adds to them. BFI019 to BFI026 have their own section below.

The marker attributes are in `Markers/ConventionMarkers.cs`. `Bifrost.Analyzers.targets` adds that file as internal source to each project that `BifrostConventionMarkerProjects` names: `Bifrost`, `Bifrost.Ontology`, `Bifrost.Client`, `Bifrost.Caching.Fusion`, `Bifrost.Schema` and `Bifrost.Contracts`. No product project file changes, and a product project may not set that property. `Bifrost.Durable` and the other friends of `Bifrost` compile no copy: they see the internal attributes of `Bifrost` through `InternalsVisibleTo`. A standalone sample, benchmark or probe gets the file from `src/Shared/Postgres/Consumer.props`. The analyzer matches the attributes by their full name.

## Scope

`scopes.json` is the only switch. A rule is active for a project only when the file lists the project, by assembly name, under that rule. A rule restricts only the exact symbols, owner types and designated types that the file names. A class name, a directory, a `[GeneratedCode]` attribute or an attribute that a type applies to itself grants no exemption. A `#pragma warning disable` or a `[SuppressMessage]` for a `BFI` id is reported as BFI000. The `BFI` descriptors are not configurable, so `NoWarn` and a configured severity do not change them. The analyzer still reads the effective options of each compilation (`NoWarn`, `WarningsNotAsErrors`, rule sets, `dotnet_diagnostic.BFInnn.severity` in a `.globalconfig` or `.editorconfig`, and the category and all-analyzer severity keys) and reports each value other than `error` as BFI000, for every `BFI` id and every product project, so that no build setting can look like an opt-out. The only way to turn a rule off for an active project is a recorded exception in `eng/conventions/exceptions.json`, whose `boundary` covers the file and whose `rules` name the rule.

A scope file with an unknown rule, an unimplemented rule, an unknown property or an unknown project fails `ScopeFileTests`. In the build, the analyzer reports BFI000 for an unknown or unimplemented rule.

The file starts with BFI005 active for `Bifrost`: the planner, the portable evaluator types and the canonical codec. Pull requests 3 and 5 add the kernel stores and the server.

BFI007 is active for `Bifrost.Durable` (task 3.14). Its `catalogs` name the one declaration of durable positions, `WorkflowDurablePosition`, and the successor matrix of DR-8, `WorkflowSuccessor`, both in `src/Bifrost.Durable/Workflow/Coordinator/WorkflowDurablePositions.cs`. A scoped name that does not resolve is BFI000, and a scoped catalog without a scoped matrix is BFI007. The tests of each host check the scenario bindings: each position has a restart case marked `[RecoveryCase]` on each host, or a deferral whose marker the host source does not contain yet, and each binding names a real member and a function of the installed store. No product project references a test project, and `AnalyzerWiringTests` checks that.

BFI001, BFI004 and BFI009 are active for `Bifrost.Durable` (task 3.13), whose `Workflow/` directory is the workflow path. The rules cover the whole project, so a raw command in `Allocation/` fails as well.

- **BFI001.** The one restriction names each type of `Bifrost.Durable` and `Bifrost.Server` that runs SQL as an owner. The workflow-path owners in `Bifrost.Durable` are the kernel (`WorkflowKernel` and `WorkflowKernel`2`, which hold the wait-input functions), the embedded kernel store, the program registry, the terminal relay store (`SqlDeliveryAndEmissionStore`), the deadline sweeper, the carrier lease owner (`DirectStepExecutionService`), and the visit/result store (`VisitAndResultStore`). The server owners are `ServerStepStore`, `ServerDeploymentRegistry`, `OperationsStore`, and `ServerWorkflowStore`. The `tables` of the restriction list, for each owner, the schema-qualified tables and store functions that its source names. The analyzer does not read them; `ScopeFileTests` compares each list with the source of its owner, so an owner that names a new table, or stops naming one, changes this file in the same review. An owner whose SQL names no schema-qualified object (a clock read, `LISTEN`, or SQL over a configured schema) has an empty list. A raw command in any other type fails the build. All v4.2.0 document-path exceptions have been retired.
- **BFI004.** The boundaries are the command types of the wait protocol (`WaitRegistration`, `WaitTarget`, `WaitSuccessor`, `WaitInput`, `WaitProposal`, `WaitInputBatchOptions`, `StepLeaseClaim`), and the identity types are the typed identities of the kernel. An absent claim is an explicit `null` argument; a defaulted optional claim is not allowed. A swapped pair of identities is a compiler error, because each identity is its own type.
- **BFI009.** The closed outcomes are the 15 codes of DR-7 (`WaitInputCode`), the results `WaitInputResult`, `WaitRegistrationResult`, `TransitionCommitResult`, `ChildrenStartResult` and `CrossPoolHandoffOutcome`, and the decision failure outcome of DR-5 (`DecisionFailureOutcome`). Each also carries `[ClosedOutcome]`. The rule is also active for `Bifrost.Server`, which consumes them.

`ScopeFileTests` compiles a valid and an invalid fixture for each of the three rules against the real `Bifrost.Durable` assembly, under the real scope entries and the real exception list. The fixture assembly is named `Bifrost.Durable.Tests`, so it sees the internal declarations.

BFI001, BFI004, BFI007 and BFI009 are active for `Bifrost.Server` (task 5.12).

- **BFI001.** The same restriction names four server stores as owners, each with its `tables`: `ServerStepStore` (memos, effects and the carrier lease), `ServerDeploymentRegistry` (the deployment catalog), `OperationsStore` (the operator read model) and `ServerWorkflowStore` (workflow run lifecycle, waits, operators, recovery and direct-claim group commit). `ServerWorkflowRuntime`, the server host of the kernel, is not an owner and has no BFI001 exceptions (EX-116 to EX-120 are retired). A raw command in any non-owner file of `Bifrost.Server`, including every partial of `ServerWorkflowRuntime`, fails the build. `ScopeFileTests.ANonOwnerOfTheServerWritesOnlyTheKernelTablesOfItsRecordedFiles` fails any write to `workflow_run`, `workflow_queue`, `workflow_slot` or `bifrost_allocation.intent` from any non-owner file of the server.
- **BFI004.** The boundaries are the kernel commands, which the server calls. A server call that passes a default typed identity fails.
- **BFI007.** The catalog and the matrix of `Bifrost.Durable` resolve in the server, so a position or a successor that the server declares needs its bindings, and a server matrix over the real catalog must reach every position.
- **BFI009.** The closed outcomes include `Bifrost.Server.LeaseFenceStatus`, the result of the lease-fenced memo, effect and awakeable writes. Each route matches all four members; the catch-all arm that answered an unnamed status with 409 is gone.

`ScopeFileTests` compiles a valid and an invalid fixture of each rule against the real `Bifrost.Durable` and `Bifrost.Server` assemblies. The server fixtures use the assembly name `BifrostServerBench`, to which both projects grant their internals.

## Substrate and zero-arrow rules (BFI019 to BFI026)

U-21 applies to product, test and tool projects. `RepositoryEnrollmentInventoryTests` checks the rule scopes against tracked projects, including explicit assembly names. `ScopeFileTests` checks every rule has a target. The analyzer project cannot load itself during compilation, so `RoslynHelperHygieneRuleTests` runs BFI019 and BFI025 on its source with the repository scopes.

The eight rules share one scope schema, so a rule needs no change to `Configuration/`:

| Key | Value | Read with |
|---|---|---|
| `projects` | The assembly names for which the rule is active | The analyzer, before it calls the rule |
| `owners` | The types that may use what the rule bans, by full metadata name | `scope.Owners` and `TypeNames.EnclosingIn` |
| `symbols` | Types or members, such as `System.Threading.CancellationTokenSource.CancelAfter` | `scope.Symbols` and `SymbolPattern.ResolveAll` |
| `restrictions` | Objects with `symbols`, `owners` and an `entryPoint`, as for BFI001, for a ban that has its own owners | `scope.Restrictions` |
| `lists` | An object of named string arrays | `scope.List("name")` |
| `settings` | An object of named strings | `scope.Setting("name")` |
| `entryPoint` | The permitted alternative that the diagnostic names; the catalog text when absent | `scope.EntryPoint` |

A rule declares the names of its `lists` and `settings` beside its code, in the static properties `ListNames` and `SettingNames` of the rule class. The parser rejects every other name, so a misspelled name fails `ScopeFileTests` and the build (BFI000); it cannot leave a list silently empty. A declared list that the file omits is empty, and a declared setting that the file omits is `null`. A read of a name that the rule did not declare throws.

An owner is one exact type from the scope file. A rule adds no exemption by class name, directory or file name. BFI026 recognizes the two source markers `[ResourcePrimitive]` and `[RetryPolicy]`, each on a type only.

Many canonical owners are source-shared: several assemblies compile the same file of `src/Shared/`. `Compilation.GetTypeByMetadataName` returns `null` for a name that more than one assembly declares, so a rule compares such a type by `TypeNames.FullName` or finds it with `BfiSymbolCache.GetTypesByMetadataName`. `BfiSymbolCache.Type(name)` is the cached lookup for a framework type that has no named property; a rule keeps its metadata names in its own file.

### BFI019, `ZeroArrowControlFlowRule`

Each callable has a maximum control-flow depth of two. A guard that exits adds no depth. A nested callback or a LINQ iteration callback counts toward the limit. The rule also rejects an `else` after a jump, stacked single-child `if` statements and a final `if` wrapping multiple statements or nested control flow. Use a guard or extract a static helper. In `Bifrost`, `Bifrost.Durable` and `Bifrost.Server`, pass local state explicitly into lambdas and local functions.

### BFI020, `CanonicalPostgresPlumbingRule`

Every project that references Npgsql must activate BFI020. The compiler checks transitive references and reports BFI000 when a target is missing. Use `PostgresTransientRetry`, `FencedCommit`, `BifrostNpgsqlDataSourceDefaults`, `PgParamBuilder` and `PgRowReader`. Command text accepts constants and identifiers returned by `PgIdentifier`. The rule also reports raw connection opens as BFI011 and direct notification handling as BFI001.

### BFI021, `BoundedBufferAndArrayPoolRule`

Product and tool code uses `PooledArrayLease<T>`, `PooledByteBufferWriter`, bounded stream and frame readers, `Utf8Sha256`, `VectorMath`, `BoundedCache`, and `services.AddBifrostFusionCache()`. The rule reports raw pool calls, duplicate writers, unbounded read loops, pipe framing, UTF-8 hash conversions, duplicate cosine wrappers, a `BitFaster.Caching` cache, builder or scheduler created outside `BoundedCache`, and raw `MemoryCache`/`FusionCache` construction or direct `AddMemoryCache`/`AddFusionCache`/`WithSystemTextJsonSerializer` wiring outside `FusionCacheServiceCollectionExtensions`. Product code also gets BFI012 for raw HTTP ingress and response body reads.

### BFI022, `CanonicalJsonBufferRule`

In product code, use `PooledJsonWriterScope` for writer lifetimes, `CanonicalJsonDigest` for property ordering and `DetachedJson` to detach a parsed root. Thread-static writer and byte-buffer caches belong in the shared owner.

### BFI023, `CancellationAndDeadlineScopeRule`

In product code, use `DeadlineScope` for linked and timed cancellation. Read a timed scope's token inside a `try` with a cancellation handler that uses `deadline.Translate(ex)` on the same scope and caught exception. A filter must admit deadline expiry. It may exclude cancellation of a caller token used to start the deadline. A bounded cleanup can catch just the timeout with `when (deadline.Translate(ex) is TimeoutException)`. All `SemaphoreSlim.WaitAsync` calls outside the shared gates report BFI018, including calls on parameters and counting semaphores. Use `AsyncMutex` for one caller or `AsyncPermitGate` for bounded concurrency. Detached task stores report BFI008 throughout Ring 1. For a local task collection, await or return the result of `Task.WhenAll` or `Task.WhenAny`, or consume `Task.WhenEach` with `await foreach`.

### BFI024, `BitsetAndGraphWalkRule`

Use `BitMask64` to enumerate set bits and the shared graph walk and cycle detection helpers for graph and syntax models. Atomic compare-and-swap loops and integer solver worklists remain available.

### BFI025, `RoslynHelperHygieneRule`

The two generators and the internal analyzer share `RoslynUnwrap` for syntax and operation wrappers and `RoslynSymbols` for source locations, nullable types and safe attribute argument reads.

### BFI026, `UniversalLifecycleAndRetryCeremonyRule`

In product code, keep teardown inside disposal or a `[ResourcePrimitive]` type. Guard the catch of a retry loop with the `ShouldRetry` method of `BackoffRetry`, or of `PostgresTransientRetry` for a PostgreSQL transaction. `RetryPolicyInventoryTests` pins the types that carry `[RetryPolicy]`. A catch that falls through can retry only if another pass is reachable. The rule checks for an exit on success, a backoff or a change to a loop flag. A poll loop with a logging catch is valid. BFI011 also checks disposable acquisitions, including awaited factory results. Use `using var`, `await using var`, a disposable owner's member or an immediate ownership transfer. An argument counts as an ownership transfer, except the request of an HTTP send. This is a known limit: BFI011 does not see a leak when the callee only borrows the argument. A rule that treats arguments as borrowed by default was measured on 2026-12-28 and rejected, because it gave 317 reports in 88 Ring 1 files and no confirmed product leak. Most of those reports were calls to the canonical owners (`ResourceAcquisition`, `ProcessLifetime.Own`, and `PgParamBuilder.Array` over `WrapBorrowed`). A local proves a transfer only while it holds the acquired value: a write that replaces the value, or a user-defined conversion to a scalar, ends the proof. A `[ResourcePrimitive]` that transfers in a `try` body after the acquisition must release in a `finally`, or in every `catch` with one that catches all exceptions. The result of `Interlocked.Exchange` cannot be discarded.

### BFI035, `VerificationCostRule`

Active across Rings 2 and 3 (U-24). Rejects raw `CSharpCompilation.Create` / `CSharpCompilation.CreateScriptCompilation` outside `Bifrost.Tests.Shared.InMemoryCompilationHost` (and declared benchmark owners) and rejects nested `dotnet build`, `msbuild`, `pack`, `publish`, `run`, or `test` subprocesses outside declared verification owners in `scopes.json`.

### BFI036, `HybridCacheConservationRule`

Active across Ring 1 (U-22). Requires every closed concrete reference type (other than `string`) cached via `HybridCache.GetOrCreateAsync` or `HybridCache.SetAsync` to be `sealed` and decorated with `[ImmutableObject(true)]` so FusionCache shares L1 entries without defensive binary-clone round-trips, and rejects `HybridCacheEntryFlags.DisableUnderlyingData | HybridCacheEntryFlags.DisableLocalCacheWrite` outside declared `dualL1Owners`.

## Build cost

Measured on 17 December 2026 on the development host, with SDK 11.0.100 and `dotnet build bifrost.slnx -nodeReuse:false`. Each arm ran in its own fresh worktree, and the two arms alternated in ABBA order. A clean build starts without `bin/` and `obj/` and includes the restore. An incremental build follows a `touch` of `src/Bifrost/GlobalUsings.cs`.

| Build | Baseline `e919cc10` (s) | With the analyzer (s) | Change |
|---|---|---|---|
| Clean, runs | 35.8, 37.7 | 35.9, 36.9 | |
| Clean, mean | 36.8 | 36.4 | -1% |
| Incremental, runs | 8.8, 16.3, 17.4, 22.4, 15.6, 11.2, 11.0, 9.8 | 9.4, 9.9, 18.9, 29.7, 12.1, 12.2, 9.4, 10.0 | |
| Incremental, median | 13.4 | 11.0 | -18% |
| Incremental, fastest | 8.8 | 9.4 | +6% |

The host ran other builds at the same time, so single incremental runs vary by a factor of two. The medians show no cost that the noise does not hide. The fastest runs, the least disturbed, put the cost at about 6%, inside the limit. Repeat the measurement on a quiet host before a rule becomes active for a large project.

The baseline is `e919cc10`. The candidate adds this analyzer with no project in scope, so it reads the two files once for each compilation and registers no rule. The limit for this release is 10% on each measure.

### BFI007 in `Bifrost.Durable` (task 3.14)

Measured on 18 December 2026 on the development host, with `dotnet build src/Bifrost.Durable/Bifrost.Durable.csproj -nodeReuse:false` after a `touch` of the declaration. Arm A has BFI007 active; arm B is the same tree with `"projects": []` for BFI007. The arms alternated in ABBA order, 10 runs each.

| Build | B, rule off (s) | A, rule on (s) | Change |
|---|---|---|---|
| Incremental, median | 10.80 | 12.07 | +12% |
| Incremental, mean | 11.43 | 12.35 | +8% |
| Incremental, fastest | 10.63 | 10.69 | +1% |
| `ConventionAnalyzer` time in each compilation (`-p:ReportAnalyzer=true`) | under 0.001 | under 0.001 | none measurable |

The runs fall into two groups, about 10.7 s and about 13.2 s, in both arms (A had 6 slow runs and B 2). The 2.5 s step is far more than the analyzer time that the compiler reports, which is below its 1 ms resolution in each compilation, so the step is host noise and not the rule. The median alone is over the 10% limit because of that split; the fastest runs and the compiler's own analyzer timing put the cost of the rule at about 1% or less. Repeat the wall-clock arms on a quiet host before the tag.

### BFI001, BFI004 and BFI009 in `Bifrost.Durable` (task 3.13)

Measured on 18 December 2026 on the development host, with `dotnet build src/Bifrost.Durable/Bifrost.Durable.csproj -nodeReuse:false` after a `touch` of `WorkflowDurablePositions.cs`. Arm A has the three rules active; arm B is the same tree with `"projects": []` for BFI001, BFI004 and BFI009 (BFI007 stays active in both). The arms alternated in ABBA order, 10 runs each.

| Build | B, rules off (s) | A, rules on (s) | Change |
|---|---|---|---|
| Incremental, median | 13.20 | 13.31 | +0.8% |
| Incremental, mean | 12.58 | 12.64 | +0.5% |
| Incremental, fastest | 10.62 | 10.62 | 0% |

The runs again fall into the two groups of about 10.7 s and 13.3 s, in both arms (A had 3 fast runs and B had 3). Each measure is inside the 10% limit.

### BFI001, BFI004, BFI007 and BFI009 in `Bifrost.Server` (task 5.12)

Measured on 19 December 2026 on the development host, with `dotnet build src/Bifrost.Server/Bifrost.Server.csproj -nodeReuse:false` after a `touch` of `ServerStepStore.cs`. Arm A has the four rules active for the server; arm B is the same tree with `Bifrost.Server` removed from BFI001, BFI004 and BFI007 and without `LeaseFenceStatus` in BFI009. The clean arms ran in ABBA order, 2 runs each, and the incremental arms in ABBA order, 6 runs each.

| Build | B, rules off (s) | A, rules on (s) | Change |
|---|---|---|---|
| Clean (`--no-incremental`, the server and its references), runs | 19.60, 16.75 | 18.28, 17.13 | |
| Clean, mean | 18.18 | 17.70 | -3% |
| Incremental, runs | 6.45, 6.20, 5.02, 5.38, 6.33, 5.03 | 5.53, 5.58, 7.11, 6.62, 5.66, 5.80 | |
| Incremental, median | 5.79 | 5.73 | -1% |
| Incremental, mean | 5.73 | 6.05 | +6% |
| Incremental, fastest | 5.02 | 5.53 | +10% |
| `ConventionAnalyzer` time in each compilation (`-p:ReportAnalyzer=true`) | 0.05 to 0.16 | 0.39 to 0.59 | about +0.35 s of analyzer time, which runs beside the other analyzers |

The clean mean and the incremental median and mean are inside the 10% limit. The fastest runs differ by 0.5 s, which is the size of the host noise between runs of one arm; the compiler's own timing puts the cost of the rules at about 0.35 s of analyzer time in a compilation whose analyzers take 7 to 13 s together. Repeat the wall-clock arms on a quiet host before the tag.
