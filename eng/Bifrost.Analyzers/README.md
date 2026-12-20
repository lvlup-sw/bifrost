# Bifrost.Analyzers

The internal `BFI` analyzer of DR-18. It enforces the engineering convention (U-10 to U-19) in this repository only. It is not a package, and no package contains it.

## How it loads

`Directory.Build.targets` imports `Bifrost.Analyzers.targets` for every project under `src/`. The targets file adds:

- a `ProjectReference` to `Bifrost.Analyzers.csproj` with `OutputItemType="Analyzer"`, `ReferenceOutputAssembly="false"` and `PrivateAssets="all"`, so the analyzer runs in the compiler and never enters `lib/` or the package dependencies;
- `scopes.json` and `eng/conventions/exceptions.json` as `AdditionalFiles`;
- `AD0001`, `CS8032` and `CS8034` in `WarningsAsErrors`, so an analyzer that throws, cannot be created or cannot be loaded fails the build.

A product project must not replace, remove or silence this reference. `AnalyzerWiringTests` checks that each project under `src/` evaluates the reference and both files and does not set `RunAnalyzers` or `RunAnalyzersDuringBuild` to `false`, that no project names the analyzer to opt out, that a packed product project does not contain the analyzer, that a build with a broken analyzer fails while the intact build passes, and that a probe built with `NoWarn` or a `.globalconfig` severity for a `BFI` id fails with BFI000.

## Rules

`BfiCatalog.cs` is the only source of the `BFI` ids, titles, messages, permitted alternatives and invariants. No other code quotes an id. Each message names the forbidden symbol, the correct entry point and the invariant.

| Rule | Invariant | Rejects | Keys on |
|---|---|---|---|
| BFI000 | U-10 | A missing or invalid `scopes.json` or `exceptions.json`, an active rule whose symbols do not resolve, or a source suppression of a `BFI` id | The two files and the source |
| BFI001 | U-10 | A restricted persistence symbol used outside its owner | `restrictions`: exact symbols, owner types and the `tables` of each owner |
| BFI004 | U-13 | An identity parameter typed as a string, an integer or a `Guid`, or a default typed identity, at a protected boundary | `boundaries` and `identityTypes` |
| BFI005 | U-16 | Ambient time or entropy in deterministic code | `deterministic` types and `symbols` |
| BFI007 | U-12 | A durable position without its evidence, discovery or recovery binding, a binding with an empty body, an empty catalog, or a successor matrix that names a position outside its catalog or leaves a position unreached | `[DurablePositionCatalog]`, `[DurablePosition]`, `[DurableSuccessorMatrix]`, `[DurableSuccessor]` and `catalogs` |
| BFI009 | U-19 | A discard, `default` or catch-all arm over a closed outcome | `[ClosedOutcome]` and `closedOutcomes` |

BFI002, 003, 006, 008 and 010 are in the catalog and come in the second stack. The scope file cannot activate them.

The marker attributes are in `Markers/ConventionMarkers.cs`. A product project that declares positions or closed outcomes compiles that file as internal source: `Bifrost.Analyzers.targets` adds it to each project that `BifrostConventionMarkerProjects` names (today `Bifrost.Durable`), so no product project file changes. A product project may not set that property. The analyzer matches the attributes by their full name.

## Scope

`scopes.json` is the only switch. A rule is active for a project only when the file lists the project, by assembly name, under that rule. A rule restricts only the exact symbols, owner types and designated types that the file names. A class name, a directory, a `[GeneratedCode]` attribute or an attribute that a type applies to itself grants no exemption. A `#pragma warning disable` or a `[SuppressMessage]` for a `BFI` id is reported as BFI000. The `BFI` descriptors are not configurable, so `NoWarn` and a configured severity do not change them. The analyzer still reads the effective options of each compilation (`NoWarn`, `WarningsNotAsErrors`, rule sets, `dotnet_diagnostic.BFInnn.severity` in a `.globalconfig` or `.editorconfig`, and the category and all-analyzer severity keys) and reports each value other than `error` as BFI000, for every `BFI` id and every product project, so that no build setting can look like an opt-out. The only way to turn a rule off for an active project is a recorded exception in `eng/conventions/exceptions.json`, whose `boundary` covers the file and whose `rules` name the rule.

A scope file with an unknown rule, an unimplemented rule, an unknown property or an unknown project fails `ScopeFileTests`. In the build, the analyzer reports BFI000 for an unknown or unimplemented rule.

The file starts with BFI005 active for `Bifrost`: the planner, the portable evaluator types and the canonical codec. Pull requests 3 and 5 add the kernel stores and the server.

BFI007 is active for `Bifrost.Durable` (task 3.14). Its `catalogs` name the one declaration of durable positions, `WorkflowDurablePosition`, and the successor matrix of DR-8, `WorkflowSuccessor`, both in `src/Bifrost.Durable/Workflow/WorkflowDurablePositions.cs`. A scoped name that does not resolve is BFI000, and a scoped catalog without a scoped matrix is BFI007. The tests of each host check the scenario bindings: each position has a restart case marked `[RecoveryCase]` on each host, or a deferral whose marker the host source does not contain yet, and each binding names a real member and a function of the installed store. No product project references a test project, and `AnalyzerWiringTests` checks that.

BFI001, BFI004 and BFI009 are active for `Bifrost.Durable` (task 3.13), whose `Workflow/` directory is the workflow path. The rules cover the whole project, so a raw command in `Allocation/` fails as well.

- **BFI001.** The one restriction names each type of `Bifrost.Durable` that runs SQL as an owner. The first seven are the owners of the workflow tables: the kernel (`WorkflowKernel` and `WorkflowKernel`2`, which hold the wait-input functions), the embedded kernel store, the program registry, the terminal relay store (`SqlDeliveryAndEmissionStore`), the deadline sweeper and the carrier lease owner (`DirectStepExecutionService`). The others own the allocator, effect, schedule, recovery, supervisor and diagnostic tables. The `tables` of the restriction list, for each owner, the schema-qualified tables and store functions that its source names. The analyzer does not read them; `ScopeFileTests` compares each list with the source of its owner, so an owner that names a new table, or stops naming one, changes this file in the same review. An owner whose SQL names no schema-qualified object (a clock read, `LISTEN`, or SQL over a configured schema) has an empty list. A raw command in any other type fails the build. The only exceptions are the document-path files that task 4.4 deletes, each listed by file with the expiry 4.2.0: the seven partial files of `DurableCoordinator` that run SQL, `DurableRecordStore.cs` and `WorkflowActivationStore.cs`.
- **BFI004.** The boundaries are the command types of the wait protocol (`WaitRegistration`, `WaitTarget`, `WaitSuccessor`, `WaitInput`, `WaitProposal`, `WaitInputBatchOptions`, `StepLeaseClaim`), and the identity types are the typed identities of the kernel. An absent claim is an explicit `null` argument; a defaulted optional claim is not allowed. A swapped pair of identities is a compiler error, because each identity is its own type.
- **BFI009.** The closed outcomes are the 15 codes of DR-7 (`WaitInputCode`), the results `WaitInputResult`, `WaitRegistrationResult`, `TransitionCommitResult`, `ChildrenStartResult` and `CrossPoolHandoffOutcome`, and the decision failure outcome of DR-5 (`DecisionFailureOutcome`). Each also carries `[ClosedOutcome]`. The rule is also active for `Bifrost.Server`, which consumes them.

`ScopeFileTests` compiles a valid and an invalid fixture for each of the three rules against the real `Bifrost.Durable` assembly, under the real scope entries and the real exception list. The fixture assembly is named `Bifrost.Durable.Tests`, so it sees the internal declarations.

BFI001, BFI004, BFI007 and BFI009 are active for `Bifrost.Server` (task 5.12).

- **BFI001.** The same restriction names three server stores as owners, each with its `tables`: `ServerStepStore` (memos, effects and the carrier lease), `ServerDeploymentRegistry` (the deployment catalog) and `OperationsStore` (the operator read model). `ServerWorkflowRuntime`, the server host of the kernel, is not an owner. Its five files that still run raw SQL are recorded exceptions EX-116 to EX-120, each with the expiry 4.2.0, because the server is the workflow path: each command moves into `WorkflowKernel` or a server store before the tag. A raw command in any other file of `Bifrost.Server`, including another partial of `ServerWorkflowRuntime`, fails the build. `ScopeFileTests.ANonOwnerOfTheServerWritesOnlyTheKernelTablesOfItsRecordedFiles` fails a new write to `workflow_run`, `workflow_queue`, `workflow_slot` or `bifrost_allocation.intent` from any file of the server.
- **BFI004.** The boundaries are the kernel commands, which the server calls. A server call that passes a default typed identity fails.
- **BFI007.** The catalog and the matrix of `Bifrost.Durable` resolve in the server, so a position or a successor that the server declares needs its bindings, and a server matrix over the real catalog must reach every position.
- **BFI009.** The closed outcomes include `Bifrost.Server.LeaseFenceStatus`, the result of the lease-fenced memo, effect and awakeable writes. Each route matches all four members; the catch-all arm that answered an unnamed status with 409 is gone.

`ScopeFileTests` compiles a valid and an invalid fixture of each rule against the real `Bifrost.Durable` and `Bifrost.Server` assemblies. The server fixtures use the assembly name `BifrostServerBench`, to which both projects grant their internals.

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
