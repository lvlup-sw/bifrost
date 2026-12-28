# Implementation plan: repository structure

27 December 2026 · Implementation plan, revision 3 · Baseline: the benchmark layers of stack 701 (up to pull request 697), which merge first · Target release: v4.2.0

This plan moves code to the place its role implies. It changes two behaviors: A3 removes a deprecated assembly, and in A2 some contract methods throw `ArgumentNullException` for a null argument, not `NullReferenceException`.

There are seven changes, A1 to C2. They land as the top five layers of `gh stack` 701, above its benchmark layers:

| Layer | Contents | Branch |
| --- | --- | --- |
| 1 | A1, A2 and A3: the package contents | `claude/structure-1-package-contents` |
| 2 | B1: the folders of `Bifrost.Durable` | `claude/structure-2-durable-folders` |
| 3 | B2, the site part of C1, and the small harnesses of C2 | `claude/structure-3-site-and-server` |
| 4 | The engine comparison of C2, `postgres-dispatch` | `claude/structure-4-engine-comparison` |
| 5 | The microbenchmark part of C1 and the probe part of C2 | `claude/structure-5-micro-and-probes` |

**Why five layers.** One pull request can change at most 150 files. Stack 701 adds 61 files to `postgres-dispatch`, so that folder fills a layer of its own. Five layers also fit in one merge group. Only the top layer pays for a full build, about 50 job-minutes. A lower layer runs the checks that compare it with its base, about 5 job-minutes. Layer 1 is at the bottom because it is the only layer that changes a package, and the only one whose review can change the design.

Layer 1 belongs in the v4.2.0 breaking window. Contracts 0.32.0 is not on NuGet yet, so A1 and A2 need no version of their own. Layers 2 to 5 change no package. Each layer except layer 4 edits `docs/architecture/invariants/`, so those four are priority pull requests.

## Target layout

```text
src/
├── Bifrost/Concurrency/          # ConcurrentPriorityQueue (from contracts/Concurrency)
├── Bifrost.Contracts/            # the C# wire project (from contracts/)
├── Bifrost.Platform.Contracts/   # unchanged
├── Bifrost.Durable/Concurrency/  # the three helpers of src/Shared/Conventions
├── Bifrost.Durable/Workflow/     # no files at its root
└── Bifrost.Server/               # five files at its root
contracts/                        # TypeSpec, JSON Schema, the npm package, the TypeScript SDK; no C#
benchmarks/
├── site/                         # the Astro dashboard
├── micro/                        # Bifrost.Benchmarks
├── engines/                      # cross-engine PostgreSQL comparisons
└── probes/                       # one-off and campaign probes
verification/distributed-workflows/CombinerBench/  # beside its only user
docs/architecture/benchmarks/     # results and reports, unchanged
```

## What a prototype showed

A throwaway worktree applied the A1, A2, B1 and B2 moves and built `Bifrost`, `Bifrost.Contracts`, `Bifrost.Client`, `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Benchmarks` and three test projects, with warnings not treated as errors.

| Question | Result |
| --- | --- |
| Do the moves compile? | Yes. No compile error in any of the four. |
| Does the queue still pass its tests? | Yes. All 231 `Bifrost.Concurrency.Tests` pass from `src/Bifrost/Concurrency` (run on the A1 move alone). |
| What does the API gate find in the queue? | 76 diagnostics for 69 public members with no baseline, one CA1711 and two CA1815. |
| What does it find in `Bifrost.Contracts`? | 1,497 diagnostics for members with no baseline (1,061 in generated files), six CA1062 and one CA1819. The complete baseline has 1,591 lines for each target framework. |
| Which architecture tests fail? | Six of 121. Each pins a path or a count that the pull requests below update. |

The prototype did not run the PostgreSQL suites, the package consumers, the analyzer tests or a .NET 11 build. It did not cover A3 or group C.

## Rules

- **Moves stay moves.** Use `git mv`. Do not edit the body of a moved file in the same change, except where a task says so.
- **Namespaces do not change.** A namespace change breaks callers and the type names in `eng/Bifrost.Analyzers/scopes.json`. Folders in `Bifrost.Durable/Workflow` already differ from namespaces today.
- **Dated records do not change.** Files in `docs/designs`, `docs/plans`, `docs/research` and `docs/handoffs` and old CHANGELOG entries keep the paths of their time. Fix one only if the docs build rejects its link. The benchmark reports in `docs/architecture/benchmarks` are live evidence, so their links move with the code. Their commands do not change.
- **Path filters move with the code.** A stale `if_changed` glob in `.buildkite/pipeline.yml` skips a check without an error. For each moved path, search the pipeline, `CODEOWNERS`, `scripts/`, `eng/`, the architecture tests and `.exarchos/invariants.md`.
- **Verify every layer** with `dotnet build bifrost.slnx`, `scripts/ci/fast-gates.sh`, and `Bifrost.Architecture.Tests` and `Bifrost.Analyzers.Tests`. Each section adds its own checks.

## A1. Move the priority queue into `LevelUp.Bifrost`

**Why.** The queue is runtime code: 10,234 lines in a package that describes itself as wire contracts, against about 2,400 lines of other handwritten C#. Its only product callers are `LocalPool` in `Bifrost` and `PostgresWorkDispatcher` in `Bifrost.Durable`. `contracts/` is exempt from the U-9 baseline check because its records are generated, so this handwritten public API has no gate. Every `LevelUp.Bifrost.Client` install also downloads it.

**Decisions**

- The code goes into `src/Bifrost/Concurrency`, under BSL 1.1 with the rest of the runtime. `Bifrost.Durable` already references `Bifrost` and sees its internals, so no new project, package or roster entry is needed.
- The namespace stays `Bifrost.Concurrency`, and the public types stay public.
- No type forwarder. A forwarder would make the Apache-2.0 wire package depend on the runtime. This is a clean break under U-9.
- The names stay. Suppress CA1711 (the type is a queue, like `PriorityQueue`) and CA1815 (`WorkerSession` is a mutable session, never compared) with a `[SuppressMessage]` and a justification, as `WolverineRole` and `WorkflowTask` do.

**Tasks**

1. Move the 24 files. Add the 69 members to `PublicAPI.Unshipped.txt` for net10.0. Generate the net11.0 baseline with the .NET 11 SDK.
2. Point `Bifrost.Concurrency.Tests` at the new source path, and its `Shipping` alias at `Bifrost.csproj`.
3. Update the path in `eng/Bifrost.QueueMutationProof/Program.cs` and the `queue-mutations` filter in `.buildkite/pipeline.yml`.
4. Change `tests/bifrost-queue-smoke` and `scripts/verify-bifrost-queue.sh` to install `LevelUp.Bifrost`. This probe publishes with NativeAOT, and it now carries the dependencies of `LevelUp.Bifrost`. It is the main risk of A1.
5. In `ab-cpq-campaign.py` and `compare-june-cpq.py`, read the working tree from the new path. For an older commit, `ab-cpq-campaign.py` must still read `contracts/Concurrency`.
6. `QueueDiagnosticBuild.cs` looks for `src/Bifrost.Concurrency`, which does not exist. Correct it to the new path.
7. Keep the `InternalsVisibleTo` entries in `Bifrost.Contracts.csproj`. A build without them fails in `Bifrost`, `Bifrost.Durable`, `Bifrost.AspNetCore` and `Bifrost.Client`.
8. Move the queue section of `contracts/README.md` to `eng/packaging/Bifrost/README.md`. Add a CHANGELOG entry under "Cross-product breaking changes": install `LevelUp.Bifrost` to keep using the queue.

**Also run:** `Bifrost.Concurrency.Tests`, `Bifrost.Services.Tests`, `Bifrost.Durable.Tests` with PostgreSQL, the queue mutation proof, and `scripts/ci/package-consumers.sh`. Compare one queue microbenchmark before and after, because the code changes assembly.

**Done when** `contracts/` has no `Concurrency` folder, the Contracts archive has no `Bifrost.Concurrency` type, and removing a queue member from the baseline fails the build.

## A2. Move the `Bifrost.Contracts` project to `src/`

**Why.** `contracts/` mixes a language-neutral source with a shipping .NET library. The library is outside every rule that applies by the `src/` prefix. A reader also finds two contracts projects with no hint of how they relate.

**Decisions**

- `contracts/` keeps `main.tsp`, `schemas/`, the npm package and the SDK. The `.csproj`, the handwritten C# and `Generated/*.cs` go to `src/Bifrost.Contracts`. The package ID, assembly name, namespaces and Apache-2.0 license stay the same.
- `Bifrost.Contracts` gets a full baseline, generated records included, and the exemption in U-9 ends. The schema diff does not see a C#-only break, such as a renamed record parameter.
- `Bifrost.Platform.Contracts` does not merge into it. The two have separate TypeSpec sources and emitters, and a merge would move about 970 files with no gain for a consumer. Each README states the split instead: *wire* is what crosses HTTP, *platform* is the workflow IR, SDLC events and diagnostics.

**Tasks**

1. Move the C# files and the project. Correct its relative paths to `contracts/schemas`, the README, `artifacts/`, `eng/` and the platform project.
2. Write the two C# outputs of `contracts/scripts/generate.mjs` to `src/Bifrost.Contracts/Generated`. Confirm that `check:generated` still fails on a hand edit.
3. Update the project references in `src/`, `tests/` and `scripts/benchmarks`, including the one in `Bifrost.Durable.csproj`, and the project path that `ServiceDeclarationTests.Unions.cs` writes into its fixture.
4. Update `eng/release/pack.sh`, `scripts/pack-to-local-feed.sh`, `scripts/ci/schema-ownership.sh`, `.github/workflows/publish.yml` (it reads `<Version>` from the project), and `docs/operations/service-release.md`.
5. Update the pinned values: `WireProject` in `ServiceRoleDependencyTests`, the ring counts in `RepositoryEnrollmentInventoryTests` (with A3 already applied: ring 1 from 35 to 36, ring 3 from 32 to 31), the ring in `AnalyzerWiringTests` (`Tool` to `Product`), and the path in `test_local_pipeline.py`.
6. Add the net10.0 and net11.0 baselines. Generate each with its own SDK, because `WorkflowCompletion.cs` and `WorkflowStart.cs` compile differently on .NET 11. Fix the six CA1062 findings with guard clauses, and fix or justify the CA1819. Remove the exemption from U-9 and check 9.1, and correct the library count in U-9.
7. Remove `ContractsVersion` and its history comment from the platform project. It reads 0.20.0 while the package is 0.32.0. `schema-diff.sh` takes the new version from `contracts/package.json`, but it reads the version of the base commit from `ContractsVersion`. Change that read to `contracts/package.json` in the same change, or every later pull request fails. Give the platform assembly the version of the package.
8. In `bifrost.slnx`, put every project under `/src/`, `/tests/`, `/samples/` or `/eng/`, and delete the empty `/contracts/` and `/packages/` folders. Do not add projects, because each one lengthens the solution build.

**Also run:** `scripts/ci/contracts.sh`, `scripts/ci/schema-diff.sh`, `scripts/ci/release-dry-run.sh`, and both contracts test projects.

**Done when** `contracts/` has no `.cs` or `.csproj` file, and the NuGet and npm archives list the same files as before the move.

## A3. Remove `Bifrost.Rag`

**Why.** The project calls itself deprecated, and its types are `[Obsolete]`, but `LevelUp.Bifrost.Agents` still ships the assembly. U-9 asks for clean breaks without `[Obsolete]` shims. No sample, template or other product project uses its types. It also makes a loop: `Agents` bundles `Rag`, and `Rag` references `Agents`.

**Tasks**

1. Search basileus, valkyrie and dynatoi for `Bifrost.Rag`, `IVectorSearchAdapter` and `VectorSearchResult`. The search found no code that uses them; see [Decided](#decided).
2. Delete `src/Bifrost.Rag` and `tests/Bifrost.Rag.Tests`, the `BundleProject` in `Bifrost.Agents.csproj`, and `IVectorSearchAdapter` with `VectorSearchResult` in `Bifrost.Agents`. Mark the members `*REMOVED*` in the baselines.
3. Remove the entries in `bifrost.slnx`, `scopes.json`, `scripts/ci/coverage.sh`, the `Bifrost.Agents.Tests` reference and the ring counts (ring 1 from 36 to 35, ring 2 from 43 to 42).
4. Keep `docs/src/content/docs/reference/api/rag.md` as the migration page, and change "obsolete" to "removed in 4.2.0". Update `docs/adrs/integrations.md`, which still plans work for this project.
5. In `.agents/skills/bifrost-design-invariants/SKILL.md`, correct the claim that workflows lower to Wolverine and Marten.

**Also run:** `Bifrost.Agents.Tests` and `scripts/ci/package-consumers.sh`.

**Done when** the `LevelUp.Bifrost.Agents` archive has no `Bifrost.Rag.dll`.

## B1. Group `Bifrost.Durable/Workflow`

**Why.** 107 files and about 41,700 lines sit at the folder root, beside eight subfolders that already work.

| Folder | Files | Contents |
| --- | --- | --- |
| `Admission/` (new) | 23 | `DurableRemoteJobAdmission*`, `DurableTypedJobAdmission`, `WorkflowAdmission`, `DurableStandaloneJobStore*`, `DurableSubmissionBinding`, `DurableJobCapabilities`, `DurableImportedWorkStop`, `RetainedBifrostJournal*`, `RemoteWorkflowSearchTypeForwarders` |
| `Coordinator/` (new) | 14 | `DurableCoordinator*`, `DurableEagerCoordinatorBridge`, `DurableActivationExecutionCache`, `DurableWorkflowDocuments`, `DurableWorkflowMessages`, `WorkflowDurablePositions`, `WorkflowReviewResolution`, `WorkflowBatchGroup*` |
| `Dispatch/` (new) | 13 | `DurableDispatcher`, `DurableDispatchRoutes`, `DurableBatch{Dispatcher,Binding}`, `DurableDependency{Binding,History}`, `DurableExternalWorkBinding`, `DurableFairnessBinding`, `DispatchExternalWorkOptions`, `DurableCapacityWakes`, `DurablePoolAdministration`, `Durable{Pool,}TenantCounts` |
| `Runs/` (new) | 12 | `DurableWorkflowClient`, `DurableWorkflowRuns`, `DurableWorkflowRunCensus`, `DurableWorkflowSignalAdapter`, `WorkflowRun*`, `WorkflowHistory`, `WorkflowHistoryReader.Children`, `PostgresWorkflowInspectionSource` |
| `Execution/` (new) | 11 | `DirectStepExecution*`, `IStepExecutor`, `DurableOutcomeWriter*`, `DurableCompletionBatch*`, `DurableInferenceCompletion`, `VisitAndResultStore`, `CanonicalJsonDigest` |
| `Kernel/` (exists) | +10 | `EmbeddedWorkflowKernelService`, `EmbeddedWorkflowKernelStore*`, `WorkflowPendingDeadlineSweeper` |
| `Hosting/` (new) | 10 | `DurableWorkflow{Registration,Options,Schemas}`, `DurableProducer{Registration,Preflight}`, `DurableSchemaPreflight`, `DurableStartupWarmer`, `DurableStorageMigration`, `DurableHostResources`, `WorkflowApplicationRegistration` |
| `Messaging/` (new) | 5 | `IDurableMessagingSeams`, `PostgresDurableMessageTransport`, `SqlDeliveryAndEmissionStore`, `TerminalMessageRelay`, `DurableTerminalMessages` |
| `Transactions/` (new) | 5 | `WorkflowTransactions*`, `WorkflowTransactionContext`, `WorkflowStartTransactions`, `StagedWorkflowStart` |
| `Diagnostics/` (new) | 4 | `ExecutionDiagnostics`, `TaskLogJournal`, `DurableTracing`, `DurableExecutionTelemetry` |

The `Conventions` folders name the project that introduced their code, not what the code does. Split them by role:

- `Workflow/Conventions`: `LifecycleAndDrain` to `Hosting/`, `SlotReservation` to `Dispatch/`, `PhaseWitnesses` to `Transactions/`, `RunDomainDiscriminators` to `Kernel/`.
- `src/Shared/Conventions`: `EpochStampedCache`, `MonotonicWakeSignal` and `PoolReentrancyDetector` go to `src/Bifrost.Durable/Concurrency`. Only `Bifrost.Durable` compiles them, so they are not shared. Remove the link in `Bifrost.Durable.csproj`, and update the three links in `Bifrost.Architecture.Tests.csproj`.

**Tasks**

1. Move the files.
2. Update the references in `.exarchos/invariants.md` and U-1, U-10, U-11, U-12, U-13, U-17 and U-18, the constant in `DurablePositionRuleTests`, `docs/adrs/system-index.md`, and the links in the published docs.
3. Regenerate the paths in `scripts/ci/schema-ownership.expected`. Only paths may change: compare the file with the path column removed.

**Also run:** `scripts/ci/schema-ownership.sh`. `Bifrost.Durable.Tests` need only the PR build, because no code changes.

**Done when** `Workflow/` has no file at its root, no `Conventions` folder remains in `src/`, and `git diff -M --stat` shows every move as a pure rename.

## B2. Group `Bifrost.Server`

| Folder | Contents |
| --- | --- |
| `Runtime/` | `ServerWorkflowRuntime*` (with the `Compensation` and `Composition` parts of stack 701), `ServerWorkflowModels`, `HttpRemoteContinuationBindings`, `CrossDomainRelayAndEpochRouting` |
| `Storage/` | `ServerWorkflowStore*`, `ServerStepStore*` |
| `Execution/` | `HttpStepExecutor`, `BifrostServerSdkBridge`, `Rfc6901JsonPointer` |
| `Deployments/` | `ServerDeploymentRegistry`, `RuntimeCalendarEndpoints`, `FetchHandlerBinding` |
| `Operations/` (exists) | add `ServerAlertSignals`, `BifrostServerTelemetry`, `TenantScopedWorkflowInspectionSource` |
| root | `BifrostServerOptions`, `BifrostServerRegistration*`, `AuthenticatedRouteBuilders`, `BifrostServerSharedDatabaseAdmission` |

**Tasks.** Move the 28 files. Update U-10, the `ServerStepStore` reference in `.exarchos/invariants.md`, and the server paths in `ScopeFileTests`.

**Done when** the five files above are the only `.cs` files at the project root.

## C1 and C2. One home for benchmark code

**Why.** Benchmark code is in five places: `benchmarks/`, `src/Bifrost.Benchmarks`, `scripts/benchmarks`, `scripts/bench` and `verification/benchmarks`. `src/` is for products, and a build rule and an architecture test carry an exception for the benchmark project there.

**Decisions**

- Code goes under `benchmarks/`. Results stay in `docs/architecture/benchmarks`: the site imports eight of its files, and the README and published docs link to them on `main`.
- The code moves in three layers, because of the limit of 150 files. The site moves first, so that it leaves the root of `benchmarks/` before other folders arrive.
- `CombinerBench` goes to `verification/distributed-workflows`. Only `sustained_probe.py` runs it, and the checksum file of that folder already covers it.

**C1: site and microbenchmarks**

1. Move `benchmarks/*` to `benchmarks/site/`, and `src/Bifrost.Benchmarks` to `benchmarks/micro/`. The project keeps its name.
2. Give the `../../../docs` imports in `report.ts` and `suites.ts` one more level.
3. Update `benchmarks-site.sh`, `benchmarks-deploy.sh`, `benchmark.sh`, `benchmark-full.yml`, the pipeline filters, `.gitignore` and `docs/operations/benchmarks-ci.md`. In `benchmarks-deploy.sh`, update both the `git diff` path list and the `runs.json` path.
4. Delete the exceptions that the move makes obsolete: the project name in `BifrostMultiTarget` (`Directory.Build.props`) and the prefix in `TelemetryNamesTests`. Update the ring counts. The project moves from the product ring to the tool ring, so confirm that no analyzer coverage is lost.

**C2: engine comparisons and probes**

1. Move `verification/benchmarks/{postgres-dispatch,postgres-grant-next,operations}` to `benchmarks/engines/`, and `scripts/benchmarks/*` and `scripts/bench/*` to `benchmarks/probes/`.
2. Update the ring 4 prefix in `Directory.Build.targets` and its twin in `RepositoryEnrollmentInventoryTests`, the prefixes in `TypeScriptEnrollmentInventoryTests`, the paths in `ReleaseContractTests` and `AnalyzerWiringTests`, the linked file in `Bifrost.Durable.Tests.csproj`, `fast-gates.sh`, U-20 with its deterministic checks, `.exarchos/invariants.md`, and the scripts in `verification/` that call the harness.
3. Correct the relative project references and the repository-root lookups in the moved scripts. Run each script with its help or dry-run option.
4. The `benchmarks/**` filter now also matches harness code. Narrow the site step to `benchmarks/site/**`.
5. `qualify.py` and `short_jobs.py` read the harness of an older commit. Let them fall back to the old path.

**Also run:** `scripts/ci/benchmarks-site.sh`, `scripts/ci/benchmark.sh`, and `scripts/ci/dispatch-benchmarks.sh`. After the stack merges, confirm that one dashboard deploy succeeds, because no pull request step runs the deploy. Directly after the merge, change `infra.workers` in `ci/workloads/native_enrollments/bifrost.json` of `lvlup-sw/.github` from `benchmarks` to `benchmarks/site`. The check there compares the record with the live `main`, refuses a mismatch and then blocks the CI release of every repository.

**Done when** `benchmarks/` is the only folder with benchmark code, and `src/` has no non-product project except the contracts code generator.

## Not in this plan

- **`tools/conventions` stays.** It holds a pinned snapshot from the shared conventions repository, whose install steps name that exact path. The next snapshot would restore it.
- **Large files stay whole.** The counts are rounded. `PostgresWorkDispatcher` (5,200 lines), `LocalPool.ConcurrentDequeue` (5,000), `EmbeddedWorkflowKernelService` (4,900) and `HttpStepExecutor` (4,300) need design work, not a move.
- **`Ontology` and `Knowledge` stay different.** The packages say `Knowledge` and the projects say `Ontology`. A rename breaks every consumer of that line.
- **Old benchmark results stay.** The 160 files take 4.9 MB, and dated reports cite them.

## Decided

**A3 stays in v4.2.0.** It depended on what the consumers use. A GitHub code search of basileus, valkyrie, dynatoi and exarchos on 27 December 2026 found no reference to `Bifrost.Rag`, and found the two adapter types only in design documents and one recorded test response. The search covers the default branches only.
