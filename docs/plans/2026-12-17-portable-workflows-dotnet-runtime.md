# Implementation plan: the engineering convention and portable workflows in v4.2.0

17 December 2026 · Implementation plan, revision 6 · Baseline: `main` after stacks 608 and 639 · Design: [revision 13](../designs/2026-12-17-portable-workflows-dotnet-runtime.md)

Part II of the design, portable workflows, ships whole in v4.2.0. Part I, the engineering convention, is registered in v4.2.0 and applied to the workflow path. The work is one stack of six pull requests. There is no feature flag, no reduced first release and no later parity stage. The other subsystems adopt the convention in a second stack, which has its own plan.

## The stack

| PR | Title | Owns | Files (estimate) | Build cost (estimate) |
| --- | --- | --- | --- | --- |
| 0 | Adopt the convention and close the stale-lease writes | The invariant catalog, the internal analyzer, the lock-wait harness, three lease owners, this plan and the design | 68 (55 to 85) | 29 agent-minutes |
| 1 | Define the format 4 contract | `src/Bifrost.Platform.Contracts`, AGWF ids, the decision record, SDK authoring | 92 (85 to 110) | 27 |
| 2 | Plan and evaluate portable workflows | `src/Bifrost`, the generator, samples | 105 (94 to 124) | 25 |
| 3 | Commit every transition through one kernel protocol | All workflow SQL, the kernel, waits and composition on both hosts, the program store | 116 (104 to 134) | 29 |
| 4 | Run every workflow on the kernel | Supervised pools and recovery hosts. Deletes the document path | 130 (120 to 140) | 29 |
| 5 | Serve portable workflows and ship the TypeScript SDK | Server planning, routing, pools, transport, the SDK client and worker, operator verbs, the upgrade, release wiring, acceptance, docs | 114 (102 to 136) | 33 |

The order is strict, and each pull request builds and passes alone.

**Why six.** The scope is about 625 changed files. A limit of 135 for each pull request, a margin under 150, needs at least five. Pull request 0 stays apart, because every later pull request builds on the fixed lease writes and on the analyzer. Pull request 4 stays apart, because the deletion alone touches 103 files that name the old types. The two hosts cannot be split, because both call the same SQL functions.

**File limit.** Count files before review starts. Never move a task from 3 to 4. Pull request 4 is the tightest: its estimate of 130 includes about 6 files for 4.5. If it passes 135, split it into "admit every pool and host" (4.1 to 4.3) and "delete the document path" (4.4 and 4.5). If pull request 5 passes 135, move 5.14, which is documents and the benchmark harness, into its own pull request. Each split costs a seventh build, about 29 agent-minutes more, and rules 1 and 2 below then count seven layers. Do not split the hosts.

## CI cost

CI selects steps by path, so a code change pays for almost the full plan, whatever its size. The number of code builds sets the cost.

| | Builds of code | Agent-minutes |
| --- | --- | --- |
| This plan, all builds pass the first time | 6 | about 172 |
| The earlier draft with 24 pull requests | 25 | about 670 |

Both need two more release pull requests, about 39 agent-minutes. The times are medians of 67 builds from 12 to 17 December.

**Prerequisites.** Stacks 608 and 639 merge first and need 8 builds of their own, one for each layer. #632 needs one more if it lands. This plan adds no build to them.

Repeated builds are the larger waste. Recent code pull requests needed 2.2 builds each, and `coverage` or `package-consumers` was a failed step in every failed build. These rules address that:

1. **Build the whole stack locally first.** Open it only when all six layers are green with `scripts/ci/local.sh --base <previous layer>`. At a minimum, run `coverage` and `package-consumers`.
2. **Build the top layer first.** Its tree holds all six layers, so one build finds most faults. When it passes, build the other five together.
3. **Freeze `main`** from the first build to the merge, then land the stack with one `gh stack merge`. Any other merge in that window costs six builds.
4. **Fix high.** After review starts, put each fix in the highest layer that can hold it. Collect one round of findings, push once, build once.
5. **Do not edit `.buildkite/pipeline.yml`.** It selects every step and gates nothing in its own pull request. Put new checks into the existing step scripts: `scripts/ci/contracts.sh`, `scripts/ci/coverage.sh` and `scripts/ci/durable-validation.sh`.
6. **Avoid project files in `src/`.** A change to `src/*/*.csproj` adds the release dry run. The codec goes into `src/Bifrost/Services/Compilation`, which the generator already links. The server reaches the planner through `Bifrost.Durable`. The internal analyzer is a project in `eng/`, and product projects load it through `Directory.Build.targets`.
7. **One owner for each shared file.** The invariant catalog and the `BFI` catalog in 0, with one later edit of the catalog in 4. `Directory.Build.targets` and `bifrost.slnx` in 0 only. In `eng/Bifrost.Analyzers/`, the scope file gains entries in 2, 3 and 5, and the exception list changes in 3 and 4. `DeterministicChecksTests.cs` in 0 for `BFI` ids and in 1 for `BF` ids. `scripts/ci/durable-validation.sh` in 0, then 3. `CLAUDE.md` in 0, 1 and 4. *Architecture.Tests* in 0 and 4. `scripts/ci/coverage.sh` in 0, then 5. AGWF ids in 1. `src/Bifrost` PublicAPI in 2. `StoreDefinition.cs` in 3, with one later edit in 4 for the allocator store. Durable PublicAPI in 3, 4 and 5. Server, Client and Server.Sdk PublicAPI and `CHANGELOG.md` in 5.
8. **Documents go with the code that they describe.** This plan and the design go into 0.

A maintainer or the steward starts each build.

## Before the stack

1. Stack 608 (#591, #606, #607, #609) and stack 639 (#633, #634, #635, #637) merge into `main`. Both add allocator migrations 45 and 46, so the second one to merge renumbers.
2. #632 is in neither stack. It compiles the integer-slot transition table that the planner uses. If it does not merge, task 2.3 builds that table itself.
3. Cut no v4.2.0 tag, including a pre-release, before this stack merges. A tag freezes migrations 4 to 7.
4. On that `main`, record the evidence that the work must keep: the benchmark arms for v4.1.0 and for `main`, and the exchange counts of both hosts.
5. Take the file counts again. Stack 639 changes about 25 of the files that this plan names, and it adds to the `DurableCoordinator` files that pull request 4 deletes.

Writing can start now for pull request 1, for tasks 0.1, 0.2 and 0.4, and for tasks 2.2 and 2.4. They rebase over #633, which changes `main.tsp`, `emit-zod.mjs`, `ServiceDefinition.cs` and `RoleArtifacts.cs`. The rest starts after step 1, because #634 changes the kernel lanes, `DurableCoordinator` and both hosts.

## Rules for every task

- **Migrations.** Edit workflow migrations 4 to 7 in place, and the allocator migration that creates `coordinator_record`. If a tag already holds them, put the changes into migration 8 as new function versions that drop the old ones. Everything new goes into one migration, `20261217000008_PortableWorkflows`. A function that is new in v4.2.0 is named `_v1`. Where a released function changes its contract, the new one gets the next number and the old one is dropped. Update the shape digests and counts in `StoreDefinition.cs` and `WorkflowStoreTests.cs`. Developer databases must drop their `bifrost_*` schemas.
- **SQL functions** are PL/pgSQL, pin `enable_seqscan` and `jit`, force a generic plan when they take arrays, probe by key, and lock in one statement and read in the next.
- **Replace, then delete.** A task that moves callers to a new path removes the old path in the same pull request.
- **Verification.** Low risk: build and analyzers. Medium: also the scoped tests, and one check that the test fails without the change. High: also the PostgreSQL suites on both hosts.
- **Each defect that exists in v4.1.0** (B-3, B-7, B-8, B-9, B-11) starts with a test that fails on the current code.
- **Runs from 4.1.0.** Runs in the kernel tables continue (task 5.10). Runs in Marten documents do not. Write no import, converter or drain gate for documents.
- **Ownership writes.** A function that checks a lease or a deadline locks first, then samples `clock_timestamp()` once. An expiry equal to the sample is stale, and a new expiry derives from the same sample. It takes no current time from its caller. A stale result writes nothing.
- **Types before rules.** A new kernel command takes typed identities and an expected claim. A new outcome set is a closed type with a required match. Restrict construction with a private nested type, not with `internal`.
- **Broken control.** A test for a live decision also runs a deliberately broken implementation, which must fail it. A test waits on an observed event, never on elapsed time. A database case that did not run is a failure, not a skip.
- **Three answers.** The description of each pull request states, for each requirement that it closes, the construction, compilation and conformance answer from the design.

*Durable.Tests* means `tests/Bifrost.Durable.Tests`, and the others follow the same form.

## PR 0. Adopt the convention and close the stale-lease writes

Design: Part I, DR-16 to DR-19. Defects B-12 to B-14.

- **0.1 Register the convention.** Risk: low.
  Files: `docs/architecture/invariants/` (ten new files, `README.md`, `deterministic-checks.md`), `.exarchos/invariants.md`, *Architecture.Tests*, `CLAUDE.md`, this plan, the design.
  Done when: U-10 to U-19 are in the prose catalog, the index and the machine-readable twin, and the pairing test passes. Each entry states its owner, its three answers and its enforcement scope. Each boundary that v4.2.0 does not convert is a listed exception with the expiry v4.3.0. The pairing test also requires an owner, three answers and a scope in each entry. An inventory test discovers every project that references Npgsql and fails on one that is neither converted nor listed, on a stale owner, on an exception that grew, and on an exception past its release. Discovery reads the restored reference closure, so a transitive reference counts. A deliberately incomplete entry fails both tests.
- **0.2 Build the lock-wait harness.** Risk: medium.
  Files: `tests/Shared/` (linked sources, not shipped), *Durable.Tests*, *Server.Tests*, `tests/Bifrost.Agents.AgentFramework.Npgsql.Tests`, `scripts/ci/durable-validation.sh`, `scripts/ci/coverage.sh`.
  Done when: a case holds a row lock in one session, starts the write in a second session while the lease is live, sees the block through `pg_blocking_pids`, and releases after database time passes the expiry. A case that times out before it blocks fails. The harness is internal and adds no public API. A job fails when the database is missing or when a case named in `scripts/ci/lock-wait-cases.tsv` did not run: `durable-validation.sh` for the durable and server cases, and the behavioral lane of `coverage.sh` for the agent session cases. The self-tests of the harness do not count.
- **0.3 Close the six stale-lease writes.** Risk: high. After: 0.2.
  Files: `DirectStepExecutionService.cs`, `PostgresDurableAgentSessionStore.cs`, `ServerStepStore.cs`, *Durable.Tests*, *Server.Tests*, the agent session tests.
  Done when: for each of the six writes (carrier rotate, carrier park, session commit, session renew, memo with a carrier lease, memo with a kernel lease), and for the effect permit and effect observation of `ServerStepStore` that the review found with the same defect, the present SQL passes every earlier check, blocks on the intended lock and then fails the control because it writes after expiry. The fixed write passes. Each write also has a live lease, a lease that is expired at entry, a replaced owner, and a wrong scope or revision, and the ordinary direct controls run beside the carrier cases. Each case starts at the public entry point, on installed migrations, under the workload role, and checks the returned outcome and the stored rows. A stale write returns its own stale result, `StaleLease` for a memo, and never a retry, a timeout or an authorization error. No public signature and no schema changes. A write that no route reaches is removed, with a routing test.
- **0.4 Add the internal analyzer.** Risk: medium.
  Files: `eng/Bifrost.Analyzers/` (new: the rules, one scope file, one exception list), `tests/Bifrost.Analyzers.Tests/` (new), `Directory.Build.targets`, `bifrost.slnx`, the `BFI` catalog, `DeterministicChecksTests.cs`.
  Done when: every product project loads the analyzer. A check of the packed archives finds it in none, and a deliberately broken load fails the build. The harness compiles one valid and one invalid fixture for each of BFI001, 004, 005, 007 and 009, and fails when an invalid one builds. Each diagnostic names the forbidden symbol, the correct entry point and its invariant. The duplicate check covers `BFI` ids. A rule is active for a project only through the scope file, and no project is in it yet. Clean and incremental build times are recorded as the baseline, and the loaded analyzer adds at most 10% to each, a starting value.

## PR 1. Define the format 4 contract

Design: DR-1, DR-2, DR-3, DR-11, DR-13, DR-14.

- **1.1 Bundle the output of a contract family.** Risk: high. Do this first, because the file limit depends on it.
  Files: `RecordEmitter.cs`, `emit-zod.mjs`, `scripts/contracts-codegen.sh`, *Platform.Contracts.Tests*.
  Done when: one family with a recursive `anyOf` union gives one schema, one C# file and one Zod file, and existing families do not change.
- **1.2 Write the decision record.** Risk: low.
  Files: `docs/adrs/`, links in the two older records and in `kernel-v1.md`, `eng/api/workflow-vocabulary.yml`.
  Done when: the record names each passage that it replaces, and each passage links to it.
- **1.3 Author the service and expression TypeSpec.** Risk: high. After: 1.1.
  Files: `Workflow/ServiceDefinitionV4.tsp`, `Workflow/PortableExpressionV1.tsp`, `main.tsp`.
  Done when: the contract covers every kept member and every position of DR-3, with first-child selection, schema adapters and run migration. `scripts/ci/contracts.sh` has no drift and `scripts/ci/schema-diff.sh` reports no breaking change.
- **1.4 Author the server bodies.** Risk: medium. After: 1.1.
  Files: `src/Bifrost.Platform.Contracts/Server/`.
  Done when: fixtures prove that start, signal, snapshot, memo and deployment equal the JSON of the present C# records. Approval, program, adapter, migrate and abandon bodies exist.
- **1.5 Add job contracts to handler discovery.** Risk: medium.
  Files: `HandlerProtocolV1.tsp`, `fixtures/handler-protocol-v1/cases.json`.
  Done when: an old manifest is still valid, and the optional field has valid and invalid cases.
- **1.6 Register diagnostics.** Risk: low.
  Files: `AgwfCatalog.tsp`, `src/Bifrost.Generators/Diagnostics/WorkflowDiagnostics.cs`, the four id lists in *Platform.Contracts.Tests*, `DeterministicChecksTests.cs`, `docs/src/content/docs/reference/diagnostics/agwf-agsr.md`.
  Done when: new ids start at `AGWF054`, each has a descriptor with the same severity, title and message, the duplicate check also covers `BF` ids, and *Generators.Tests* passes with no reporting site yet.
- **1.7 Publish the fixtures.** Risk: medium. After: 1.3.
  Files: `fixtures/service-definition-v4/`, `contracts/Bifrost.Contracts.csproj`, `contracts/package.json`, `contracts/package-lock.json`, `CLAUDE.md`.
  Done when: each position has a valid and a wrong-type document, a test fails on a position without both, both archives contain the fixtures, and the candidate version is 0.32.0.

- **1.8 Create the SDK package with authoring.** Risk: high. After: 1.7.
  Files: `contracts/sdk/` (new: `package.json`, lockfile, authoring and canonicalizer sources, tests), `scripts/ci/contracts.sh`, `scripts/check-licenses.py`, `tools/conventions/enrollment.json`, `AGENTS.md`, `CLAUDE.md`.
  Done when: `scripts/ci/contracts.sh` tests the package on Node 22 and 24. Each fixture gives the canonical bytes and digest that the fixture states. Golden documents are stable, and the vocabulary check passes. The package is private.

## PR 2. Plan and evaluate portable workflows

Design: DR-1 to DR-6, DR-11, DR-18, DR-19. Defect B-7.

- **2.1 Capture golden traces from the present code.** Risk: medium. Do this before any extraction.
  Files: `tests/Bifrost.Services.Tests/Traces/`, *Durable.Tests*.
  Done when: traces exist for each node kind, each outcome edge, timeouts, the expired-dispatch fold, retry key suffixes, first-child selection and reverse compensation. A changed guard fails a replay. A small independent state model gives the expected state and terminal result of each trace, and each generated command history records its seed.
- **2.2 Pin every legacy digest.** Risk: low.
  Files: `ServiceCompilerTests.cs`.
  Done when: each golden service has a literal digest for each normalization that it supports.
- **2.3 Extract the one planner.** Risk: high. After: 2.1.
  Files: `ContinuationPlanner.cs`, `WorkflowTransitionTable.cs`, `LocalWorkflowRunner.cs`.
  Done when: the walk, boundary selection and dispatch preparation exist once, with injected identities and time. The local runner uses it, and a parent, a child and a completion fold give 1111 where the baseline gives 1. The legacy traces replay unchanged. The durable coordinator adopts it in 3.6.
- **2.4 Implement the RFC 8785 codec and the header probe.** Risk: high.
  Files: `src/Bifrost/Services/Compilation/CanonicalGraphJson.cs`, `ServiceCompiler.cs`, *Services.Tests*, *Generators.Tests*.
  Done when: the published vectors and shared fixtures pass in the runtime and in the generator. Format 99 and an unknown feature give `BF102`, and malformed JSON still gives `BF001`.
- **2.5 Read, validate and carry format 4.** Risk: high. After: 2.4.
  Files: `ServiceDefinition.cs`, `WorkflowDefinition.cs`, `GraphValidator.cs`, `WorkflowValidator.cs`, `RoleArtifacts.cs`, `CompiledJobCatalog.cs`, PublicAPI baselines.
  Done when: the digest equals the hash of the input bytes, the reflection test finds an entry for every member, a changed guard leaves the worker and dispatcher manifests equal, and a format 4 program can import a format 1 module.
- **2.6 Build the flat plan and evaluator.** Risk: high. After: 2.3, 2.5.
  Files: `src/Bifrost/Execution/Portable/`.
  Done when: all traces pass in portable form, results are equal before and after a `jsonb` round trip, no operator uses `double`, and allocation is equal for 1, 6 and 100 pure nodes with one parse and one write.
- **2.7 Check types, schemas and cost.** Risk: high. After: 2.6.
  Files: `src/Bifrost/Services/Compilation/`, `src/Bifrost/Execution/Portable/`.
  Done when: each wrong-type document is rejected with its id and path. .NET and Zod agree on each schema fixture. One pass checks duplicates, schema, `NUL`, exponents and size. A property test finds no accepted program that passes the limit at run time, with expired deadlines included. The measured limits are in the design.
- **2.8 Cache compiled programs.** Risk: medium. After: 2.6.
  Files: `src/Bifrost/Execution/Portable/`, `InMemoryCacheBoundingTests.cs`.
  Done when: 500 concurrent misses compile once, a warm lookup is synchronous and allocates nothing, limits hold for host and tenant, and a plan in use is never evicted.
- **2.9 Lower C# to portable expressions.** Risk: high. After: 2.6.
  Files: `CheckedInlineExpression.cs`, `ServiceDeclarationPipeline.InlineBindings.cs`, `DeclarationInterpreter.InlineBindings.cs`, `DeclarationInterpreter.WorkflowRoutes.cs`, the service attribute.
  Done when: each accepted form gives equal JSON through the C# binding and the evaluator, named expression-bodied methods lower, each form that is not portable reports one `AGWF` id with its span, and `InlineEmissionTests` passes unchanged.
- **2.10 Check the data profile and convert the samples.** Risk: medium. After: 2.9.
  Files: `SerializedContractWalker.cs`, `SerializerContractValidation.cs`, `samples/`, golden documents.
  Done when: a host with another naming policy, enum form, number form or converter fails at startup. Each route fixture and sample workflow lowers to a golden format 4 document with equal results on the local runner, or is listed with its reason. `OrderExport` and `Bifrost.PrAssurance` run on PostgreSQL in CI, so they keep their present format until 3.11.

- **2.11 Keep planning deterministic by compilation.** Risk: medium. After: 2.3, 2.6.
  Files: `eng/Bifrost.Analyzers/`, the planner, the evaluator, `CanonicalGraphJson.cs`.
  Done when: BFI005 is active for the planner, the evaluator and the canonical codec. An ambient clock, a random GUID or other entropy there fails the build, and an invalid fixture against the real declarations proves it. The planner takes time and identities only through its facts. Build times stay within 10% of the baseline of 0.4.

## PR 3. Commit every transition through one kernel protocol

Design: DR-3 to DR-5, DR-7 to DR-11, DR-15, DR-17 to DR-19. Defects B-1 to B-6, B-8, B-10, B-11.

- **3.1 Write the schema.** Risk: high.
  Files: workflow migrations 4 to 7 in place, migration 8, `StoreDefinition.cs`, `WorkflowStoreTests.cs`.
  Done when: the schema holds the program, pointer, owner and adapter tables, the per-tenant catalog epoch with the statements that raise it, the format column, arm outcome rows, emission relay state, run-ready rows and the two due indexes. The kernel write functions take an optional recovery epoch and commit nothing when it has moved. `migrate_run_v1` and `abandon_run_v1` exist with SQL tests. No later task adds or changes a workflow function. Unneeded unreleased functions are gone. Bytes that do not match their key are refused, and a second service cannot take an owned name.
- **3.2 Gate the store and count exchanges.** Risk: low. After: 3.1.
  Files: `scripts/ci/schema-migrations.sh`, `scripts/ci/durable-validation.sh`, shared test helper.
  Done when: CI upgrades a populated v4.1.0 workflow store and keeps its runs and signals, and the helper fails a test on one added query.
- **3.3 Batch the snapshot read.** Risk: medium. After: 3.1.
  Files: migration 8, `WorkflowKernel.Functions.cs`.
  Done when: 128 runs take one statement, the read returns at once while another session holds a lock, and program bytes come once for each distinct missing digest. A parent with 32 settled arms is planned from one snapshot.
- **3.4 Register waits and apply inputs.** Risk: high. After: 3.3.
  Files: migration 8, `WorkflowKernel.WaitInputs.cs` (new), `WorkflowKernel.Functions.cs`.
  Done when: a batch of 128 with one `\u0000` payload, one stale, one duplicate, one conflict and one missing grant commits the other 123. Crossed generation scopes do not deadlock. A saved decision is applied after its deadline. A signal buffered during a retry or a sleep leaves the queue row unchanged. A decision failure keeps its input. A reserved slot gives the successor its lease in the same commit. A locked run or generation row gives `Busy` for that item only. After three lost races a signal is stored with its wake in one commit, or the caller gets `Busy` with nothing stored. Each further buffered signal costs one exchange.
- **3.5 Change the finish, hand-off and cross-pool functions.** Risk: high. After: 3.1.
  Files: migration 8, `WorkflowKernel.Slots.cs`, `WorkflowKernel.Handoffs.cs`, `WorkflowKernel.Lanes.cs`, `EmbeddedWorkflowKernelService.cs`.
  Done when: child settlement and the ledger entry commit with the outcome. 32 arms that settle in one flush join once. Two compensable arms in one batch each keep one entry. A cross-pool step takes one exchange. The unread parameter is gone, and one atomic counter replaces the three locks in the depth test. Two producers that compete for one slot, through cancel, transfer, park and retry, never leak a slot or spend one twice, and a release that runs twice fails that test.
- **3.6 Move the embedded host.** Risk: high. After: 3.4, 3.5.
  Files: `EmbeddedWorkflowKernelStore*.cs`, `EmbeddedWorkflowKernelService.cs`, `DurableCoordinator.Kernel.cs`, `WorkflowTransactions.CallerOwned.cs`.
  Done when: every way into a wait uses `register_wait_v1`. A host killed between registration and apply still finishes the run. A binding double sees no call during an open kernel transaction. Caller mode covers savepoint rollback and a retryable deadlock, and a caller transaction that stays open after an approval does not delay a start in the same pool. The old evaluate-under-lock route is deleted. A lane, a sweeper and a wake listener that are stopped and replaced leave no callback that acts on the new generation.
- **3.7 Move the server's waits.** Risk: high. After: 3.4.
  Files: `ServerWorkflowRuntime.cs`, `ServerWorkflowRuntime.Recovery.cs`, `ServerWorkflowRuntime.Operators.cs`.
  Done when: no committed server run is `Waiting` without its visit. An approval stays decidable after pause and resume, and its deadline still fires. A repeated signal id stays a duplicate after resume. A legacy evaluation runs with no lock held.
- **3.8 Keep a result when a decision fails.** Risk: high. After: 3.6, 3.7.
  Files: `EmbeddedWorkflowKernelService.cs`, `ScheduledVisitIssuer.cs`, `WorkflowKernel.Slots.cs`.
  Done when: a reducer that always fails leaves one handler execution, a stored result, a free slot and a `ReviewRequired` run, for job, approval, signal, timer, child and arm. An invalid result runs once even with three authored attempts. A failed schedule input settles its occurrence. The failure outcomes are one closed type that carries the stored evidence.
- **3.9 Relay terminal messages after the commit.** Risk: high. After: 3.1.
  Files: `DurableTerminalMessages.cs`, `SqlDeliveryAndEmissionStore.cs`, `WolverineDurableMessaging.cs`.
  Done when: a crash between commit and relay gives one message identity with both emitters, and the relay adds no statement on an idle host.
- **3.10 Align the lock order.** Risk: high. After: 3.6, 3.7.
  Files: the kernel store, `ServerWorkflowRuntime.Operators.cs`.
  Done when: forced interleavings give no `40P01`: decide with resume, stop with signal, restart with resume, and pause or stop with a cross-pool step and with an apply that holds a reserved slot. A held run delays no other tenant, in each of the four lanes, and a `Busy` outcome is never lost.
- **3.11 Resolve and publish programs.** Risk: high. After: 3.1.
  Files: `WorkflowActivation.cs`, `DurableActivationExecutionCache.cs`, `DurableDispatchRoutes.cs`, `PostgresScheduleDelivery.cs`, `WorkflowPendingDeadlineSweeper.cs`, `WorkflowRunAccess.cs`, `src/Bifrost.Durable/Workflow/Registry/` (new), `samples/OrderExport/`, `samples/Bifrost.PrAssurance/`, PublicAPI baselines.
  Done when: one resolver serves compiled and published programs, and the fallback to the current activation is gone. Two activations with one expected digest give one success and one conflict. A fresh embedded host resumes a pinned version in two round trips after a newer one is active. A retired program refuses new starts. The sweeper leaves unknown runs alone. Adapters are published and recorded in receipts. A signal payload that fits neither the schema nor an adapter is refused, or discarded with a receipt if it was buffered, and the run keeps waiting. Publish refuses a tenant over its rate or stored-byte limit, and lists unproved action references. Both PostgreSQL samples opt in to format 4 and pass `--verify`. A schedule that is replaced while occurrences are queued keeps one successor, and no checkpoint advances across a gap.
- **3.12 Gate the hot path.** Risk: medium. After: 3.6, 3.7.
  Files: *Durable.Tests*, *Server.Tests*.
  Done when: each count of DR-15 for the two hosts has a test: exchanges, statements, WAL bytes, HOT ratio, scans, allocator rows, fork WAL, idle statements, and the buffers that start admission reads. A count job with no case fails.

- **3.13 Enforce owners by compilation.** Risk: high. After: 3.4 to 3.9, 3.11.
  Files: `eng/Bifrost.Analyzers/` (scope file, exception list), the kernel store files.
  Done when: BFI001, BFI004 and BFI009 are active for `src/Bifrost.Durable/Workflow/`. The scope file names each type there that runs SQL as the owner of named tables: the kernel store, the wait-input store, the registry, the terminal relay store, the deadline sweeper and the carrier lease owner. A raw command in any other type fails the build. The only exceptions are the document-path files that 4.4 deletes, each listed by name with its expiry. A swapped pair of identities fails to compile. The 15 results and the failure outcomes of 3.8 are closed types, and a new case breaks each consumer until it handles it. Each rule has a valid and an invalid fixture against the real declarations. Build times stay within 10% of the baseline of 0.4.
- **3.14 Bind every durable position.** Risk: high. After: 3.6, 3.7, 3.9.
  Files: the position declaration in `src/Bifrost.Durable/Workflow/` (new), `eng/Bifrost.Analyzers/`, *Durable.Tests*, *Server.Tests*.
  Done when: one declaration lists each durable position with its evidence, its discovery and its recovery action, and the successor matrix of DR-8 is checked against it. A position without a binding, or with an empty one, fails the build (BFI007), and an invalid fixture proves it. No product project references a test project. For each registration boundary, a test stops the host, starts a fresh one with empty queues, and sees the duty found and finished. A callback from an old generation cannot acknowledge a new duty. Build times stay within 10% of the baseline of 0.4.
- **3.15 Prove lease validity on every kernel write.** Risk: high. After: 3.4, 3.5.
  Files: *Durable.Tests*, *Server.Tests*.
  Done when: each kernel function that checks a lease (`register_wait_v1`, `apply_wait_inputs_v1`, finish, hand-off, cross-pool hand-off, lease renewal, `migrate_run_v1`, `abandon_run_v1`, and `materialize_carrier_v1` of B-15) and the lease decision of `WorkflowEffectJournal` (B-16) have the lock-wait case of 0.2, with a live lease, a lease that is expired at entry, a replaced owner and a wrong scope. A copy of each function that reads the clock before its lock fails the case. A host clock that is ten minutes wrong changes no due time. The plan of each function under contention is still index-pinned.

## PR 4. Run every workflow on the kernel

Design: DR-4, DR-8, DR-10, DR-16. The deletion must leave every present kind of pool and host working.

- **4.1 Admit supervised and special pools.** Risk: high. Do this first, because the deletion depends on it.
  Files: `DurableDispatchRoutes.cs`, `AttemptSupervisor.cs`, `SupervisorStore.cs`, `EmbeddedWorkflowKernelService.cs`.
  Done when: runs in isolated, quota, fairness, FIFO, share, batch and external-work pools, and steps with retry, complete through the carrier lease with the existing suites unchanged. That includes the behavior that stack 639 adds to the document path. The carrier cases of 0.3 pass through the new route. A delayed retry parks on a row that the fast path wrote (defect B-17), with a test that fails first. The recorded instant of a plan comes from the database clock, and a host clock that is ten minutes wrong moves no deadline that `hand_off_v2` or `hand_off_cross_pool_v1` stores (open after PR 3).
- **4.2 Run on recovery-enrolled hosts.** Risk: high.
  Files: `WorkflowTransactions.cs`, `src/Bifrost.Durable/Workflow/Recovery/`, `docs/operations/postgresql-recovery.md`.
  Done when: a fenced host commits nothing after the epoch moves. The managed gate passes the epoch that 3.1 added and adds no exchange. The independent gate takes one permit for each batch, with its own stated budget. The inventory lists published programs, and a changed byte fails it.
- **4.3 Keep the observer and derive history.** Risk: medium.
  Files: `WorkflowHistory.cs`, `WorkflowTransactions.cs`.
  Done when: history is complete for each node kind without a history write or a state read. Observers run before a flush and after its commit, and the inner-crash tests kill the host instead.
- **4.4 Delete the document path.** Risk: high. After: 4.1 to 4.3.
  Files: `DurableCoordinator*.cs`, `DurableRecordStore.cs`, `WorkflowActivationStore.cs`, `DurableWorkflowOptions.cs`, allocator migration 46, PublicAPI baselines, the matching tests, `samples/OrderExport/`, `samples/Bifrost.PrAssurance/`, `tests/installed-durable-worker/NamedDependencies.cs`, `tests/Bifrost.Recovery.Rehearsal/`, `ForkJoinPlanningBenchmarks.cs`, `verification/benchmarks/postgres-dispatch/`.
  Done when: `UseWorkflowKernel`, the workflow document kinds and `coordinator_record` are gone, standalone and supervised jobs still pass, both samples read run and child state through the typed run client and pass `--verify` from the packed archives, and an architecture test finds one graph walk with no exception list. A kernel run in `ReviewRequired` on the embedded host has a resolution, and the restart case of (`OperatorHold`, embedded) passes (open after PR 3, U-12).

- **4.5 Remove the exceptions.** Risk: medium. After: 4.4.
  Files: the analyzer's exception list, `docs/architecture/invariants/`, `.exarchos/invariants.md`, `CLAUDE.md`, *Architecture.Tests*.
  Done when: the exception list for the workflow path of `Bifrost.Durable` is empty, U-1's text names one planner and the kernel protocol as the one durable route, and the inventory test finds no unclassified writer there.

## PR 5. Serve portable workflows and ship the TypeScript SDK

Design: DR-5, DR-9 to DR-13, DR-15, DR-18, DR-19. Defect B-9.

- **5.1 Plan and compose on the server.** Risk: high.
  Files: `ServerWorkflowRuntime*.cs`, shared composition functions in `src/Bifrost.Durable/Workflow/`.
  Done when: all traces pass on the server for the 11 primitives, with zero `bindings:evaluate` calls. Every portable outcome goes from resident state to one lane call. A reducer that always fails, a limit and an overflow each give `ReviewRequired` with one handler call. A legacy graph that the server cannot run is refused at registration.
- **5.2 Enforce the authority boundary.** Risk: high. After: 5.1.
  Files: `HttpStepExecutor.cs`, `ServerWorkflowRuntime.Kernel.cs`.
  Done when: a worker's continuation and a caller's `precomputedStart` change nothing, and no frame in either direction holds a marker value from the state. The host keeps its own parsed state.
- **5.3 Keep step sessions open.** Risk: high. After: 5.2.
  Files: `HttpStepExecutor.cs`, `BifrostHandlerSdkRegistration.cs`.
  Done when: a portable three-step run opens one stream, a run that alternates between two deployments opens two, and a stream has a maximum age. A stream that is closed and replaced delivers no callback from its old run.
- **5.4 Route by job contract.** Risk: high.
  Files: `ServerDeploymentRegistry.cs`, `BifrostServerOptions.cs`.
  Done when: two deployments serve two steps of one run, a digest mismatch fails, the default address is never used, 2,048 warm starts make at most two catalog queries, and a worker for a job after a pending approval is not safe to retire. A deployment that does not compile is quarantined and the server starts.
- **5.5 Serve several pools.** Risk: high. After: 5.1.
  Files: `BifrostServerOptions.cs`, `BifrostServerRegistration.cs`, `ServerWorkflowRuntime.Recovery.cs`.
  Done when: each pool enforces its own limits and timers, a C# step hands off to a TypeScript step in another pool, and single-pool counts do not change.
- **5.6 Add the program, approval and operator routes.** Risk: high. After: 5.4.
  Files: `BifrostServerRegistration.cs`, `BifrostClient.ServerWorkflows.cs`, `ServerWorkflowModels.cs`, PublicAPI baselines.
  Done when: a caller that can only start gets 403 on publish, publish fails closed with no policy, a repeated approval returns its first receipt, and another tenant's approval gives 404.
- **5.7 Secure the transport.** Risk: high.
  Files: `BifrostServerOptions.cs`, `BifrostServerRegistration.cs`, `BifrostHandlerTransportSecurity.cs`.
  Done when: an address outside the allowlist is refused with no network call, a redirect is not followed, and keys rotate with overlap. Outside development, startup fails with neither mutual TLS nor a named tenant. A run with mutual TLS opens as many streams as one without.
- **5.8 Build the SDK client and worker.** Risk: high. After: 5.6.
  Files: `contracts/sdk/`, *Server.Tests*, `scripts/ci/coverage.sh`.
  Done when: the worker passes all handler-protocol cases and uses reusable sessions. Against a real server, tests prove cancellation, deadline, memo replay and effect permits. The client publishes, activates, starts, signals and approves over HTTP, and a repeated delivery key returns the first receipt.
- **5.9 Release the SDK with the product.** Risk: medium. After: 5.8.
  Files: `eng/release/roster.json`, `eng/release/pack.sh`, `eng/Bifrost.Release/Program.cs`, `eng/Bifrost.Release/PublisherProbe.cs`, `.github/workflows/publish.yml`, `LICENSE`, `NOTICE`, `docs/operations/service-release.md`.
  Done when: the product profile packs `@lvlup-sw/bifrost` at the product version, with an exact dependency on `@lvlup-sw/bifrost-contracts`. An offline pack and record verifies, and the release contract and roster tests pass. The publisher probe covers the new package.
- **5.10 Continue 4.1.0 kernel runs.** Risk: high. After: 5.1, 5.4.
  Files: `ServerWorkflowRuntime.Recovery.cs`, `BifrostServerRegistration.cs`, `src/Bifrost.Schema/SchemaMigrator.cs`, `src/Bifrost.Schema.Tool/`, *Server.Tests*, *Durable.Tests*.
  Done when: on a store built by the 4.1.0 packages, each running run finishes after the upgrade. Each server run in `Waiting` has a visit, has a wake time from its worker, or is in `ReviewRequired` with a reason, and a buffered signal wakes an adopted run. Adoption counts each deadline from the transition into the wait. It can be interrupted and resumed, and it changes an adopted run only once. The migration refuses while another Bifrost session is connected, and a server start does not upgrade a populated older store. A database with unfinished document runs still migrates, and those tables are unchanged.
- **5.11 Add migrate and abandon.** Risk: high. After: 5.6.
  Files: `WorkflowRunOperations.cs`, `ServerWorkflowRuntime.Operators.cs`, PublicAPI baselines.
  Done when: a run in review moves to a fixed program with a new generation, and a failed adapter leaves it unchanged. Abandon releases the parent of a child or arm, and refuses while a permit is open. Both work on both hosts.
- **5.12 Apply the convention to the server and the SDK.** Risk: high. After: 5.6, 5.8, 5.10, 5.11.
  Files: `eng/Bifrost.Analyzers/`, the server stores, `contracts/sdk/`, *Server.Tests*.
  Done when: BFI001, BFI004, BFI007 and BFI009 are active for `Bifrost.Server`, each with a valid and an invalid fixture against the real declarations. The SDK compiles with strict settings and handles each closed variant exhaustively, so a new result kind fails its build. .NET and TypeScript reject the same invalid wire fixtures at ingress. For start, signal and approval, identical and conflicting requests in parallel give one effect, the first receipt and one conflict. Clean and incremental build times stay within 10% of the baseline of 0.4.
- **5.13 Accept the release.** Risk: high. After: 5.1 to 5.12.
  Files: *Server.Tests*, `scripts/ci/coverage.sh`, `tests/Bifrost.Recovery.Rehearsal/`.
  Done when: the invoice test passes with a C# author and with a TypeScript author. The author exits, all servers are replaced, version 2 goes live, one approval beats the timeout, a worker in the other language pays, and a lost reply gives `ReviewRequired`. Crash, duplicate and standby tests pass. The test appears in the CI results and fails without Node.
- **5.14 Measure and document.** Risk: medium. After: 5.13.
  Files: `verification/benchmarks/postgres-dispatch/`, `docs/architecture/benchmarks/`, `docs/src/content/docs/guide/`, `docs/operations/service-release.md`, `docs/handoffs/`, `CHANGELOG.md`.
  Done when: the harness has the portable, approval, signal, cross-pool, TypeScript worker and mutual TLS arms. Alert rules exist for queue age, overdue timers, missing programs, open reviews, relay lag, stale results and cache evictions, and a test raises each one. The changelog has a "Breaking:" entry for 4.1.0 document runs and for each removed member. The consumer notice says to finish or cancel those runs on 4.1.0 first, and the runbook has the four cutover steps.

## After v4.2.0: the second stack

The second stack applies the convention to the boundaries that v4.2.0 lists as exceptions, and it removes each exception. Its assumed target is v4.3.0, which is the expiry that the exception records carry. It gets its own plan when v4.2.0 is tagged. It shares no product file with this stack.

- Agents beyond the session lease: tool authorization, effect identity, spending.
- The ontology: scoped actions, grants and query cursors.
- Providers: EF Core, Wolverine, RabbitMQ, Redis and Quartz.
- Budgets, ledgers and caches.
- The worker runner, Aspire, local pool admission and lifecycle.
- BFI002, 003, 006, 008 and 010, the ontology suite, and the cases of the scheduling, delivery, session and lifecycle suites that v4.2.0 does not mark.

## Release

1. Run the timed gates of DR-15 on one T2 VM, on the final tree, before the first CI build.
2. Merge the stack.
3. Publish `bifrost-contracts` 0.32.0 with the `bifrost-contracts-v0.32.0` tag.
4. Tag v4.2.0. The tag publishes the NuGet packages. If the npm trusted publisher is ready, the tag also publishes `@lvlup-sw/bifrost` 4.2.0; otherwise `@lvlup-sw/bifrost` stays private while the NuGet release proceeds, and the npm publisher workflow is dispatched from the `v4.2.0` commit once the trusted publisher is configured.
5. Notify basileus, exarchos, valkyrie and dynatoi.

## Coverage

| Design item | Tasks |
| --- | --- |
| DR-1 | 1.1, 1.3, 1.6, 1.7, 2.2, 2.4, 2.5, 2.9 |
| DR-2 | 1.7, 1.8, 2.4, 2.5 |
| DR-3 | 1.3, 1.7, 2.6, 2.7, 2.10, 3.11 |
| DR-4 | 2.1, 2.3, 2.6 to 2.8, 3.6, 4.4 |
| DR-5 | 2.7, 3.4, 3.8, 3.11, 5.1, 5.11 |
| DR-6 | 2.9, 2.10 |
| DR-7 | 3.1, 3.3, 3.4, 3.6, 3.7, 3.10 |
| DR-8 | 3.3, 3.5, 3.6, 3.9, 4.1, 4.3, 5.1 |
| DR-9 | 3.1, 3.11, 5.6 |
| DR-10 | 3.1, 3.2, 3.11, 4.1, 4.2, 4.4, 5.10, 5.14 |
| DR-11 | 1.5, 2.5, 3.1, 5.4 |
| DR-12 | 5.1 to 5.7 |
| DR-13 | 1.4, 1.8, 5.8, 5.9 |
| DR-14 | 1.2 |
| DR-15 | 3.2, 3.5, 3.12, 5.3, 5.13, 5.14 |
| DR-16 | 0.1, 4.5 |
| DR-17 | 0.2, 0.3, 3.15 |
| DR-18 | 0.4, 2.11, 3.8, 3.13, 3.14, 5.12 |
| DR-19 | 0.2, 2.1, 3.5, 3.6, 3.11, 3.12, 3.15, 5.3, 5.12, 5.13 |
| B-1, B-4, B-5 | 3.7 |
| B-2, B-10 | 3.5 |
| B-3 | 3.11 |
| B-6 | 3.6 |
| B-7 | 2.3 |
| B-8 | 3.8 |
| B-9 | 5.4 |
| B-11 | 3.10 |
| B-12 to B-14 | 0.3 |

The workflow path meets each new invariant through these tasks:

| Invariant | Tasks |
| --- | --- |
| U-10 | 0.3, 3.4, 3.5, 3.13, 3.15 |
| U-11 | 3.6, 3.9 |
| U-12 | 3.6, 3.7, 3.8, 3.14 |
| U-13 | 3.13, 5.12 |
| U-14 | 3.4, 3.5, 4.1 |
| U-15 | 1.5, 5.4, 5.8 |
| U-16 | 0.3, 2.3, 2.11, 3.15 |
| U-17 | 2.2, 2.4, 3.4, 5.6, 5.12 |
| U-18 | 3.6, 5.3 |
| U-19 | 2.7, 3.8, 3.13, 5.12 |

## Release exit

- [ ] All legacy digest pins and legacy traces are unchanged.
- [ ] One graph walk and one storage path exist.
- [ ] Every count gate of DR-15 passes in CI.
- [ ] The timed gates pass against v4.1.0 and `main` before this stack, with no "no signal" result.
- [ ] .NET, the generator and Node agree on every fixture.
- [ ] The mixed-language acceptance test passes in both directions.
- [ ] A 4.1.0 store upgrades, and each kernel run continues or is in review with a reason.
- [ ] The changelog and the consumer notice state the break for 4.1.0 document runs.
- [ ] Each pull request has fewer than 150 changed files.
- [ ] U-10 to U-19 are registered, and each exception expires at v4.3.0.
- [ ] The six stale-lease writes fail their control on the old SQL and pass on the new.
- [ ] Each active `BFI` rule has an invalid fixture that fails the build, and the workflow path has no exception.
