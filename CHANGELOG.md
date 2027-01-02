# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Each release candidate has its own section. `[Unreleased]` holds the changes on `main` since the newest tag. The PR that declares a tag moves them under a heading for that tag, and the GitHub release notes copy that section.

## [Unreleased]

## [4.2.0-rc.2] - 2027-01-02

### Breaking changes

- **Bifrost.Durable** removes `WorkflowResultDocument.Json` and the constructor that accepts a JSON string.
  Pass a `JsonElement` as the final constructor argument and read it from the non-nullable `Payload` property.
  Use `RootElement.Clone()` if the result outlives the source `JsonDocument`.
- **Bifrost** changes `IContinuationBindings.Invoke` and `IActivatedContinuationBindings.Invoke` on both target frameworks.
  Replace the `ImmutableArray<JsonElement>` argument with `ReadOnlySpan<JsonElement>` and pass existing arrays with `AsSpan()`.
  Copy the span if you need its contents after the call.
- **Workflow migration 24** converts pending server dispatches to the compact format during the storage rewrite.
  Apply the migration before starting the new server. Its runtime reads only compact dispatches.
- **Allocator migration 56** rewrites visit and result payloads as UTF-8 bytes and moves stored result text into `Payload`.
  Restore older snapshots with the matching release's tools and apply the store migrations before running the new recovery reader.
- **Bifrost.Client** now exposes one attempt history method on both `BifrostClient` and `IBifrostInspection`.
  Replace `FindAttemptHistoryV2ByWorkIdAsync` with `FindAttemptHistoryByWorkIdAsync` on either type.
  The latter now returns `Task<JobAttemptHistoryV2?>` in place of `Task<JobAttemptHistoryV1?>`.
- **Bifrost.Contracts 0.33.0** removes `JobAttemptHistoryV1`, `JobAttemptEventV1` and `JobAttemptEventKindV1`.
  In `Bifrost.Execution`, replace `IRemoteJobAttemptHistoryV2.FindAttemptHistoryV2Async` with
  `IRemoteJobAttemptHistory.FindAttemptHistoryAsync`, which now returns `ValueTask<JobAttemptHistoryV2?>`.
  The legacy work contracts and their three readers, `IRemoteLegacyWorkStatus`, `IRemoteLegacyWorkRerunAudit`
  and `IRemoteLegacyWorkStopAudit`, have been removed without replacements.
- **Bifrost.Ontology.MCP** removes its local action requirements, guarantees, predicates, literals, resources and related enums.
  Import their counterparts from `Bifrost.Contracts.Generated` and use object initializers in place of positional record constructors.
  `ActionSemanticSummary.Requires` and `ActionSemanticSummary.Ensures` now contain the generated
  `ActionRequirementV1` and `ActionGuaranteeV1` records, respectively.
- **Bifrost.Agents** removes `RagConfiguration`. Configure vector search through `IObjectSetProvider`.
- **Bifrost.Durable** removes `EnableEagerAdmission`, `EnableEagerOutcomeResume`, and `FuseContinuationInOutcomeTransaction`
  from `DurableWorkflowOptions`. Remove these settings. Eligible workflows use those paths automatically.
- **Bifrost.Server.Sdk** removes `BifrostHandlerSdkOptions.EnableFusedStepSession`.
  The SDK advertises fused step sessions during discovery.
- **Bifrost.Caching.Fusion** changes `BifrostFusionCacheOptions.MemoryCacheSizeLimit` from `long?` to `long`.
  Set a positive limit or omit it to use the default of 10,000 entries.

### Upgrade and compatibility

- Use the [RC.2 compatibility matrix](docs/handoffs/2026-12-30-v4-2-0-compatibility.md) for clean installs, worker versions, package moves and removed serializers. Validate the resolved .NET assemblies and npm files before starting a consumer.
- The schema tool now builds a workflow target manifest from compiled discovery and registrations. Read-only preflight reports incompatible and unknown runs separately. Resolve both before using the [fenced upgrade procedure](docs/operations/service-release.md#cut-over-from-410-to-420). Plan every store with the installed candidate and retain verified backups.
- The rebased candidate requires Contracts 0.33.0. Upgrade readers before producers emit absolute sleep targets. Rebuild both consumer locks before qualification.
- Workflow migration 26 adds open-run keys, caller admission tickets and durable recovery of the final join.
- Workflow migrations maintain queue counts and turn order for tenant claims. Server pool registrations accept per-tenant capacity limits. Compact dispatches can reuse the pinned checkpoint payload. Upgrade all hosts together.
- Read existing embedded UUIDs and write compact private cursor IDs. Inspection includes open runs on their first slot and after its release. Recheck read privileges on migration.

### Reliability

- Separate Wolverine admission maintenance from idle receives. With a slow supervisor, allow up to 500 ms between checks for delayed retries.
- Limit a lease rotation to its locked run and tenant. Keep a blocked signal cancellable while other signals progress. Respect a deferred parent wake before completing a parallel join.
- Preserve existing delivery IDs, destination keys and activation digests when JSON contains escaped characters. Enforce the 1 MiB job limit against the complete serialized envelope.
- Append independent caller starts and their initial checkpoints in the caller's transaction. On finite pools, each start reserves pending capacity until commit or rollback.
- Hand a completed parallel group to its parent on the owning host. Another host can recover the same join if the handoff is lost. A missed wake leaves the recorded timer deadline intact.
- Commit a portable workflow's terminal message with its final checkpoint. Retry peer capacity transfers with the same transfer ID and wake the relay after the debit commits.
- Give each pool one execution owner and reject duplicate or late dispatch grants. Capture the wake epoch before sweeping so a final completion cannot disappear between counting and waiting.
- Preserve the staged generation during reconstruction. Refuse dispatch if a referenced input cannot be recovered. Validate persisted wait deadlines, bindings and timer queue entries before adopting runs.

## [4.2.0-rc.1] - 2026-12-29

### Breaking changes

- **LevelUp.Bifrost.Durable** now stores workflow runs exclusively in the `bifrost_server` kernel tables and stores standalone visit and result records in `VisitAndResultStore` (`bifrost_allocation.visit_record` and `bifrost_allocation.work_result`) without Marten or `coordinator_record`.
  Pass a `VisitAndResultStore` in place of `Marten.IDocumentStore` to the constructors of
  `WorkflowTransactions`, `WorkflowHistoryReader`, `DurableStandaloneJobStore`, `WorkflowEffectJournal`,
  both `AttemptSupervisor` overloads, `TrustedWorkerRunner` and `InProcessWorkerLauncher`.
  `WorkflowTransactionContext.Documents` now returns a `VisitAndResultSession`.
  Allocator migration `54` adds the projection from kernel runs to the operations run index.
  Allocator migration `55` drops `bifrost_allocation.coordinator_record`, `bifrost_allocation.legacy_import` and the old projection.
  Workflow migration `11` updates the index when `bifrost_server.workflow_run` changes.
- Remove `DurableWorkflowDocuments.Configure`, `MartenDefinition`, `DocumentMapping`, `Document<T>` and the `configureRecords` callback from host setup.
  Use `MigrateBifrostWorkflowStorageAsync` for workflow storage. Omit the Marten configuration callback
  from all three `UseBifrostWorkflowPostgresql` overloads and configure application documents separately.
- **Breaking: the legacy document-path workflow coordinator is removed.** All workflows now execute exclusively on the PostgreSQL workflow kernel (`EmbeddedWorkflowKernelService` and `Bifrost.Server`):
  - Removed option `DurableWorkflowOptions.UseWorkflowKernel` — the workflow kernel is unconditional with no opt-out flag.
  - Removed legacy document-path wake, timeout, outcome, and recovery message/result types: `DurableApprovalTimeout`, `DurableChildOutcomeMessage`, `DurableOutcomeMessage`, `DurablePendingRecovery`, `DurableSignalTimeout`, `DurableSignalTimeoutResult`, `DurableSleepOutcome`, `DurableSleepResult`, `DurableSleepWake`, and `DurableWorkflowRegistration.OutcomeQueue` — kernel waits, sleeps, approvals, signals, child calls, and step completions settle directly in `bifrost_server` tables with no coordinator outcome queue.
  - Removed legacy document-path coordinator recovery/dispatch members: `DurableCoordinator.IssueWorkflowJobAsync`, `DurableCoordinator.RecoverApprovalTimeoutAsync`, `DurableCoordinator.RecoverPendingAdmissionAsync`, `DurableCoordinator.RecoverPendingGrant`, `DurableCoordinator.RecoverSignalTimeoutAsync`, `DurableCoordinator.RecoverSleepWakeAsync`, and the Wolverine document-path coordinator handlers (`DurableOutcomeHandler` and related wait/child handlers) — use `IWorkflowRunClient` / `DurableCoordinator.StartAsync` for admission and the embedded kernel / `Bifrost.Server` sweepers for wait, sleep, approval, and pending recovery.
  - Removed legacy coordinator document types and fork-arm visit fields: `WorkflowBufferedSignalDocument`, `WorkflowChildCallDocument`, `WorkflowChildTerminalDocument`, `WorkflowCompensationDecisionDocument`, `WorkflowForkArmAddress`, `WorkflowForkArmState`, `WorkflowForkDocument`, `WorkflowSignalMailboxDocument`, `WorkflowSleepDocument`, and `WorkflowVisitDocument.ForkArm` (along with the `ForkArm` constructor parameter) — inspect workflow state through `IWorkflowRunClient`, `IWorkflowInspectionSource`, and `WorkflowHistoryReader`.
  - Use `WorkflowHistoryReader.ReadRunAsync` to read the pinned generation. On a host with manual supervision,
    call `DurableDispatcher.TryClaimNextAsync` with the pool name to receive the eligible intent and its claim.

### Cross-product breaking changes

See the [consumer notice](docs/handoffs/2026-12-27-package-contents-consumer-upgrade.md).

- **Breaking: the priority queue ships in `LevelUp.Bifrost`.** `ConcurrentPriorityQueue<TElement, TPriority>` and the other `Bifrost.Concurrency` types are no longer in `LevelUp.Bifrost.Contracts`, and there is no type forwarder.
  Install `LevelUp.Bifrost` 4.2.0 or later to keep using the queue, and recompile. The namespace and the members do not change. Update both packages in one change: with Contracts 0.32.0, `LevelUp.Bifrost` 4.1.0 restores and builds, but its local pool fails with `TypeLoadException`. The license of this code is now the Business Source License 1.1 of the runtime.
- **Breaking: `LevelUp.Bifrost.Agents` no longer ships `Bifrost.Rag.dll`.** The obsolete `IVectorSearchAdapter` and `VectorSearchResult`, `IVectorSearchAdapter<TCollection>`, `IRagCollection`, `AddRagCollection` and both in-memory adapters are removed with no replacement shim.
  Implement `IObjectSetProvider.ExecuteSimilarityAsync` and return `ScoredObjectSetResult<T>`. See the [migration page](docs/src/content/docs/reference/api/rag.md).

- **Breaking: `LevelUp.Bifrost` does not depend on MemoryPack.** `TaskEntry`, `ProgressEntry`, `ExecutorSignal`, `ExecutorSuccessData` and `ExecutorFailureData` are not `[MemoryPackable]` and not `partial`. No product code serialized them with MemoryPack. A consumer that does gets `MemoryPackSerializationException`. `LevelUp.Bifrost.Durable` and `LevelUp.Bifrost.Agents` do not depend on `CommunityToolkit.HighPerformance`.
  See the [dependency notice](docs/handoffs/2026-12-29-package-dependencies-consumer-upgrade.md).

### Contracts package

- `LevelUp.Bifrost.Contracts` tracks its whole public C# API in PublicAPI baselines, generated records included. The package ID, the namespaces and the packed files do not change.
- `RemoteJobInput.Accepts`, `ArchivedWorkDiscovery.IsValid`, `EffectReviewCommand.IsValid`, `ScheduleOperatorRules.IsValid`, `ScheduleOperatorRules.IsValidDiscovery` and `WorkflowUnionConverter<TUnion>.Write` throw `ArgumentNullException` for a null argument. Before, they threw `NullReferenceException`.
- The bundled `Bifrost.Platform.Contracts.dll` now has the version of the package. It was `0.20.0`.

### Diagnostic ids

- **Breaking: `BF120` has one meaning.** It reports a direct call of a `[DurableBody]` method only. Invalid or cyclic launch and operation dependencies now report `BF127`, a `[DurableBody]` class or method with the wrong signature reports `BF128`, and a construct in a durable body that is not an explicit workflow operation reports `BF129` (it was `BF121`, which keeps its batch meaning). `eng/diagnostics/bf-catalog.json` lists each `BF` id with its one meaning.

### Portable workflows and the engineering convention

- **Breaking: runs of 4.1.0 that live in Marten documents do not continue.** Finish or cancel them on 4.1.0 before you upgrade. Runs in the kernel tables of 4.1.0 continue: the server adopts each waiting run at its first start, and a run that it cannot adopt goes to `ReviewRequired` with a reason. See the [consumer notice](docs/handoffs/2026-12-19-portable-workflows-consumer-upgrade.md).
- **Breaking: one database cannot serve 4.1.0 and 4.2.0 hosts.** The migration has no down step and refuses while another session is connected. A server start does not upgrade a populated older store. The released functions for start, finish, hand-off, queued claim and expired claim are dropped. The four cutover steps are in `docs/operations/service-release.md`.
- **Breaking: a server outside Development must set `AllowedHandlerAddresses` and use mutual TLS or `SingleTenant`.** It does not start otherwise. Redirects from workers are off. `HandlerTrustedRootCertificates` trusts private worker roots.
- **Breaking: the program routes fail closed.** Without `ProgramAuthorizationPolicy`, publish, activate and retire return 403. `ApprovalAuthorizationPolicy` and `OperatorAuthorizationPolicy` are new options.
- A signal to `Bifrost.Server` waits for a run that another session holds, and is then stored. Before, it got 409 "Send it again" after about 50 ms, also when it was a copy of an accepted signal.
- **Breaking: a start with a changed `operationKey` on an existing scope returns 409.** Invalid start, signal and approval bodies return 400, not 500. Parallel identical approvals return one `Committed` and the rest `Duplicate`.
- **Breaking: kernel history is derived from committed rows.** `WorkflowStarted` is sequence 1, so sequence numbers of runs in flight change at the upgrade. The kernel runs on a host with an `ITransactionObserver` or `AddWorkflowHistory()` with no opt-in. A kernel write on a recovery-enrolled host with no fence on its data source throws `RecoveryGateException`. A delayed retry is due at the database time of its park plus the delay, and the start time of a kernel run comes from the database clock.
- The kernel history and opt-in members removed by the portable-workflows stack are internal: `AppendKernelHistoryInTxAsync`, `RecordKernelWaitHistoryAsync`, `RecordKernelTerminalEmittedAsync`, `HasKernelHistoryEntriesAsync`, `ReadKernelHistoryEntriesAsync`, `KernelWaitHost.RecordHistory`, `ExplicitUseWorkflowKernel` and `ExplicitKernelEnabled`.
- Portable workflows: a format 4 program is published, activated and planned by the server and by the embedded host with one planner. A C# catalog or a TypeScript program authors it, and a worker in any language runs its jobs. `@lvlup-sw/bifrost` has `createWorker` and `BifrostClient` (publish, activate, retire, start, signal, decide, migrate, abandon, publish adapter, read, attach, register).
- `POST /approvals/{id}/decisions` of `Bifrost.Server` gives 409 when it cannot store the decision now, because another transaction holds the run or the worker did not evaluate the decision. The error text tells the caller to send the decision again, as on the signal route. Before, the caller got 500.
- A step of `Bifrost.Server` whose lease ends just before its commit runs again when the recovery finds the ended lease, and its attempt count goes on. This also applies to an undo, to a step with an open effect, and to a step whose commit throws because the database connection breaks. Before, such a run could stay `Running` with no owner: until the safety scan after 5 minutes, or for ever after an external effect. The server logs the warning `StepFaulted` when it could not finish a step.
- **Breaking: `Bifrost.Server` refuses to restart a fork arm that ended.** The verb gives 409. The join already has the outcome of the arm, and an effect that the arm applied again could stay with no undo, because the rollback of the parent undoes each ledger entry one time. Restart the parent from a step before the fork, or start a new run.
- Operators can resolve a run in `ReviewRequired` with `workflows:migrate` and `workflows:abandon`, on the server and on the embedded host.
- On the embedded host, a compensation function that throws or returns no state now moves the run to `ReviewRequired` with the evidence, and the ledger entries that were not undone stay pending. This holds when a step fails with no handler, when a compensation job ends, and when a parent wakes after its child or fork arm failed. Before this change, the host committed nothing and tried again after each lease, so a failed step, or a compensation job that had succeeded, ran again.
- On the embedded host, a terminal message projection that throws, or that does not keep the emission identity, now moves the run to `ReviewRequired` with the evidence. This holds after a job, at a timer, a signal or an approval, and when a parent wakes. Before, nothing committed: the host ran the job that succeeded again after each lease, or served the timer or the wake again, without end.
- `BifrostServerOptions.AddPool` serves more pools. The recovery sweep of a server now covers every served pool. Before this change, a step that a crashed server held in an extra pool was not recovered.
- `Bifrost.Server` follows the retry policy of a format 4 program: the attempt limit and the delay of each dispatch. A step without a policy keeps 4 attempts and 25 ms. A delayed retry holds no lease, no pool place and no handler place while it waits, also after an external effect. In a pool that admits work only through the allocator, a retry after an effect keeps its pool place.
- `Bifrost.Server` enforces the `timeout` and the `deadline` of a dispatch of a format 4 program. An attempt that runs longer than its timeout stops and counts as a failed attempt, and an open effect permit moves the run to `ReviewRequired`. The server ends such an attempt with a new lease, so a handler that still runs cannot open an effect permit after that. When the store refuses the end of a run because an effect permit opened, the run goes to `ReviewRequired`. A step that gets its pool place at its deadline or later does not begin and fails with the reason `DeadlineElapsed`. Before, the server ignored the timeout, called the worker after the deadline, and left a run that was resumed after the deadline in `Running`.
- A run that `Bifrost.Server` resumes or restarts counts the attempts of the step from one. Before, a resume during the delay of a retry left out an attempt number and an attempt.
- A run of a format 4 program that ends while `Bifrost.Server` stops keeps the evidence of its end: a parent gets the outcome of its child or arm, and a failed decision keeps its reason. Before, a restarted child could end while its parent waited for ever.
- When a run fails in the same commit as the success of a step, because the deadline of the next step passed, the rollback undoes that step first. When a run fails as it leaves a sleep, a signal, an approval or a join, for the same reason, its applied steps are undone too. After a restart, a step that keeps its effect is undone one time. This applies to `Bifrost.Server` and to the embedded host. Before, the undo did not run or ran out of order.
- A fork of `Bifrost.Server` that is wider than its pool starts each arm as soon as a place is free. Before, some arms waited for the idle poll.
- A pool of `Bifrost.Server` runs up to 128 handlers at the same time. The limit was 64.
- **Breaking: publish and activate on `Bifrost.Server` refuse a program that the server cannot run.** A program with an emission at an end gets 400 with the node and the feature. Before, the server sent no message.
- `Bifrost.Server` runs the forks, joins and subworkflows of a format 4 program, at each position and at the entry. Each arm and each child is a run of its own. A parent that waits for them holds no lease, no pool place and no handler place. Arms and children start from the queue of their pool, so a run that comes to a fork in a pool with a fairness key, a relaxed priority, an admission window or a capacity rule goes to `ReviewRequired`. A start with the scope of a child or an arm gets 400. Before, a run that came to such a node ended in `ReviewRequired`.
- **Breaking: `Bifrost.Server` refuses to pause or restart a run while it waits for its arms or its child.** The verb gives 409. A new generation would lose their results. Act on the arm or on the child instead.
- `Bifrost.Server` runs the compensations of a format 4 program, with the planner and the ledger of the embedded host. When a step fails with no handler, the undo of each applied step runs one time, newest first, and the run then ends `Failed`. The applied steps of fork arms are part of the rollback of the parent, and a child undoes its own steps first. An undo that fails runs again as its retry policy states. When no attempt is left, the run ends `Failed` with an open rollback. An undo that states no `deadline` can begin at any time. An undo starts from the queue of its pool, so in a pool with a fairness key, a relaxed priority, an admission window or a capacity rule the run goes to `ReviewRequired`. A pause or a restart of a run with a rollback gives 409. `workflows:abandon` runs no undo. Before, a failed run ended `Failed` and no undo ran.
- `Bifrost.Server` and the embedded host commit the due timers of a page as a set, with one database call for each pool. A timer that leads to a fork, a subworkflow or a rollback still commits alone, and so does a timer that ends a child. The server evaluates at most 16 due waits at the same time. Before, both hosts committed each due timer alone. A due wait that the server cannot serve no longer stops the recovery loop: the server serves the other waits, logs the warning `DueWaitNotServed`, and claims the wait again when its claim ends.
- Forks, subworkflows and child sets that start at the same time in one pool share a database commit, on the embedded host and on `Bifrost.Server`. Before, each one took its own commit and waited for the pool row. A fork that starts alone takes no more round trips than before. A fork that the database refuses fails alone, and no result comes before its commit.
- Parents whose children or arms ended together wake in groups of at most eight, on both hosts: one read and one commit for a group in place of one of each for every parent. A parent that starts children, rolls back, goes to review or ends as a child of another run still commits alone, and a parent that fails does not stop the others.
- `Bifrost.Server` logs the warning `TenantLimitNotApplied` when a program is published or activated with a `perTenantConcurrency` that is lower than the number of steps that one tenant can run in the served pool. The server does not apply this value. Before, it ignored the value and said nothing.
- A workflow start in a transaction of the caller does not lock its pool when the pending limits of the route are `int.MaxValue`. Such starts on one pool do not wait for each other, and other starts, claims and finishes of the pool do not wait for the caller. There is one exception: a start of a newer generation that replaces a run with a pool place returns that place, so it locks the pool until the caller commits. With a lower pending limit, a start whose first step is a job keeps the lock, so such starts never exceed the limit. A pending limit does not refuse a start that begins with a fork or a subworkflow. Its arms and children count as pending work, and they can go above the limit, as before. A pool that admits work only through the allocator, such as a FIFO pool, also keeps it. Before, each such start locked the pool until the caller committed.
- A workflow start in a transaction of the caller finds an earlier run of its delivery through an index. Before, each such start read all runs of the workflow, so its cost grew with the store. Workflow migration `13` adds the index `workflow_run_delivery_idx` on `bifrost_server.workflow_run`. A run without a delivery id adds no entry to it. (#657)
- The kernel functions find a run by its primary key on a store without statistics. Before, a new store could keep a plan that read all runs of the workflow version until the first `ANALYZE`. Workflow migration `14` installs the functions again. The recovery of expired leases and the release of a lease now lock their runs in the order of the key before they change them. Their arguments and results do not change. (#657)
- Apply workflow migrations `13` and `14` with all hosts stopped, as for each store migration. The index build stops writes to `bifrost_server.workflow_run` until the migration ends. A host of an earlier build does not start on the new store. (#657)
- `Bifrost.Server` runs the step after a step with an external effect. Before, that step had attempt 0, the worker was not called, and the run stayed `Running`.
- An undo of a rollback runs one time when the plan of the next undo fails. The review keeps the finished undo in the compensation ledger, and a run whose rollback started cannot migrate to another definition. Before, a migration ran the finished undo again. (#657)
- A due wait that fails each evaluation does not stop the recovery sweep of `Bifrost.Server`. The sweep ends its pass and then reports the wait. The stop of the host waits for the detached work of its kernels. (#657)
- `Bifrost.Server` does not begin a step whose deadline passes while the step before it commits. The step fails with the reason `DeadlineElapsed`, and the rollback undoes the step that just succeeded. Before, the late step ran. (#657)
- A parent that an operator moves to another definition just before it wakes goes on with the new definition, on both hosts. Before, its next step could come from the old definition. (#657)
- When the shared commit of a page of due waits fails and its items commit one at a time, or when a page takes more than one commit, each granted step starts directly after its own commit, on both hosts. Before, it started after the last commit of the page, when its lease could be over. (#657)
- Seven alert rules for portable workflows are in `docs/operations/portable-alerts.json`: queue age, overdue timers, missing programs, open reviews, relay lag, stale results and cache evictions.
- The original portable benchmark controls are `portable`, `approval`, `signal`, `crosspool`, `tsworker` and `mtls`.
- **The figures of the benchmark suites A to D of 2026-12-24 are withdrawn (#657).** The engines did not do equal work, and each cell ran once. The four reports in `docs/architecture/benchmarks/` list each withdrawn claim with the reason. The suites now follow one contract (`benchmarks/engines/postgres-dispatch/CONTRACT.md`). The benchmark site shows a suite result only from a session that passes `qualify.py --suites`. There is no such session yet.

- Every in-memory cache is built by `BoundedCache` (`src/Shared/Caching/`), with a capacity and a shared concurrency policy. Embedding cache maintenance stays on the thread pool. Other LFU caches use the calling thread. `BFI021` reports a `BitFaster.Caching` cache, builder or scheduler created anywhere else. `PackageBoundaryInventoryTests` pins the projects that reference `BitFaster.Caching`, `MemoryPack` and `CommunityToolkit.HighPerformance`.
- `Bifrost.Server` holds at most 65,536 ensured allocator scopes, 65,536 started runs and 4,096 formatted job keys in memory, and evicts the least recently used one. Before, the scope and key maps grew with each run and each job name, and the started-run map stopped learning at its limit. `Bifrost.Durable` evicts single entries from its manifest job cache and its verified activation cache. Before, the first one was cleared whole and the second one stopped learning at 256 entries.
- `InMemoryStepExecutionLedger` removes an expired result only when the stored entry is still the expired one. Before, a result written at the same time could be deleted. `InMemoryArtifactStore` logs its capacity warning once and does not count its entries on each store.
- `VersionedBlobCodec`, `LoopDetector`, the terminal message check and the worker deployment manifest reader use `PooledArrayLease<T>`, `PooledByteBufferWriter` and `BoundedStreamReader`.

### HTTP limits, timeouts and PostgreSQL defaults

- **Breaking: one HTTP message in memory has a limit of 16 MiB.** The limit is not an option. Before, a message could use all the memory of the process, or up to the `MaxResponseContentBufferSize` of the `HttpClient`, which is 2 GiB by default.
  - `Bifrost.Server` refuses a step frame of a handler and a `bindings:evaluate` response over the limit.
  - `BifrostClient`, the handler SDK and `OpenAiCompatibleEmbeddingProvider` throw `HttpRequestException` for a finite reply over the limit. A smaller `MaxResponseContentBufferSize` of your `HttpClient` still applies. The limit of 8 MiB for one NDJSON record of a client stream does not change.
  - `HttpIsolatedWorkerLauncher` throws `WorkerLaunchUncertainException` for a runner reply over the limit, so the supervisor looks up the launch before it acts again.
- **Breaking: a timeout is no longer a cancellation.** A tool of `McpToolSource.ForScopedPeer` that passes its timeout, and an embedding request that passes the `Timeout` of its `HttpClient`, throw `TimeoutException`. A `RetryAfterHandler` of `LevelUp.Bifrost.Client` whose total budget ends during a request or a retry wait throws it also. Before, they threw `OperationCanceledException`. A cancellation by the caller is still an `OperationCanceledException`. If you catch `OperationCanceledException` to find a timeout, catch `TimeoutException` also.
- An MCP discovery that times out still throws `AgentMcpException`. Its inner exception is now a `TimeoutException`.
- The data source that `LevelUp.Bifrost.Quartz` builds for `ConfigureDataSource` prepares up to 64 statements, each at its second use. The pgvector data source with a `configureDataSource` callback prepares a statement at its second use, not at its fifth. A value in your connection string, or one that your callback sets, still wins. Behind a transaction-mode connection pooler that does not support prepared statements, set `Max Auto Prepare=0`.

### On-demand hosts and typed handlers

- `LevelUp.Bifrost.Durable` and `LevelUp.Bifrost.Server` can pause admission and hand off an idle host to an external controller. Workflow storage version 12 adds a primary-only wake query. Apply migrations before starting these hosts. Resident hosting remains the default.
- `WorkflowEffectClaim.FromAttempt` binds a supervised in-process job to its current lease. Enroll the physical pool in supervision before using this claim.
- `DurableWorkflowClient.SendSignalAsync` accepts a caller-owned PostgreSQL transaction. Commit the application receipt and workflow signal together, then call `AfterCommitAsync`.
- `@lvlup-sw/bifrost/fetch` serves signed, typed single attempts. `FetchHandlerBinding` pins the deployment and job contracts through the required properties `Address`, `Tenant`, `DeploymentName` and `Jobs`. The SDK's `/controller` and `/cloudflare` exports coordinate ingress, alarms and recovery. See the [deployment guide](docs/operations/on-demand-hosting.md).
- `DurableWorkflowClient.SendSignalAsync` with a transaction of the caller throws `RecoveryGateException` on a host with an independent recovery gate, because its permit cannot be part of that transaction. Send such a signal without a transaction.
- A draining server records the memos and the effect results of its open Fetch attempts, refuses new effect permits, and keeps its web server until those attempts end. The time limit of an attempt counts from its own start, so a clock difference between the host and PostgreSQL does not change it.
- The Cloudflare host limits each primary query (`queryMs`, 10 seconds by default) and each launch preparation (`readinessMs`), and gives both an `AbortSignal`. A repeat of a committed stop gets the original decision after the kill switch turned off.

### Pure-SQL workflow kernel and Wolverine extraction (#575, #593)

- **Full Workflow IR on the PostgreSQL kernel.** `EmbeddedWorkflowKernelService` now lowers every Workflow IR construct directly to `LevelUp.Bifrost.Schema` (`workflow` migrations `0004`–`0007` and `allocator` migrations `0045`–`0046`): zero-delay and timed retries (`RetryPolicy`), `Sleep`, cross-pool handoffs, zero-dispatch control graphs, non-terminal `Failure`/`Cancelled`/`Superseded` routes, `Signal` (including early buffering), `Approval` (grants and timeouts), `Subworkflow` (`Call` and `#577` first-child sets), `Fork`/`Join`, reverse `Compensation` unwinds, `End.Emit`, history capture, and effect-free or cancelled `WorkRerun`. `ServerWorkflowRuntime` uses the same kernel for retries, `Sleep`, cross-pool handoffs, failure routes, `Signal` and `Approval`. It also runs the `Subworkflow`, `Fork`, `Join` and `Compensation` of a format 4 program. It has no `End.Emit` and no `WorkRerun`.
- **Direct caller-owned `NpgsqlTransaction` execution.** `StageStartAsync` and transactional signal delivery now execute on the caller's read-committed `NpgsqlTransaction` under PostgreSQL `SAVEPOINT`s without falling back to a separate document runner.
- **Breaking: Marten is removed from `LevelUp.Bifrost.Durable`.** `MartenDefinition`, `MartenBatchDocumentWriter`, and `DurableWorkflowDocuments` are removed. Supervisor launches, named dependency quotas, batches, evidence, receipts, deliveries, history, and standalone visit records now live in `LevelUp.Bifrost.Schema` PostgreSQL tables (`DurableRecordStore`).
- **Breaking: Wolverine is extracted to `LevelUp.Bifrost.Durable.Wolverine`.** `LevelUp.Bifrost.Durable` uses `PostgresDurableMessageTransport` for internal durable work queues and inbox deduplication. Pure-SQL hosts configure `services.AddBifrostDurableWorkflow(...)` or `AddBifrost(...).UsePostgres(connectionString, schemas)` without `UseWolverine`. Hosts that publish external `IWorkflowTerminalMessage` envelopes through Wolverine's PostgreSQL outbox or configure `WolverineRole` / `UseBifrostDurableWorkflow` on `WolverineOptions` add `LevelUp.Bifrost.Durable.Wolverine`.
- **Qualification (`docs/architecture/benchmarks/2026-12-16-v42-pure-sql-kernel-benchmark.md`).** On PostgreSQL 16, pure-SQL embedded kernel execution reaches `3,988.5 runs/s` (`5.039x` over the retired document path, `0.1805` top-level statements/run, `4,525.8` WAL B/run), and `Bifrost.Server` HTTP/2 loopback reaches `3,902.8 runs/s` median (`4,248.5` WAL B/run).

### P2 recovery and diagnostics

- Start a queued child run or fork arm as soon as the host or a peer host frees a place in its pool. The run waited for the next recovery sweep when a sweep found no free place while the idle dispatcher claimed work, when a sweep used its last place and the steps then went on to a wait, or when another host held the pool capacity. Releasing a row in `workflow_slot` now emits a conditional `bifrost_pool_wake` notification only when runnable rows are waiting in `workflow_queue`, and peers listen on their existing `PostgresWakeNotifier` session (#728).
- Standalone jobs can commit logical duration receipts with their outcomes through `PostgresAllocator.CompleteAndCommitWithDurationAsync`.
- Recovery partitions support automatic lease takeover, audited quarantine release and fenced definition promotion. Durable writers hold malformed results and uncertain external effects for review.
- Hosts can configure a failure-code allowlist, attach local runner exceptions to diagnostics and replay pending notifications after a restart.

## [4.1.0] - 2026-12-15

This is the first stable 4.1 release. The changes below cover the upgrade from 4.1.0-rc.8.

### Server performance and recovery

- Server workers reuse duplex step sessions and support keyed job execution with `KeyedRelaxed`.
- Apply workflow migration `0003` before starting upgraded hosts. It uses primary key probes for workflow runs and matches expired leases by workflow key during recovery.
- The [T2 results](docs/architecture/benchmarks/2026-12-15-server-t2-qualification.md) show a 4.6% drop in hosted Relaxed throughput at 20,000 jobs, beyond the 3% guard.

### Durable workload controls

- Meter individual supplier calls with the [operation overload of `RunAsync`](docs/src/content/docs/guide/dispatch-policy.md#limit-each-supplier-request). Completed steps replay from their memo. An uncertain send holds its permit for review.
- [Batch standalone jobs by key](docs/src/content/docs/guide/dispatch-policy.md#batch-independent-submissions-by-key) with count, age and byte limits. Producers keep individual receipts and can inspect or cancel their own items. Durable batch handlers run in supervised in-process workers.
- Set [protected or elastic tenant floors](docs/src/content/docs/guide/dispatch-policy.md#reserve-capacity-for-returning-tenants). Elastic borrowers finish their current work and returning owners get priority at the next release.
- Use [`AwaitFirstChild`](docs/src/content/docs/guide/workflow-routes.md#refill-a-bounded-set-of-children) to start ready successors while siblings continue. Durable parents select by terminal receipt order and drain outstanding children on cancellation.
- The managed PostgreSQL commit check compares cluster identifiers when readable. Restricted roles retain the existing address, port and timeline checks.

### Operator client targets (#521)

- **Breaking: operator client methods take `WorkDecisionTarget`.** `BifrostWorkActionAuditClient.GetActionAuditAsync`, `BifrostWorkReviewClient.ResolveReviewAsync`, and `BifrostWorkStopClient.RequestStopAsync` now take a single target with three required fields (`Job`, `WorkId`, and `DecisionId`). The JSON wire format does not change.

### Workflow defaults

- Embedded `AddAllRoles` hosts use the shared kernel for eligible typed runs. Migrate the workflow store first and keep the kernel disabled during mixed-version upgrades. See [configuration and connection budgets](docs/src/content/docs/reference/configuration.md).
- Embedded and server hosts size Bifrost-owned connection pools from worker capacity. Explicit limits and caller-owned data sources still take precedence.

## [4.1.0-rc.8] - 2026-12-14

### Workflow consumption (#545)

- Start or reopen a typed run through `IWorkflowRunClient`. Keep the receipt and replay flag, use the same `WorkflowSignal<TPayload>` for waits and sends, and request cancellation separately from cancelling an observer.
- Compose local and PostgreSQL hosts with explicit access policies. Use `StageStartAsync` for caller-owned transactions. Existing start APIs remain available.
- Enable history before admission to watch a durable run. Capture now records a `WorkflowStarted` entry, so consumers must use the returned sequence. Older runs without that marker still support the existing reader.
- Exercise workflows with typed fakes, bounded virtual time and replay in `Bifrost.Testing`. See the [migration guide](docs/src/content/docs/guide/workflow-consumption.md).

### Workflow authoring (#546)

- Use static expression lambdas, inferred dispatch keys, reusable plan properties and typed branches in `Workflow<TState>`. Keep explicit occurrence keys for repeated jobs and retain binding IDs for deployed plans. Rebuilding a coordinator can change activation identity even when portable bytes match.
- Use `Retry.UpTo` for bounded attempts and `DispatchOutcome<T>` to handle all five dispatch paths in one reducer. Business declines remain successful job results.
- Contracts adds `WorkflowCompletion<TState>` and `WorkflowUnionConverter<TUnion>` for application-defined decisions on both targets.
- **Breaking change for .NET 11 consumers.** `Bifrost.Contracts.WorkflowStartResult` is closed. External subclasses must [migrate to composition](contracts/README.md#migrating-plugins-on-net-11) before recompiling (CS9382). An old plugin can still load and return a subclass that makes an exhaustive switch throw `SwitchExpressionException`. Keep a fallback while any such plugin can run. The .NET 10 family remains abstract. Admission receipts and payloads keep their wire format.

### Dispatch and ledger performance (#525)

Items 1, 2, 3 and 6 of #525. Item 5 (Server batch dwell) has no code change: the 1,000/s latency is one durable admission flush and client CPU, and the issue's zero-dwell claim was slower in A/B runs.

- **Ledger append (item 6).** `TaskLedger` keeps the 32-byte SHA-256 content digest inline and makes the `ContentHash` text only on its first read. `TaskLedger.WithTask` allocates 168 B per append (was 288 B). The digest is still computed when the ledger is made, so a tampered copy still fails `VerifyIntegrity`. The public API does not change.
- **Low-depth `Relaxed` collapse (item 1).** At low depth, shard 0's pump of a sharded `Relaxed` pool grants and hands off across every stripe of the pool, and the other pumps park. A grant or handoff that reaches `min(MaxGrantBatchSize, shardWindow)` (the grant batch cap) or fills the owner's shard window fans the run out again. Keyed pools, a tenant limit below the pool limit and drains do not collapse. Allocator store migration 35 adds `bifrost_allocation.collapsed_stripe_bound` and the collapsed path in the shard grant and handoff. The measured gain at 4,000/s paced arrivals is within round-to-round noise, and the 20,000-job hosted drain was about 4% lower, also inside the spread. The paced-latency benchmark now runs `Bifrost KeyedRelaxed`.

#### Fifo claims on deep backlogs (items 2 and 3)

- A `Fifo` pool claims work in one ordered walk of the `(pool, position)` index, locking each eligible intent and generation row as it scans and skipping locked rows without a second window query or a full-backlog sort. The claim grants the same rows in the same order as before, and a long ineligible prefix still scans past the skipped rows. Before, PostgreSQL could choose to sort every eligible pending row of the pool on each claim.
- Allocator store migration 36 (`20261204000036_FastDispatchTransitions`) replaces migration 34's two-stage window-and-tail claim and updates `bifrost_allocation.lock_wake_fifo`, `bifrost_allocation.finish_wake_fifo` and `bifrost_allocation.handoff_fast_fifo`. Each function runs with `plan_cache_mode = force_generic_plan`, so PostgreSQL plans each claim or inline-completion statement once per connection instead of replanning on every deep-backlog call. The setting applies only inside the functions, so it never stays on a pooled connection. Other policies keep the default.
- On the Azure benchmark host (`docs/architecture/benchmarks/2026-12-11-dispatch-bounds.md`), migration 36 reaches 4,708.0 jobs/s at 2,048 jobs and 4,942.8 jobs/s at 20,000 jobs on 4-lease `strict4` `Fifo` (0.1615 and 0.1714 ms store CPU/job), and raises 20,000-job hosted `Fifo` from 17,053.2 to 19,950.1 jobs/s (+17.0%) at 64 leases and from 21,523.9 to 25,608.2 jobs/s (+19.0%) at 128 leases.
- Historical migration 34 results (the superseded two-stage claim, which was about 14% slower at 2,048 jobs and 2.3 times faster on 20,000-job `strict4` `Fifo` on its measurement host) remain in `docs/architecture/benchmarks/fifo-ordered-claim.md`; migration 36 results and stock-WAL follow-ups are in `docs/architecture/benchmarks/2026-12-11-dispatch-bounds.md` and `docs/architecture/benchmarks/2026-12-11-fixed-windows.md`.
### Public API freeze for GA (#449)

This section removes the last positional strings and same-type pairs from the public surface. Each change is a source break with no shim. The JSON wire format does not change. See `docs/handoffs/2026-12-10-public-api-freeze.md` for each before and after form.

- **Breaking: caller identities name the tenant and the actor.** `RemoteJobPrincipal` and `JobHttpPrincipal` have required `TenantId` and `ActorId` init properties. `AgentAuthority` has required `Tenant`, `Actor` and `Grants` (`ImmutableHashSet<string>`). `AgentSessionIdentity` has required `Tenant` and `SessionId`. The positional constructors are removed, so a swapped tenant and actor no longer compiles.
- **Breaking: same-type values are named.** `HostProfile`, `LocalHandlerRetry` and `DurableDependencyQuota` have required init properties in place of positional constructors.
- **Breaking: a typed start returns a typed ticket.** `IJobClient.StartJobAsync` and `RecoverAsync` return `JobStartResult<TResult>`. `JobStartResult<TResult>.Accepted` carries `JobTicket<TResult>`, the receipt and `Replayed`. Match on `JobStartResult<TResult>.Accepted { Ticket: var ticket }`.
- **Breaking: local workflows take a scope record.** `LocalWorkflowRunner.RunAsync`, `RunJsonAsync`, `DeliverSignalAsync` and `DeliverSignalJsonAsync` take `LocalWorkflowScope` (`Tenant`, `Scope`, `Generation`, default 1) in place of the tenant, scope and generation values. A run now refuses a generation of zero or less, as signal delivery already did.
- **Breaking: signals take a signal record.** The local runner, `DurableCoordinator.DeliverSignalAsync` and `DurableWorkflowClient.SendSignalAsync` take `WorkflowSignal` (`Name`, `PayloadSchema`, `DeliveryKey`) in place of three strings.
- **Breaking: operator decisions take request records.** `IssueExternalRerunAsync` on `BifrostClient`, `IBifrostOperations` and `IRemoteJobExternalRerun` takes `EffectReviewTarget` (`Job`, `WorkId`, `CaseId`, `DecisionId`) and the case revision. `IRemoteJobEffectFreeRerun.IssueEffectFreeRerunAsync` and `BifrostEffectFreeRerunClient.IssueAsync` take `EffectFreeRerunTarget` (`Job`, `WorkId`, `DecisionId`). `StopImportedWorkAsync` takes the tenant and `ImportedWorkStop` (`Work`, `SourceRevision`, `NativeRevision`, `Decision`, `Reason`).
- **Breaking: `StepContext.Create` is removed.** Use an initializer with `WorkflowId`, `StepName` and `CurrentPhase`. `CorrelationId`, `ExecutionId` and `Timestamp` now have defaults.
- **Breaking: HTTP and worker options.** `MapBifrostJobHttp` takes an optional `Action<JobHttpOptions>` (`MaxBodyBytes`, default 1 MiB) in place of an `int`. `AddBifrostDurableWorker` has no `capabilities` parameter. Declare capabilities with `DurableWorkerHandlerBuilder.WithCapabilities`.
- `AddBifrostJobClient`, `AddDurableWorkflowStarts` and `AddBifrostDurableWorker` have overloads that take a `JsonSerializerContext`.
- **Breaking: Knowledge writes and queries take identity records.** `IObjectSetWriter.RelateAsync` and `UnrelateAsync` take `RelateRequest`. The attributed `RelateAsync<TRel>` takes the `RelateRequest`, the association descriptor and the association. The attributed `UnrelateAsync` takes the `RelateRequest` and `RelationAssociation` (`Descriptor`, `Id`). `OntologyNodeRef` has required `Domain` and `ObjectTypeName` init properties and an optional `Key`. The domain-qualified `IOntologyQuery` overloads (`GetCandidateActions`, `GetActionConstraintReport`, `GetCandidateActionsAsync`, `GetValidActionsAsync`) take an `OntologyNodeRef`. The async forms read the instance from `Key`. The in-memory and PostgreSQL providers write the same rows as before.
- `Bind` and `BindPipeline` with no work class bind the job to `PoolWorkClass.Default`. Their documentation now says so, and a test holds it.
- `LevelUp.Bifrost.Contracts` is 0.28.0.

### Release tooling

- The tag-push release job uses the changelog section of the tag as the GitHub release notes, and links its `docs/` pages at the tag.

### Pull request delivery template (#505)

- New template `bifrost-pr-delivery` in `LevelUp.Bifrost.Templates`: `dotnet new bifrost-pr-delivery -n Acme.Delivery` creates an Aspire solution with an intake that keys each delivery by the pull request head, a worker that runs in an isolated Docker container and returns a patch, and a publisher that applies the patch only if the head did not move. The publisher uses a local Git host. Implement `IPullRequestHost` for another forge.
- `LevelUp.Bifrost.Templates` is now in the release roster and is published with the product packages. The pack sets the default `BifrostVersion` of each template to the release version.
- `scripts/verify-pr-delivery-template.sh <feed>` installs the template from a package feed, creates a solution, builds it with warnings as errors, runs its tests and builds the worker image.

### Local installations and worker isolation (#504)

- `AddBifrostInstallation(name, new BifrostInstallationProjects { CoordinatorProjectPath = ..., RunnerProjectPath = ... }, configure)` in `LevelUp.Bifrost.Aspire` adds a coordinator host, a trusted worker runner host, a workload database and a runner ledger database in one call. It starts two PostgreSQL servers by default; `SharePostgresServer` puts both databases on one. The hosts read their role and connection names from `BifrostInstallationVariables`. `LevelUp.Bifrost.Aspire` now depends on `Aspire.Hosting.PostgreSQL` and `Aspire.Hosting.Dotnet`.
- New package `LevelUp.Bifrost.WorkerRunner.Docker`: `DockerWorkerIsolationBackend` runs each launch as one container named by its launch ID, with durable stop tombstones, and `FileWorkerArtifactVerifier` checks its results on the dispatcher. It is for local and unprotected installations.
- New package `LevelUp.Bifrost.WorkerRunner.Testing`: a conformance kit of 11 cases that any `IWorkerIsolationBackend` runs from any test framework.
- `WorkerIsolationProtocol` in `LevelUp.Bifrost.Durable` states the paths and the JSON contract between a backend and its worker image, so one image runs on every backend.
- `LevelUp.Bifrost.WorkerRunner.Hosting` (`MapBifrostTrustedWorkerRunner`) is published for the first time.

### Completion in a caller-owned transaction (#337)

- `DurableOutcomeWriter.CompleteAsync(NpgsqlTransaction, ...)` completes an attempt inside a read-committed PostgreSQL transaction that the host owns, so the terminal outcome and the host's own record commit or roll back together. It returns `PostgresOutcomeCompletion` with the `OutcomeResult`, an `IsRecorded` flag (true for `Applied` and `Duplicate`) and a `CallerTransactionCommit` for post-commit delivery. An expired or replaced lease returns `Stale` and stages nothing. The overload without a transaction is unchanged. Hosts protected by an independent recovery session refuse the new path. If a caller-owned call throws (completion, typed admission or workflow start), the host must roll back; Bifrost also undoes its own writes to a savepoint first.

### Dependencies

- MemoryPack is 1.22.0, for its security fix.
- **Breaking (dependency floor): Microsoft.Extensions 11.** The packages now depend on Microsoft.Extensions.* and System.Text.Json/System.IO.Hashing/System.Numerics.Tensors 11.0.1, Microsoft.Extensions.AI 11.1.0 and Microsoft.Agents.AI 1.29.0. They still target net10.0. A consumer that pins a 10.x Microsoft.Extensions package must move to 11.x.
- **Breaking: `LevelUp.Bifrost.Aspire` needs Aspire 17.** Aspire.Hosting is 17.0.1. The `bifrost-aspire` template AppHost uses `Microsoft.NET.Sdk` with `Aspire.Hosting.AppHost` and `Aspire.Hosting.Dotnet`, and adds its projects with `AddDotnetProject`.
- The workflow generator keeps System.Text.Json 10.0.16, because a .NET 10 SDK compiler cannot load 11.x inside an analyzer.
- Other updates: WolverineFx 6.68.1, Marten 9.64.0, Npgsql and its EF Core provider 10.0.4 (Npgsql 11 and EF Core 11 need net11.0), ModelContextProtocol 2.4.1, Quartz 4.9.2, StackExchange.Redis 3.5.0, FusionCache 2.10.0, Testcontainers.PostgreSql 4.17.0, BitFaster.Caching 2.6.1, CommunityToolkit.HighPerformance 8.4.2, NJsonSchema 11.6.2, MinVer 8.0.0, SourceLink 11.0.101, TUnit 1.90.6 and NSubstitute 6.2.0.
- `LevelUp.Bifrost.Agents.Mcp` and `LevelUp.Bifrost.Ontology.MCP.Hosting` no longer override Microsoft.Extensions.AI.Abstractions to 10.8.3.
- An MCP peer that reports no server information is refused as unavailable. ModelContextProtocol 2.4 makes `McpClient.ServerInfo` nullable.

### rc.7 consumer gaps: review dead ends

- **New warning `BF113`.** A dispatch that suspends its run for review with no `onReviewRequired` reducer and no review target now warns. With warnings as errors this fails the build. Add a reducer, route review to an approval, or suppress `BF113`. The samples and the `bifrost-aspire` template now record the review in their state.
- A stop of work that only the supervisor leased and never launched records `Cancelled`, not `ReviewRequired`. This holds for the supervisor's single claim and its batch grant. Allocation migration 28 adds `supervised_lease` and `foreign_leased` to the allocation intents. Work leased any other way, or launched, still goes to review.
- Operators can fail or cancel reviewed work that has no effect case and no open launch: `AddBifrostDurableWorkReviewResolution<TAccess>()`, `MapBifrostWorkReviewResolution()` (`POST .../revisions/{expectedRevision}/fail` and `.../cancel`) and `BifrostClient.Operations.ReviewResolutions`. The run takes the dispatch's failure or cancellation edge. `IBifrostOperations` gains the `ReviewResolutions` property, so a class outside Bifrost that implements that interface must add it.
- `LevelUp.Bifrost.Contracts` 0.24.0 adds `IRemoteJobWorkReviewResolution`, `RemoteJobReviewOutcome` and `RemoteJobWorkReviewResolution`.

### rc.7 consumer report: retries and final failures

- **Behavior change: a scheduled retry frees its tenant place.** A supervised step that waits for a retry no longer counts toward `PerTenant` or its fairness-key limit, so other work of the tenant can start. A due retry counts again and starts only when its tenant and key have a place, in due-time order with other due retries of the tenant. Until then the poll ends throttled and spends no attempt, token or permit. A deferred launch with a start time follows the same rules. The pool limit still counts a waiting retry. The flow-delay workaround is no longer needed.
- **Schema: allocator migration 29.** It changes the batch grant functions and the relaxed-priority key counters, and recounts those counters. Stop the hosts that write to the allocator, apply the migration, then start the updated hosts.
- `NonRetryableJobException` (`Bifrost.Execution`) ends a supervised step Failed at once, with its message as the reason (at most 256 characters). `IsolatedWorkerObservation.FinalFailure(reason)` reports the same result from a routed launcher. The effect reconciler still decides first. Spans of the in-process step carry `bifrost.failure.final`.

### rc.7 consumer gaps: deferral after a start (L5, L10, L11)

- A launcher that starts its provider work in the background can report a refusal from `LookupAsync` as `IsolatedWorkerObservation.Deferred(retryAt, reason)`. The supervisor accepts it while the launch has no provider identity and is not in an external wait, with the same refunds as a deferred start, and spends no attempt. Before, a lookup deferral always read as `Unknown`.
- `IIsolatedWorkerLauncher.CallTimeout` (default null) lets a launcher set its own call bound instead of `SupervisorLimits.LauncherCallTimeout`. It must be below half the heartbeat lease; the supervisor refuses a larger value at construction.
- A job handler can defer its attempt with `throw new JobDeferredException(retryAt, reason)`. The in-process worker closes the launch with nothing held and no attempt spent, and the local workflow runner frees the pool place and runs the step again at `retryAt`. A retry at or past the step deadline fails the step with `DeferredPastDeadline`. An out-of-process worker's `IWorkerIsolationBackend` reports it as `Deferred(retryAt, reason)`; `TrustedWorkerRunner` and its HTTP contract carry it unchanged, including a timed start deferral that the backend returns before acceptance.

### Data source defaults in 4.2.0

- **Behavior change: an explicit `NoResetOnClose=true` no longer turns auto-prepare off.** Before 4.2.0, `ApplyBifrostDefaults` and the connection-string overloads left `MaxAutoPrepare` unset when the connection string set `No Reset On Close=true`. Now they set `MaxAutoPrepare=64` unless the connection string sets `Max Auto Prepare`. A host behind a transaction-pooling proxy, such as PgBouncer in transaction mode, must set `Max Auto Prepare=0` in its connection string.
- **Behavior change: the pgvector data source does not reset connections by default.** `UsePgVector` sets `NoResetOnClose=true` unless the connection string sets it. A session setting, such as `statement_timeout`, that one borrower sets with `SET` stays on the pooled connection for the next borrower. Use `SET LOCAL` in a transaction, or set `No Reset On Close=false` in the connection string to keep the Npgsql reset.
- The workflow wake listener uses its own unpooled connection with reset on and no auto-prepare. The host's data-source callback runs once, and the listener is built from the same configured builder.
- An inline wake handler runs before its grant commits, so it cannot read its own receipt. If it finishes after its lease ends, the result is refused and the work goes back to the queue. Inline and worker handlers share one `WorkerCount` limit.
- Direct execution keeps routes with an authored retry (`MaxAttempts` above 1) under the attempt supervisor. A handler deferral (`JobDeferredException`) on a direct route releases the lease until the retry time, or fails with `DeferredPastDeadline` at the external deadline.

### Durable runtime

Managed PostgreSQL recovery (#503):

- `AddBifrostManagedRecovery` adds a recovery profile for managed PostgreSQL providers (RDS, Aurora, Azure, Cloud SQL, Neon, Supabase, PlanetScale). The writer epoch lives in `bifrost_allocation.managed_epoch` (allocator migration 27). Every host follows it. A failover renews it in process, and a send, launch, stop or callback under the old epoch is refused.
- `ManagedRecoveryOptions` records the provider's stated guarantees. Startup refuses `RequireLosslessFailover` on a provider with `Asynchronous` or `Unknown` commit acknowledgment.
- A restore is detected from an independent high-water mark (`IManagedRecoveryHighWater`), or recorded with `RecordRestoreAsync`. Until `ClearRestoreAsync`, each external send asks `IEffectDestinationObserver` first, and an unproven effect goes to review.
- `RecoveryRuntimeSession.Epoch` follows the renewal on a managed gate. On the protected gate it is still the issued epoch.
- The trusted worker runner accepts a ledger on the workload cluster under the managed profile. The attempt supervisor needs no worker artifact registrar under the managed profile.
- See "Managed PostgreSQL" in `docs/operations/postgresql-recovery.md`.

Host configuration from the rc.7 consumer report (see the [design](docs/designs/2026-12-10-host-configuration-asks.md)):

- `NpgsqlDataSourceBuilder.ApplyBifrostDefaults()` applies the Npgsql defaults that Bifrost uses on the data sources it builds: `NoResetOnClose=true`, and auto-prepare of 64 statements after 2 uses. A value that the connection string sets is kept. Call it on a data source that the host builds and passes to the factory overload. See "Data source defaults in 4.2.0" for the change to an explicit `NoResetOnClose`.
- `ChangeBifrostPoolOrderingAsync(pool, replacement)` changes the `DurableVirtualPriority` offsets stored for a physical pool. The calling host must declare the replacement on every route of the pool. Only `InteractiveBoost` and `BatchPenalty` can change; FIFO, absolute-priority and `PoolWide` changes are refused. Pending reservations keep their virtual time, and hosts that still declare the old offsets refuse admission to the pool until they are replaced.
- A gracefully stopping supervisor gives its claims back. It cancels its in-process launches, waits up to five seconds for them, and expires its owned leases so another replica reclaims them on its next poll instead of after the heartbeat lease. If an in-process handler is still running, the leases are kept and lapse as before.
- `WorkflowPendingLimits.TenantClassWatermarks` applies class fractions to a tenant's pending ceiling. A start whose class is over its fraction of `PerTenant` returns `Rejected(Full)`. Like `ClassWatermarks`, the fractions are not stored, so every dispatcher of a pool must use the same values.
- The Aspire README shows how a resource without an environment passes the telemetry names as parameters. `WithBifrostTelemetry` keeps its constraint.

### Schedules (rc.7: S8 to S13, see the [upgrade notice](docs/handoffs/2026-12-10-schedule-storage-and-routing-consumer-upgrade.md))

- **S10. The storage migration covers schedules.** `MigrateBifrostWorkflowStorageAsync` applies the schema of every store the host's registrations need, so a host with `AddBifrostPostgresSchedules` no longer calls `PostgresWorkflowScheduleJournal.InitializeAsync` itself. With `ProvisionQuartzSchema` and a schema-qualified `TablePrefix`, it also creates the Quartz schema; Quartz still creates its tables at start.
- **S11. Schedule delivery can use the runtime's routes.** `new PostgresScheduleBindings(manifest, graphDigest, projections)` takes no routes. `AddBifrostPostgresScheduleDelivery` takes each job's route from the registered `DurableDispatchRoutes`, and fails at resolution if the host registers none. The constructors with routes are unchanged.
- **S12. The Quartz connection string is optional with `DataSourceFactory`.** The factory's data source opens every connection. `ConfigureDataSource` and the plain form still need `ConnectionString`.
- **S9. A changed `WakeInterval` reschedules the stored poll trigger** instead of stopping the host. Any other difference in that trigger still stops it.
- **S8. A service-wide calendar listing.** `IWorkflowScheduleServiceDiscovery.DiscoverServiceAsync(service, after, limit)` pages the live calendars of a service in all tenants, in ordinal (tenant, key) order after a named `ScheduleListingCursor`. Both journals implement it, and `AddBifrostPostgresSchedules` registers it. The operator `/discover` route serves it when the query sets `allTenants`, behind the new `IScheduleOperatorAccess.AllowsServiceListingAsync` grant (default: refused); each calendar still needs its state-read grant in its own tenant, and each item carries its `tenant` (`LevelUp.Bifrost.Contracts` 0.26.0).
- **S13. Rollback across a schedule generation.** `InstallCatalogSchedulesAsync` rebinds a higher stored generation to an older graph that has the same target and input contract, and answers `Rebound`. The calendar keeps its definition, generation and cadence, and roll-forward rebinds it back. A higher generation that the older graph cannot deliver still answers `Superseded`.

### Retained activations on workers (rc.7: H6, O1, N6; see the [upgrade notice](docs/handoffs/2026-12-10-retained-activation-workers-upgrade.md))

- `DurableWorkerHandlerBuilder.Retain(role, activation, deployed)` lets one worker serve the jobs of retained activations. A handler binds once for every activation with the same job key and schemas. A retained job with no handler fails the build, and a request for an activation that the worker does not serve fails.
- `IRemoteTenantCounts` counts a job that the current or a retained activation declares. The new `IRemotePoolTenantCounts` (`AddBifrostDurablePoolTenantCounts<TAccess>`, `GET /bifrost/v1/jobs/tenant-counts/{service}/{physicalPool}`, `BifrostClient.ReadPoolTenantCountsAsync`) reads the pool census without a job.
- `AllVersions` on scope and pool work search finds each version of the named job. Access is asked once for each version found. Local hosts refuse it.
- `IWorkflowRunCensus` (`AddBifrostWorkflowRunCensus<TAccess>`, `GET /bifrost/v1/workflows/run-census/{service}`, `BifrostClient.ReadRunCensusAsync`) counts unfinished runs per activation and workflow version, with sleeping and waiting counts and the activation's standing on the host.
- Contracts 0.25.0: `PoolTenantCountsV1`, `WorkflowActivationStandingV1`, `WorkflowRunCensusEntryV1`, `WorkflowRunCensusV1`, and the optional `allVersions` on `JobScopeSearchV1` and `JobPoolSearchV1`.
- New guide: [Change a deployed workflow](docs/src/content/docs/guide/change-a-workflow.md).

### Tests

- Whole-suite `dotnet test` runs scale hang-guard deadlines to the host and carry their CI parallel limits, so they pass on 4-core and shared machines.
- Durable test fixtures drop their PostgreSQL schemas, so a reused test database does not slow later runs.

## [4.1.0-rc.7] - 2026-12-09

PRs #451 and #491. Read the upgrade notices for the [rc.5 consumer gaps](docs/handoffs/2026-12-09-rc5-consumer-gaps-upgrade.md), the [schedules that start workflows](docs/handoffs/2026-12-09-schedule-workflow-targets-consumer-upgrade.md) and the [getting-started API audit](docs/handoffs/2026-12-09-api-audit-consumer-upgrade.md).

### rc.5 consumer gaps (see the [upgrade notice](docs/handoffs/2026-12-09-rc5-consumer-gaps-upgrade.md))

- **Breaking: the isolated worker launcher takes the stored launch.** `IIsolatedWorkerLauncher.LookupAsync`, `StartAsync` and `StopAsync` receive an `IsolatedWorkerLaunch` (the stored `IsolatedWorkerRequest` and the provider's external reference), and a stop receives an `IsolatedWorkerStop` that says whether it carries live authority, a recovery epoch, or is a retirement. A launcher no longer needs its own map from launch ID to request. `ExternalReference` is null until a start or lookup returns one, for example after a start that timed out. If the provider cannot find a job by its launch ID, keep the launcher's map from launch ID to provider job ID.
- **Breaking (binary): `InProcessWorkerLauncher` has a new constructor.** It adds an optional `ILogger<InProcessWorkerLauncher>` after `clock`, and the constructor that ended at `clock` is removed. Source that calls it still compiles. A binary built against an earlier package fails with `MissingMethodException`, so rebuild it against this release.
- A launcher can defer a start with `IsolatedWorkerObservation.Deferred(retryAt, reason)`. The launch closes with nothing held, its dependency token is refunded, and the attempt is not spent; a retry at or past the step's external deadline fails the step with `DeferredPastDeadline`. An untimed deferral, or one from a lookup, is read as Unknown.
- The supervisor bounds every launcher call with `SupervisorLimits.LauncherCallTimeout` (refused at or above half the heartbeat lease), keeps its claim when a start throws or hangs, backs an Unknown lookup off from one second to one minute, and never lets one launcher stop the hosted poll. In-process handler faults are logged once and recorded on the launch span.
- `DurableJobRoute.ExternalDeadlineOutcome` (`Review` or `Fail`) decides what a confirmed stop at the external deadline records.
- A routed launcher that implements `IWorkerEffectReconciler` is the only reconciler asked about its own launches.
- `GetBifrostDependencyQuotaAsync` reads a stored dependency quota, and `ChangeBifrostDependencyQuotaAsync(key, replacement)` changes it without the old value, recording `PreviousQuota` and `AdjustedAt`. The host that calls it must already declare the replacement quota, or the call throws before it changes storage.
- `BifrostTelemetry.MeterNames` and `ActivitySourceNames` list every meter and activity source; the Aspire integration uses the same list and sets its experimental variables only in run mode.
- A typed producer start over the pending limit returns `Rejected(Full)` and leaves no run, visit or case behind, in the caller's transaction or its own. A same-content restart by another actor or work class is a duplicate, and the first writer's actor and class stay. `DurableCoordinator` records `StartRepeated` in the run history only when the repeat has a different ingress actor. A repeat that changes only the work class records nothing. A typed producer replay of the same delivery returns the first receipt and records nothing.
- `AddBifrostEffectFreeWorkReruns` and `AddBifrostDurableRemoteEffectFreeReruns` fail host startup when `IWorkerEffectPlan` or `WorkflowEffectJournal` is not registered. To replace only cancelled work that never launched, register `AddBifrostCancelledWorkReruns` or `AddBifrostDurableRemoteCancelledWorkReruns`, which need neither.
- A schedule registered again at the same generation with only a new graph digest is rebound in place (`ScheduleRegistrationOutcome.Rebound`): the stored schedule and its undelivered occurrences move to the new digest and the cadence is unchanged, in both journals. `InstallCatalogSchedulesAsync` installs every compiled schedule of a dispatcher idempotently and keeps a stored schedule's anchor.
- `ReadScheduleLimitsAsync` and `ChangeScheduleLimitsAsync` read and change the stored schedule capacity on both journals.
- `AddBifrostPostgresScheduleHealth` reports Degraded, naming the schedule, when due work of an active calendar waits longer than `maxLag`.
- Tenant counts (`IRemoteTenantCounts`) are a pool-wide census of the physical pool. To count one job alone, route it to its own physical pool.

### Getting-started API audit (#441)

Each package now has a compiled getting-started scenario in `tests/Bifrost.Scenarios`, and every README code block marked `<!-- snippet: name -->` must equal it. The review checklist follows the Framework Design Guidelines chapters, the stock CA Design and Naming categories and RS0026/RS0027 are on, and checks 9.9 to 9.11 catch caller-info parameters, positional configuration types and adjacent same-typed parameters on extension methods. The fixes are clean breaks with no `[Obsolete]` shims. The [consumer notice](docs/handoffs/2026-12-09-api-audit-consumer-upgrade.md) has each replacement.

- **Jobs declare a key and a version.** `new Job<TRequest, TResult>("render", 1) { Pool = Renders }` replaces the positional schema and handler strings. `InputSchema`, `ResultSchema` and `HandlerKey` default to `render.input.v1`, `render.result.v1` and `render`; set them as init properties to adopt an existing contract.
- **`For(job).Use<T>()` registers `T`** as scoped unless the application already registered it, in the local and durable worker builders.
- **`UseLocalExecution(Action<LocalExecutionOptions>)`** replaces the optional receipt, schedule, capability and source parameters and the string-keyed pool-limits dictionary. Tune a pool with `options.ConfigurePool(Catalog.Pool, limits => limits with { Concurrency = 4 })`; unconfigured pools use defaults derived from the compiled pool. `LocalReceiptOptions` is internal.
- **No public caller-info parameters.** `AddBifrostLocalExecution`, `AddBifrostKeyedLocalExecution` and `AddBifrostHostProfile` take an optional `HostConfigurationSource` instead of `[CallerFilePath]` and `[CallerLineNumber]`.
- **Configuration types use required init properties.** `LocalPoolLimits`, `PendingCapacity`, `LocalPriorityAdmissionPolicy`, `LocalAutoscalingPolicy`, `LocalFairnessKeyLimits`, `LocalPoolObservationOptions`, `AllocationLimits`, `WorkflowPendingLimits`, `DurableFairnessLimits`, `DurableClassWatermarks`, `PortableScheduleSourceSettings`, `WorkerScalingPolicy`, `SupervisorLimits`, `SupervisorPollingPolicy` and `AgentLimits` lose their positional constructors: `new LocalPoolLimits { Pending = 64, PendingPerTenant = 16, Concurrency = 4 }`. Cross-field rules, such as `MinWorkers` not above `MaxWorkers`, are checked where the value is registered. The unused `LocalAutoscalingPolicy.AutoscalingMinimum` is removed (the health snapshot keeps its own).
- **`AddBifrost(service, JsonSerializerContext)`** and **`BifrostClient.Jobs(JsonSerializerContext)`** take the application's source-generated metadata directly.
- **In-process producers need no policy.** Until the application registers its own `RemoteJobPrincipal` and `IJobStartPolicy`, local execution allows the in-process caller and denies every remote one. A host that registers its own principal, or maps `AddBifrostJobHttp`, without an `IJobStartPolicy` fails at startup.
- **`Bind` without a work class uses `PoolWorkClass.Default`** instead of `Batch`.
- **Job reads take a `JobTicket<TResult>`.** `job.Ticket(receipt)` parses the receipt's work ID once and checks its job; `job.Ticket(workId)` names scheduled or recovered work. `IJobClient.GetStatusAsync(ticket)` and `GetResultAsync(ticket)` replace the reads that took the handle again, a `Guid`, and an unused `TRequest`. `GetResultAsync` works on every transport that starts work (`IJobResultTransport` and `IStandaloneJobResults` are merged into `IJobStartTransport` and `IStandaloneJobStore`). This is `LevelUp.Bifrost.Contracts` 0.22.0.
- **Durable storage takes `DurableWorkflowSchemas`.** `UseBifrostDurableWorkflow` and `UseBifrostWorkflowPostgresql` take `new DurableWorkflowSchemas { Documents = "documents", Messages = "messages", Queues = "queues" }` in place of three adjacent schema strings.

### Schedules (rc.5 gaps S1, S6, S7; see the [upgrade notice](docs/handoffs/2026-12-09-schedule-workflow-targets-consumer-upgrade.md))

- **A schedule can start a workflow.** Set `Target = new WorkflowTarget<TWorkflow, TState>()` on a catalog schedule, or call `Schedule(key, generation, workflow, cadence)` on the service builder, to start one run of an included workflow per occurrence. The input projection returns the workflow's initial state. A target that is not included, or a projection whose schema is not the workflow's state schema, fails the catalog with the new `BF112`. Each run starts under the schedule's principal with no start facts and does not consult `IDurableWorkflowStartPolicy`. On PostgreSQL the start is staged in the transaction that settles the occurrence, so a redelivery replays the same run; the delivery host refuses to start without a durable coordinator. Locally the occurrence is `Delivered` when its run starts. Graphs whose schedules all target jobs keep their digests.
- **Breaking:** `CatalogSchedule.Job` is renamed `Target`, and `IScheduledJob<TRequest>` is renamed `IScheduleTarget<TRequest>`. `ScheduleDefinition` gains `Target` (`ScheduleTargetKind.Job` or `Workflow`); for a workflow, `Job` holds the workflow's key.
- **Generated local schedule bindings.** The generator emits `{Catalog}ScheduleBindings.CreateLocal(compiled, serializers)` and registers it, so `UseLocalExecution` builds the local schedule bindings itself. Passing `LocalScheduleBindings` still overrides them. `LocalScheduleDelivery` takes an optional `LocalWorkflowRunner`, and a catalog with a workflow schedule needs one registered.
- **Occurrence history on the operator route.** The schedule operator route has an `occurrences` action that pages one schedule's occurrences newest first, with an optional status filter and an opaque cursor (`LevelUp.Bifrost.Contracts` 0.23.0). `IWorkflowScheduleHistory.ReadHistoryAsync` takes a `WorkflowOccurrenceHistoryOrder`, and a cursor is valid only for the order that produced it.
- A `Delivered` occurrence records its delivery time even when the delivery has no job work id, so retention and archive also cover workflow deliveries.

### Corrections

- The rc.2 entry for the workflow work class said that interactive runs are granted ahead of batch runs. The class always selects the pending watermark and `RoutePerTenant` ceiling. It changes grant order only on a pool whose `AllocationLimits.VirtualPriority` is set. The rc.2 entry below now says this.

## [4.1.0-rc.6] - 2026-12-09

PRs #433, #435 and #436: public API tracking, the idiomatic API fixes and the remaining #423 decisions.

### Cross-product breaking changes

- `ScheduleJsonContext` (core) and `SupervisorWireContext` (Durable) are internal. Their members are source-generated, and generated code is no longer part of the public surface (U-9).

### Public API tracking

- Every packable library tracks its whole public surface in PublicAPI baselines (invariant U-9). The core `Bifrost` package now tracks all of its public members instead of an allowlist of files, and `LevelUp.Bifrost.Knowledge.Npgsql`, `LevelUp.Bifrost.Knowledge.Embeddings` and `LevelUp.Bifrost.Inspector` gained baselines. RS0041 (nullable-oblivious members) is no longer suppressed. `Bifrost.Architecture.Tests` checks all four rules (U-9 checks 9.1 to 9.4).

### Idiomatic public API (U-9)

Every packable library now builds with a stock analyzer profile (`eng/analyzers/api-conventions.globalconfig`, about 50 CA rules as errors), and `Bifrost.Architecture.Tests` checks the baselines for token naming, registration shape, extension receivers and connection-string seams (U-9 checks 9.5 to 9.8). The fixes are clean breaks with no `[Obsolete]` shims:

- **Registrations take `Action<TOptions>`.** `AddBifrostQuartzWake(Action<QuartzWakeOptions>)`, `AddBifrostPostgresScheduleDelivery(bindings, Action<PostgresScheduleDeliveryOptions>)`, `AddBifrostPostgresWorkDispatcher(..., Action<PostgresWorkDispatcherOptions>?)` and the `UseBifrostDurableWorkflow` overloads (`Action<DurableWorkflowOptions>`) replace the overloads that took an options instance. `QuartzWakeOptions` and `PostgresScheduleDeliveryOptions` have parameterless constructors (set `Service` and `ConnectionString` as properties), and every options type has `set` instead of `init` accessors. Quartz still validates the options when the registration runs.
- `WorkerScalingOptions` is renamed `WorkerScalingPolicy`, since it is a value passed to `AddDurableWorkerScaling` and `DurableWorkerScaling`, not an options type.
- `UseBifrostStepMemoization` extends `ChatClientBuilder` instead of `IChatClient`, as Microsoft.Extensions.AI middleware does: `client.AsBuilder().UseBifrostStepMemoization().Build()`.
- `ActionCalculus.AnalyzeSequential(lattice, operands, cancellationToken = default)` replaces the overloads that took the token before the operands.
- `UsePgVector` gains overloads taking an `Action<IServiceProvider, NpgsqlDataSourceBuilder>` or a `Func<IServiceProvider, NpgsqlDataSource>`, matching the durable runtime's data-source seam.
- Every public `CancellationToken ct` parameter is renamed `cancellationToken` (a source break for callers using named arguments).
- `BifrostClient.StreamNdjsonAsync` takes its request URI as a `Uri`.
- Public array and `List<T>` properties and parameters are `IReadOnlyList<T>` (`SchemaPlan.Adopt`/`Apply`, `ScheduleChangePage.Changes`, `InMemoryExpressionEvaluator.Evaluate<T>` and others).
- `AllocationOutcomeKind`, `RecoveryReferenceKind` and `PortableScheduleRejectionOutcome` gain a `None = 0` member.
- `Result<T>` implements `IEquatable<Result<T>>`.
- Public methods guard their arguments with the `ArgumentNullException.ThrowIfNull` family.

### Durable runtime

- Host preflight checks a durable dispatcher against the logical resources its configured routes require: each routed job's pool and, when the job uses one, its dependency. Schedules are not checked per host, because schedule delivery is a per-host opt-in that another dispatcher of the service may run. `UseBifrostWorkflowPostgresql` supplies them through the new `IHostResourceSource`, so a host no longer copies them into `HostRegistration.Resources`, and a route that names a pool or dependency the host does not configure fails preflight with BF205 instead of at the first dispatch (#423).
- `InProcessWorkerLauncher` stores each completed launch's output in Marten before it reports it, and keeps it for the launch deadline plus one day. After a host restart the supervisor reads the stored output instead of running the handler again. The constructor takes an optional `IDocumentStore` and `TimeProvider`. Run `MigrateBifrostWorkflowStorageAsync` to add the `InProcessLaunchOutputDocument` table before you deploy (#423).
- A reviewed rerun can replace a fork arm that is awaiting review. The rerun keeps the arm's label, updates the fork frame, and the arm rejoins its join when it finishes. An arm cancelled before its first lease still refuses a rerun; cancel and restart the parent run for that case (#423).
- Service graph normalization version 3 (`ServiceOptions.NormalizationVersion = 3`, now `ServiceCompiler.CurrentNormalizationVersion`) replaces CRLF and CR line endings in custom cadence payloads with LF, so a catalog checked out with Windows line endings compiles to the same graph digest. Graphs that declare no version or version 2 keep their digests. Selecting version 3 changes the digest of an existing graph once. A host built against the earlier constant that sets `NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion` moves to version 3 when it is recompiled (#423).

### Generated bindings

- `[BindingsFrom(typeof(SharedRules))]` on a `[Service]` catalog names a type in another assembly whose static `[Binding]` methods the catalog's workflows may call. The generator accepts the referenced assembly for `BF002` and adds those methods to `{Catalog}ContinuationBindings`, so a module of shared bindings no longer has to be copied into each catalog's assembly. A binding the catalog declares itself takes precedence over one with the same id (#423).

## [4.1.0-rc.5] - 2026-12-09

PR #430: host sign-in seams and the local work class from the #423 audit.

### Durable runtime

- `QuartzWakeOptions` takes `ConfigureDataSource` or `DataSourceFactory` as an alternative to a connection string, so the clustered Quartz wake store and its recovery fence can sign in with a rotating password or a managed-identity token (#423).

### Local runtime

- `LocalWorkflowRunner.RunAsync` and `RunJsonAsync` take a `PoolWorkClass`. Forward jobs, fork arms and child workflows dispatch in the run's class, and compensating jobs stay batch work, as on the durable runtime. The existing overloads keep dispatching as batch work (#423).

### Agent beliefs and caching

- `BackplaneConnectionMultiplexerFactory` gives a separate backplane a host-built `IConnectionMultiplexer`, for an endpoint that needs token or certificate authentication. It cannot be combined with `BackplaneRedisConnectionString`, and the package never disposes what it returns (#423).
- `UsePgVector(connectionString, Action<IServiceProvider, NpgsqlDataSourceBuilder>)` lets the ontology's pgvector data source sign in with a rotating password or a managed-identity token. The builder already maps pgvector and has the auto-prepare default when the callback runs (#423).
- `McpToolSource.ForHttpEndpoint` takes a caller-owned `HttpClient`, such as one from `IHttpClientFactory` whose handlers add a bearer token. The endpoint rules are unchanged and the source never disposes the client (#423).

## [4.1.0-rc.4] - 2026-12-08

PRs #424 and #425.

### Durable runtime

- The supervisor verifies a result with the launcher that ran it when that launcher implements `IWorkerArtifactVerifier`, and with the host verifier otherwise. Before, every result went to the host verifier, so on an `AddBifrostInProcessWorker` host every job routed with `AddBifrostIsolatedWorkerLauncher` failed with "Isolated worker result evidence failed verification". `AddBifrostInProcessWorker` no longer refuses a host verifier registered for those routed jobs.

### Generated bindings

- If a binding is generic, takes a `ref` or `out` parameter, uses a type the assembly cannot name, or has no `[Binding]` method in the compilation, the generator reports warning `BF111` with each binding and the reason, and emits no adapter. Declare `partial class {Catalog}ContinuationBindings` to get the adapter anyway: the generator completes the class and leaves one partial method per uncallable binding for you to implement. The Sleep and Signals, Agent Framework, Agentic Coder and PR Assurance samples now use the generated adapter.

## [4.1.0-rc.3] - 2026-12-08

PR #422: generated continuation bindings.

### Generated bindings

- The source generator emits `{Catalog}ContinuationBindings` beside each `[Service]` catalog whose workflows declare `[Binding]` methods. It implements `IContinuationBindings` for the local runner, and `Activate(coordinator, artifactDigest)` returns the `IActivatedContinuationBindings` that `ActivationManifest.Create` and `WorkflowActivation` need, so a host no longer writes the binding switch by hand. Construct it with the JSON options that cover the application's state, request and result types. Operation keys, instants, durations, strings, booleans and integers use the platform wire forms. Private bindings are called through `UnsafeAccessor`. A catalog whose bindings are generic, take `ref` parameters or use types the assembly cannot name gets no adapter and keeps its hand-written one. The Order Export sample now uses the generated adapter.

## [4.1.0-rc.2] - 2026-12-08

PRs #419 and #420: caller-built data sources and the durable host gaps from the first consumer report.

### Durable runtime

- `UseBifrostWorkflowPostgresql` and `UseBifrostDurableWorkflow` can take a data source in place of a bare connection string, so a host can sign in with a Microsoft Entra or managed-identity token that the data source refreshes (`UsePeriodicPasswordProvider`). Pass a connection string with an `Action<IServiceProvider, NpgsqlDataSourceBuilder>`, as with Npgsql's `AddNpgsqlDataSource`, to have Bifrost build the data source with its auto-prepare defaults. Or pass a `Func<IServiceProvider, NpgsqlDataSource>`, as with Wolverine's `PersistMessagesWithPostgresqlUsingDataSourceFromContainer`, to use one built elsewhere. The one data source backs Marten, the allocator, step memoization, the health check and Wolverine's inbox, outbox and queues.
- A supervisor host refuses the worker role unless it opts in with `AddBifrostInProcessWorker`. The minimum isolated topology is documented as two replica sets from one image.
- `AddBifrostInProcessWorker` lets a trusted single-image host run supervised steps in its own process. `InProcessWorkerLauncher` runs each launch on the handlers bound with `AddBifrostDurableWorker`, verifies its launch authority, cancels it at its execution deadline or when the supervisor stops it, and serves as the artifact verifier. `UseBifrostWorkflowSupervisor` accepts the worker role only on a host that opts in. The supervisor keeps reserving slots, permits, spend and dependency quotas for each launch.
- A workflow run can carry its caller's work class. Set `DurableWorkflowStartGrant.WorkClass` in the start policy, or call `DurableCoordinator.StartAsync` with a `WorkflowWorkClass`. The class is recorded on the run, applied to every visit of the run, its fork arms and its child runs, and takes precedence over the route's class. The class always selects the pending watermark and `RoutePerTenant` ceiling; it changes grant order only on a pool whose `AllocationLimits.VirtualPriority` is set. Runs started without a class keep each route's class. Compensation visits keep the route's class.
- An operator can rerun a step that was stopped while it was running. The stop records `ReviewRequired`, and once the supervisor confirms the worker stopped, an effect-free rerun with the same evidence as a reviewed rerun replaces the step. Before, the rerun was refused and the run waited for good.
- Store shape digests ignore the line endings of routine bodies, so a schema package built from a CRLF checkout migrates and validates like one built from LF. `.gitattributes` now checks out source, SQL and project files with LF on every platform.

### Local runtime

- `AddBifrostLocalExecution` registers each dependency in `LocalPoolLimits.DependencyLimits` as a logical resource, so a dispatcher whose jobs require a dependency passes host preflight instead of failing with BF205.

## [4.1.0-rc.1] - 2026-12-08

The first 4.1 release candidate. It holds every change since 3.0.0. Read the [upgrade notice](docs/handoffs/2026-12-07-rc-after-4.0.0-consumer-upgrade.md) before you deploy it against a 4.0.0 database.

### Cross-product breaking changes

- **4.0 workflow authoring.** Replace `Workflow<TState>.Create(...)` and the typed step plans with a `[Service]` property catalog whose workflows derive from `Routes.WorkflowDefinition<TState>` or `Workflow<TState>`. The public workflow builders, the step-plan form and the generated Wolverine sagas are retired; workflows run on `LocalWorkflowRunner` or `DurableCoordinator`.
- Runtime composition uses the generated catalog or `ServiceCompiler.Compile(ServiceDefinition)` for portable services. Keep the original keys, versions, schemas, and ordered routes when migrating persisted runs.

### Upgrading a 4.0.0 database

- `bifrost-schema apply` renames each 4.0.0 `strategos_*` store to its `bifrost_*` name and keeps its data. Stop all 4.0.0 hosts, drain the `strategos_workflow_admit` and `strategos_workflow_outcome` queues (now `bifrost_workflow_*`), then apply `allocator`, `effects`, `scheduler`, `control`, `catalog` and `runner` in that order. The `StepRuntime` wire value `"strategos"` is now `"bifrost"`. The full procedure is in the [consumer-upgrade notice](docs/handoffs/2026-12-07-rc-after-4.0.0-consumer-upgrade.md).

### Durable runtime

- Typed admission can run inside a caller-owned PostgreSQL transaction through `IPostgresRemoteJobAdmission` (#337, admission only).
- Isolated worker launchers can return an `ExternalReference` that the supervisor stores and passes back to lookup and stop, and launches can be routed to a per-job launcher with `AddBifrostIsolatedWorkerLauncher`. The `Failed` and `Unknown` worker states document the retry and review behavior they cause.
- The durable runtime emits traces on the `Bifrost.Durable` activity source, and the Aspire integration lists exactly the meters and activity sources the runtime emits.
- `AddBifrostDurableHealth` reports storage reachability, pending store migrations and the wake listener.
- `WorkflowPendingLimits.ClassWatermarks` refuses lower work classes at a fraction of the pool's pending capacity.
- Durable scope and pool search accept an admission window of up to 31 days.
- A supervisor host refuses the worker role. The minimum supervised topology is documented as two replica sets from one image.
- Allocator migration 23 stops writing `attempt_event` rows when a fast claim completes on its first lease. Attempt history, attempt counts and supervisor progress read the same rows through `read_attempt_journal`, and a re-claim writes the omitted grant row before its own. Stop hosts before you apply it: a host built before migration 23 reads `attempt_event` directly and would see an empty journal for that work.
- `PostgresWorkDispatcherOptions.AsynchronousGrantCommit` (off by default) commits grant-only statements with `synchronous_commit = off`. A PostgreSQL crash can then lose recent claims, which run again; completions and handoffs stay synchronous.
- Allocator migration 24 (`IndexPinnedRelaxedPlans`) fixes the bimodal throughput of `Relaxed` and `KeyedRelaxed` dispatch. On a new or small `outcome` table, PostgreSQL cached a sequential-scan plan for the `attempt_event_outcome` foreign-key check and kept it while the table grew, so each completion scanned the whole table (about 3,500 instead of about 12,500 jobs/s at 20,000 jobs in roughly half of the runs on a fresh database). The four relaxed shard functions now run with `enable_seqscan = off`, so their cached plans and the checks they fire use indexes at every table size (#394).
- Allocator migration 25 (`OrderedKeyTurnLocks`) makes key-turn locks deadlock-free. A transaction that retires keys in more than one statement, such as a relaxed handoff or a grant that steals after its own stripes, could take two keys' locks in the opposite order to another transaction, and PostgreSQL aborted one after `deadlock_timeout` (1 s). Migration 23 bounded only the handoff's steal, with a 25 ms `lock_timeout` that rolls the steal back. A transaction now waits only for a turn lock whose id is higher than every turn lock it holds, and retirement skips a lower one that is busy. The same migration fixes the empty-pool sweep, which could delete the turn of a key that an uncommitted admission was adding work to and so leave that work ungranted.
- A durable host that polls as the workflow supervisor now grants workflow visits in batches (`DurableWorkflowOptions.BatchDispatch`, a `bool?`: unset follows supervisor polling, `false` turns it off). One transaction runs `grant_workflow_batch` with its lease and links every granted visit document. Outcomes and recorded visits wake the pool instead of each running a grant. At 2,048 two-step runs the hosted drain went from 71 to 587 steps/s, with 7 instead of 83 PostgreSQL commits per step. Pools with differing route limits or external-work bindings, and hosts with a recovery session, keep the per-visit path with its immediate admission and refill. A pool the batch serves needs a supervisor that polls it. On a batch pool, recorded visits skip eager admission, and the pending cap can be exceeded by the number of recorders running at once. See the [design](docs/designs/2026-12-08-durable-batch-dispatch.md) (#406).
- Allocator migration 26 (`ConcurrentWorkflowRecording`) lets visit recording run alongside grants. Key-turn seeds take their lock shared through `claim_turn_locks`, retirements keep migration 25's lock order, and `grant_workflow_batch` locks the pool row `FOR NO KEY UPDATE`. It changes no table, so it can be applied while hosts run.
- `AddPostgresWorkDispatcher` refuses a pool that durable workflow routes feed, because its grants would never link the visits. Use `DurableWorkflowOptions.BatchDispatch` instead.

### Agent beliefs and caching

- `PostgresBeliefStore` (`AddPostgresBeliefStore`, LevelUp.Bifrost.Durable) keeps Thompson-sampling beliefs in `bifrost_effects.agent_belief` (effects store migration 6). Each observation, including a partial-credit outcome through the new `IBeliefStore.ApplyOutcomeAsync` that `ContextualAgentSelector` now uses, is one atomic increment, so concurrent updates from several nodes are never lost (#372). Other stores keep the read, apply and save behaviour through the interface's default implementation.
- `HybridBeliefStore` writes beliefs with an explicit one-year expiration instead of the cache's default duration. It remains exact only with one writer and is documented as an approximate single-node store (#372).
- `AddBifrostFusionCache` opens one `IConnectionMultiplexer` per registration and shares it between the L2 cache, the backplane and the new opt-in `EnableDistributedLocker`. The `configure` delegate runs once, and its validated result is what `IOptions<BifrostFusionCacheOptions>` resolves (#373).
- **Changed defaults (#373).** `DistributedCacheSoftTimeout` drops from 1 s to 100 ms and `DistributedCacheHardTimeout` from 5 s to 1 s. Background L2 and backplane operations, `EnableAutoRecovery` and `WaitForInitialBackplaneSubscribe` are on. `BackplaneChannelPrefix` defaults to `bifrost:{ServiceName}`. `CachingEmbeddingOptions.L2Expiration` defaults to 7 days. New options: `Protocol`, `ServiceName`, `DistributedLockTimeout`. Consumers receive a non-owning view of the shared connection, so RedisCache or the backplane closing theirs leaves the others connected. A separate `BackplaneRedisConnectionString` now gets its own shared connection, so the backplane no longer reads `RedisBackplaneOptions.Configuration`.
- Caching.Fusion is tested against Redis 8, Valkey 8 and Dragonfly 2.1. The new [caching guide](docs/src/content/docs/guide/caching.md) covers the Dragonfly operator profile.

### Licensing

- The Levelup Software Enterprise License is removed. `LevelUp.Bifrost.Inspector` moves from `enterprise/` to `src/Bifrost.Inspector` and ships under the BSL 1.1 like the rest of the runtime, so production hosting no longer needs a subscription.
- Every package now carries `THIRD-PARTY-NOTICES.txt`. `LevelUp.Bifrost` redistributes Cronos and seven .NET libraries in its analyzer folder, and `LevelUp.Bifrost.Schema.Tool` redistributes Npgsql, Entity Framework Core and nine Microsoft.Extensions libraries; their licenses are now reproduced. The Apache-2.0 packages also carry `LICENSE-APACHE` and `NOTICE`, and `@lvlup-sw/bifrost-contracts` carries `LICENSE` and `NOTICE`.
- The BSL 1.1 Licensed Work now names every BSL package, including `Caching.Fusion`, `Durable.Redis`, `Quartz`, `AspNetCore`, `Schema`, `Schema.Tool`, `Recovery.Tool` and `Testing`, and states that bundled third-party components keep their own licenses.
- `scripts/check-licenses.py` gates packing and CI: dependency licenses against `eng/licenses/policy.json`, bundled files against `eng/licenses/bundled.json`, and Apache-2.0 packages against any BSL dependency.

### Bifrost 0.7.3 migration

The unified producer APIs use a versioned job, tenant and work ID for operations.
The host derives the actor and tenant from its authenticated principal.

| 0.7.3 operation | Unified client operation |
| --- | --- |
| Submit and recover a receipt | `BifrostClient.SubmitAsync` and `FindReceiptAsync` |
| Search a pool, including work in review | `SearchPoolAsync` with a state filter, or `SearchPoolByClassAsync` |
| Read work status, outcomes and attempts | `FindStatusByWorkIdAsync`, `FindOutcomeHistoryByWorkIdAsync` and `FindAttemptHistoryV2ByWorkIdAsync` |
| Request cancellation | `BifrostWorkStopClient.RequestStopAsync` with a stable decision ID |
| Resolve a reviewed external effect | Use the effect review endpoint with the case revision and authoritative observation |
| Rerun and follow a replacement | `BifrostEffectFreeRerunClient.IssueAsync` or `BifrostClient.IssueExternalRerunAsync`, then `BifrostWorkRerunLineageClient.FindRerunLineageAsync` |
| Audit a decision | `BifrostWorkActionAuditClient.GetActionAuditAsync` or the effect case's audit endpoint |
| Count a tenant's work in a physical pool | `ReadTenantCountsAsync` |
| Find an original inbox or portable work ID | `SearchArchivedWorkAsync`, `ReadArchivedHistoryAsync` and `ReadArchivedActionAsync` |

Continue an archive page with its original cursor. A replacement requires a native receipt and the original executable and effect evidence.
The [HTTP host guide](src/Bifrost.AspNetCore/README.md) lists the grants and registrations for each operation.

### Security

- Ontology queries require a registered object type. The MCP query tool resolves the type
  through the ontology, and the PostgreSQL provider uses the registered descriptor for
  direct, streaming, and similarity reads when a graph is available.
- Generated approval handlers accept decisions for the outstanding request at their
  checkpoint. Deferred decisions preserve that request and its timeout.
- Structural ontology queries return up to 100 items per page and provide a continuation
  cursor when more items match. Batch actions above 100 matches are refused before
  dispatch. The PostgreSQL provider applies page bounds in SQL. The graphless in-memory
  provider rejects raw string filters it cannot evaluate.
- Generated sagas require a recorded dispatch for step starts and match completions
  to the active execution. Once a completion is claimed, replaying it has no effect.
- Diagnostic forks require the saga to be at the declared anchor and each required
  evidence field to reference an event in that workflow's Marten stream.
- A step instance name or loop name that is not a C# identifier is reported as
  `AGWF051` (Contracts 0.19.0), from C# definitions and imported `*.workflow.json`
  files alike. Only that workflow is skipped. Before this, the name faulted the
  source generator and the build lost every generated saga.
- Workflow JSON import reports AGWF042 for the file, and lowers nothing from it, when a
  fork's origin or join names no step, another fork already uses that origin or join, or
  a path index is negative or repeated. The same applies to
  approval points that share a preceding step and diagnostic-fork
  edges missing an anchor, trigger, evidence field name, compensation seed, or a positive
  `maxForks`. These inputs used to fault the source generator, which then emitted no
  workflow in the compilation.
- Embedding input is limited to `EmbeddingInput.MaxCharacters` (4096 characters). The MCP
  query tool refuses a longer `semanticQuery` before any search, `SimilarityExpression`
  refuses longer query text, and the OpenAI-compatible provider refuses a longer text
  before sending any request in the call.
- The in-memory and file-system artifact stores accept a category only as a single segment
  of ASCII letters, digits, `-`, `.`, `_` or `~` (not `.` or `..`). The in-memory store
  resolves a reference only when its path is exactly `/{category}/{id}` with no query or
  fragment, so a returned reference always names the artifact it was issued for.
- The MCP action tool refuses actions marked `RequiresConfirmation` unless a host-registered
  `IActionConfirmationVerifier` confirms the caller, action and object being dispatched.
  Request content is not treated as a confirmation, and a batch is refused whole when any
  target is unconfirmed.
- Action dispatch enforces every hard precondition by default, including when an
  `ActionContext` carries no options, as on the `ontology_action` MCP tool and
  `ObjectSet.ApplyAsync`. Unsatisfied and indeterminate property, link, and custom
  predicates fail closed before the action runs. `ActionDispatchOptions.EnforcePreconditions`
  now defaults to `true`; set it to `false` to enforce only hard relation formulas.
  Denials for property predicates serialize: `PredicateLiteral` no longer exposes its
  kind-specific accessors to JSON serializers.
- The PostgreSQL provider applies every filter on a link traversal to the hop it
  follows, so a relation precondition matches only the calling principal. The relation
  resolver also counts a returned row only when its id is the caller's. An interface
  narrow over a hop is refused instead of ignored.
- Legacy compensation and workflow recovery require a saga-issued failure claim.
  Rollback failure and timeout messages affect only the matching inverse execution.
- The workflow generator caps retry policies at 32 attempts (AGWF052).
  The action-contract solver limits frame projection and satisfiability search.
- Structural ontology queries stop issuing continuation cursors at the page limit.

### Fixed

- Exact-decimal normalization strips trailing zeros without a full-width division per
  digit. The ontology validation tool treats oversized JSON numbers as unknown facts.
- Agent selection rejects confidence outside the finite range from zero to one and
  invalid belief shape parameters.

### Breaking changes

- Generated `Resume{Point}ApprovalCommand` and `Request{Point}ApprovalEvent` records
  now carry an `ApprovalRequestId`. Hosts must pass the request's ID back with the
  decision. The generated approval integration handler uses the saga-issued ID.
  Legacy pending-approval messages leave that ID unchanged.
- Drain in-flight sagas before deploying workflows regenerated with dispatch tracking.
  Older saga documents have no recorded dispatches. Avoid running the old and new
  workflow versions together against the same saga documents.
- Diagnostic forks require event-sourced workflows. Saga-document workflows refuse
  forks because they cannot verify stream evidence.
- Unpaged PostgreSQL structural selects default to 100 rows. Use `PageExpression`
  to read further rows or configure `PgVectorOptions.DefaultReadLimit`.

## [3.0.0] - 2026-09-11

The first stable release since 2.10.0, and the whole of 3.0. It **supersedes and includes
`3.0.0-rc.1`** (2026-09-09): every entry below shipped under this major, and a consumer
who skipped the pre-release reads this one section. It folds four programs — **correctness
core and paved road** (planned as 2.11.0), the action calculus as **the object** (2.12.0)
and as **the operators** (2.13.0), and the **cross-assembly proof, definition kernel and
TypeScript projection** finished after rc.1 — because their sum is source-breaking in ways
a minor cannot honestly carry. Each program keeps its own block below, newest first, so the
history reads as it was built. `Bifrost.Contracts` ships **0.13.0** alongside (0.12.0 at
rc.1), published independently from its own tag. Consumers on 2.9.1 also read the
[2.10.0](#2100---2026-08-07) section.

Upgrade guide: [3.0 migration guide](docs/src/content/docs/guide/ontology/migration-v3.md).

### Breaking changes

Everything a consumer must act on, with the block that documents it.

- **Every ontology action dispatch names its principal (#161).** `ActionContext`,
  `ObjectSet<T>.ApplyAsync` and `OntologyActionTool.ExecuteAsync` require an
  `ActionPrincipal`; a missing or incomplete principal is refused, never defaulted. → *the object*
- **Authority, frames and retry safety are checked (#164, #165, #171).** A domain that declares
  `RequiresAuthority` must declare a complete lattice (`AONT214`); a postcondition that mutates
  outside the declared frame is `AONT215`; a read-only action declared non-idempotent is
  `AONT213`. → *the object*
- **Action contracts are source-breaking (#168).** Every `ActionDescriptor` requires an
  `ActionSubject`; `PreconditionKind` and the writable legacy expression/relation/link fields are
  removed with no compatibility parser; graph hashes change once. → *the operators*
- **`ActionDescriptor.BoundWorkflowName` is removed and builder interfaces gain members (#167,
  #169).** Read `BoundWorkflow?.WorkflowId`; external implementations of `IStepConfiguration`,
  the fork-join builders and the approval builders must adopt the added members. → *the operators*
- **Graph freeze rejects every unproved authored inverse (#169).** `AONT216`, `AGWF044` and
  `AGWF045` are `NotConfigurable`; a second `Compensate<T>()` on one occurrence throws. → *the
  operators*
- **The generated `Phase` enum's member order changes for fork and branch workflows (#155,
  #183).** Under a Newtonsoft-serializing Marten store this is a data migration; under
  System.Text.Json it is not. → *correctness core*
- **Emitted `ValidTransitions` content changes for fork, branch, loop and `OnFailure` workflows,
  and `AGWF003` now rejects duplicate names on `BranchPath` (#155).** → *correctness core*
- **A project that declares a workflow-bound action must reference the generator (#204).** The
  export runs inside `LevelUp.Bifrost.Generators`, so a project that references only
  `LevelUp.Bifrost.Ontology` has nothing to export its contracts and its `BoundToWorkflow(...)`
  can never be discharged by anyone. That is refused with `AONT222`. Add the generator package;
  it emits nothing else for a project with no workflows. → *cross-assembly proof*
- **A closed-enum wire slot with an unknown value fails the build (#221).** `gates[].class`,
  `steps[].runtime`, a failure handler's `scope` and a permitted fork trigger are closed contract
  enums. The import front-end read all four as opaque strings and accepted any token; the emitted
  TypeScript arm always rejected them. Both arms now agree, as `AGWF049`. A document that built
  clean for four minors can fail — usually a member name written where its wire value belongs, or
  a gate class retired by an earlier contract major. → *cross-assembly proof*
- **`Bifrost.Contracts` 0.4.0 → 0.13.0, consumer-first.** The strict enum converters throw on
  an unknown member, so consumers restore 0.13.0 before producers emit `AGWF035`–`AGWF049`. The
  narrowings (0.6.0, 0.11.0, 0.12.0) are allowlisted and listed in the package changelog.

### Cross-assembly proof, the definition kernel and the TypeScript projection (3.0.0 GA; PRs #220, #222, #224, #225)

The work finished after `3.0.0-rc.1`. Three of these close the last places where two
runtimes could disagree about one contract: an action contract could not cross an assembly
boundary, the TypeScript projection was derived by the consumer rather than emitted here,
and the import front-end read four closed enums as free strings.

#### Added

- **An action contract now crosses an assembly boundary (#204).** A project that declares a
  `BoundToWorkflow` action exports its contracts as a `ProofCatalogV1` document on an
  assembly-level attribute and **defers** the binding; the compilation that lowers the workflow
  imports the catalog, merges it into the same `OntologyActionCatalog`, and discharges the
  binding with the code that proves a local one. Until now a binding was provable only in the
  compilation that declared it, which forced the ontology and the workflow into one project.
  The seam is refused rather than weakened: `AGWF046` when a contract cannot be projected into
  the portable form, `AGWF047` when a referenced catalog is unreadable (an unreadable catalog is
  never skipped — skipping drops every obligation it carries), and `AGWF048` when two catalogs
  claim one ordinal action identity, which has no tie-break by design. A leaf application
  declares itself the last compilation with
  `<BifrostProofRequireLocalBindings>true</BifrostProofRequireLocalBindings>`, which turns a
  deferral into an error. Set it in hosts and entry points only — in a library it would refuse
  every legitimate cross-assembly layout, including the one this release exists to prove.
- **The workflow-definition kernel is frozen as additive slots (#193, #209).** `contentHash`,
  the `authority` frame (invariants, goals, assumptions, delegated decisions, escalation
  boundaries) and the reserved composition-combinator `kind` values enter `WorkflowDefinitionV1`
  as the language-neutral surface the Remit semantic plane shares. They are **carried, not
  proved**: nothing in the lowering path reads them in 3.0, and the import front-end neither
  recomputes nor compares `contentHash`. Freezing the names now makes the later behavior an
  additive minor rather than a breaking kernel change.
- **Bifrost emits the Zod/TypeScript projection (#219).** `scripts/contracts-codegen.sh` now
  emits a third target from the one TypeSpec source: Zod modules under `Generated/zod/`, which
  Remit consumes and pins rather than deriving. Referential rules JSON Schema cannot express
  are declared with `@references` in the TypeSpec and lowered by the emitter, and the emitter
  fails closed on any JSON Schema keyword it does not lower — so a shape it cannot faithfully
  project stops the build instead of shipping a projection that silently means something else.

#### Changed

- **`ActionContractV1` carries `boundWorkflow` (#204)**, the wire slot the portable catalog needs
  to name the workflow an exported contract binds.
- **A closed-enum wire slot is checked against the emitted vocabulary (#221).** `AGWF049` names
  the import file, the construct, the JSON path, the enum and the enum's full vocabulary. The
  accepted set is emitted from the same TypeSpec that produces the enum and linked into the
  generator as source, so adding a member widens the check with no edit to the validator.

#### Fixed

- **In-memory chained traversal keeps the producing descriptor's identity (#128).**
  `InMemoryExpressionEvaluator` resolved the source of a chained hop from the prior hop's
  CLR-simple type name and the source of a post-narrow hop from the interface's CLR name, so
  `.TraverseLink<TEdge>("link").Where(...).TraverseLink<TNode>("To")` over an association
  registered under an alias (or one of several registrations of one CLR type), and
  `.OfInterface<TInterface>().TraverseLink<T>("link")`, both failed with
  `Object type '<CLR name>' not found in ontology graph`. The evaluator now carries the
  graph-resolved descriptor name (`TraverseLinkExpression.RootObjectTypeName`) through the
  chain and treats an interface narrow as transparent, matching the Npgsql provider. No
  public API change.
- **Every generated Npgsql identifier goes through the 63-byte guard (#130, R3a).** Vertex,
  junction and association-object table names, `{role}_id` endpoint columns and index names
  now all derive through one deterministic truncate-and-hash function (`PgIdentifier`, the
  generalized DR-11 junction guard), so a logical name over PostgreSQL's 63-byte
  `NAMEDATALEN - 1` limit yields the SAME identifier in the DDL and in the
  relate/unrelate/traversal DML. Previously only the relate/unrelate write path derived the
  junction name; the junction DDL, the traversal read and the association-object DDL emitted
  the raw name, which PostgreSQL silently truncates — a `42P01 relation does not exist` on the
  first relate over a long `{source}_{link}`, and two long descriptor or role names could
  collapse onto one table or column. The association endpoint-role collision guard now
  compares the derived columns. Names within the cap are byte-identical to before.

### Action calculus — the operators (planned as 2.13.0; PRs #203, #205, #206)

> The typed predicate removal in #168 was recorded as an approved source-compatibility
> exception while this program was planned as a minor. Under a major release it is a breaking
> change like any other and is listed above. The legacy writable/string-parsed action
> precondition surface is removed without a compatibility parser so typed predicates remain
> the sole semantic authority.

#### Cross-product breaking changes

- **Workflow builder surface (#167).** `IStepConfiguration<TState>` adds
  `Performs(WorkflowActionReference)` and #169's
  `Compensate<TCompensation>(WorkflowActionReference)`; `IForkJoinBuilder<TState>` and
  `ILoopForkJoinBuilder<TState>` add `Join<TStep>(configure)`; and the approval
  rejection and escalation builders add `Then<TStep>(configure)`. Existing
  fluent call sites remain source-compatible, but external implementations of
  these interfaces and the remit builder-surface mirror must adopt the added
  members. The new signatures are staged in `PublicAPI.Unshipped.txt` until the
  release process rolls them into the shipped baseline.
- **`ActionDescriptor.BoundWorkflowName` is removed (#167).** Readers of the
  string property must switch to `BoundWorkflow?.WorkflowId`. The fluent
  `.BoundToWorkflow(string)` overload is unchanged, but a project that
  references `LevelUp.Bifrost.Generators` now compiles a binding only when
  the whole `obj.Action(...)...BoundToWorkflow(...)` chain is one inline
  expression inside `DomainOntology.Define` and the named workflow exists in
  the same compilation (`AGWF042` / `AGWF039` otherwise). A project without
  the generator package receives no diagnostic; see the migration guide.
- **Graph freeze rejects every unproved authored inverse (#169).** An action
  with `CompensatedBy` is admitted only when `ActionCalculus.AnalyzeInverse`
  returns `Proven`; every other status is fatal, and
  `OntologyGraphBuilder.Build()` throws `OntologyCompositionException` carrying
  `AONT216` at host start. Before this release the graph checked only that the
  forward and compensating frames were set-equal, so an authored inverse that
  was frame-equal without being the mechanical transpose was accepted.
  `Refuted` and a missing named compensator are fatal, and so are two statuses
  that are not disagreements at all: `Opaque`, produced by a forward contract
  carrying an `ActionPredicate.Custom(...)` evaluator, and `Invalid`, produced
  by a comparison outside the decidable finite-domain fragment — a `String`,
  `Enum`, `Symbol`, or `Boolean` property compared with an operator other than
  `Equal`/`NotEqual`, a literal whose kind does not match the property, or an
  enum-type mismatch. To upgrade, author the compensating action as the exact
  transpose of the forward contract (its requirement is the forward guarantee,
  its guarantee the forward requirement, over the same frame), or remove
  `CompensatedBy` from actions whose contract cannot be decided. The analyzer
  also reports `AONT216` at build time as a `NotConfigurable` error (see the
  entry below); a project that disables analyzers outright still throws at
  graph freeze.
- `AONT216` (compensation disagrees with the derived inverse) is now `NotConfigurable`, matching its workflow-side counterparts `AGWF044`/`AGWF045`: a packaged consumer can no longer ship a refuted inverse by setting `<NoWarn>AONT216</NoWarn>`, an `.editorconfig` `dotnet_diagnostic.AONT216.severity = none`, or a `#pragma warning disable`. Disabling analyzers outright (`RunAnalyzers=false`) is outside any descriptor's reach; that case is refused at graph freeze when the host starts.
- The packed-consumer build probe (`scripts/verify-generator-consumer-build.sh`, CI job `pack-verify`) gains an `AGWF045` non-derivable-rollback-scope arm and a controlled suppression matrix that rebuilds the `AONT216`, `AGWF044` and `AGWF045` probes under `<NoWarn>` and `.editorconfig severity = none` and requires each refutation to remain the sole build error.
- **One compensation per occurrence (#169).** Calling either `Compensate<T>()`
  overload after compensation was already configured now throws
  `InvalidOperationException` instead of silently replacing the earlier
  declaration. This keeps the executable inverse and proved inverse identity
  from diverging through last-write-wins configuration.

#### Added

- `StepContext.ExecutionId` — the durable identity of a step dispatch, and the supported idempotency key: a redelivery of the same command carries the same value. For a forward execution it is the forward execution id the saga pinned in its dispatch claim; for a compensation execution it is the rollback id.
- `IStepConfiguration<TState>.Compensate<TCompensation>(TimeSpan timeout)` and `Compensate<TCompensation>(WorkflowActionReference inverseAction, TimeSpan timeout)` — the first authoring path to the compensation deadline, which bounds one execution of the inverse step (distinct from `WithTimeout`, which bounds the forward step). `AGWF021` now rejects a non-positive value written in the DSL.

- **Mechanically derived compensation (#169).** `ActionCalculus.AnalyzeInverse`
  derives `A^-1` from a closed forward contract and proves an authored inverse's
  subject, effective requirement/guarantee, frame, and semantic authority in
  both directions. Immutable rollback plans encode identity, leaf, reversed
  sequence, parallel, and nested-scope structure. The workflow generator proves
  `.Compensate<T>(WorkflowActionReference)` declarations and reports `AGWF044`
  for inverse disagreement or `AGWF045` when compensability does not propagate
  through a rollback-claimed scope. `Proven` means re-entry into the forward
  hard-requirement set; it does not prove restoration of a concrete pre-state.
- **Durable completed-prefix rollback (#169).** Generated sagas journal completed
  forward occurrences with stable topology and execution identity, backed by a
  persisted pre-dispatch authority claim that rejects forged and stale results.
  They derive the rollback prefix after failure, keep nested failures inside
  their concrete scope, and quiesce forks before rollback. The rollback prefix
  depends on which failure ingress reports the failure. An in-flight failure at
  `C` after `A ; B` completed runs `B^-1 ; A^-1`, and `C` is absent because it
  never journaled a completed entry. A post-completion failure — the reducer
  flags `Failed` on an occurrence whose journal entry already reads
  `Completed` — runs `C^-1 ; B^-1 ; A^-1`, because the plan reverses every
  `Completed` entry in the selected scope and the post-completion failure claim
  requires and preserves that entry. An inverse can therefore be dispatched for
  a forward step that did complete; author inverses so that path is safe.
  Inverse completion/failure messages are distinct from forward flow;
  reducer-applied state is folded between inverses, and failed or timed-out
  inverse outcomes retain the saga for reconciliation. `StepContext.IsCompensation` and the
  stable `StepContext.RollbackId` make inverse delivery explicit and provide a
  durable idempotency key without parsing `CorrelationId`.
  Typed derived compensation is restricted to saga-document persistence in
  v2.13: event-sourced workflows receive `AGWF045` because a consumer-defined
  `ApplyEvent` method cannot yet be proved to fold generated rollback state
  consistently during live handling and Marten replay.
  `AllowDiagnosticFork` is subject to the same composition restriction. The
  edge is not represented in the statically closed workflow proof, so a
  workflow that declares it is a topology-closure failure: `AGWF042` for any
  workflow a `BoundToWorkflow` action names, and `AGWF045` — which carries
  `NotConfigurable` and cannot be suppressed — when that workflow also declares
  typed or dynamic compensation. `AllowDiagnosticFork` shipped in v2.10.0 under
  #151 and still lowers unchanged in a workflow that is neither bound nor
  typed-compensated; remove the edge from a workflow you want to bind or to
  compensate.
- **Occurrence-scoped workflow action identity (#167).** Typed workflow-step
  occurrences can declare `.Performs(new WorkflowActionReference(domainName,
  objectTypeName, actionName))`. The immutable name-only reference survives every
  fluent topology, source-generator extraction, wire projection, and JSON import;
  missing declarations remain distinct from dynamic or invalid declarations.
- **Proved workflow implementations (#167).** `WorkflowBindingReference` gives
  workflow-bound ontology actions an immutable catalog identity. The generator
  resolves each reachable occurrence against the ontology action catalog and
  proves entry contravariance, internal seams, successful-exit covariance,
  subject equality, frame and authority bounds, and fork noninterference.
  `ActionCalculus.AnalyzeRefinement` exposes the same behavioral-subtyping rules
  for runtime action and composite contracts. `AGWF039`–`AGWF043` reject missing,
  ambiguous, refuted, opaque, unprovable, or emission-colliding bindings.
- **Typed, sound action composition (#168).** Actions now have ontology-named
  subjects, immutable typed hard/soft predicates, explicit post-state
  guarantees, and exact sequential compatibility proofs across arbitrary
  `AND`/`OR`/`NOT` formulas. A pure managed proof kernel validates contracts,
  performs semantic forgetting over written resources, and returns stable
  counterexamples for illegal seams.
- **Three-valued runtime enforcement.** `ActionFacts`, tri-state discovery,
  authoritative dispatch-time fact resolution, keyed custom evaluators, and
  structured constraint reports preserve the distinction between false and
  unknown. Enforced hard predicates fail closed; relation-bearing hard formulas
  remain mandatory regardless of the general enforcement switch.
- **Composition diagnostics.** `AONT217`–`AONT221` cover refuted seams, opaque
  exclusions, proof coverage, dynamic sequences, and invalid contracts. Runtime
  and the netstandard analyzer share the same proof kernel.

#### Changed

- **Contracts package 0.12.0.** Compensation metadata adds the optional
  `inverseAction: ActionReferenceV1` field and the closed diagnostic vocabulary
  adds `AGWF044`–`AGWF045`. Valid, nonblank legacy compensation JSON remains
  valid and omits the field; 0.12.0 now rejects an empty or whitespace-only
  `compensationStepType`, matching the importer and runtime identity rules. The
  no-argument `.Compensate<T>()` form remains runtime-only and cannot establish
  a statically proved inverse — in an unbound workflow. In a workflow named by
  a `BoundToWorkflow` action it is `AGWF044`, a `NotConfigurable` build error
  that `NoWarn` and `.editorconfig` severities cannot suppress, and legacy,
  dynamic, and typed compensation declarations cannot be mixed in one derived
  program. Migrating such a workflow means authoring an ontology inverse action
  for every compensated occurrence, not deleting a call. A typed inverse
  cannot set `requiredOnFailure` to `false`, because its derived
  completed-prefix rollback is mandatory.
- **Workflow descriptor bindings are typed.** The writable
  `ActionDescriptor.BoundWorkflowName` property is replaced by immutable
  `BoundWorkflow: WorkflowBindingReference`. The fluent
  `BoundToWorkflow(string)` overload remains supported and constructs the typed
  reference, preserving its exact ordinal identifier and graph-hash bytes.
  `.BoundToWorkflow(...)` and `.BoundToTool(...)` are mutually exclusive on a
  builder: the later call clears the other carrier instead of leaving a stale
  binding beside the new `BindingType`.
- **Workflow binding proof fails closed on its own failure.** The proof outcomes
  `AGWF041`–`AGWF043` carry `NotConfigurable`, so `NoWarn` and `.editorconfig`
  severities cannot suppress or downgrade them. The resolution diagnostics
  `AGWF039`/`AGWF040` stay configurable as the explicit exit for a
  cross-assembly layout until #204. An exception inside the proof is reported
  as `AGWF042` instead of the Roslyn generator-crash warning in every
  compilation that calls `BoundToWorkflow`; a compilation that binds nothing is
  unaffected.
- **Generator lowering for workflows without a binding.** Extraction is scoped
  to the `Definition` value only when that value is one closed direct
  `Finally<TStep>` chain; every other `Definition` shape keeps the 2.12
  whole-type walk and emits the same saga as before. Seven lowering changes do
  apply to every workflow, each verified against 2.12 output by execution: a
  branch whose case values cannot be read statically is kept in the model with
  no cases (it lowers to a default-only dispatcher and is `AGWF042` when bound)
  instead of being dropped; fork paths that reuse one step type get
  path-qualified `NotFound` handlers matching their path-qualified completed
  events (2.12 emitted a `NotFound` handler on a type no emitter declared, so
  the consumer build failed with CS0246); approval handler walks no longer
  descend into nested lambdas, so a step declared inside a nested escalation
  handler belongs to that handler only, and a `Complete()` inside that nested
  handler no longer makes the outer escalation terminal (an outer escalation
  without its own `Complete()` rejoins the main flow); for a `Branch` with no
  `Otherwise` on a non-bool discriminator, the generated `ValidTransitions` row
  of the dispatching step now includes the fall-through target the saga's
  default arm already dispatched (the saga itself is unchanged); a `RepeatUntil`
  body step whose instance name contains an underscore is now owned by its loop
  (2.12 treated it as a nested-loop step and the loop's continue edge skipped
  it); and a `Branch` declared inside a `RepeatUntil` body now lowers to a saga
  whose branch-path handlers consume the completed events the worker handlers
  publish (2.12 emitted handlers on non-existent `<Loop>_<Step>Completed` types
  and the consumer build failed with CS0246). Retry, timeout, validation, and
  confidence configuration on a failure-handler `Then` lowers exactly as it did
  on 2.12.
- **Contracts package 0.11.0.** Workflow step arms add the optional,
  backward-compatible `ActionReferenceV1` wire field. Its three identity names
  are required non-empty strings when the field is present. The closed AGWF
  vocabulary also adds `AGWF039`–`AGWF043`; contract consumers must upgrade
  before producers emit those diagnostics.
- **Action contracts are source-breaking.** Every `ActionDescriptor` requires an
  `ActionSubject`; `ActionPrecondition` is constructor-based; and
  `PreconditionKind` plus writable legacy expression/relation/link fields are
  removed. Direct `ObjectSet<T>` construction likewise requires the complete
  `ActionSubject`; the descriptor-name-only constructor is removed because it
  could not preserve domain identity. `Expression` remains a canonical display
  projection and is never parsed.
- **Contracts package 0.10.0.** TypeSpec metadata emits versioned tagged
  `ActionPredicateV1` requirements and guarantees. `@relation` lowers to a typed
  predicate; unknown discriminators are rejected. Generated closed enums accept
  and emit only their exact wire tokens (never CLR spellings or numeric forms),
  and generated required properties now fail deserialization when absent.
- **Graph-version rollover.** Canonical action hashing now includes subjects,
  predicates, guarantees, and opaque semantic keys/read sets. Action-bearing
  graphs change hash once on upgrade; presentation descriptions remain excluded.
- **Generated sagas are concurrency-guarded (#206).** The generated saga class now
  implements `JasperFx.IRevisioned` over the inherited `Wolverine.Saga.Version`
  (int), replacing the `[Version] public new long Version` shadow property. The
  shadow satisfied Marten's document mapping but not the
  `CanBeCastTo<IRevisioned>` test in
  `Wolverine.Marten.Persistence.Sagas.MartenPersistenceFrameProvider.DetermineUpdateFrame`,
  so Wolverine emitted a plain `documentSession.Update(saga)` — which leaves
  Marten's numeric revision guard at zero and made two concurrent deliveries for
  one saga both commit, silently overwriting the loser's whole transition. The
  emitted call is now `documentSession.UpdateRevision(saga, expectedSagaRevision)`,
  and every generated saga carries a `Configure(HandlerChain)` applying
  `OnException<JasperFx.ConcurrencyException>().RetryTimes(3)`: a delivery that
  loses the race is retried against the winner's revision and dead-letters only
  after three attempts. Existing saga documents need no migration — Marten's
  `RevisionColumnInt32` tolerates an existing `bigint mt_version` column.
- `StepContext.IsCompensation` is now derived from `RollbackId` rather than an independent `init` property, so the pair can no longer disagree. Setting `IsCompensation` explicitly is a compile error; set `RollbackId` instead.
- `CompensationConfiguration.WithTimeout` and the `Timeout` init accessor reject a deadline less than or equal to `TimeSpan.Zero` with `ArgumentOutOfRangeException`. `null` (use the generated default) is still allowed.
- **Contracts 0.12.0 — compensation defaults and the typed-inverse rule are on the wire.** `CompensationConfiguration.requiredOnFailure` now carries `"default": true` in the emitted schema, and the rule that a typed `inverseAction` requires `requiredOnFailure = true` — previously enforced only by the `AGWF044` analyzer — is stated as a JSON Schema conditional (`if`/`then`) that any Draft 2020-12 validator enforces. `timeout` documents the 300-second inverse deadline the generated runtime applies when omitted.
- **The Contracts schema-diff gate can fail again.** While the candidate `ContractsVersion` carried a pre-1.0 minor bump over the published baseline, every BREAKING change was reported as "allowed by the pre-1.0 minor version increment" and the gate exited 0 — the failing exit was unreachable for a product reason. Each BREAKING change must now also match an entry in `src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json` (exact file, path and message, with a version inside the compared window), and `contracts-schema-diff.yml` gained a second arm that diffs the pull request's merge base against head so a narrowing is compared against the versions the PR actually moves between.
- **`WorkflowDefinitionV1` v1 narrowing policy is stated on the contract.** `schemaVersion` is a pinned literal `1.0`; while the Contracts package is pre-1.0 a minor may narrow the document in place and every narrowing must be listed in the breaking-change allowlist; after 1.0 a breaking change requires a V2 root. The previous wording promised additive-only minors, which the pre-1.0 releases were not delivering.
- **Contracts CHANGELOG correction.** The 0.12.0 compensation-identity bullet claimed the importer already rejected a blank `compensationStepType`. That was false for the empty string: `WireToModelBridge` guarded on `!string.IsNullOrEmpty` and silently dropped the entire compensation block, so a valid-looking document produced a saga with no compensation. It is now a build error.

#### Removed (unreleased API)

- **Two `ActionCalculus` members added earlier in this unreleased window are
  removed (#169).** `AuthoredRollbackAgrees(IEnumerable<ActionDescriptor>,
  IEnumerable<string>)` and the
  `DeriveRollbackPlan(IEnumerable<ActionDescriptor>)` overload that returned
  `ImmutableArray<string>` are deleted from `PublicAPI.Unshipped.txt`. Neither
  member appears in a published package, so no released consumer is affected; a
  source consumer tracking `main` or a `2.10.1-alpha` prerelease sees an
  overload-resolution error rather than a missing method, because
  `DeriveRollbackPlan` still exists with different parameters. Replace a
  comparison against an authored rollback list with
  `ActionCalculus.AnalyzeInverse`, and replace the string projection with the
  `DeriveRollbackPlan` overloads that take an `ActionInverseAnalysis`, or an
  `ActionSubject` with the completed forward prefix; both return an
  `ActionRollbackPlan`, which carries the structure a string list could not.

#### Fixed

- Fixed the workflow binding proof failing open on an internal error: a compilation declaring typed derived compensation without any `BoundToWorkflow` call now reports `AGWF042` instead of emitting an unproved compensation saga with no diagnostic, because the fail-closed gate is derived from the workflow models rather than from a text scan for the binding builder method.

### Action calculus — the object (planned as 2.12.0; PRs #200, #201)

Every ontology action becomes an object with a declared contract: who may perform it, what
authority it needs, what it touches, and whether it may be retried. This program merged
without a changelog entry; the block is written from the pull requests and the issues they
close (#161, #162, #164, #165, #170, #171), and the vocabulary is documented in
`docs/src/content/docs/reference/action-calculus.md`.

#### Cross-product breaking changes

- **Every action dispatch names its principal (#161, PR #200).** `ActionPrincipal` is a sealed,
  ontology-owned record carrying `PrincipalType`, `PrincipalId` and `GrantedAuthorities`.
  `ActionContext` can no longer be constructed without one, `ObjectSet<T>.ApplyAsync` takes the
  principal as its first parameter, and `OntologyActionTool.ExecuteAsync` refuses a missing or
  incomplete principal before `IActionDispatcher` is reached; the overloads without a principal
  are removed. MCP hosts bind an authenticated caller through
  `IActionPrincipalResolver` in `Bifrost.Ontology.MCP.Hosting`
  (`ClaimsActionPrincipalResolver` over `ActionPrincipalClaimTypes` by default). The principal
  deliberately lives in `Bifrost.Ontology` rather than `Bifrost.Identity.Abstractions`, so
  the authorization contract stays in ontology terms and the ontology kernel takes no dependency
  on a CLR identity implementation.
- **Relation preconditions are enforced at the dispatcher chokepoint (#162).** A
  `RequiresRelation(relation, linkPath...)` requirement is evaluated by
  `RelationAuthorizationActionDispatcher` against the calling principal before the handler runs,
  resolving through `IActionRelationResolver` (`ObjectSetActionRelationResolver` by default).
  Action discovery is principal-aware: an action whose relation does not hold for the caller is
  not offered.
- **A domain declares its authority lattice, and dispatch fails closed on it (#165).**
  `IOntologyBuilder.AuthorityAxis(name, levels...)` declares an axis from weakest to strongest;
  `Authority(name).At(axis, level).Implies(weaker)` positions each authority on every axis;
  `IActionBuilder.RequiresAuthority(name)` puts the requirement on the action. `AuthorityLattice`
  computes joins as the pointwise maximum and answers `Satisfies` and `IsAtMost`;
  `AuthorityAuthorizationActionDispatcher` refuses a principal whose granted authorities do not
  satisfy the requirement. A lattice with a missing axis, an authority not positioned on every
  axis, or duplicate names is `AONT214` at build time and `OntologyCompositionException` at
  graph freeze. Actions that declare no authority are unaffected.
- **Actions carry a frame, and mutation outside it is an error (#164).** `Touches(resource)` and
  the fluent effect declarations (`Modifies`, `CreatesLinked`, `EmitsEvent`) populate
  `ActionDescriptor.TouchedResources` (`ActionResource`, `ActionResourceKind`). `AONT215` reports
  a postcondition that mutates a resource outside the declared frame — at the analyzer for
  literal initializers, at graph freeze for descriptor-first actions. `ActionFrame`,
  `ActionCalculus` and `CompositeActionContract` compute a composite's frame as the union of its
  parts and carry the non-interference rule: a predicate over resources disjoint from the frame
  keeps its truth value across the action.
- **A read-only action cannot declare itself non-idempotent (#171).**
  `ActionDescriptor.Idempotent` (`IActionBuilder<T>.Idempotent()`) is the retry-safety signal.
  `IsReadOnly` implies it by construction, and a descriptor-first contract that says otherwise is
  `AONT213`. `ToolAnnotations.IdempotentHint` is derived from `Idempotent` rather than from
  `IsReadOnly`, so a write action that opts in now advertises retry safety, and one that does not
  is no longer conflated with a safe read.
- **Authored compensation is checked at graph freeze (#164).** `CompensatedBy(actionName)` names
  an inverse. In this program the graph accepted an inverse whose frame was set-equal to the
  forward frame and reported disagreement as `AONT216`; the operators block above replaces that
  check with the mechanically derived inverse (`ActionCalculus.AnalyzeInverse`) and makes
  `AONT216` `NotConfigurable`.

#### Added

- `ActionDescriptor.RequiredAuthority`, `TouchedResources`, `Idempotent`, `RequiresConfirmation`,
  `AllowedClients` and `CompensatingActionName`, with the matching `IActionBuilder<T>` verbs.
  Authority, relation, frame, retry, client-exposure, confirmation and compensation semantics are
  surfaced through MCP tool metadata (`ActionAuthorizationRequirement`, `ActionSemanticSummary`).
- **Contract-authored actions (#170; Contracts 0.9.0).** TypeSpec `extern dec` decorators for
  object ownership, authority, relation paths, clients, confirmation, read-only and idempotent
  semantics emit language-neutral `x-bifrost-*` JSON Schema metadata, and the C# side emits
  immutable `HandAuthoredContract` descriptors (`ContractOntologyCatalog`) through the acyclic
  `ISchemaEmissionExtension` seam in `Bifrost.Contracts.Codegen`. Together with #163's
  `DescriptorSource.HandAuthoredContract` (below) this is the pair that makes contract-authored
  actions both legal and writable.
- `docs/src/content/docs/reference/action-calculus.md` documents the object: identity, the
  closed predicate language, guarantees versus frames, authority and retry safety.

#### Changed

- Diagnostics `AONT213`–`AONT216` are appended after `AONT212`; ids are never reused.
- `Bifrost.Contracts` moves 0.8.0 → 0.9.0 (additive).

### Correctness core and paved road (planned as 2.11.0; PRs #160, #187, #188, #194, #195, #196, #198)

**Correctness core.** A C#-authored workflow using `Fork` or `Branch` never terminated. The defect
was live in every published version, including 2.10.0, with no DSL-level workaround. Fixing it
required treating it as a *class* rather than two bugs: five generator blocks append steps to the
model's step list that are not on the main flow, and of the three scans that resolve a step's
successor, two skipped only confidence handlers and the third had no filter at all. The fix
classifies off-main-flow steps once, routes every scan through that classification, restores
document order to the step list, and adds a build-time diagnostic so the class cannot silently
reopen. `Bifrost.Contracts` bumps **0.4.0 → 0.7.0** (additive minors — `AGWF035`, then `AGWF036`,
then `AGWF037`).

> **Upgrading:** this release changes emitted public API and the order of a generated enum's
> members. Read *Changed* below before upgrading — one item is a data-migration risk for a
> specific serializer configuration.

#### Fixed

**Fork workflows now terminate (#155).** A C#-authored `.Fork(...).Join<T>().Finally<T>()` saga
stalled: fork-path steps were appended after the declared terminal, so the terminal's completed
handler chained back into a path step that gated on a join readiness which never arrived. The
machine-checked equivalence test between the C#-authored twin and its imported-JSON sibling has
been carrying a deferral marker since 2.10.0; the underlying defect is now fixed and the twin
passes on a real Wolverine + Marten host. The class recycles the host between families so the
JSON-import half is no longer starved by leftover inbox work (#180).

**Branch workflows now terminate (#175).** Worse than the fork case and previously unfiled: the
terminal cascaded back into a branch-path step which rejoined at the terminal, an unbounded cycle
that re-ran the terminal on every lap and never deleted the saga document. `grep -c MarkCompleted`
over such a saga returned zero. There was no behavioral coverage for `Branch` anywhere in the
repository; there now is, asserting exact per-step counts, since a document-absence check cannot
distinguish completion from an externally-killed cycle.

**Confidence gating on a branch case's last step now lowers (#145).** `RequireConfidence` /
`OnLowConfidence` declared on the last step of a branch case was silently inert — the branch
path-end handler had no confidence handling at all, so the declaration compiled and did nothing.

**An `OnLowConfidence` chain inside a branch case is no longer mistaken for a case step (#145).**
The branch parser walked all descendant `Then<>` calls, so a handler declared inside a step's
`OnLowConfidence` lambda was collected as a branch-case step — and because it sorted ahead of the
step that owned it, the routing switch dispatched straight to the handler, skipping the case's own
steps. The equivalent guard already existed on the fork path.

**Instance-named fork-path steps no longer emit a duplicate (#145).** One of the two fork parse
paths stripped the instance name while the other kept it, so the step list carried *n+1* entries
for *n* authored steps. The phantom entry produced a second phase, command and handler — a
`CS0111` duplicate-member error in the consuming compilation — and it was the name the fork
dispatch targeted.

**Approval rejection and escalation chains route correctly (#155).** A multi-step
`OnRejection` or `OnTimeout` chain never ran past its first step in any released version — and it
was wrong in two different ways. The step list was scanned positionally, so a rejection chain fell
through into the *escalation* chain when both were declared. Classifying the chains as off-main-flow
fixed that and introduced the opposite fault: no in-path successor was recorded, so the first step
completed the saga. Chains now carry in-path successors the way fork paths and branch cases do, and
a chain's last step either completes (when it declared `Complete()`) or resumes onto the same
main-flow step the approval itself resumes onto.

**Last-on-flow approval rejection now dispatches (#186).** An `AwaitApproval` that is last on the
main flow publishes the rejection chain's first start command instead of setting the phase and
parking.

**Approval-before-fork parks at the checkpoint (#182).** When the next main-flow step is a join,
resume starts the fork's paths rather than `Start{Join}`. The gated step's completed handler now
yields the approval request instead of dispatching the fork, so the human is asked and resume is
the single dispatch owner. The same owner rule applies when `AwaitApproval` immediately precedes
`Branch`.

**Bool exclusive branches compile (#179).** A `When(true)+When(false)` switch is already exhaustive;
the leftover `_ =>` arm is omitted so the generated saga no longer hits `CS8510`. Enum branches still
emit the discard arm unless `Otherwise` is declared.

**Loop-exit `Finally` now runs (#184).** Rejoining loop-exit branch cases publish `Start{Finally}`.
The cases live on `LoopModel.BranchOnExit` and were absent from the dedicated branch-handler loop.

**An approval no longer resumes onto an appended step.** The approval-resume scan indexed the step
list positionally with no filter, so an approved checkpoint could resume onto a fork-path,
branch-case, failure-handler or handler-chain step, bypassing that construct's own dispatch. It
also resumed onto the *first* step in the list when its gated step was absent.

#### Added

**`AGWF035` — unreachable termination (error).** The generator holds both the declared terminal and
every computed successor at emission time, so this whole failure class is decidable before anything
runs. `AGWF035` reports a workflow whose declared `Finally<T>` step is not the last main-flow step.
Until now the only thing that could catch it was a container-backed behavioral run, which is the
wrong tier for a compile-time-decidable fault. The guard is proven against the shipped defect: with
the classification suppressed it fires and names the exact step the broken saga chained into.

**Real-host coverage for `AwaitApproval` and for the `OnFailure` success path.** `AwaitApproval` had
no behavioral coverage at all. `OnFailure` had coverage of its failure path only — its fixture's
terminal is deliberately named for being unreached — so the success-path terminal-completion case
was untested.

**`AGWF036` — path-end type collision (error).** Instance-named exclusive-path steps — fork interiors
and last steps, and branch cases — that share a step type fail closed before `CS0111`. Routing maps
key by type, so instance names do not disambiguate. The same gate runs on JSON import, not only on
C# `[Workflow]` types. `Bifrost.Contracts` bumps **0.5.0 → 0.6.0** for the new catalog member.

**Design-invariant catalog is tracked under `.agents/` (#178).** `.claude/` is gitignored, so the
catalog every design audit cites was untracked.

**Newtonsoft phase-ordinal persistence is documented (#183).** Name-based System.Text.Json storage
is not a migration; ordinal Newtonsoft storage is. That fact now lives on a durable reference page
(`docs/src/content/docs/reference/phase-persistence.md`) rather than only in dated CHANGELOG text.

**`.github/dependabot.yml` (#133).** The organisation's Renovate preset disables the `github-actions`
manager, on the basis that Actions pins are owned by Dependabot — and no Dependabot config existed.
17 workflow references, including the newly pinned reusable workflows, now have an update path.

#### Changed

**The generated transition table describes the real graph (#155).** `ValidTransitions` and
`IsValidTransition` were built as a flat linear chain over the step list, so a branch workflow
published sibling *exclusive* cases chained to one another, and a terminal that transitioned into a
path step. They now follow the constructs: a fork predecessor dispatches every path, each path's
last step reaches the join, a branch discriminator dispatches every case, and a case's last step
rejoins or completes. **This is emitted public API, and its content changes for every fork and
branch workflow — and for loop-only and `OnFailure`-only workflows too.** A loop now publishes its
continue edge, which a forward linear chain could not express; a terminal `OnFailure` handler loses
its fall-through edge, since it ends in `Failed` and never continues. Nothing in the generated saga
consults the table at runtime.

**The generated Mermaid diagram renders forks and loop-exit branches.** Fork paths previously fell
through to the linear arm and loop-exit branch cases were drawn as a chain. Three step-keyed lookups
also threw on a duplicate key, so a nested or sibling loop whose body boundaries collided was a
generator crash rather than a wrong picture.

**The generated `Phase` enum's member order changes for fork and branch workflows.** This follows
from restoring document order to the step list. Under a System.Text.Json-serializing Marten store
the phase persists by *name*, so a reorder is not a migration — proven here against raw `mt_doc_*`
JSONB. **Under a Newtonsoft-serializing store it persists by ordinal, and a reorder silently loads
the wrong phase for every saga written before the upgrade** (#183). Bifrost does not configure a
consumer's `StoreOptions` and cannot detect this. If your store uses Newtonsoft, treat this release
as a data migration.

**`AGWF022` is re-aimed.** It previously reported two cases that were not in fact inert — intermediate
fork-path and loop-body confidence gating has been lowering correctly all along, so the diagnostic
and the four parity entries citing it were false positives. It now reports confidence gating on the
step an `AwaitApproval` checkpoint follows, which is genuinely dropped: the approval handler replaces
the completed handler, so no confidence comparison is emitted while the handler chain is fully lowered.

**The declared-versus-lowered parity guard checks what it claims.** It matched a proof by substring,
so a skipped test, a commented-out test, or a name appearing only in a doc comment all satisfied it —
which is how four provably-false entries stood. It now parses the named proof and requires a test a
default run executes, and a deferred entry must additionally supply a workflow source that makes its
cited diagnostic actually fire.

**Auto-triage applies one scope label (#174).** It keyword-matched title *and* body and unioned every
match, so nearly every issue carried nearly every label. Now: at most one `scope:` label, first match
wins, title only.

**Organisation CI reusables are pinned (#133).** Three jobs consumed them from a moving branch.

**Documentation (#166).** The MCP protocol pin moves to `2026-07-28`; the annotation record's shape is
identical across revisions, so this is a documentation change with no code impact. Both package
listings now carry all fourteen shipped packages — nine were missing, and one page was the published
one the issue did not name.

**`AGWF003` now reports duplicate names on `BranchPath`.** Exclusive cases that share a step name
fail the build instead of last-write-win routing. This is a **breaking diagnostic** for workflows
that compiled with that shape.

#### Residue (#185)

**`AGWF035` now decides route under-reach.** The guard already reported a declared `Finally<T>` that
was not last on the main flow, or a main-flow step whose successor was construct-owned. It was
blind to a rejoin construct whose last step never dispatched the terminal. The under-reach arm
fires on that shape, and stays silent when every exclusive path already `Complete()`s alongside a
`Finally<T>` — those routes terminate without ever starting the terminal. The guard and the
emitted `ValidTransitions` table both call `PhaseGraph.Build` on the same model so the
successor algorithm cannot drift. The AGWF035 remediation names both arms — a main-flow
step that chains off-flow, or a rejoin last step that never dispatches the terminal —
instead of the over-reach-only “chains to / runs past” sentence.

**`AGWF037` — duplicate permitted fork trigger (error).** Two `PermitTrigger` declarations on one
diagnostic-fork edge that name the same closed trigger fail closed before `CS0152`. First-wins
dedup would silently drop one evidence schema. The same gate runs on C# `AllowDiagnosticFork` and
on JSON import. `Bifrost.Contracts` bumps **0.6.0 → 0.7.0**.

**Renovate resolves the organisation's dotnet preset (#181).** The second `extends` entry 404'd
because the preset lives under `tools/`, not at the repo-root path Renovate was resolving.

**MCP `CallToolResult.resultType` and optional `Icons` (#176, #177).** The 1.3.0 MCP SDK has no
`ResultType`; Hosting pins 2.2.0 so every constructed `CallToolResult` can set the 2026-07-28
complete discriminator. `OntologyToolDescriptor.Icons` stays null when unset. INV-3 now denies the
pre-2026-07-28 response shape instead of flagging the icon gap.

**`DescriptorSource.HandAuthoredContract`.** Appended as `2` without moving `HandAuthored = 0` or
`Ingested = 1`. AONT205 retargets to mechanical ingestion, so TypeSpec / JSON contract-authored
actions survive graph merge.

**`IActionBuilder<T>.Requires` was marked obsolete (#115), then re-typed (#168).** Within this
window the string-parsed `Requires` was deprecated in favour of `ActionDescriptor.Preconditions`;
the operators program then removed the string surface and made `Requires(predicate)` the typed
authoring path, so 3.0 ships no `[Obsolete]` shim on it. Docs name `ObjectTypeFromDescriptor` /
`ApplyDelta` as the CLR-free authoring seam and record that a SymbolKey-only interface fan-out is
not expressible.

**Option B — identity-carrying exclusive paths (`feat/185-option-b`).** Routing maps key by
`PathRoutingKey` (phase name plus construct/path identity), not bare CLR type. Fork-path
instances that share a type publish a path-qualified completed event — `{PhaseName}Completed`,
or `{PathId}_{PhaseName}Completed` when unnamed paths collide — and saga `Handle` plus worker
dispatch bind the same `ForkPathCompletedNaming.For(model)` stem, so parallel completions are
distinct CLR types instead of CS0111. Branch completions stay one `Handle({StepType}Completed)`
that routes by the live case. `AGWF036` is no longer emitted; the catalog member stays as
history. Compose `feat/185-t1a-identity-keys` + `feat/185-t1b-path-qualified-events` +
`feat/185-t1c-saga-gate`.

**`AGWF038` — duplicate diagnostic-fork compensation seed (`feat/156-3-diagnostic-fork-count-seed`).**
`DiagnosticForkCount` is keyed by the sanitized compensation-seed moniker, not a call-site
index, so reordering `AllowDiagnosticFork` does not rename persisted saga properties. Two
edges that share a seed fail closed on C# extract and JSON import rather than sharing a
counter — canonicalisation maps every character C# rejects in an identifier, not only `-`,
so a seed such as `"rollback seed"` cannot emit a saga that fails to compile. The 2.10.0
positional `DiagnosticForkCount_{i}` property is retained alongside as a read-only migration
shim: the `maxForks` guard folds it forward (`max` of the two) and writes only the seed-keyed
property, so a saga persisted before the rename keeps the forks it already admitted counted
against its bound. `Bifrost.Contracts` bumps **0.7.0 → 0.8.0**.

**`sampleSize: 0` stays legal (`docs/156-samplesize-keep-0`).** Tightening `@minValue(0)` to
`1` would be a constraint-narrow on just-shipped 0.7.0. A present `reliability` block with
`sampleSize: 0` means “measured, zero observations,” which is distinct from omitting the block.

**NuGet OIDC publish (`ci/147-nuget-oidc-publish`).** `publish.yml` and
`publish-contracts.yml` take the short-lived key from `NuGet/login` — SHA-pinned, since it is
the step that mints the push credential — (`vars.NUGET_USER`) instead of `secrets.NUGET_API_KEY`. Trusted Publishing policies and the
`NUGET_USER` variable must exist before the next `v*` / `contracts-v*` tag.

**Supply-chain workflows (`ci/147-supply-chain-workflows`).** CodeQL, dependency-review, and
TruffleHog land as new workflow files. Existing `ci.yml` org-reusable pins are untouched.

**`sln` → `slnx` and pointer `CLAUDE.md` (`chore/147-slnx-claude-md`).** `src/bifrost.slnx`
and `tests/basileus-smoke/Basileus.Smoke.slnx` replace the XML solutions; `SOLUTION_PATH` in
publish and CI follows. `CLAUDE.md` defers to `AGENTS.md`.
`LvlupTreatWarningsAsErrors` is not in this wave.

**Merge note — `publish.yml`.** T4 (`ci/147-nuget-oidc-publish`) and T6
(`chore/147-slnx-claude-md`) both edit `.github/workflows/publish.yml`. The weave must keep
both: OIDC `NuGet/login` + `steps.login.outputs.NUGET_API_KEY`, and
`SOLUTION_PATH: 'src/bifrost.slnx'`.

### Release engineering

- **Public API baselines rolled.** Every `PublicAPI.Unshipped.txt` (core, Ontology, Ontology.MCP,
  Ontology.MCP.Hosting, Identity.Abstractions) is folded into its `PublicAPI.Shipped.txt`; an rc
  is an API freeze, and anything that changes during the candidate re-enters Unshipped. The
  remit `bifrost-api-mirror` re-baselines against the new core Shipped file.
- **`publish.yml` no longer pushes `LevelUp.Bifrost.Contracts`.** Packing the solution emits the
  Contracts nupkg, and the v2.10.0 run pushed it (as a duplicate). The workflow now drops it
  before push so the package is published only by `publish-contracts.yml`, behind the gates
  that workflow runs. Because the core package's nuspec depends on the pinned Contracts version,
  the `contracts-v*` tag is published before the `v*` tag. A tag carrying a hyphen is created as
  a GitHub pre-release and kept off "latest".
- **SourceLink 8.0.0 → 10.0.401.** Clears CVE-2026-62900 (`NU1902` on
  `Microsoft.Build.Tasks.Git` 8.0.0, no patched 8.x). Build-time only (`PrivateAssets="all"`);
  no package dependency changes.
- The changelog-disclosure and rollback-disclosure tests read this release's section and the
  3.0 migration guide; the `[2.13.0]` heading they targeted no longer exists.
- **`public-api-drift.yml`'s pre-merge notice survives a baseline roll.** Its sticky PR comment
  embedded the whole baseline diff, which exceeds GitHub's 65,536-character comment limit on a
  release roll and returned HTTP 422; the job's header promises it never fails a PR. The comment
  now shows the mirrored entrypoints in full and caps the full diff, and the comment step is
  `continue-on-error`. The warning annotation is unchanged and remains the signal.

## [2.10.0] - 2026-08-07

The **strategy-compiler contract layer** (roadmap #153): the shared `Bifrost.Contracts`
IR spine gains gate, fork, and abstention shapes, and the workflow generator gains a
compiler-first JSON import front-end — so an remit-authored `WorkflowDefinitionV1` can
lower through the identical saga emitters a C#-authored `[Workflow]` does. The Contracts
substrate bumps **0.3.0 → 0.4.0** (additive minor); the full v2.9.1→2.10.0 schema delta is
machine-verified NON-BREAKING (24 new schema documents + 2 optional root slots, zero
breaking changes).

### Added

**Gate taxonomy + measured reliability (#150, #158).** A closed `GateClass` enum
(`typecheck | lint | scoped_test | full_suite | mutation_adequacy | merge_gate | llm_judge |
rules`, snake_case wire values) and a `GateDeclaration { class, id, reliability? }` record whose
optional `reliability` block is provenance-required (`source` mandatory — reliability is
telemetry-measured, never hand-authored). `WorkflowDefinitionV1` gains additive optional
`gates[]` and a `gateId` back-reference on the gate step; gates are consumer-plane data, so
the generated saga is unaffected. The `rules` class (#158) names a deterministic rule set
evaluated with no LLM or network cost — the class names the **mechanism, not the input**, so
a gate that merely *filters* LLM-produced findings is `rules`, not `llm_judge`.

**Fork/compensation DSL edge (#151).** An `AllowDiagnosticFork(...)` builder surface
(staged so a fork without an anchor or a permitted trigger cannot compile) declaring where a
workflow may fork, its permitted `ForkTrigger`s
(`ratification_failure | gate_contradiction | operator_explicit`) with per-trigger
evidence-ref schemas, a `maxForks` bound, and a compensation seed. It lowers into the
generated saga as a single decision-site handler with a `maxForks`→human-escalation guard,
an evidence-required fork guard, a `{Pascal}WorkflowForked` event (EventSourced), and
compensation seeding into the existing merged trigger site. The closed `ForkOccurrence`
runtime payload carries the evidence values, versioned for a future `exploratory` member.

**Compiler-first JSON import (#100).** JSON `WorkflowDefinitionV1` files registered as
`AdditionalFiles` are parsed (vendored dependency-free reader + schema-pinned wire-DTO twins
inside the isolated netstandard2.0 analyzer), moniker-resolved against the compilation symbol
table, and bridged into the same `WorkflowModel` IR — a single lowering path, zero forked
emitter logic. The importable subset is the runtime-bindable-behavior-free subset; delegate
steps, branch points, loops, validation predicates, approval-with-context, dangling
`gateId`, and reliability-bearing gate declarations are each rejected with their own stable
build diagnostic (AGWF023–034). A behavioral round-trip gate partitions the #53 corpus (210
fixtures) into importable-equivalent vs specifically-rejected with no silent third bucket.

**Licensed abstention (#152).** A closed `AbstentionResponse` union
(`Answer { content, citations[] (non-empty) } | NoAnswerRecorded { nearestRecords[] }`) in
`Bifrost.Ontology.MCP` with internal constructors and a sole `OntologyAnswerComposer`
producer — a free-text uncited answer is unrepresentable, and the abstention null is decided
by the retrieval layer. Every `NoAnswerRecorded` emits an `ontology.abstained` audit record
(counts, not contents) through an `IOntologyAuditSink` chokepoint. The union and event have
Contracts TypeSpec twins with mechanical schema-conformance parity on both halves.

### Changed

**Enum-aware schema-evolution guardrail (DR-18).** `JsonSchemaDiff` and its CI driver now
classify enum-member removal/rename as BREAKING and additions as flagged NOTICE; emitted
converters stay strict (unknown member ⇒ `JsonException`), so enum additions require
consumers to upgrade before producers emit new members.

### Fixed

**#145 confidence-gate lowering debt.** `RequireConfidence` now composes with other step
setters instead of replacing them; fork-path and nested-`RepeatUntil` `OnLowConfidence`
confidence gates now lower into the generated saga (previously declared-but-inert), with the
remaining intermediate cases made AGWF022-diagnosable rather than structurally invisible.

## [2.9.1] - 2026-06-22

### Changed

**Generators stamp `[GeneratedCode]` + `[ExcludeFromCodeCoverage]` on every emitted
type, centrally (#148).** Every type the workflow and state-reducer generators emit
into a consumer assembly (sagas, events, commands, phase enums, transitions, worker
handlers, DI extensions, context assemblers, state reducers, mermaid diagrams) now
carries `[global::System.CodeDom.Compiler.GeneratedCode("LevelUp.Bifrost", <version>)]`,
and every generated class/struct/record additionally carries
`[global::System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]` (the compiler rejects
that attribute on enum/interface, which carry no executable code to cover). Because
Microsoft.CodeCoverage honours `[ExcludeFromCodeCoverage]` by default, **every Bifrost
consumer gets clean coverage with zero per-repo `.runsettings`** — this de-pollutes the
~22k+ generated lines that previously counted against consumers' coverage denominators
(consumed by lvlup-sw/basileus#325 Wave 0 via a `Directory.Packages.props` bump).

Stamping is enforced *structurally*: a single `GeneratedCodeStamper` rewrites every
generated source at the one `AddSource` chokepoint, the ~30 hand-rolled per-emitter
`[GeneratedCode("Bifrost.Generators", "1.0.0")]` literals are removed (fixing the wrong
tool name and the stale hard-coded version, now resolved from generator assembly
metadata), and an architecture-guard test fails the build if any emit path bypasses the
stamper. No change to generated runtime behaviour.

## [2.9.0] - 2026-06-19

### Added

**Batch/safe schema-bootstrap API — removes the multi-registration startup
footgun (#132).** `IObjectSetProvider` gains two new entry points so a host can
stand up its physical layout at startup without hand-rolling a loop over
`IOntologyQuery.GetObjectTypeNames<T>()`:

- `Task EnsureSchemaAsync<T>(CancellationToken ct = default)` — the SAFE per-type
  bootstrap. The existing single-descriptor
  `PgVectorObjectSetProvider.EnsureSchemaAsync<T>(string? descriptorName = null, ct)`
  **throws** `InvalidOperationException("… has multiple registrations …")` when a
  CLR type is registered under more than one descriptor and no name is supplied.
  The new no-name overload instead resolves the **full** registration set from the
  ontology graph's reverse index (`OntologyGraph.ObjectTypeNamesByType`) and ensures
  **every** descriptor's schema, keyed on the resolved descriptor name (INV-8). When
  no graph is in scope it falls back to the single default-overload ensure, so the
  pre-#132 behavior is byte-identical for the single-registration case.
- `Task EnsureAllSchemasAsync(CancellationToken ct = default)` — the GRAPH-WIDE
  bootstrap. Iterates `OntologyGraph.ObjectTypes` and ensures a vertex table (and
  the DR-13/R2 key-property unique index) for **every** registered object descriptor
  in one call.

Implemented in `PgVectorObjectSetProvider` (raw Npgsql/pgvector DDL; INV-2) and, for
cross-provider parity, in `InMemoryObjectSetProvider` (a no-op — partitions are
materialized lazily, so there is no physical schema to provision). The
multi-registration `InvalidOperationException` thrown by the write/default path now
points callers at the new safe bootstrap API. The new members are **interface**
additions; `Bifrost.Ontology` / `Bifrost.Ontology.Npgsql` carry **no** PublicAPI
baseline (no `Microsoft.CodeAnalysis.PublicApiAnalyzers` reference, no
`PublicAPI.*.txt`), so no re-baseline is required. The DB-gated parity tests
(`EnsureSchemaBootstrapTests`) skip without `BIFROST_PG_TEST_CONN` and assert clean
bootstrap of a multi-registered carrier under both entry points when a Postgres lane
is provisioned.

**`StartWith`/`Finally` accept a step-config overload (#141).**
`IWorkflowBuilder<TState>` now exposes `StartWith<TStep>(Action<IStepConfiguration<TState>> configure)`,
`StartWith<TStep>(string instanceName, Action<IStepConfiguration<TState>> configure)`,
and `Finally<TStep>(Action<IStepConfiguration<TState>> configure)`, mirroring the
existing `Then<TStep>(configure)` overload. This closes the expressibility gap where
the entry (`StartWith`) and terminal (`Finally`) steps could not declare per-step
resilience (`WithRetry`/`WithTimeout`/`Compensate`/`RequireConfidence`) inline and
had to be wrapped by an extra non-configured `Then`. The captured config is routed
through the same `WithConfiguration` path `Then(configure)` uses, so the generator's
existing per-step IR threading (`StepExtractor.ExtractConfiguredResilience`) populates
the first/terminal `StepModel` with no new lowering required.

**Npgsql instance-anchored link traversal, depth-tiered (DR-12, #131).**
`PgVectorObjectSetProvider.ExecuteAsync<T>` / `StreamAsync<T>` now serve
`.Where(s => s.Key == id).TraverseLink<TLinked>("link")` expressions, closing the
DR-7..DR-11b gap where a `TraverseLinkExpression` threw `NotSupportedException`.
The lowering is **depth-tiered**: a chain of ≤ 3 monomorphic hops lowers to a
flat `vertex ⋈ junction ⋈ vertex ⋈ …` join chain (sized to the planner's
`join_collapse_limit` of 8 — 1 anchor + 2 relations/hop = 7 at 3 hops), while a
deeper chain — or any plan with a polymorphic hop (which counts as fan-out via a
`UNION ALL` over the per-`(link, target-descriptor)` junction tables) — lowers to
a `WITH RECURSIVE` walk. Hop targets resolve from the ontology graph (DR-10),
never `typeof` (INV-8); every join is inner so a zero-relation source yields an
empty result at any depth (#114 / DR-8 preserved). All new types
(`TraversalPlan`, `TraversalStep`, `TraversalLowering`) are `internal` —
`Bifrost.Ontology.Npgsql` carries no PublicAPI baseline — so no `PublicAPI.*.txt`
re-baseline is required. See the provider reference's *Link traversal
(depth-tiered lowering)* section.

### Cross-product breaking changes

This section is **present on every release that touches the builder public
surface, even when empty** — it forces deliberate author intent. The 7
`Bifrost.Builders` interfaces (`IWorkflowBuilder<TState>`,
`IBranchBuilder<TState>`, `ILoopBuilder<TState>`, `IForkJoinBuilder<TState>`,
`IApprovalBuilder<TState, TApprover>`, `IFailureBuilder<TState>`,
`IStepConfiguration<TState>`) are a cross-product contract mirrored by
remit's `bifrost-api-mirror.test.ts`. They are baselined in
`src/Bifrost/PublicAPI/PublicAPI.Shipped.txt` and enforced by
`Microsoft.CodeAnalysis.PublicApiAnalyzers` (RS0016/RS0017). When a builder
signature changes, the CI gate fails closed with the message:

> Update PublicAPI.Unshipped.txt and add a CHANGELOG entry under Cross-product breaking changes.

Follow it: move the new/changed lines into `PublicAPI.Unshipped.txt` and record
the change here so the downstream remit mirror can re-baseline deliberately.

**`IWorkflowBuilder<TState>` step-config overloads added (#141).** Three new public
members were added to the `IWorkflowBuilder<TState>` cross-product interface
(non-breaking — pure additions):

- `StartWith<TStep>(System.Action<IStepConfiguration<TState>> configure)`
- `StartWith<TStep>(string instanceName, System.Action<IStepConfiguration<TState>> configure)`
- `Finally<TStep>(System.Action<IStepConfiguration<TState>> configure)`

The matching lines are staged in `PublicAPI.Unshipped.txt`. The remit
`bifrost-api-mirror.test.ts` mirror should re-baseline to pick up the new
entry/terminal step-config overloads.

**Ontology edge-properties surface removed (DR-5, #120, closes #114).** The
schema-only edge-properties footgun — attaching ad-hoc properties to a *link*
rather than modeling the relationship as a first-class object — has been removed
outright. The following public `Bifrost.Ontology` members are gone:

- `IEdgeBuilder` and its internal `EdgeBuilder` implementation.
- The `IObjectTypeBuilder<T>.ManyToMany<TLinked>(string, Action<IEdgeBuilder>)`
  edge-config overload (the plain `ManyToMany<TLinked>(string)` is retained).
- `ICrossDomainLinkBuilder.WithEdge(Action<IEdgeBuilder>)`.
- `IExtensionPointBuilder.RequiresEdgeProperty<T>(string)` and the
  `ExternalLinkExtensionPoint.RequiredEdgeProperties` collection (and the
  backing `RequiredEdgeProperty` record).
- `LinkDescriptor.EdgeProperties`, `CrossDomainLinkDescriptor.EdgeProperties`,
  and the `ResolvedCrossDomainLink.EdgeProperties` constructor parameter.

**Migration:** model edge attributes on a reified `Association<T>` declared with
`builder.Association<T>(...)` (DR-4) — an association is a standalone
object-with-two-endpoints that carries its own key and its own edge-attribute
properties. A new analyzer diagnostic **`AONT209`** (error) fires on any residual
edge-property authoring attempt and points to `Association<T>`.

These types are not part of the `src/Bifrost` builder PublicAPI baseline (which
is scoped to the 7 `Bifrost.Builders` interfaces), so no `PublicAPI.*.txt`
re-baseline is required. The ontology graph version hash changed: the `|EDGE|`
framing was removed from `OntologyGraphHasher`, so cached graph versions will
differ. The two now-unreachable diagnostics that validated the deleted surface,
`AONT008` (EdgeTypeMissingProperty) and `AONT033` (ExtensionPointEdgeMissing),
remain registered but dormant (INV-5: ids are never reused).

### Added — Npgsql edge-layer hardening (DR-13, #130)

- **R1 — reverse junction index.** Every per-`(link, target-descriptor)` junction
  table now emits an explicit `CREATE INDEX ... (target_id, source_id)` alongside
  the forward `UNIQUE (source_id, target_id)` constraint, so reverse traversal and
  target-endpoint FK probes are index-backed instead of falling back to a
  sequential scan.
- **R2 — vertex key-property unique index.** `EnsureSchemaAsync` now emits a
  `CREATE UNIQUE INDEX ... ((data->>'key'))` expression index on the descriptor's
  business-id key property, making the relate/traversal endpoint-resolution
  subqueries (`data->>'key' = @id`) resolve a single deterministic row. Keyless
  (pgvector-only) tables keep their pre-DR-13 DDL byte-identical.
- **R4 — atomic, single-statement relate (TOCTOU closed, 3→1 round-trips).** The
  plain and attributed Npgsql relate is collapsed from three commands (two eager
  `SELECT EXISTS` probes + one `INSERT`, each its own round-trip on no shared
  snapshot) into ONE self-validating statement issued as a single `NpgsqlBatch`:
  endpoint resolution + idempotent insert (a data-modifying CTE, run exactly once)
  + the returned `src_exists`/`tgt_exists` flags, all under Postgres's single
  `WITH` snapshot. A missing endpoint — including one deleted concurrently —
  surfaces the typed `RelationEndpointNotFoundException` instead of a silent no-op,
  and no dangling row is written. The pre-DR-13 TOCTOU caveat on `RelateAsync` is
  removed. A disallowed self-loop takes a probe-only (no-insert) path so its
  endpoint-first ordering is preserved.
- **R5 — `NpgsqlDataSource` posture + auto-prepare.** The provider's only DB entry
  point is the INJECTED `NpgsqlDataSource` (no internal connection-string
  construction), pinned by a reflection test. The `UsePgVector` DI shorthand now
  enables Npgsql `Max Auto Prepare` (default 25 when the caller's connection string
  does not set one), so the small, fixed set of relate/unrelate/traversal statement
  shapes are server-side-prepared transparently across pooled connections — the
  "OR `Max Auto Prepare` documented" branch of the R5 contract. Auto-prepare is
  parameter-name-agnostic, so the existing `@named` parameters are retained (the
  established SQL-shape test suite asserts them); positional `$1` rewriting was
  judged gratuitous churn for no behavioural gain under auto-prepare. The `Npgsql`
  package is pinned `9.0.3` → `10.0.3`.
- **R6 — `RelateBatchAsync` reserved on `IObjectSetWriter`.** New
  `Task RelateBatchAsync(IReadOnlyList<RelateRequest>, CancellationToken)` member
  plus a new sealed `RelateRequest` record reserve a set-based relate surface for
  bulk edge ingestion (#115). The in-memory provider fulfils it with a per-request
  loop carrying the same eager-validation/self-loop/idempotency contract; the
  Npgsql provider throws `NotSupportedException` until #115 lands the batched DML.
  These `Bifrost.Ontology` types are not part of the `src/Bifrost` builder
  PublicAPI baseline (scoped to the 7 `Bifrost.Builders` interfaces), so no
  `PublicAPI.*.txt` re-baseline is required.
- **R8 — pgvector iterative-scan knobs.** New `IterativeScanOptions` /
  `IterativeScanMode` on `Bifrost.Ontology.Npgsql`, wired into
  `PgVectorOptions.IterativeScan`. When set, a similarity query is shaped as an
  index-ordered ANN CTE and run inside a transaction with transaction-scoped
  `SET LOCAL hnsw.iterative_scan` / `hnsw.max_scan_tuples` / `hnsw.ef_search`, so a
  filtered search keeps scanning the HNSW index until it has enough post-filter
  rows to satisfy `topK` (instead of post-filtering a fixed candidate set and
  under-returning). **Runtime requirement:** the pgvector SERVER extension must be
  `>= 0.8.0` (iterative scans are a 0.8.0 feature). The `Pgvector` .NET client pin
  is bumped `0.3.0` → `0.3.2`; that client's version line is independent of — and
  cannot express — the server-extension requirement.

### Added — Ontology bitemporal validity + PROV provenance (DR-16, #126)

Bitemporal validity and W3C PROV-DM provenance on reified associations, layered
as an **additive projection** over the existing append-only association event
stream — no new mutation surface (INV-7).

- **T20 — XTDB bitemporal quartet.** The reified-association object table
  (`SqlGenerator.BuildAssociationObjectTableDdl`) carries four temporal columns:
  `valid_from`/`valid_to` (user-asserted valid-time `tstzrange` endpoints) and
  `system_from`/`system_to` (infra-derived transaction-time). The `*_from`
  columns are `NOT NULL DEFAULT now()` so the existing DR-4 attributed-relate
  INSERT stays valid additively; `system_to IS NULL` is the open
  (not-yet-retracted) row. A new `SqlGenerator.BuildAsOfTransactionTimeSql`
  reconstructs the relationship set as known at a bound `@asOfTx`. New sealed
  `init`-only `Bifrost.Ontology.Npgsql.Temporal.TemporalAssociationRow` record
  (INV-6/INV-7), guarded by `EdgeProviderTypesSealedTests`.
- **T21 — temporal EXCLUDE constraint + as-of-now index.** The association DDL
  emits `CREATE EXTENSION btree_gist` and a partial GiST exclusion
  (`EXCLUDE USING gist (<role>_id WITH =, …, tstzrange(valid_from, valid_to)
  WITH &&) WHERE (system_to IS NULL)`) that rejects two currently-asserted
  assertions of the same endpoint pair with overlapping valid-time. The
  exclusion is HONEST because DR-11/DR-11b made the endpoint columns homogeneous
  `NOT NULL` FK `uuid`s (a typed referent, not a `(target_type, target_id)`
  discriminator). It is PARTIAL on `system_to IS NULL`, so a retracted
  (system-closed) row never blocks a fresh assertion — transaction-time stays
  the soft-delete axis (INV-7). A covering partial index
  (`INCLUDE (valid_from, valid_to) WHERE system_to IS NULL`) serves the dominant
  as-of-now class; the sequenced (both-axes) class is deliberately un-indexed. A
  live-DB-gated execution proof (`TemporalExcludeNpgsqlTests`,
  `[SkipIfNoPostgres]`) drives real INSERTs to confirm the constraint fires and
  that retraction releases it.
- **T22 — soft-delete = close interval, replay-deterministic (INV-7).** A new
  provider-agnostic core temporal model under `Bifrost.Ontology.Temporal`: an
  append-only `AssociationTemporalEvent` stream (`Assert` opens a system
  interval, `Retract` CLOSES it) folded by `TemporalAssociationProjection.Replay`
  into a deterministic, totally-ordered terminal state of sealed `TemporalRow`s.
  A retraction NEVER physically deletes — it appends a close event that the
  projection folds into a closed `system_to`. Transaction-time is read off the
  stream (each event carries its own instant), never a fold-time wall clock, and
  the output is sorted on a stable key — so two replays of the same log are
  structurally identical (the INV-7 replay-determinism keystone). Sealed
  `init`-only records, guarded by `InvariantGuardTests.TemporalTypes_AreSealed`.
- **T23 — PROV-DM core provenance.** A new `Bifrost.Ontology.Provenance` model:
  the three PROV-DM core types (`ProvEntity` / `ProvActivity` / `ProvAgent`), the
  seven core relations (`ProvRelation`: `WasGeneratedBy`, `Used`,
  `WasInformedBy`, `WasDerivedFrom`, `WasAttributedTo`, `WasAssociatedWith`,
  `ActedOnBehalfOf` — Bundles/Collections excluded), the qualified-influence node
  (`ProvInfluence`), and the `AssociationProvenance` aggregate where the reified
  association ≅ the PROV Entity. `AssociationProvenanceRecorder.Attach` sources
  the asserting agent from the G1 `CurrentAgentIdentity` seam, carried as an
  opaque header-safe string `Func<string?>` so the core ontology keeps INV-2
  self-containment (only the test references the identity package). No active
  agent → attribution is OMITTED, never fabricated. Sealed records, guarded by
  `InvariantGuardTests.ProvenanceTypes_AreSealed`.

### Added — MCP provider-bound dispatch + association/traversal surface (DR-14/DR-15, #113/#125)

- **Provider-bound MCP dispatch (DR-14, #113).** A new
  `IMcpServerBuilder.AddOntologyTools()` overload (in
  `LevelUp.Bifrost.Ontology.MCP.Hosting`) discovers the four ontology tools from
  the `OntologyGraph` already registered in the host's service collection (e.g. via
  `services.AddOntology(...)`) and registers them as MCP server tools. The existing
  explicit-graph overload `AddOntologyTools(OntologyGraph)` is retained.

- **MCP association + instance-level traversal surface (DR-15, #125).** Exposes the
  ontology edge layer (reified associations + instance-anchored traversal) through MCP:
  - An `association` branch on the query result union (`AssociationQueryResult` +
    `AssociationEdgeRow`) — an edge/endpoint result shape distinct from plain objects;
    `ObjectKind` + endpoints on the explore `objectTypes` scope; a new `associations`
    explore scope listing every reified association with its endpoints, plus
    `targetSymbolKey` on the `links` scope. SymbolKey-only (ingested) targets are named
    by descriptor / SymbolKey — no CLR type name leaks (INV-8).
  - A new `ontology_traverse` MCP tool (`OntologyTraverseTool`): walks from a specific
    instance across a reified association to a far endpoint with edge-attribute
    filtering, dispatched through the public `IObjectSetProvider`. Closed-vocabulary
    inputs (link from the graph, integer depth ≤ `OntologyTraversalLimits.MaxDepth` = 3,
    a `TraversalDirection` enum). Malformed args → `isError: true` (SEP-1303, not a
    thrown protocol error); a budget-truncated subgraph → a `resource_link` + opaque
    cursor; provenance `_meta` under the `sw.lvlup.bifrost/` vendor prefix. Every
    result carries `_meta` + `OutputSchema` (INV-3).
  - relate/unrelate stays gated through `OntologyActionTool` → `IActionDispatcher`; the
    read/traverse tools take no `IObjectSetWriter`. These ontology-MCP types are not part
    of the `src/Bifrost` builder PublicAPI baseline, so no `PublicAPI.*.txt` re-baseline
    is required.

### Changed

- **Ontology MCP tools now dispatch against the DI-resolved provider (DR-14, #113).**
  `OntologyServerToolFactory.CreateServerTools(OntologyGraph)` no longer emits the
  echo stub handler. Each tool's handler resolves the backing
  `IObjectSetProvider` — and, where applicable, `IActionDispatcher`,
  `IEventStreamProvider`, `IOntologyQuery` — from the per-call request's
  `IServiceProvider`, so an `ontology_query` (and the other tools) executes against
  the configured provider and returns real rows. Every tool result still carries its
  `_meta` envelope and `OutputSchema` (INV-3). Hosts that called the tools previously
  saw only a stub echo; they must now register an `IObjectSetProvider` for the query
  path. These hosting types are not part of the `src/Bifrost` builder PublicAPI
  baseline, so no `PublicAPI.*.txt` re-baseline is required.

### Added — Fork-path step configuration (DR-17, #134)

- **Fork-path step configuration** (DR-17, #134) — `IForkPathBuilder<TState>`
  gains the `Then<TStep>(Action<IStepConfiguration<TState>>)` overload, bringing
  fork branches to parity with the top-level `IWorkflowBuilder<TState>` and
  loop-body `ILoopBuilder<TState>` sequencing contexts. A configured fork-path
  step carries its `StepConfigurationDefinition` into the immutable workflow
  definition and the export-only wire contract via `WorkflowDefinitionProjection`.
  `IForkPathBuilder` is not one of the 7 gated cross-product builder interfaces,
  so no `PublicAPI.*.txt` re-baseline is required.
  - **Enforced for fork-path steps:** `ValidateState(...)` now lowers into the
    generated Wolverine saga as a Guard-Then-Dispatch validation guard, matching
    top-level and loop steps. (Previously the fork-path extractor dropped it.)
  - **Declared, not yet enforced** (for every step kind, fork or not): `WithRetry`
    / `WithTimeout` / `Compensate` are captured in the definition and the
    declarative export, but the source generator does not yet emit Wolverine
    retry / scheduled-timeout / compensation — that lowering is unbuilt for all
    step kinds and is tracked by **#135** (an INV-1 generator concern). `WithContext`
    is also not lowered in the production generator pipeline today
    (`ContextAssemblerEmitter` / `ContextModelExtractor` are exercised by unit
    tests only, never wired into `WorkflowIncrementalGenerator`).

### Added — Multi-step, rejoining `OnLowConfidence` handler chain (#139)

- **`OnLowConfidence` handler lowering generalized from a single terminal
  `Then<T>` into an ordered, multi-step chain with explicit exit semantics (#139).**
  The extractor's `ExtractLowConfidenceHandlerChain` returns an ordered
  `IReadOnlyList<StepModel>` (ordered by `Span.End` so a fluent
  `alt.Then<A>().Then<B>()` yields `A` before `B`) plus a `RejoinsMainFlow` flag
  inferred from a `.RejoinMainFlow()` call. A new sealed init-only IR
  `LowConfidenceHandlerChainModel(Steps, RejoinsMainFlow)` is threaded onto
  `ConfidenceModel.OnLowConfidenceHandlerChain` (the first step is still retained
  as `OnLowConfidenceHandlerStep` for the saga routing surface). The generator
  lowers **every** chain step: non-last steps chain to the next, and the last step
  either rejoins the main flow at the step after the gated step
  (`.RejoinMainFlow()`) or terminates via `MarkCompleted()` (the back-compat
  default). The DSL adds `IBranchBuilder<TState>.RejoinMainFlow()` as an opt-in
  marker (PublicAPI shipped baseline updated); terminating remains the default.
  Proven end-to-end on a real Wolverine+Marten+Postgres host
  (`LowConfidenceChainTests`: two-step chain runs in order, rejoin resumes the main
  flow, terminating completes).

### Fixed — Generator step-resilience close-out (#140, #142)

- **`OnFailure` worker-handler chain now executes (previously dead) + `Compensate`↔`OnFailure`
  interop (#140).** The workflow-level `OnFailure` chain was doubly dead: nothing
  published the `Trigger{Pascal}FailureHandlerCommand` for a non-compensated failing
  step, and the saga-dispatched failure-handler worker command had no worker `Handle`,
  so the handler step never ran. `WorkerHandlerEmitter` now emits a dedicated
  `FailureHandler_{id}_{step}Handler` per `OnFailure` step (returning the
  `…Completed` event the saga folds and routes on), every main-flow step in an
  `OnFailure` workflow lowers a trigger-publishing `Configure(HandlerChain)`
  (failure-handler steps excluded — they are the recovery path), and the handlers are
  registered in DI. A step-level `.Compensate<T>()` and a workflow-level `OnFailure`
  were previously mutually exclusive (the compensation emitter no-op'd whenever
  `OnFailure` was also declared, to avoid a duplicate `Handle(Trigger…)` CS0111);
  they now **compose in a fixed order from a single merged trigger site** —
  compensation rollback runs **first** (Compensating phase), then chains into the
  `OnFailure` chain, which ends the saga in the Failed phase. The saga
  `Phase = State.Phase` sync is gated on a mechanically-detected
  `WorkflowModel.StateHasPhaseProperty` (via `StateTypeExtractor`) so a state type
  with no `Phase` member no longer emits an uncompilable reference. Proven end-to-end
  on a real Wolverine+Marten+Postgres host (`CompensateOnFailureInteropTests`:
  rollback runs once, then `OnFailure` runs once, in order, saga terminal;
  `FailureHandlerChainTests`), plus golden tests pinning exactly one
  `Handle(Trigger…)` site (no CS0111).
- **Escape the validation-error-message literal in the generated start handler (#142).**
  A `ValidateState` error message containing a double-quote or backslash was
  interpolated raw (`Token.ValueText`) into the generated start-handler string literal,
  breaking the emitted source so it failed to compile. The message is now emitted via
  `SymbolDisplay.FormatLiteral(quote: true)` at both literal sites (the `LogWarning`
  argument and the `ValidationFailed` event), so the literal is fully escaped and
  compilable.

### Added — EventSourced step audit events (#138)

- **`StepFailed` / `LowConfidenceRouted` Marten stream events (EventSourced mode).**
  In `PersistenceMode.EventSourced`, the generated saga now appends named, queryable
  Marten stream events alongside the existing saga-document properties and structured
  logs: `StepFailed(WorkflowId, FailedStepName, ExceptionType?, ExceptionMessage?,
  Timestamp)` at the single ordered terminal-failure trigger site (the `OnFailure`
  trigger and the merged `Compensate`↔`OnFailure` trigger), and
  `LowConfidenceRouted(WorkflowId, StepName, Confidence, Threshold, Timestamp)` at the
  confidence gate when a step routes below its threshold. Both records are `sealed`,
  init-only, implement `I{Pascal}Event`, and append through the saga's existing
  `IDocumentSession` (INV-1). They are emitted **only** in EventSourced mode — the
  `SagaDocument`-mode output is byte-for-byte unchanged. Proven end-to-end on a real
  Wolverine+Marten+Postgres host (`EventSourcedAuditEventTests`).

### Added — Declared↔lowered step-config parity guard + AGWF022 diagnostic (#143)

- **`AGWF022` (`DeclaredButInert`) diagnostic.** A warning reported when a step
  declares a configuration concern the generator does **not** lower for that step's
  kind, so the configuration would silently have no effect. The first guarded case is
  confidence gating (`RequireConfidence` / `OnLowConfidence`) on a **`Fork` path** —
  the config reaches the IR (so an out-of-range threshold still surfaces its range
  diagnostic) but fork-path confidence routing is not yet lowered (deferred to
  v2.10.0 / DR-17, #145). Added to the single-sourced TypeSpec catalog
  (`AgwfCatalog.tsp`), the generated JSON schema, and `WorkflowDiagnostics` (INV-5).
- **Declared↔lowered parity guard (`StepConfigParityTests`).** A forcing function that
  reflects the `IStepConfiguration<TState>` surface and asserts every member is
  classified as **Lowered** (each pointing at a behavioral compile-run-saga proof) or
  **Deferred** (each carrying a tracking issue) — structurally preventing the
  "declared but never lowered" bug class. Surfacing the required `ValidateState`
  behavioral backfill also fixed two real top-level lowering gaps (configure-lambda
  validation was dropped for top-level/loop steps; the predicate parameter had to be
  named literally `state` to compile).

## [2.8.0] - 2026-05-25

The **cross-product schema substrate** release. TypeSpec remains the single
canonical source; the build emits JSON Schema (remit derives Zod) and C#
records (basileus consumes the DLL).

### Cross-product breaking changes

_(none this release)_ — the 7 `Bifrost.Builders` interfaces are now baselined
in `PublicAPI.Shipped.txt` and frozen by `PublicApiAnalyzers` (#51); this
release establishes the baseline without changing any signature.

### Added

- **Ontology MCP registration bridge** (#104) — new
  `LevelUp.Bifrost.Ontology.MCP.Hosting` package adapts ontology tool
  descriptors into `ModelContextProtocol` server tools and registers them on an
  MCP server builder, preserving `OutputSchema` + `ToolAnnotations`.
- **Builder API-stability gate** (#51) — `Microsoft.CodeAnalysis.PublicApiAnalyzers`
  wired from zero with a populated baseline; a CI gate fails closed on builder
  signature drift and opens a re-baseline issue against remit's
  `bifrost-api-mirror.test.ts`.
- **AGWF single-source catalog** (#52) — the 10 `AGWF*` diagnostic codes are
  now generated from a single TypeSpec-sourced catalog (`agwf-catalog.json` +
  `AgwfCode` enum), giving remit (#1256) a 1:1 mapping target. Drift
  hardening across the #51/#52 follow-ups (#105, #106, #107).

### Cross-product schemas (`LevelUp.Bifrost.Contracts` 0.3.0, published separately)

- **Semantic-merge-queue surface** (#63–#66) — `MergeGateDecision`,
  `JourneyResult`, the `WorkflowRef` discriminated union, and `WorkflowCatalog`,
  all extending a shared response envelope carrying `_meta.degraded` +
  `DegradedReason` (fallback is always visible, never silent).
- Contracts is independently versioned (`contracts-v*` tag); 0.3.0 is an
  additive minor over 0.2.0 (events + workflow IR).

## [2.7.0] - 2026-05-24

### Changed (BREAKING) — Agent step contract

The single-arity `IAgentStep<TState>` / `AgentStepBase<TState>` types
have been removed (DR-11, see `meai-10-5/T-021`). LLM-powered steps now
implement `IAgentStep<TState, TResult>` and are built exclusively
through `AgentStepBuilder<TState, TResult>`. The builder enforces the
`SystemPrompt` / `UserPrompt` / `ApplyResult` hooks at `Build()` time
(AGAG001) and produces a sealed `AgentStepBase<TState, TResult>` —
subclassing is no longer the construction path.

Before (deleted):

```csharp
public class AnalyzeStep : IAgentStep<DocumentState>
{
    public string GetSystemPrompt() => "...";
    public Type? GetOutputSchemaType() => typeof(DocumentAnalysis);

    public async Task<StepResult<DocumentState>> ExecuteAsync(
        DocumentState state, StepContext ctx, CancellationToken ct) => ...;
}
```

After:

```csharp
var step = new AgentStepBuilder<DocumentState, DocumentAnalysis>()
    .WithSystemPrompt(_ => "...")
    .WithUserPrompt(s => s.DocumentText)
    .WithApplyResult((state, result, _) =>
        Task.FromResult(new StepResult<DocumentState>(state with { Analysis = result })))
    .Build(chatClient);
```

See `src/Bifrost.Agents/README.md` for the canonical example and
`docs/designs/2026-05-17-bifrost-agents-meai-10-5.md` for the
design rationale.

### Added — Tool sources and streaming (DR-9, DR-1)

- **`IToolSource` port + `AgentToolSource` in-process adapter.** Agent
  steps can register lazily-resolved tool providers via
  `AgentStepBuilder.WithToolSource(IToolSource)`. `AgentToolSource`
  builds `AIFunction`s from ordinary CLR members — either by reflecting
  `[AgentTool]`-annotated methods (`AgentToolSource.FromObject`) or by
  wrapping explicit delegates (`AgentToolSource.FromDelegates`) — with
  no `ModelContextProtocol` dependency. The MCP tool-source port was
  generalized to `IToolSource` during 2.7.0 development; the
  MCP-specific `McpToolSource` (in `Bifrost.Agents.Mcp`) now
  implements `IToolSource`. Sources merge after `WithTool` tools in
  registration order, each resolved at most once and cached for the
  middleware lifetime. Resolution failures surface as
  `AgentToolSourceException` (`AGAG007`) for the in-process adapter and
  `AgentMcpException` (`AGAG004`) for the MCP adapter.
- **`McpToolSource` pins `ModelContextProtocol` 1.3.0** (2025-11-25 MCP spec revision; see
  `src/Directory.Packages.props`). The MCP adapter is isolated in the
  `Bifrost.Agents.Mcp` package so the core `Bifrost.Agents` surface
  carries no MCP dependency.
- **Streaming observability via `WithStreaming(IStreamingHandler)`.**
  When a handler is configured, the step drives the streaming chat path
  and forwards tokens to the handler as a non-durable side-channel.
  Streaming funnels into the same terminal typed-result contract as the
  buffered path — tokens fire before `ApplyResult`, and the typed return
  shape is unchanged. A handler that throws mid-stream raises
  `AgentStreamingException` (`AGAG009`) with state untouched.

### Changed — Ontology hybrid retrieval polish (#78)

- **`HybridMeta.Degraded` gains `"sparse-empty"`** (#78 item 1). When the sparse
  keyword leg runs cleanly but returns zero candidates, `OntologyQueryTool` now
  surfaces `HybridMeta { Hybrid = false, Degraded = "sparse-empty" }` instead of a
  `Hybrid = true` envelope with a null `sparseTopScore`. This makes the wire honor
  the documented invariant that `Hybrid = true` ⇔ the sparse leg actually
  contributed to fusion (design §6.6, DIM-7). An empty sparse result is not a
  fault, so — unlike `"sparse-failed"` — it is not logged.
- **Missing-provider warn-once is now per-process** (#78 item 4). The
  "`HybridQueryOptions` supplied but no `IKeywordSearchProvider` registered"
  warning is latched on a process-wide `static` flag (moved off `OntologyQueryTool`
  onto the new `HybridQueryCoordinator`), so hosts that construct multiple tool
  instances no longer emit one warning per instance. Public API unchanged.
- **Internal refactors (#78 items 5/6).** `OntologyQueryTool`'s hybrid path was
  extracted into a sealed `HybridQueryCoordinator` (file back under the 500-line
  bar) and its private helpers now take an internal `SemanticQueryRequest`
  parameter object. No public surface change.

## [2.7.0-preview.1] - 2026-05-17

### G1 — Agent Identity Seam (DR-1..DR-10, supersedes #67/#68/#69, design 2026-05-16-g1-agent-identity-seam)

#### Added

- **`Bifrost.Identity.Abstractions`** package debut. New
  netstandard2.0 package shipping the agent-identity ports consumed by
  the basileus SPIFFE adapter:
  - `WorkflowIdentity` and `AgentIdentity` sealed records — opaque,
    printable-ASCII-validated string values that ride on Wolverine
    envelope headers without additional encoding.
  - `IAgentIdentityProvider` — port for deriving per-step agent
    identities from `(workflow, phaseName)`. Bifrost owns the
    contract; basileus is the SPIFFE-shaped adapter.
  - `IAgentIdentityAccessor` — read-only port that exposes the active
    envelope's identity to in-handler code. Returns `null` outside a
    Wolverine handler context (mirrors `IHttpContextAccessor`).
  - `IPhaseAwareSaga` — marker interface emitted on every generated
    saga so middleware can read `saga.CurrentPhaseName` without
    binding to the workflow's phase enum.
  - `BifrostHeaders` constants — `x-bifrost-workflow-identity`
    and `x-bifrost-agent-identity` wire-protocol header keys.

#### Changed

- **`Bifrost.Generators`** emits a computed `CurrentPhaseName`
  property (`=> Phase.ToString()`) and adds `IPhaseAwareSaga` to the
  generated saga's base list. Both additions are additive — no
  breaking changes to the existing 2.6.0 generator surface. The
  generator ships `Bifrost.Identity.Abstractions.dll` alongside
  itself in `analyzers/dotnet/cs` so the analyzer assembly loads at
  SG time.

#### Migration

- **Package consumption.** `LevelUp.Bifrost.Identity.Abstractions`
  flows transitively from the `LevelUp.Bifrost` core metapackage —
  consumers that already reference `LevelUp.Bifrost` need no
  additional `PackageReference`. The dependency is routed through the
  core (not through `LevelUp.Bifrost.Generators`) because the
  generator package is marked `<DevelopmentDependency>true</DevelopmentDependency>`,
  which causes NuGet to suppress transitive flow from that package. A
  CI consumer-build probe (`scripts/verify-generator-consumer-build.sh`,
  wired into the `pack-verify` job) guards against regression of this
  packaging contract.
- **Consumers register** the Wolverine header-propagation policy in
  their `UseWolverine` block to enable cross-message workflow-identity
  propagation:
  ```csharp
  opts.Policies.PropagateIncomingHeaderToOutgoing(
      BifrostHeaders.WorkflowIdentity);
  ```
  `BifrostHeaders.AgentIdentity` is per-message-derived and is NOT
  propagated — each handler stamps its own.
- The basileus SPIFFE adapter (lvlup-sw/basileus PR #184) is the
  reference `IAgentIdentityProvider` implementation. See
  `docs/coordination/2026-05-16-basileus-handoff.md` for the
  cross-repo handoff.

## [2.6.0] - 2026-05-17

### Ontology 2.6.0 — Hybrid Retrieval Seams (DR-1/DR-2/DR-3, #56/#57/#58, milestone #47)

#### Added

- **`IKeywordSearchProvider`** seam (PR-A) — extension point for sparse / BM25
  keyword search. Includes `KeywordSearchRequest`, `KeywordSearchResult`,
  `KeywordSearchException`. Bifrost defines the contract and provides no
  default DI registration; consumers register an implementation in their
  composition root.
- **`RankFusion`** static utilities (PR-B) — `RankFusion.Reciprocal` (weighted
  Cormack 2009 RRF, bit-identical to the original paper when weights = null)
  and `RankFusion.DistributionBased` (Qdrant 2024 DBSF). DBSF matches
  `qdrant_client.hybrid.fusion.distribution_based_score_fusion`
  (qdrant-client 1.12.1) within `1e-9` on non-degenerate inputs; single-element
  and zero-variance lists use the documented Bifrost 0.5-convention
  extension because qdrant raises `ZeroDivisionError` in those cases. A
  `dbsf-parity-guard` CI job (`.github/workflows/ci.yml`) mechanically rejects
  oracle drift on every PR. See issue #79 for the 2026-05-16 reconciliation
  that corrected an earlier overclaimed "parity ≤ 1e-9" wording.
  Supporting records: `RankedCandidate`, `ScoredCandidate`, `FusedResult`.
- **`HybridQueryOptions`** + **`FusionMethod`** enum (PR-C) — additive optional
  per-call configuration for `OntologyQueryTool.QueryAsync`.
- **`HybridQueryOptions.Validate()`** (PR-C) — public validation method invoked at
  `QueryAsync` entry. Throws `ArgumentOutOfRangeException` for a negative
  `SparseTopK` / `DenseTopK`, a non-positive `RrfK`, or an undefined `FusionMethod`;
  throws `ArgumentException` for `SourceWeights` with length ≠ 2 or a negative weight.
- **`HybridMeta`** typed sub-record (PR-C) — attached to `ResponseMeta.Hybrid`
  whenever the hybrid path was engaged. Omitted from JSON when null, preserving
  byte-for-byte 2.5.0 `_meta` snapshots.

#### Changed

- **`OntologyQueryTool` constructor** — gains optional
  `IKeywordSearchProvider? keywordProvider = null` as the last parameter. The
  4-arg 2.5.0 ctor remains source-compatible.
- **`OntologyQueryTool.QueryAsync`** — gains optional
  `HybridQueryOptions? hybridOptions = null` immediately before
  `CancellationToken ct`. Null preserves byte-identical 2.5.0 behavior
  (DIM-3 hard backward-compat gate).
- **`ResponseMeta`** — gains optional `HybridMeta? Hybrid { get; init; }`
  serialized as absent when null.

#### Migration

- **No migration required for 2.5.0 callers.** Every existing call site of
  `OntologyQueryTool.QueryAsync` continues to compile and produce
  byte-identical results without any changes. Hybrid retrieval is opt-in via
  the new `hybridOptions` parameter and requires consumers to register an
  `IKeywordSearchProvider` in DI; without one, supplying `hybridOptions`
  degrades automatically to dense-only with `HybridMeta { Hybrid = false,
  Degraded = "no-keyword-provider" }`, emitting a single warn-once log so
  operators can discover the missing DI registration.

## [1.1.1] - 2026-01-19

### Added

- **Sample Applications** — Three complete sample applications demonstrating core patterns:
  - AgenticCoder: TDD coding workflow with Plan → Code → Test → Iterate loop
  - ContentPipeline: Draft → Review → Approve → Publish with human-in-the-loop
  - MultiModelRouter: Thompson Sampling agent selection with learning feedback
- **Learning Paths** — Structured documentation paths for different experience levels
- **Educational Content** — Pattern documentation transformed into tutorials with exercises

### Fixed

- **RouterState Attribute** — Add missing `[WorkflowState]` attribute to MultiModelRouter sample
- **Documentation Build** — Escape generic type syntax (`SpanOwner<string>`) in markdown tables to fix VitePress build
- **CI Workflows** — Upgrade git-cliff-action from v3 to v4 (Debian Buster EOL)

## [1.1.0] - 2026-01-18

### Added

- **Benchmark Infrastructure** — New `Bifrost.Benchmarks` project with BenchmarkDotNet, 53 benchmark classes covering all subsystems, and CI workflow for regression detection (#10)
- **BitFaster Cache Option** — Optional ConcurrentLru backend for StepExecutionLedger via configuration (#11)
- **Large-Scale Benchmarks** — 10K document and 500 candidate benchmark scenarios (#11)

### Changed

- **MemoryPack Serialization** — Replace System.Text.Json with MemoryPack for ledger hashing and cache operations (3-6x speedup) (#11)
- **ValueTask Migration** — IBeliefStore and IArtifactStore interfaces now return `ValueTask<T>` for zero-allocation sync paths (#11)
- **SpanOwner Pooling** — Use CommunityToolkit.HighPerformance SpanOwner in LoopDetector for temporary array pooling (#11)

### Performance

- **Thompson Sampling** — Parallel belief fetching with `Task.WhenAll()`, secondary indices for O(1) lookups (#9)
- **Loop Detection** — Early exit skipping expensive semantic similarity, ordinal string comparison (#9)
- **Budget & Ledgers** — Lazy scarcity caching, pre-allocated list capacities, stackalloc in BudgetGuard (#9, #11)
- **Source Generators** — WellKnownTypes metadata caching, HashSet for O(1) contains checks (#9)
- **Allocation Fixes** — Pre-sized lists in TaskLedger, HashSet indices in BeliefStore (#11)

## [1.0.0] - 2025-01-05

### Initial Public Release

First stable release of the Bifrost library for building production-grade agentic workflows.

### Packages

- **Bifrost** - Core DSL, abstractions, and Thompson Sampling types
- **Bifrost.Generators** - Roslyn source generators for saga/event generation
- **Bifrost.Infrastructure** - Infrastructure implementations (belief stores, selectors)
- **Bifrost.Agents** - Agent-specific integrations (MAF, Semantic Kernel)
- **Bifrost.Rag** - RAG integration with vector search adapters

### Features

#### Fluent DSL
- `Workflow<TState>.Create()` entry point
- `StartWith<T>()`, `Then<T>()`, `Finally<T>()` for linear flow
- `Branch()` for conditional routing with pattern matching
- `Fork()` / `Join<T>()` for parallel execution
- `RepeatUntil()` for iterative loops with exit conditions
- `AwaitApproval<T>()` for human-in-the-loop workflows
- `Compensate<T>()` for rollback handlers
- `OnFailure()` for error handling

#### Source Generators
- Phase enumeration generation
- Wolverine saga class generation with handlers
- Command and event type generation
- State reducer generation (`[Append]`, `[Merge]` attributes)
- Transition table generation for validation
- DI extension method generation
- Mermaid diagram generation for visualization

#### Thompson Sampling Agent Selection
- `IAgentSelector` interface for agent selection
- Contextual multi-armed bandit with Beta priors
- 7 task categories: Analysis, Coding, Research, Writing, Data, Integration, General
- `ITaskFeatureExtractor` for category classification
- `IBeliefStore` for persistence of agent beliefs

#### Loop Detection
- Exact repetition detection in sliding window
- Semantic repetition via cosine similarity
- Oscillation pattern detection (A-B-A-B)
- No-progress detection

#### Budget Guard
- Step count limits
- Token usage tracking
- Wall time enforcement
- Scarcity-based action scoring

#### Compiler Diagnostics
- AGWF001: Empty workflow name
- AGWF002: No steps found
- AGWF003: Duplicate step name
- AGWF004: Invalid namespace
- AGWF009: Missing StartWith
- AGWF010: Missing Finally
- AGWF012: Fork without Join
- AGWF014: Loop without body
- AGSR001: Invalid reducer attribute usage
- AGSR002: No reducers found

### Infrastructure

- Wolverine saga integration for durable state
- Marten event sourcing for audit trails
- PostgreSQL persistence
- Transactional outbox pattern
- Time-travel debugging via event replay

[Unreleased]: https://github.com/lvlup-sw/bifrost/compare/v4.2.0-rc.2...HEAD
[4.2.0-rc.2]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.2.0-rc.2
[4.2.0-rc.1]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.2.0-rc.1
[4.1.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0
[4.1.0-rc.8]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.8
[4.1.0-rc.7]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.7
[4.1.0-rc.6]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.6
[4.1.0-rc.5]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.5
[4.1.0-rc.4]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.4
[4.1.0-rc.3]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.3
[4.1.0-rc.2]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.2
[4.1.0-rc.1]: https://github.com/lvlup-sw/bifrost/releases/tag/v4.1.0-rc.1
[2.9.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v2.9.0
[2.8.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v2.8.0
[2.7.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v2.7.0
[2.7.0-preview.1]: https://github.com/lvlup-sw/bifrost/releases/tag/v2.7.0-preview.1
[2.6.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v2.6.0
[1.1.1]: https://github.com/lvlup-sw/bifrost/releases/tag/v1.1.1
[1.1.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v1.1.0
[1.0.0]: https://github.com/lvlup-sw/bifrost/releases/tag/v1.0.0
