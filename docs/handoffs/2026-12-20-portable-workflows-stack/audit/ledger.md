## 1. Slot lane and step lane group commit (finishes+starts, hand-offs) => at-risk-needs-change
MECH A leader drains up to 128 distinct runs per flush and sends one PL/pgSQL call for each lane. Hand-offs wait for a large start flush (round coupling). Exact retry and carrier cases split off from the hot call.
EV src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Lanes.cs:157 (128); WorkflowKernel.Handoffs.cs:51-124,284-313; WorkflowKernel.Slots.cs:295-519; WorkflowKernel.cs:155-158. T2: 133 advance_leases_v1 calls (1.314 ms mean) and 133 hand_off_lease_v1 calls (0.760 ms) for 2,048 runs (docs/architecture/benchmarks/2026-12-14-t2-kernel-certification.md section 3).
GATE G-WFE-STMT: <= 0.20 top-level statements/run. Latest 0.1805 (2026-12-16-v42-pure-sql-kernel-benchmark.md section 2). It is checked only in benchmark sessions. I found no CI test that asserts it.
THREAT The margin is 0.0195 statement/run, about 40 statements in a 2,048-run cell. The 528 design budgets background statements at under 0.02/run (docs/designs/2026-12-11-embedded-workflows-on-the-shared-kernel.md, 'Gate arithmetic'). A separate run-ready claim function (T-005), an owner, pointer or retired-flag query for each start (DR-9), or a snapshot read on a job finish would each break it.
RULE A same-pool step and a finish make exactly one lane call and no other statement. No per-start query for the owner, pointer, retired flag or catalog revision: check ownership at registration and activation, resolve from the cache, and read the stored run only when the insert reports a conflict. No snapshot read on a job outcome.

## 2. Wait-input lane added to the kernel (fourth lane) => enhanced
MECH Today the continuation lane batches by CAS, is used only by the server, has no pacing call, and commits with BEGIN+lock, update, COMMIT when a lease fence is present. Dispatch goes out after the commit.
EV WorkflowKernel.Continuations.cs:54-129 (Task.Yield below 8), 183-247 (transaction), 257-277 (dispatch after commit). Only caller: src/Bifrost.Server/ServerWorkflowRuntime.cs:2833.
GATE none for statements per wait input
THREAT DR-7 batches the apply call but describes the snapshot read for one run. Under load that gives one unbatched read for each approval. Returning program bytes for each item can repeat a program up to 128 times in one answer.
RULE Batch both halves: the snapshot read takes arrays of run keys through the same lane. Return program bytes once for each distinct digest, and pass only the digests of the items in the batch. Keep a byte cap on each batch. A wait input costs 2 exchanges and less than 1 statement under load.

## 3. Lane pacing and low-depth bypass => enhanced
MECH A lane flushes when its queue is quiet for 50 us, full, or after 1,000 us. At low depth it flushes at once. The depth test adds up active leases and the queued items of all three lanes. In-process starts wait up to 400 us for a batch like the last one.
EV WorkflowKernel.cs:142-145; WorkflowKernel.Slots.cs:46-101 (three locks in sequence), 112-187; EmbeddedWorkflowKernelService.cs:2759; ServerWorkflowRuntime.Kernel.cs:58-73.
GATE emb:64 and srv:64 benchmark cells: 2,415.1 and 1,860.5 runs/s on T2 at v4.1.0. No CI test.
THREAT A fourth lane adds a fourth lock to a test that runs on every Task.Yield. If the new lane is not counted, low-depth hosts pace when they should not.
RULE Replace the lock chain by one atomic depth counter that all four lanes update. The wait-input lane takes part in the depth test and has the same quiet and cap rules.

## 4. One-exchange same-pool hand-off with inline lease rotation => preserved
MECH hand_off_lease_v1 locks by primary key, checks lease, revision and generation, rotates the lease in place, updates the run and inserts one checkpoint in one implicit transaction. It touches no queue, slot, pool or intent row. The worker keeps its slot and continues with the returned payload.
EV src/Bifrost.Schema/Workflow/Migrations/20261204000003_IndexPinnedWorkflowRunPlans.cs:289-476; EmbeddedWorkflowKernelService.cs:1974-1993; ServerWorkflowRuntime.cs:1617-1632.
GATE FusedWorkflowExecutionWithPeriodicRecoverySweeps... (BifrostServerTests.cs:1932) covers WAL, HOT and scans. No exchange count test.
THREAT DR-8 puts the compensation entry into this function. Extra CTEs inside the hot statement run on each flush, even when empty, and change its one generic plan.
RULE Do not edit the hot statement. Add the ledger insert as a second statement, guarded by IF cardinality(ledger array) > 0, that finds its run by the new lease id and revision. It uses ON CONFLICT DO NOTHING, so one row cannot fail the other 127. The hand-off never reads or writes workflow_queue. An external compensation-evidence lookup (CompositionAndCompensation.cs:2461-2485) stays outside and before the call, so such a job costs 2 exchanges, not 1.

## 5. advance_leases: finish and start in one call, with net pool counters => preserved
MECH One call finishes runs, frees slots, admits starts into the freed places, then writes the pool and tenant counters once with the net change. The pool row lock is taken only before starts and the counter update is last.
EV 20261204000004_KernelTimedWaits.cs:44 (44 parameters), 284-290 (pool lock), 733-773 (net change). Parameter $25 (visited nodes) is sent but no longer read: lines 323-331 and 427-434 skip it, and the host fills it with empty strings (WorkflowKernel.Slots.cs:906,937).
GATE TwoHostsOnAFullPoolKeepTheCountersEqualToCarriersPlusSlotsAndNeverPassTheCap (BifrostServerTests.cs:1192)
THREAT Child settlement, the ledger entry and format add arrays. Each array is built, bound and parsed on every flush. PostgreSQL allows 100 function arguments by default (known limit, not opened here), so 44 plus about 8 fits, but per-flush CPU grows. New work between the pool lock and the counter update lengthens the hottest lock.
RULE Replace the function in place; do not keep v1 and v2. Remove $25. Put settlement and ledger work after the finish statement and before the pool lock, as guarded statements over the returned ordinals. Nothing new runs while the pool row is locked. Combine ledger and settlement inputs in as few arrays as possible.

## 6. Child and fork-arm settlement => enhanced
MECH Today the child commits in the lane. A second transaction then locks link or barrier and parent, parses and rewrites all arm states, evaluates in .NET and advances the parent.
EV EmbeddedWorkflowKernelService.cs:2132-2160; EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs:2084-2175 (reads arm_states, changes one arm, writes the whole JSON), 1534 (terminal_state copy on the link).
GATE none
THREAT (a) Set-based SQL that updates one barrier from several arm rows in one batch applies only one of them, so the arm count goes wrong. (b) Rewriting arm_states for each arm makes WAL grow with the square of the arm count times the state size. Moving it into the lane would also hold the group commit longer.
RULE Aggregate by barrier inside the batch, then decrement once. Record only the arm outcome, in a small row for each arm. The arm's final checkpoint already holds its state, and the parent snapshot reads it from there. Do not copy state to the link or barrier. The parent then plans with no lock held.

## 7. Cross-pool hand-off with direct admission => at-risk-needs-change
MECH One transaction locks both pool rows in name order, frees the source slot and admits the run into the target pool when it has room. The same worker continues with no claim.
EV EmbeddedWorkflowKernelService.cs:2205-2330 (SQL), 2350-2461 (lock, hand-off, COMMIT: 3 exchanges; not batched), 1932-1972.
GATE KernelThreePoolPipelineEnforcesPerPoolTenantCapsReleasesSourceSlotsAndMatchesParity (WorkflowCoordinatorTests.KernelMultiPoolAndControl.cs:251) covers behavior only.
THREAT DR-8 and DR-15 describe this as 'state, slot release, queue row' and then a claim. That removes the direct admission and adds a queue insert, a delete, a wake and a claim to each cross-pool step. It is a regression against the present code.
RULE Keep direct admission. Make it one batched function that locks pool rows in COLLATE "C" order, admits when the host reserved a slot and the target has room, and queues otherwise. Use it for embedded and multi-pool server hosts. Budget: 1 exchange with room, 1 plus a claim when full.

## 8. Direct lease on sleep wake => at-risk-needs-change
MECH advance_waiting_run_v1 moves a due sleep to its next step and grants the lease in the same commit if the pool has room.
EV 20261204000005_KernelSignalsAndApprovals.cs:140-260; EmbeddedWorkflowKernelService.cs:1109-1168.
GATE KernelSleepRecoversAcrossHostShutdownAndWakesOnSecondHost (WorkflowCoordinatorTests.KernelTimedWaits.cs:213), behavior only
THREAT DR-7 rule 8 says the apply function 'never grants a lease'. If timers move to it, each sleep wake gains a queue row and a claim. Today approvals already pay for this: queue row, then sweep (SignalsAndApprovals.cs:650-678, 2151-2155).
RULE One wake function for timers, approvals, signals and parents. It may admit, under the documented pool-before-run exception, when the host passes a reserved slot. Without a reserved slot it only enqueues. This keeps sleeps and improves approvals and signals.

## 9. Queue row and run-ready wake => at-risk-needs-change
MECH workflow_queue has one row per run. Immediate rows (not_before NULL) and due rows have separate partial indexes. Admission checks with NOT EXISTS that no queued work waits, while it holds the pool lock.
EV 20261204000004_KernelTimedWaits.cs:26-32, 301-303; claim_due_waits_v1 filters kinds 2,4,5 (20261204000005:1028-1048); each timed sweep is claim due, claim queued, read horizon (EmbeddedWorkflowKernelService.cs:951-1066).
GATE none on queue scans
THREAT queue_kind is not in an index. Kind 6 rows with not_before NULL would lie in the index that admission and claims scan, and be skipped one by one under the pool lock. A new claim function adds one statement to each sweep. An update of not_before is never HOT, because two partial indexes use it.
RULE Store a run-ready row with not_before = now, so it lies in the due index. Add kind 6 to the existing due-wait claim: no new claim function and no new poll. Recompute the queue row only in wait functions, and write it only when its value changes. The hand-off and direct start paths do not touch it.

## 10. Carrier elision => enhanced
MECH A fused run holds its lease on workflow_run and its place in workflow_slot. It writes no allocator intent row. Only an effect permit turns it into a carrier.
EV WorkflowKernel.Functions.cs:24-28, 85-91; 528 design 'Start-latency round': the intent row rules were the largest single cost.
GATE ThreeStepFusedWorkflowWritesNoIntentRow... (BifrostServerTests.cs:1042)
THREAT A continuation that misses the lane goes through the allocator: the CAS lane dispatches with BuildAllocation (WorkflowKernel.Continuations.cs:257-277). A portable server run that uses that path for approvals or failures creates an intent row.
RULE Portable runs never call the allocator for a successor. Every successor enters through kernel functions, and the test asserts zero intent rows for a portable run without permits. materialize_carrier keeps clearing the run lease, so the lane fence still catches permits.

## 11. HOT updates, fillfactor 32 and compact rows => preserved
MECH workflow_run has no state and no index on changing columns, so each step is a HOT update. State is written once for each revision in workflow_checkpoint.
EV 20261204000001_WorkflowKernel.cs:74,101; 20261204000002_CompactKernelRows.cs:61-67; T2: 6,144 of 6,144 updates HOT.
GATE HOT ratio >= 0.99 and 0 sequential scans (BifrostServerTests.cs:2221-2222); G-WFS-WAL <= 5,400 B/run, also asserted in the test at :2229. Latest 4,248.5 B (local) and 4,279.0 B (T2 v4.1.0). Embedded writes 4,525.8 B and has no gate.
THREAT A format column on workflow_run is about 2 bytes per row version (estimate). An index, CHECK, foreign key or trigger on it would cost more: CHECK text was 5% of store CPU in the 528 profile. A column added to workflow_checkpoint is paid 4 times in a 3-step run.
RULE The format is one smallint on workflow_run, written at start, with no index, CHECK, foreign key or trigger. No new column on workflow_checkpoint unless it removes another write. Digest checks stay on portable_program only.

## 12. Index-pinned plans and planner pins => preserved
MECH Kernel functions set enable_seqscan and jit off. The batch functions also force a generic plan. They lock by ordered primary-key probes and update by ctid.
EV 20261204000003_IndexPinnedWorkflowRunPlans.cs:288-347; claim and wait functions have no force_generic_plan (20261204000005:1008-1011); PlannerPinnedCommand.cs:16-21.
GATE PostgresAllocatorTests.GenericPlans and PlanStability cover allocator functions. Kernel functions have only the workflow_run sequential scan count.
THREAT New snapshot, apply and registration functions written as plain joins can choose a scan when statistics are sparse. Raw SQL on a NoResetOnClose pool needs an extra pin statement. Many new SQL texts also compete for the 64 auto-prepared statements of a connection (DurableWorkflowRegistration.cs:30).
RULE Every new function is plpgsql (not LANGUAGE sql), sets the two planner options, uses the LATERAL probe shape, and sets force_generic_plan when it takes arrays. Lock in one statement and read in the next. No kernel SQL text remains in host code on a hot path.

## 13. Program-format filter in claim functions => preserved
MECH Claims lock candidate queue rows first, then validate against the run. They delete every locked row that did not validate.
EV claim_queued_leases_v2: 20261204000004_KernelTimedWaits.cs:1177-1239; claim_due_waits_v1: 20261204000005:1095-1118.
GATE none
THREAT T-051 adds formats to four new claim functions. A filter in the validation step would make an unsupported host delete the queue row of a run that another host can run. A filter in the candidate step adds work to each candidate and can make rows pile up at the head of the index.
RULE Add no format filter in v4.2.0. The cutover is paused, every v4.2.0 host supports all formats, and the stored minimum host version already excludes older hosts. This removes four versioned functions. If a later format needs a filter, it belongs in the candidate step only.

## 14. Resident payload and parsed state => preserved
MECH The next step receives its typed payload and parsed state from memory, so a hand-off reads nothing from PostgreSQL and does not parse its state again.
EV EmbeddedKernelStepPayload.State (EmbeddedWorkflowKernelService.cs:28-41), 1988-1993; server ring (ServerWorkflowRuntime.cs:3291-3323); DurableCoordinator.Kernel.cs:1166-1180.
GATE none direct. The exchange count and worker CPU would show a loss.
THREAT If the server stops sending state to workers by dropping the continuation context, it also drops its own copy: CurrentState lives in that wire object (ServerWorkflowRuntime.Kernel.cs:297-308). Each step would then need a state read. 'Parsed once, written once' also needs a parse after each update if only bytes are kept.
RULE Hold the parsed base state, its overlay, loop counters and the compiled plan in a host-only field of the resident payload, apart from any wire type. A hand-off does not parse the state again. Parse only after a claim or a snapshot read.

## 15. Slot accounting => preserved
MECH Atomic in-process reservation plus one workflow_slot row per place. Freed places go to starts in the same flush, and unused reservations fill from the queue on the same connection.
EV DirectStepExecutionHub.cs:33-75; WorkflowKernel.Slots.cs:425-433, 972-978, 1398-1434.
GATE TwoHostsOnAFullPool... (BifrostServerTests.cs:1192); TwoStartLanesWithQueuedReleasesNeverExceedThePoolCapacity (WorkflowCoordinatorTests.CarrierLifecycle.cs:491)
THREAT A suspended run (DR-5), a wait registration and abandon must free the slot in their own commit. A separate release_slot call, as in SignalsAndApprovals.cs:566-577, adds an exchange and a pool lock.
RULE Each function that takes a run out of Running frees its slot and lowers the counters in the same call, with the counter update last. The host releases its local reservation only after the commit.

## 16. Wake elision and wake timer => preserved
MECH Counters of possible queued and timed waits let a busy host skip claims. One local timer is armed for the earliest deadline, and notifications are coalesced.
EV WorkflowKernel.Recovery.cs:14-45; EmbeddedWorkflowKernelService.cs:951, 1415-1428, 2806-2847; PostgresWakeNotifier.cs:151-153; renewal sends nothing when no lease is active (:2557-2563).
GATE PostgresWakeNotifierCoalescesConcurrentNotifies... (DurableFusionOptimizationTests.cs:408); ContinuousShardedDispatcherParksEmptyShardsWithoutGrantCommitsAndWakesOnNotify (allocator)
THREAT A repair scan, an emission relay or a parent-ready poll on a fixed interval adds background statements to every host and uses the 0.02/run budget. HasPotentialQueuedWaiters also turns off the low-depth bypass (WorkflowKernel.Slots.cs:60), so a counter that stays high slows small loads.
RULE Relay, parent and run-ready work raises the existing counters and uses the existing timer and notifier. The one-time repair runs in the migration or at startup, not on a timer. An idle host sends no extra statement.

## 17. Server: worker continuation fused into the commit => enhanced
MECH The worker returns the next state and dispatch with its result. The server commits it with one lane call, with no bindings call.
EV ServerWorkflowRuntime.cs:1517, 1606-1664; HttpStepExecutor.cs:1813-1818; batched remote evaluation in HttpRemoteContinuationBindings.cs:287-322.
GATE FusedStepSessionCompletesThreeStepWorkflowInOneHttp2SessionWithZeroBindingEvaluateHops (ServerFusedStepSessionAndZeroHopStartTests.cs:33); G-WFS >= 2.31x the old server: 2.301x at certification, and not reported in the latest record
THREAT None for PostgreSQL: planning in process sits between the reply and the enqueue, so a portable same-pool step still takes exactly one exchange. The fallback is the risk: ApplyWorkflowStepOutcomeAsync makes 3 reads, 1 HTTP call and a fenced CAS transaction (ServerWorkflowRuntime.cs:2443-2533), and runs for every failed outcome today.
RULE The server plans every portable outcome (success, failure, cancel, review) from resident state and sends it to the hand-off, finish or wait function. Portable runs never enter ApplyWorkflowStepOutcomeAsync or the effect-permit pre-read before a sleep (:1666-1669); the lease fence covers permits. Legacy pinned runs keep fusion and batched evaluation.

## 18. Server: duplex step sessions => at-risk-needs-change
MECH One HTTP/2 stream carries all steps of a run, and idle streams return to a pool of up to 128 for each endpoint. A continue line is short, because the worker already holds state and request.
EV HttpStepExecutor.cs:48, 133-151, 792-835, 1093-1119. keepOpen is true only when the worker sent a speculative continuation with a dispatch (:1826-1828). The SDK rejects a continue without one (BifrostHandlerSdkRegistration.cs:781-795, 1111-1114). A change of deployment disposes the stream and does not pool it (ServerWorkflowRuntime.cs:1442-1449).
GATE OpenedSessionCount = 1 and ContinuedSessionStepCount = 2 (ServerFusedStepSessionAndZeroHopStartTests.cs:57-58); reuse counts at :393-395
THREAT Ignoring the worker continuation ends the fused session after every step. Without the reusable-session capability each step opens a new stream. DR-13 says that the TypeScript worker advertises no step sessions, and mixed-language runs change deployment at each step.
RULE Portable steps use the reusable session with a full execute command and no continuation context. Return a stream to its endpoint pool on a deployment change. The TypeScript worker must implement execute-only reusable sessions (not continue or binding evaluation). Portable frames then carry no state in either direction.

## 19. Mutual TLS and HMAC with sessions => preserved
MECH The client certificate is checked once when a session opens. HMAC signs whole request bodies, so it cannot sign an open stream.
EV BifrostHandlerSdkRegistration.cs:706-723 (a signing key gives 400 for sessions; a certificate is checked and allowed), 628; BifrostServerRegistration.cs:1211-1232.
GATE none. The recorded baselines ran without transport security.
THREAT Single-tenant HMAC servers lose sessions and pay one request per step plus a hash of the whole body. A pooled stream can also outlive a revoked certificate or a removed allowlist entry.
RULE State that mutual TLS is the fast secured path and HMAC the slow one. Check the address allowlist when a session opens, not on every step. Give pooled streams a maximum age, and drain them on a certificate or allowlist change. Measure a mutual TLS arm.

## 20. Zero-hop start => enhanced
MECH The server builds the first dispatch from a registered descriptor (JSON Pointer or constant), so a start needs no worker call.
EV HttpRemoteContinuationBindings.cs:148-219; ServerWorkflowRuntime.cs:708-754. It works only when the entry is a dispatch with pointer or constant input; other starts call the worker.
GATE SentBatchCount = 0 for a batch of 4 starts (ServerFusedStepSessionAndZeroHopStartTests.cs:93-109)
THREAT The start path gains a program lookup, owner check, retired check and tenant selector. Any of these as a query breaks the one-call start.
RULE Every portable start is zero-hop, with any entry node, in process. A warm start makes one lane call. Owner and retired checks use the cached catalog.

## 21. Deployment and response caches => at-risk-needs-change
MECH Routing data stays in memory while the listener is connected and its epoch is unchanged. A small pool falls back to a 100 ms lifetime and a fingerprint query. Request bodies and JSON writers are pooled.
EV ServerDeploymentRegistry.cs:155-158, 702-709, 1790-1823; HttpStepExecutor.cs:1180-1221.
GATE Fingerprint queries <= 5% of runs (BifrostServerTests.cs:2217-2228); steady batch <= 2 queries (ServerDeploymentRegistryTests.cs:455-557)
THREAT T-060 requires that a change on replica A resolves on replica B 'at its next request'. A notification is asynchronous, so this needs a query on each request and contradicts 'no queries on the hot path'.
RULE The criterion is: replica B uses the change at its first request after the notification arrives, or within 100 ms without a listener. The database fence protects correctness in the gap. One epoch covers deployments, programs, pointers and owners.

## 22. Activation and compile caches; asynchronous resolver => preserved
MECH Activations are in frozen dictionaries with a ready planner for each workflow. A warm lookup allocates nothing. Bindings pass through a thread-static scope, so planning must stay on one thread.
EV DurableActivationExecutionCache.cs:134-202; WorkflowActivation.cs:124-149. WorkflowActivationStore.cs:88-91 shows the pattern to avoid: ConcurrentDictionary.Count and Clear on each step.
GATE StickyActivationExecutionCacheResolvesWarmPlansWithZeroAllocation... asserts 0 B (DurableFusionOptimizationTests.cs:45,121)
THREAT T-048 makes resolution asynchronous for claims, waits and steps. An async method allocates or yields on each step, and an await inside Plan loses the thread-static scope. Published programs are dynamic, so a frozen catalog cannot hold them.
RULE Resolve once when a grant or snapshot arrives, and keep the compiled plan in the resident payload. The resolver has a synchronous TryGet that allocates 0 B; only a miss awaits. Plan is synchronous and pure. The program cache keeps an atomic byte counter, evicts entry by entry, never evicts a plan in use, and compiles once for concurrent misses.

## 23. Planner walk and expression evaluation (generated delegates, tree, flat plan) => enhanced
MECH Every function position goes through Invoke(JsonElement args). Generated code deserializes the state to a CLR type and serializes the result for each call. Node lookup is string-keyed in an immutable dictionary.
EV ServiceDeclarationPipeline.Bindings.cs:488-517; DurableCoordinator.cs:725-778; WorkflowTransitionTable.cs:66-69. Probe flat-probe (net10.0, i9-13900K, medians of two runs, state already parsed). GUARD, 1 KiB then 16 KiB: (a) generated 3.2 us/4,544 B, 39-42 us/53,280 B; (b) tree 51-54 ns/32 B at both sizes; (c) flat 37-39 ns/0 B, 10 ns once decoded. ONE-FIELD UPDATE: (a) 5.1-5.7 us/6,664 B, 63-67 us/91,800 B; (b) 3.5 us/7,536 B, 42 us/70,096 B; (c) 21 ns/0 B in the overlay, 42 ns or 90-115 ns wit
GATE none for bindings. PERFORMANCE.md 'Concurrent workflows (100)' 17.4K/s does not use generated bindings on this path as far as I checked.
THREAT The design defers the flat plan (DR-4, O-3, T-072) and plans a tree behind the JsonElement seam. The tree is fast for guards but makes a new state for each update, so cost and bytes grow with node count. DR-4's own rule forbids that.
RULE YES: a flat, pre-resolved plan over one parse gives the gains of the bytecode proposal without rescanning raw bytes. Allocation does not grow with node count (2,144 B at 1 KiB for 1, 6 and 100 nodes). What remains is the parse and the final string. Build it now as the only evaluator: node array with integer targets, slots with UTF-8 paths, postfix expression arrays, overlay, splice write. Remove T-072 and the tree. Cut the expression limits to match. Probe limits: one integer update, one string comparison, one machine, no nested or array operators.

## 24. Result and payload validation => preserved
MECH Embedded hosts already check each result: duplicate keys, typed reader, then canonical or raw SHA-256 when a reference exists. The server hashes and size-checks each returned state.
EV EmbeddedWorkflowKernelService.cs:1832-1858; CanonicalJsonDigest.cs:106-155 (allocates a string for each name and value); ServerWorkflowRuntime.cs:2114-2150.
GATE EnsureUniqueElementPropertiesAndVerifiedResultCacheEnforce... (DurableFusionOptimizationTests.cs:240), correctness only
THREAT Schema validation, duplicate check, jsonb check and size check as separate walks cost up to four passes over each result. For wait inputs this becomes a hot path. The pre-check in SQL adds a fifth for each item.
RULE One host pass does duplicates, closed schema, NUL, exponent and size bounds. It allocates nothing for a valid document and replaces the typed reader for portable jobs. Keep pg_input_is_valid in SQL only for wait inputs. On the server this replaces the state hash, because state no longer comes back from the worker.

## 25. Busy results without lock waits => at-risk-needs-change
MECH Today a lane waits for the row lock, so a short conflict resolves by itself. Nothing sets a lock timeout.
EV WorkflowKernel.Lanes.cs:195-210 (FOR NO KEY UPDATE, no SKIP LOCKED). T2 lane calls hold run locks for about 0.76 to 1.31 ms.
GATE none
THREAT A signal to a running run often meets a lane flush that holds the lock for about 1 ms. Busy then returns at once, and an immediate retry adds statements. Counting it as a lost race would give callers errors under normal load.
RULE A Busy item goes back into the next flush of the lane with its proposal, with no new read and no new evaluation. It is not a lost race. It has a time limit (start at 50 ms, to be measured), after which rule 10 applies. Order retries by run so that one held lock does not cause repeated calls.

## 26. History derived from stored facts => enhanced
MECH Kernel runs without recorded history derive entries from checkpoints. Recorded history costs an advisory lock and an insert for each event.
EV WorkflowHistory.cs:74-107; AppendKernelHistoryInTxAsync calls in SignalsAndApprovals.cs:425-443, 491-509.
GATE none
THREAT Checkpoints hold no outcome kind, so a complete history tempts a new column that each step pays for. A reader that joins checkpoint, visit, link and receipt rows may load every state document.
RULE Portable runs write no history row. Derive outcomes from the node reached and from attempt, visit, link and receipt rows. If one fact is missing, store it only on the exceptional row. The history reader does not select state_envelope and uses the (run_id, revision) key.

## 27. Timed benchmark gates => at-risk-needs-change
MECH ab.py runs interleaved arms. G-WFE compares with the document path or an old commit.
EV Latest: G-WFE 5.039x (3,988.5 against 791.5 runs/s, UseWorkflowKernel=false arm). T2 v4.1.0: embedded 5,371.1 (2,048) and 5,813.8 (20,000) runs/s; server 4,615.7 and 5,166.4. The local server rounds spread from 3,711 to 4,478. The records call commit e9d5dd90 'v4.2.0'; no such local tag exists, and the name collides with this release.
GATE G-WFE >= 4.65x; G-WFE-STMT <= 0.20; G-WFS >= 2.31x, spread <= 1.45x; G-WFS-WAL <= 5,400 B; PERFORMANCE.md HTTP/2 and embedded > 2,500/s acceptance
THREAT If the document path is removed or slowed, the G-WFE ratio loses its denominator or rises with no real gain. Numbers from the local i9 and the T2 VM cannot be compared.
RULE Compare v4.2.0 with the v4.1.0 tag and the #607 head on the same VM: at least 97% throughput and at most 10% more p99 and CPU. Keep the absolute statement and WAL gates. Rename the old 'v4.2.0' label to its commit.

# FOLDIN
- WS-3: dense compiled node array with integer targets and cached fork plans, as the one flat plan that the shared planner walks | PR 07 moves every graph walk and PR 08 writes the evaluator. A string-keyed planner first and a dense one later would rewrite the same code twice. Keep it out of the netstandard2.0 analyzer build. | src/Bifrost/Services/Compilation/WorkflowTransitionTable.cs, src/Bifrost/Execution/Continuation/ContinuationPlanner.cs, src/Bifrost.Durable/Workflow/DurableCoordinator.cs, DurableCoordinator.Kernel.cs, src/Bifrost/Execution/Portable/ | Probe, six pure nodes: 25-26 us/36 KB (generated) and 11 us/25 KB (tree) to 0.2 us/2.1 KB at 1 KiB; 310-332 us/468 KB and 128-131 us/243 KB to 1.6-1.7 us/33 KB at 16 KiB. End-to-end gain not measured.
- WS-3: remove clones, one-element argument arrays and the immutable loop map from LocalWorkflowRunner | The runner's own walk (LocalWorkflowRunner.cs:571-606) disappears when it uses the shared planner. | src/Bifrost/Execution/LocalWorkflowRunner.cs | not measured (epic 616 states 2x to 3x local throughput for the whole work stream, without a measurement)
- WS-3: constant true/false elements, JsonTypeInfo resolved once and a direct boolean guard path in generated bindings | The generator output changes for DR-6, and the golden files should change once. Legacy catalogs keep this path. | src/Bifrost.Generators/Services/ServiceDeclarationPipeline.Bindings.cs, ServiceDeclarationPipeline.InlineBindings.cs | Small. Probe: a guard falls from 4,544 to 3,920 B and from 3.2-3.3 to 2.9-3.1 us at 1 KiB; about 1% fewer bytes and no clear time change at 16 KiB, because the typed deserialize dominates. This does not support the 60-80% allocation cut in epic 616 for typed states.
- WS-2: one atomic depth counter across the lanes | The wait-input lane would add a fourth lock to a test that runs on every yield. | src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Slots.cs (37-101), WorkflowKernel.Lanes.cs, WorkflowKernel.Handoffs.cs, WorkflowKernel.Continuations.cs | not measured
- WS-2, narrowed: remove the unread visited-nodes parameter and VisitedJson, and rebuild only the argument lists of the functions that change | advance_leases changes its signature in this work. One array and one parameter for each flush are sent for nothing today. | src/Bifrost.Schema/Workflow/Migrations/ (new), WorkflowKernel.Functions.cs, WorkflowKernel.Slots.cs, WorkflowKernel.Lanes.cs, DurableCoordinator.Kernel.cs, ServerWorkflowRuntime.Kernel.cs | not measured; one of 44 parameters
- WS-5: one validation pass for job results and signal payloads, without a string for each name and value | DR-5 and DR-7 add schema and jsonb checks on exactly this path, next to the RFC 8785 codec of PR 06. | src/Bifrost.Durable/Workflow/CanonicalJsonDigest.cs (JsonbPreserves only), src/Bifrost/Execution/Portable/ (schema profile), EmbeddedWorkflowKernelService.cs (1832-1858), src/Bifrost.Server/HttpStepExecutor.cs | not measured. Existing digest values must not change.
- WS-5, narrowed: portable completion frames carry only the result | The server stops reading nextState and nextDispatch for portable runs, so two of the three JsonElement parses in a frame (HttpStepExecutor.cs:2885, 3330, 3416) go away by design. | src/Bifrost.Server/HttpStepExecutor.cs, ServerWorkflowRuntime.cs | Two owned parses for each step. The state parse alone is 2 us/2.7 KB at 1 KiB and 27 us/39 KB at 16 KiB (probe). State also leaves the wire.
- Not in epic 616: reusable sessions for portable steps, with return to the pool on a deployment change, and execute-only sessions in the TypeScript worker | DR-12 removes the signal that keeps a session open today. Without this, portable server runs lose the session optimization. | src/Bifrost.Server/ServerWorkflowRuntime.cs (1442-1450), HttpStepExecutor.cs, src/Bifrost.Server.Sdk/BifrostHandlerSdkRegistration.cs, sdk/typescript/src/worker/ | Prevents a loss. Earlier server tuning that included session work moved srv:2048 from 2,743.8 to 3,619.0 runs/s (2026-12-15-srv64-t1-qualification.md); the share of sessions is not separated.
- Not in epic 616: batched cross-pool hand-off function that keeps direct admission | The SQL is in host code today and the multi-pool server needs it too. The design would replace it with a queue row and a claim. | src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs (2205-2461), src/Bifrost.Schema/Workflow/Migrations/ (new) | 3 exchanges to 1 for each cross-pool step (counted in code); throughput not measured
- Not in epic 616: one small row for each fork arm in place of the rewritten arm_states document | Settlement moves into the lane function, so the barrier layout changes now. The tables come from migration 6, which is in no tag. | src/Bifrost.Schema/Workflow/Migrations/20261204000006_KernelCompositionAndCompensation.cs or its successor, EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs | not measured. WAL for a fork goes from quadratic to linear in the number of arms, by analysis.
# OUT
- WS-2: reusable 128-row array slabs and explicitly prepared lane commands. Data sources already auto-prepare after 2 uses (DurableWorkflowRegistration.cs:588-607, BifrostServerRegistration.cs:1251-1259), so the 'unprepared command' cost is overstated. The change touches every lane for an unmeasured gain.
- WS-2: pooled completion sources in place of TaskCompletionSource, and batched UUIDv7 allocation. They change cancellation and identity code that this work does not need to touch. Measure them alone.
- WS-2: replacement of the 2 ms Task.Delay round timer. It is independent of the new lane.
- WS-3: the memoizer's global lock and the local runner's signal mailbox growth. These are real items in other lines. File the mailbox growth as a separate defect.
- WS-3: a public fast-binding interface. The flat plan needs no new public seam, so keep the interface unchanged.
- WS-5: Rfc6901JsonPointer, the admission lock of HttpRemoteContinuationBindings and the pointer hints. Only legacy runs use them.
- WS-5: partition of activeStreams, ConcurrentBag to ConcurrentStack, heartbeat lock and DeriveDeterministicJobGuid. No line of these changes here.
- WS-5: pooled-buffer handling after a failed send. The code gives the buffer up on purpose until the request is confirmed (HttpRemoteContinuationBindings.cs:352,372). The garbage collector reclaims it, so it is a cost on a failure path, not a permanent leak.
- WS-5: rewrite of the canonical digest sort, NDJSON endpoints, BifrostClient streaming, WireJson and LocalStandaloneJobs. They serve job and client paths. A digest rewrite also risks stored identities.
- WS-1, WS-4, WS-6 and WS-7 in full. WS-4's WorkflowActivationStore caches belong to the document path. Take only its lesson for the new program cache (no Count or Clear on a hot path).
- A separate bytecode virtual machine and the tree evaluator: the flat plan replaces both, so decision task T-072 goes too.
- Format arguments in the four claim functions (T-051), and versioned copies of any kernel function. The paused cutover makes both unnecessary in v4.2.0.
- A new Buildkite step for performance. Counts go into existing suites, and timed runs stay off CI.
# GATES
- All count gates below run inside existing test projects in the present coverage step (.buildkite/pipeline.yml:19). Add no CI step and no second service start. Timed gates run once on one T2 VM before the tag.
- Exchange count, embedded and server, legacy and portable: one 3-step same-pool run makes exactly 4 lane calls (start, hand-off, hand-off, finish), 0 snapshot reads, 0 owner, pointer or revision queries, 0 allocator intent rows.
- Exchange count for the rest: enter a wait 1; early signal 1; approval or waiting signal 2; one lost race 3; child or arm settlement 1; cross-pool step with room 1 and no claim; compensable hand-off 1, or 2 with an external evidence provider; server failure outcome 1 and 0 HTTP calls.
- Statement budget in a test: many concurrent embedded 3-step runs, with lane batching forced by a hold hook, stay at or below 0.20 top-level statements/run. Calls outside the two lane functions stay below 0.02/run. This puts G-WFE-STMT into CI without timing.
- WAL: keep the server test limit of 5,400 B/run. Add an embedded limit of 4,750 B/run (my proposal: the latest 4,525.8 B plus 5%). Portable and legacy arms differ by at most 2%.
- Fork WAL: bytes per settled arm at 32 arms are at most 1.2 times those at 4 arms, with a 16 KiB state (proposed limit). 32 arms that settle in one flush join exactly once.
- HOT ratio >= 0.99 on workflow_run and 0 sequential scans on workflow_run, workflow_checkpoint, workflow_queue, workflow_signal, workflow_approval, child link, barrier and ledger, with 20,000 retained runs and sparse statistics, for portable runs and wait inputs.
- Queue isolation: 10,000 kind 6 and timer rows in a pool do not change the buffers read by start admission.
- Sessions: a portable 3-step run opens 1 stream, sends 0 bindings:evaluate calls, and no request or response body holds a marker value from the state. A run that alternates between two deployments opens at most 2 streams. A mutual TLS run has the same counts.
- Evaluation: allocated bytes are equal for 1, 6 and 100 pure nodes, a guard allocates 0 B, and a hand-off performs 0 state parses. No time limit in CI.
- Resolver: a warm resolve completes synchronously with 0 B allocated, 500 concurrent misses compile once, and 2,048 warm starts make at most 2 catalog queries.
- Busy: a signal that meets a lane flush is applied with no second read and no second evaluation. A tenant's open transaction adds no wait to another tenant.
- Idle: a host with no work for ten lease periods sends no statement beyond those that the v4.1.0 host sends.
- Timed, once before the tag, interleaved, 5 rounds or more, arms v4.1.0 tag, #607 head, v4.2.0 legacy and v4.2.0 portable: cells emb:64, emb:2048, emb:20000, srv:64, srv:2048, srv:20000 and open loop at 1,000/s and 4,000/s. Limits: >= 97% throughput, <= 10% more p99 and worker and store CPU. Variation above half the limit gives 'no signal' and needs more rounds.
- Report without a limit in the same session: mutual TLS arm, TypeScript worker arm, approval and signal rates, cross-pool steps, and 16 KiB state. These have no baseline today.
- Restore G-WFS to the record: the latest benchmark document omits the server throughput gate, and it was borderline at 2.301x against 2.31x.