# pr3-rest step 1 (3.6 rollback machine)

{
 "status": "blocked",
 "commit": "acd63324",
 "filesChangedVsBase": 134,
 "summary": "I made one local commit, acd63324, on wip/pr3-a in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr3-a. Its parent is 3036011e. Nothing is pushed. Items 1, 2 and 4 to 6 are done, and item 3 is done except for one route.\n\nWhat changed:\n- **New kernel function.** `commit_transition_v1` in migration 8 commits one planned dispatch or end as a single call. The commit includes the state, the queue row (with an optional retry delay taken from its own clock sample), the ledger marks (side record kind 6), the rollback row and the other side records. For a parent wake it also closes the child link or barrier. It locks the generation, the run, the link or barrier and the slot, then samples the clock once. A stale claim writes nothing. Its C# command is `WorkflowKernel.CommitTransitionAsync`, in the new file `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Transitions.cs`. It returns a closed result type.\n- **Rollback machine.** The host now plans each rollback step with no transaction open (`PlanKernelRollbackStep`). These routes commit through the new function: the failed-step rollback, the compensation completion, the parent-wake rollback and the operator rollback. The reducer of a dispatched compensation and all sync compensations run before the call. The operator compensation of a succeeded run now runs its binding before its write transaction.\n- **Start routes and sweeper.** Both start routes and the overdue-start sweeper now commit through the new function. The terminal message is projected before any write.\n- **Deleted:** `ApplyResolvedKernelTransitionInTxAsync`, its rollback and lock helpers, and `CreateEmissionContext`.\n- **Child-set hang (item 4).** A selection that completes while a member is still owned now moves the parent to review, recording the reason as side record kind 5, instead of hanging.\n- **Lost lease (item 6).** The one timed read of a pool now also returns the earliest expiry of another host's lease, and the pool timer is armed for it. No new poll was added.\n- **Pinned test (item 5).** The test host was wrong, not the product.\n\nThe design records the decisions as DR-8 (e) and (f). The new shape digest of migration 8 is b6297376\u2026, so developer databases must drop their bifrost_* schemas.\n\nWhy blocked: the work-stop verb (`StopKernelWorkAsync`) still plans its continuation and projects its terminal message inside the operator's transaction, after it locks the run. So the binding clause does not hold for that verb, and three helpers (`WriteKernelSideRecordsInTxAsync`, `StageKernelTerminalEmissionIfNeededInTxAsync`, `KernelEmissionContext`) stay alive for its end path.\n\nVerification:\n- Build: 0 warnings, 0 errors.\n- Durable.Tests: 1283 total. The first run had 4 failures. The second run, after a last change to the quiescing path, had 5. Four are the effect-journal B-16 cases that came in with the merge of pr3-b. The fifth, ChildWaitSurvivesRestart, depends on wall-clock timing: it passed in the first run and twice alone.\n- Server.Tests: 248 total, 2 failed. Both are the known sequential scan in `hand_off_cross_pool_v1` from 462d9c2a.\n- fast-gates (BASE_SHA=3036011e) and schema-migrations: both exit 0.\n\nThe commit changes 134 files against wip/pr2-a.",
 "evidence": [
  {
   "clause": "3.6: Every way into a wait uses register_wait_v1",
   "holds": true,
   "proof": "Waits on the new commit path also go through register_wait_v1: CommitKernelTransitionAsync sends any Sleep, Signal or Approval transition to RegisterKernelWaitAsync. No C# in src/Bifrost.Durable writes workflow_signal_cursor, workflow_approval or workflow_timer (the grep finds 0 matches). Kernel wait tests pass in the full Durable run, including KernelWaitsHaveVisitsAndBindingsSeeNoOpenKernelTransaction and EmbeddedHostNamesNoWaitFunctionFromBeforeTheProtocol."
  },
  {
   "clause": "3.6: A host killed between registration and apply still finishes the run",
   "holds": true,
   "proof": "FreshHostFinishesARunWhoseHostStoppedBetweenRegistrationAndApply and AFreshHostFinishesARunThatWasGrantedAtAPositionThatIsNotADispatch pass in both full Durable runs."
  },
  {
   "clause": "3.6: A binding double sees no call during an open kernel transaction (waits, composition and compensation)",
   "holds": false,
   "proof": "Holds for waits, composition and compensation. CompositionBindingsSeeNoOpenKernelTransaction now also runs compensable-fork (a failed step rolls back entries on two arms) and the new compensable-then-failing-child (a rollback at a parent wake). It requires that kcp.undo is seen, that no binding is seen with an open run lock, and that each run ends Failed with a completed rollback row. Kill probe: with the rollback planned inside a transaction that holds the run row, the test fails with '[kcp.undo (open)]'. Does not hold for the operator work-stop verb: StopKernelWorkAsync plans the continuation and projects the terminal message after it locks the run inside the operator's transaction."
  },
  {
   "clause": "3.6: Caller mode covers savepoint rollback and a retryable deadlock, and an open caller transaction after an approval does not delay a start in the same pool",
   "holds": true,
   "proof": "CallerOwnedSignalCoversSavepointRollbackDeadlockAndAnOpenTransaction and ACallerTransactionThatStaysOpenAfterAnApprovalDelaysNoStartInTheSamePool pass in the full run. The caller-transaction start now commits through commit_transition_v1 on the caller's transaction, inside the kernel savepoint."
  },
  {
   "clause": "3.6: The old evaluate-under-lock route is deleted",
   "holds": true,
   "proof": "ApplyResolvedKernelTransitionInTxAsync and its helpers are deleted, and a grep finds no reference to them. The deleted helpers are BeginAndAdvanceKernelRollbackInTxAsync, AdvanceKernelRollbackInTxAsync, TryLockWaitingParentRunInTxAsync, ReadAndLockParentRunIdInTxAsync, ReleaseKernelSlotInTxAsync, HasUncompensatedKernelLedgerEntriesInTxAsync, UpdateKernelRollbackActiveStepInTxAsync, ReadKernelRollbackRowInTxAsync and CreateEmissionContext. All former callers now use CommitKernelTransitionAsync: both start routes, the four rollback and compensation routes, the work-stop continuation and the sweeper. Exception: WriteKernelSideRecordsInTxAsync, StageKernelTerminalEmissionIfNeededInTxAsync and KernelEmissionContext stay for the work-stop end path, which raises the generation in the operator's transaction."
  },
  {
   "clause": "3.6: A lane, a sweeper and a wake listener that are stopped and replaced leave no callback that acts on the new generation",
   "holds": true,
   "proof": "AStoppedHostLeavesNoCallbackThatActsOnTheHostThatReplacesIt passes in both full runs. The new reclaim flag on the pool timer goes through the same TriggerTimedPoolSweep(pool, owner) generation check."
  },
  {
   "clause": "Item 1: rollback and compensation on the kernel protocol",
   "holds": true,
   "proof": "Each rollback step is one commit_transition_v1 call (migration 8). The call carries the kind 6 marks of the sync compensations, the rollback row, the claim (the step lease of the failed step or of the compensation; for a parent wake and an operator rollback, the expected revision with no lease) and the close of the parent's link or barrier. The parent-wake rollback is decided and planned from the snapshot with no store transaction. Its ledger order matches the rollback readers (recorded_at desc, arm_index desc nulls last, step desc). A quiesced fork keeps the operator's rollback id. New lock-wait case KernelLeaseThatEndsWhileARollbackStepWaitsGivesStaleAndNoWrite: the real function gives Stale with no write; the broken copy that reads the clock before its lock gives Applied. Both are listed in scripts/ci/lock-wait-cases.tsv. All compensation and rollback tests pass in the full run."
  },
  {
   "clause": "Item 2: start routes off the raw run update",
   "holds": true,
   "proof": "TryInsertWaitingOrComposedKernelStartAsync and TryStageKernelStartOnExistingTransactionAsync now plan first (PlanKernelStart: the composition plus the projected terminal message). They then seed revision 0 and commit the first transition through CommitKernelTransitionAsync. A dispatch or an end goes to commit_transition_v1, a wait to register_wait_v1, and a composition to start_children_v1. The raw UPDATE, the raw queue insert and delete, and the in-transaction emission are gone."
  },
  {
   "clause": "Item 4: child-set completion that left the parent Waiting",
   "holds": true,
   "proof": "Root cause: ChildSelectionRules.Read throws when a selection completes while another member is still owned. PlanKernelParentWake threw on every serve of the run-ready row, so the parent waited forever with its kind 6 row queued. Fix: PlanKernelParentWakeOrReview turns that refusal into a review proposal (WaitSuccessor.Review with a DecisionFailure, side record kind 5) on the same wake input. New test AChildSetThatCompletesWhileAMemberIsOwnedGoesToReviewAndKeepsNoWake (workflow set-pair). It checks that the parent is ReviewRequired, that one decision failure row exists with input_kind 4 at 'collect', that no queue row is left, and that both members finish. It failed before the fix by timing out after 90 seconds, and passes after."
  },
  {
   "clause": "Item 5: AFreshEmbeddedHostResumesAPinnedVersion... v1 dispatch failure",
   "holds": true,
   "proof": "I added a wait for the end of the run and reproduced 'Expected Success but received Failure'. Cause: the test host retained the v1 activation but not v1's worker and routes (no retainedService), so the v1 job could not run there. The test was wrong. PinnedProgramHostAsync now passes retainedService, and the test asserts that the run ends Success with state 24 on the v1 digest. It passes alone."
  },
  {
   "clause": "Item 6: a live host finds a lease another host lost, with no new idle poll",
   "holds": true,
   "proof": "ReadTimedHorizonAsync is the existing single timed read, now with a second subquery: the earliest lease expiry of another host (the host's own work ids are left out). The pool timer is armed for the earlier time, and ReclaimAtWake makes that timer's sweep take back expired leases. An idle pool has no lease and no due row, so it sends no statement. Test ALiveHostTakesBackALeaseThatAnotherHostLostWithNoRestart: a run is claimed with a 4-second lease by another kernel. The live host starts while that lease is live, and the test asserts the lease is unchanged after the start. The run then finishes with state 6, and a run with a 1-hour lease stays Running. The step pump ticks every 25 seconds in this test, so only the timer can find the lease. Kill probe: with the lease left out of the read, the test times out after 15 seconds."
  },
  {
   "clause": "Verification: build, scoped tests, full Durable and Server projects, gates",
   "holds": true,
   "proof": "dotnet build bifrost.slnx: 0 warnings, 0 errors. Durable.Tests: 1283 total, 66 skipped. First run 4 failed; second run, after the quiescing change, 5 failed. Four are the effect-journal B-16 cases from the pr3-b merge. The fifth, ChildWaitSurvivesRestart, is a document-path test that waits on the wall clock: it passed in the first run and twice alone. Server.Tests: 248 total, 2 failed, both the known sequential scan in hand_off_cross_pool_v1 (462d9c2a). fast-gates with BASE_SHA=3036011e exits 0. schema-migrations.sh with a tool packed from this tree exits 0."
  }
 ],
 "openPoints": [
  "Migration 8: new function commit_transition_v1, which takes the step lease or expected revision as its claim (43 arguments: side arrays and recovery epoch included). Its lock order is generation, run, link or barrier, slot, then one clock_timestamp() sample. An expiry equal to the sample is stale, and the function takes no time from its caller. It pins enable_seqscan, jit and a generic plan. New shape digest b6297376891a25af881eaf6b0981fe78d978e3e98e1eb294708c76510961fc90. WorkflowStoreTests now expects 30 functions. Developer databases must drop their bifrost_* schemas.",
  "Exchange and statement counts: failed-step rollback went from about 10 statements in one store transaction to 2 exchanges (lock-free ledger read, then one kernel call). Compensation completion: about 10 to 2 (1 on the failure path). Parent-wake rollback: about 10 to 1 (2 while a fork quiesces). Operator rollback: about 9 to 5 reads and calls, with no lock held between them. Start routes: run UPDATE plus queue write plus emission insert became one kernel call inside the same transaction. Sweeper continuation: about 5 statements to 1 call. The timed pool read is still one statement with one more subquery. No hot lane path changed, and the lane start, hand-off and finish are untouched.",
  "Behavior changes: (1) A compensation dispatch staged JSON now always names its entry run (CompensationEntryRunId). (2) A rollback step that meets a live lease of another owner returns Busy; the parent wake retries it like other wake inputs. (3) TerminalEmitted history rows of the start and sweeper routes are written in the same transaction (start) or after the commit (sweeper). (4) The operator compensation of a succeeded run re-checks its revision under the lock and refuses with 'The workflow moved while its compensation was planned.' if the run moved. (5) A host now wakes about once per lease duration while another host holds a lease in its pool.",
  "Work-stop verb (StopKernelWorkAsync) is still open. It plans the continuation (PlanEmbeddedKernelContinuation) and projects its terminal message after it locks the run inside the operator's transaction. Its end path still raises the generation and writes its rows itself through WriteKernelSideRecordsInTxAsync, StageKernelTerminalEmissionIfNeededInTxAsync and KernelEmissionContext. To fix it, DurableRemoteJobAdmission must plan before it opens its transaction.",
  "Pre-existing failures I did not touch: the 4 B-16 EffectJournalLeaseDecision cases and the 2 hand_off_cross_pool_v1 sequential-scan cases (both from task 3.15, 462d9c2a). ChildWaitSurvivesRestart waits on wall-clock time and failed once in a full run.",
  "Item 5 side note: a host that retains an activation but not its worker ends that version's dispatch in Failure rather than leaving it for a capable host. That is existing product behavior; worth a decision.",
  "New file src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Transitions.cs adds 1 to the file count (134 total against wip/pr2-a). The design doc gains DR-8 (e) the rollback step and (f) the lost lease. Two new lock-wait cases are in scripts/ci/lock-wait-cases.tsv.",
  "Test services were replaced with scripts/ci/test-services.sh twice: at the start and after the digest change. The env file is at ~/.cache/claude-tmp/claude-1000/s/260230038170/scratchpad/t36f/env.sh. I stopped no container. Nothing was pushed, no PR was opened, no comment was posted."
 ],
 "remaining": [
  "Move the work-stop verb's planning and terminal projection out of the operator's transaction (plan in DurableRemoteJobAdmission before it opens the transaction, then lock and check the revision). Then delete WriteKernelSideRecordsInTxAsync, StageKernelTerminalEmissionIfNeededInTxAsync and KernelEmissionContext, and extend CompositionBindingsSeeNoOpenKernelTransaction to a work stop.",
  "Recovery breadth still open from earlier reports: planning exceptions in other inputs (task 3.8), and the kill test between start_children_v1 and the first claim of a child inside a live pool.",
  "Count gates on the embedded host (task 3.12) and the wider composition matrix: nested fork, fork in a loop, caller-owned composition, two hosts serving one run-ready row, an arm ended at entry at an emitting end.",
  "Fix the pre-existing B-16 effect-journal lease decision and the sequential scan in hand_off_cross_pool_v1 (task 3.15 findings)."
 ]
}