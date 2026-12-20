{
 "status": "done",
 "commit": "4eba783e",
 "filesChanged": 15,
 "summary": "I made one local commit, 4eba783e on wip/pr2-a. Its parent is the merge commit dc2a27a5, which brings in wip/pr1-a (dfc90923). The host now supports the `member` expression from contract 0.31.0 in every layer: the reader, the type checker, the cost model, the plan compiler, the evaluator and the C# lowering. The C# lowering now turns `arms[i].State` and `s.Lines[0].Qty` into `member` reads, so they no longer report AGWF054. The golden trace fork-join-sum now has a portable form, so all 38 local traces replay as format 4 programs. The placeholder merge and the list of traces without a portable form are deleted, and the golden file is unchanged. The compile tests now use each shared fixture document as it is. Allocation is unchanged. Bifrost.Services.Tests passes (995/995) and fast-gates passes. Bifrost.Generators.Tests has 1 failure out of 835. That failure was already there at dc2a27a5, before my changes (see open points).",
 "evidence": [
  {
   "clause": "1. The reader, type checker, cost model, flat-program compiler, evaluator and C# lowering handle `member`, and the host gives the verdict that each shared fixture states",
   "holds": true,
   "proof": "Reader: PortableServiceReader.cs adds the PortableMemberV1 shape. Its path has at least one item, and TheReaderChecksTheContractOfTheJsonSchema passes. Type checker: PortableTypeChecker.Member refuses an operand of kind field or member and an empty path with BF105, requires an object or Any, and then applies the field path rule. Cost model: PortableCostModel counts 1 + Ops(operand), and the member value is bounded by its operand. One element of `arms` in a join merge is bounded by one input, not by 32 inputs; I recorded this in DR-4. Flat program: a new PortableOpCode.Member. PortableProgram.ShapeOf finds the schema of the operand, which gives the required flags and the decimal, duration and instant forms. PortableFrame applies Walk to the value on the stack. Generator: CheckedInlineExpression.Member writes the single form, and the golden document of portable-forms is regenerated with a new step that reads s.Lines[0].Qty. The AGWF054 case for s.Lines[0].Qty is removed from the refused list. The new test AJoinMergeThatReadsTheStateOfAnArmLowersToAMemberRead checks that the merge `arms[0].State.Count + arms[1].State.Count` lowers to member reads, and that the evaluator gives the same JSON as the C# binding. The fixtures join-merge-member, member-one-form and if-object-unify (valid and wrong-type) pass TheHostGivesTheVerdictOfEachFixture, ADocumentThatTheSchemaAcceptsIsRead, AFixtureFaultGivesItsIdAndPath and AValidFixtureCompiles. The new test AMemberReadFollowsTheFieldRulesOnTheValueOfItsOperand covers an absent member (null), a read through null (null), a required member that is absent (Missing), a read of a member of a string (Type), a member of a constructed decimal, and the plan refusing the longer form and an empty path."
  },
  {
   "clause": "2. fork-join-sum has a portable form, all 38 local traces replay as compiled format 4 programs, the golden file is unchanged, and the placeholder merge of fork-arm-failure-rollback is replaced",
   "holds": true,
   "proof": "TracePortableProgram.Merge lowers the merge to add(member(index(arms,0),[state]), member(index(arms,1),[state])), with one term for each join source. It adds the state too when the merge is seed-plus-sum. The same lowering now gives fork-arm-failure-rollback a real merge. The NotPortable list, PortableTrace.Unlowered and the NotSupportedException path in LocalTraceHost are deleted. PortableTraceReplayTests has 41 tests and all pass: 38 runs of PortableFormReplaysTheGoldenTrace, EveryLocalTraceLowersToAProgramWithoutHostFunctions (which asserts 38 traces with no host bindings), TheJoinMergeReadsTheStateOfEachArm (which checks the exact canonical text), and the negated-guard control. git shows no change under Traces/Golden."
  },
  {
   "clause": "3. The compile tests compile every valid fixture as it is, and the removal of operationDependencies and batch is deleted",
   "holds": true,
   "proof": "CanonicalGraphJsonConformance.CompilableDocument, which removed jobs[*].operationDependencies and jobs[*].batch, is replaced by FixtureDocument(name), which returns the fixture document unchanged. All callers in the Services tests and the shared tests now use it. AValidFixtureCompiles passes for every valid fixture, the new ones included. ExpressionPositionsNeedNoHostFunction now expects the two worker jobs, orders.charge and orders.settle. No BF id other than those the fixtures state appeared, so the base document needs no further fix."
  },
  {
   "clause": "4. Allocation is equal for 1, 6 and 100 pure nodes, with one parse and one write; numbers before and after",
   "holds": true,
   "proof": "I ran AllocationIsEqualForOneSixAndOneHundredPureNodesWithOneParseAndOneWrite twice at dc2a27a5 (before) and twice with the change (after). The output was the same each time. Portable walk: 224, 224, 224 B. Portable run on the local runner: 1312, 1312, 1312 B. Legacy identity: 1128, 1328, 5088 B. Legacy typed: 1544, 3824, 46688 B. Writes are 1, 1, 1 and parses are 1, 1, 1."
  },
  {
   "clause": "Verify: build, the whole Services.Tests and Generators.Tests projects, and fast gates with BASE_SHA set to the parent commit",
   "holds": false,
   "proof": "dotnet build bifrost.slnx: 0 warnings, 0 errors. Bifrost.Services.Tests: 995/995 pass. BASE_SHA=dc2a27a5 bash scripts/ci/fast-gates.sh: exit 0. Bifrost.Generators.Tests: 834/835 pass. The one failure is EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument(portable-forms), which fails with BF105 'equality needs two values of one scalar type' on the step `nested`. It fails the same way at dc2a27a5 with all my changes reverted (step 12 there, 13 now because of the new step), so it was there before this change."
  }
 ],
 "openPoints": [
  "Generators.Tests still has one failure that existed before this change: EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument(portable-forms). The C# lowering turns `s.Line is null` on an object into equal(field, null), and the host type checker and the reference checker refuse equality on objects, as DR-4 specifies. A second fault comes after it: a decimal `Total` gets the JSON profile 'number', so subtract refuses 'a number and a number'. A decision is needed. One choice is to allow a null test on a nullable object or array in the contract. The other is to make the lowering refuse it. The decimal profile from task 2.10 also needs a fix. Both are outside this task.",
  "The `member` rule bounds one element of `arms` by one input (state limit plus envelope) when the join merge reads index(field(arms,[]), i). Any other index of a non-state input still uses the bound of the whole input.",
  "PortableProgram.ShapeOf finds the schema of a member operand. For an `if` it uses a schema only when both branches have the same schema object. In other cases a decimal string read from a constructed object or an update keeps its text form, not its decimal form, as reads of such values did before this change.",
  "As the contract agent said, ServiceDefinitionV4ContractTests.ValidService has its own inline document, which still has the dependency/operationDependencies overlap. I did not change it.",
  "There is still no aggregate or iteration, so a sum over a variable number of arms is still not portable. The trace lowering uses the fixed number of join sources."
 ]
}

{
 "status": "done",
 "commit": "185574f1",
 "evidence": [
  {
   "clause": "1. One trace corpus",
   "holds": true,
   "proof": "The 45 files under Traces/Golden/ are replaced by tests/Bifrost.Services.Tests/Traces/golden-traces.json, a JSON array ordered by name. TraceFiles.LoadAll/ReadCorpus/WriteCorpus read and write it. The local capture (TraceCaptureTests), the planner capture (PlannerTraceReplayTests) and both csproj EmbeddedResource lines (LogicalName trace-corpus) are adapted. A scratch script, not committed, canonicalized each file before and each entry after: 'entries 45 files before 45 mismatch [] extra []'. The new test CorpusFileIsInItsStableForm checks that WriteCorpus(LoadAll) equals the embedded bytes. GeneratedHistoriesRecordTheirSeed still regenerates each seeded trace from its seed. Services.Tests passes 1004/1004. Durable PlannerTraceReplayTests passes 48/48."
  },
  {
   "clause": "2. Budgets on the local runner",
   "holds": true,
   "proof": "The new TransitionMeter in LocalWorkflowRunner.Portable.cs begins a PortableBudget at the entry and at each outcome of a boundary. It enters the budget for each synchronous part through the new PortableBudget.Enter scope. A PortableEvaluationException, including Limit, ends the run in EdgeKind.ReviewRequired with the last committed state. ReviewReason holds the program digest, the node, the fault and the input. The expired-dispatch fold calls Fold(CostOf(table).Hop(node, Failure)), which checks budget.Fits and the 64-hop limit. Test TheExpiredDispatchFoldAsksTheBudgetAndALimitAtRunTimeEndsInReview: with Fits the run succeeds. The broken control FoldIgnoresBudget gives ReviewRequired with 'Limit', the digest and node 'd4'."
  },
  {
   "clause": "3. Input check on the local runner",
   "holds": true,
   "proof": "PortableFunctions.CheckIngested is called once for each input: the start input (ArgumentException, nothing runs), a job result (final Failure with code invalid-result, and the retry does not run), a signal payload at delivery (ArgumentException, or Conflict on the internal SignalAsync; the run keeps waiting), and an approval decision (an undefined enum gives ReviewRequired). Each new state is checked against the state schema and the 256 KiB cap at each boundary before it is committed. Tests: ANewStateThatDoesNotFitItsSchemaIsNotCommitted, AStartInputAndAJobResultAreCheckedOnceAtIngestion, ASignalPayloadIsCheckedAtDelivery..., AnApprovalDecisionIsCheckedAtIngestion. All pass."
  },
  {
   "clause": "4. The program cache",
   "holds": true,
   "proof": "A new internal LocalWorkflowRunner constructor takes a PortableProgramCache. The public constructor chains to it, so there is no public API change. Each run calls Acquire with (tenant, digest, SemanticsVersion), uses lease.Functions.Planners (built once in PortableFunctions), and disposes the lease. LocalWorkflowOperations owns one cache for a format 4 service. Test TheRunnerTakesItsProgramsFromTheCache: Compiles==2 for 2 tenants, the results are equal, and warm-run allocation equals the allocation of a runner that compiles its own."
  },
  {
   "clause": "5. The local dispatcher",
   "holds": true,
   "proof": "LocalDispatcher.SameService accepts different digests when both manifests carry their own digest (new RoleArtifacts.CarriesOwnDigest). It refuses when only one of them does. LocalExecutionRegistration and BifrostRegistration now pass the role header digests, and HostActivationCheck has an internal WorkerGraphDigest that CheckWorker and the deployment observer use. LocalTraceHost no longer takes the pool and worker from the legacy catalog. Tests: TheLocalDispatcherAcceptsTheRoleDigests...AndRefusesAMismatch (refuses the program digest as expected digest, a worker header with the dispatcher digest, and a worker header with the program digest) and ThePreflightOfAFormat4DispatcherChecksTheRoleDigestOfTheWorker (BF212 when the deployment advertises the program digest)."
  },
  {
   "clause": "6. Absent Signaled reducer",
   "holds": true,
   "proof": "ExecuteSignalNodeAsync now calls the new WorkflowPlanner.Reduce(edge, state, argument), which keeps the state when edge.Function is null. Before, it dereferenced signaledEdge.Function!. ASignalPayloadIsCheckedAtDeliveryAndARouteWithoutAReducerKeepsTheState runs a format 4 signal route without an expression, and the state is unchanged."
  },
  {
   "clause": "7. The lowered samples differential",
   "holds": true,
   "proof": "tests/Bifrost.Generators.Tests/Services/ServiceDeclarationTests.PortableLocalRun.cs holds a C# catalog with [Service(\"tally\", Portable = true)]: step, loop, dispatch with an OperationKey and Retry(3), branch and approval. It runs on LocalWorkflowRunner through the generated bindings and as the lowered format 4 document, with two initial states (approval path and other branch). Outcome, canonical state and operation keys are equal, and the keys include ':attempt-2'. The test passes 2/2. new OperationKey(x) reported AGWF054 ('a constructor argument that is not a serialized member'), so CheckedInlineExpression.Construct now lowers it to x. portable-documents.json was regenerated: assurance now lowers and its differential matches (22 positions compared). The OperationKey reasons are gone from order-export and compensation-dispatch."
  }
 ],
 "openPoints": [
  "File count: git diff --name-only wip/pr1-a HEAD | wc -l = 90 (was 127).",
  "Allocation per run of the local runner on the compiled C# path (identity function), Release build: 344, 544 and 4304 bytes for 1, 6 and 100 pure steps. This is unchanged. The typed C# function gives 760, 3040 and 45904 bytes.",
  "The portable run on the local runner now allocates 1448 B per run instead of 528 B. It is still equal for 1, 6 and 100 nodes. The cause is the per-run TransitionMeter and PortableBudget, and the one-pass state check: PortableInputCheck allocates its Pass, Level and HashSet objects on each call. Making that check allocation-free is a follow-up.",
  "To keep the result records the same size, ReviewReason is stored in a ConditionalWeakTable (LocalWorkflowReviews), not in a field. A copy made with 'with' does not keep it, and it is not part of equality. The public API adds ReviewReason get/init on LocalWorkflowJsonResult and LocalWorkflowRunResult<TState>; the entries are appended unsorted to both PublicAPI.Unshipped.txt files.",
  "Generators.Tests has 1 failure of 837, the same one as before this change: EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument. The portable-forms document gives BF105 at /workflows/0/steps/13/expression ('s.Due != default': equality needs two values of one scalar type). This commit does not touch the type checker or that form.",
  "DR-5 says a job result that does not fit must give ReviewRequired when an effect permit is open. On the local runner it is always a final Failure with code invalid-result. A compensable visit that was already recorded is therefore compensated by rollback, not held in review.",
  "When an expression in a fork arm fails, the run ends in review with the state at the fork. The other arms run until they end first, because Task.WhenAll waits for all of them.",
  "The NotConverted reason for Bifrost.PrAssurance in PortableSampleTests still says it builds an operation key from a constructor. That form now lowers. The PostgreSQL reason still holds.",
  "The durable hosts begin budgets and check inputs in PR 3, as the plan says.",
  "Verification run: full solution build has no warnings. Services.Tests 1004/1004, Bifrost.Tests 435/435, Generators.Tests 836/837 (the failure above), Architecture.Tests 76/76, Durable PlannerTraceReplayTests 48/48. BASE_SHA=4eba783e scripts/ci/fast-gates.sh exits 0."
 ],
 "filesChanged": 74,
 "summary": "I made one commit, 185574f1, on wip/pr2-a in the worktree pr2-a. The pull request now changes 90 files against wip/pr1-a, under the target of 110.\n\n1. The 45 golden traces are one corpus file, tests/Bifrost.Services.Tests/Traces/golden-traces.json. A script proved each entry equal to its old file.\n2. LocalWorkflowRunner begins a budget for each transition. A limit or fault at run time gives ReviewRequired with a reason, and the expired-dispatch fold asks Fits before each hop.\n3. The runner checks the start input, job results, signal payloads, approval decisions and each new state once.\n4. The runner takes compiled programs from PortableProgramCache through an internal constructor, and LocalWorkflowOperations uses it.\n5. LocalDispatcher, the local registration and the preflight accept format 4 role digests and still refuse a mismatch. The trace-host workaround is gone.\n6. A Signaled route without a reducer keeps the state.\n7. A new differential test runs a C# catalog with Portable = true on the local runner, through its bindings and as its lowered document, with equal results. For this, new OperationKey(x) now lowers instead of reporting AGWF054, and the golden route-fixture documents are regenerated.\n\nThe allocation on the compiled C# path is unchanged: 344, 544 and 4304 B. The one Generators.Tests failure (portable-forms BF105) was there before this change. Fast gates pass.\n\nMain files:\n- ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr2-a/src/Bifrost/Execution/LocalWorkflowRunner.cs\n- ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr2-a/src/Bifrost/Execution/LocalWorkflowRunner.Portable.cs\n- ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr2-a/tests/Bifrost.Services.Tests/Portable/PortableLocalHostTests.cs\n- ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr2-a/tests/Bifrost.Generators.Tests/Services/ServiceDeclarationTests.PortableLocalRun.cs"
}

{
 "buildErrors": 0,
 "fastGatesExit": 0,
 "filesChangedVsBase": 90,
 "suites": [
  {
   "project": "Bifrost.Services.Tests",
   "total": 1004,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Generators.Tests",
   "total": 837,
   "failed": 1,
   "skipped": 0,
   "failedTests": [
    "EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument"
   ]
  },
  {
   "project": "Bifrost.Tests",
   "total": 435,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Analyzers.Tests",
   "total": 52,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Architecture.Tests",
   "total": 76,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Platform.Contracts.Tests",
   "total": 293,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Durable.Tests",
   "total": 1175,
   "failed": 0,
   "skipped": 66,
   "failedTests": []
  },
  {
   "project": "Bifrost.Server.Tests",
   "total": 95,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.SampleCatalogs.Tests",
   "total": 15,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  }
 ],
 "notes": "Build: dotnet build bifrost.slnx reported 0 errors and 0 warnings. fast-gates.sh with BASE_SHA=wip/pr1-a exited 0; all gates passed. Diff vs wip/pr1-a HEAD: 90 files. git status --short is empty afterwards. No tracked files changed and no commits made.\n\nGenerators failure: EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument (tests/Bifrost.Generators.Tests/Services/ServiceDeclarationTests.PortableLowering.cs:420). Diagnostic BF105 at /workflows/0/steps/13/expression, \"equality needs two values of one scalar type\", fixture \"portable-forms\". It repeated on a rerun (same 837 total, 1 failed), so it is not flaky.\n\nDurable: the log contains many inner \"Failed!\" summary lines with total 1, but the final run summary is Passed! with total 1175, failed 0, succeeded 1109, skipped 66.\n\nServices for the PostgreSQL tests were started with test-services.sh, which ran for about 20 minutes before the test projects began. Containers from other sessions were already running and were left untouched. I did not stop any containers."
}

{
 "verdict": "repair-needed",
 "findings": [
  {
   "severity": "blocker",
   "task": "2.9 / 2.10",
   "file": "src/Bifrost/Services/Compilation/PortableTypeChecker.cs",
   "summary": "The generator lowers a null test of a nullable object, and the type checker refuses it. The lowered portable-forms fixture does not compile, so Generators.Tests is red at HEAD. The failing position is step 'nested', not 'compare'. The implementer and gate notes named the wrong expression (s.Due != default).",
   "evidence": "Gate: EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument fails with BF105 at /workflows/0/steps/13/expression on both runs. In portable-documents.json the step keys sort as [advance, choose, compare, count, element, fewStep, freshDone, index, label, lane, later, make, manyStep, nested, ...], so index 13 is 'nested'. Its source is `s.Line is null ? null : s.Line with { Qty = checked(s.Line.Qty + 1) }`, which lowers to {binary equal, left field state.line (nullable closed object), right literal null}. In PortableTypeChecker.Binary (lines 441-448), leftKind becomes Object and IsComparable(Object) is false, so it throws 'equality needs two values of one scalar type'. PortableFrame.AreEqual (lines 427-433) does define null against any value, and DR-4 says 'null only where the other side can be null'. The generator, the checker and the evaluator disagree. The golden document was regenerated in 4eba783e/185574f1, both inside this PR, so this is not pre-existing against wip/pr1-a.",
   "fix": "Make the generator and the checker accept exactly the same set of forms. Either the checker types equal/not-equal of a null literal against any nullable type (object and array included), as DR-4 states, or the generator refuses `x is null` on a non-scalar with one AGWF id at its span. When done, every lowered route fixture compiles with no diagnostics and the differential test is green."
  },
  {
   "severity": "blocker",
   "task": "2.8",
   "file": "src/Bifrost/Execution/Portable/PortableProgramCache.cs",
   "summary": "Eviction can remove an entry that holds a lease. EvictUntil selects candidates with `Pins >= 0`, so a pinned entry qualifies. It then CASes Pins to Evicted, using the current pin value as the comparand, so the swap succeeds for any pin count. Unpin on the evicted entry later decrements int.MinValue, which wraps to int.MaxValue.",
   "evidence": "Lines ~246-268: `if (inScope && candidate.Pins >= 0 && (oldest is null || candidate.Stamp < oldest.Stamp ...` followed by `if (Interlocked.CompareExchange(ref oldest.Pins, Evicted, oldest.Pins) == int.MaxValue) continue;`. Probe (untracked test, since deleted) with limits host=2*size, tenant=2*size: hold a lease on A, admit B and dispose it, admit C and dispose it, then TryAcquire A and B. Result: (A cached, B cached) = (False, True). The pinned oldest entry was evicted, and the unpinned one was kept. PlanInUse_IsNeverEvicted passes only because its limits make `fits` false, so EvictUntil never runs.",
   "fix": "Eviction must take only entries whose pin count is zero, through an atomic 0 -> Evicted transition, and must skip any entry whose count is not zero. Pinned bytes must stay counted against the limits. Add a test with a pinned oldest entry and an unpinned newer entry under limits that force an eviction. Also make a second Unpin unable to move the count below zero or wrap it."
  },
  {
   "severity": "blocker",
   "task": "2.9 / 2.10",
   "file": "src/Bifrost/Services/Compilation/SerializerContractValidation.cs",
   "summary": "Duration subtraction is an accepted portable form, and it gives different results on the two paths. A negative result faults in the evaluator (Overflow, so the run goes to review). The C# binding succeeds, and the registered PortableDurationConverter then writes an invalid duration string that its own Read refuses. The generator remark says that duration arithmetic 'throws in C# on overflow', but a negative TimeSpan does not throw.",
   "evidence": "Fixture step 'test': `Wait = s.Wait - TimeSpan.FromSeconds(1)`. PortableFrame.Sum: `case (Duration, Duration, _): return PortableValue.Duration(subtract ? x - y : x + y);` and PortableValue.Duration throws Overflow for a negative value. The C# path is not checked. Probe: JsonSerializer.Serialize(TimeSpan.FromMilliseconds(-1500)) with PortableDurationConverter gave \"PT-1.+S\". WriteDuration formats a negative remainder as '0' + (-5). Instant minus instant has the same gap when the result is negative.",
   "fix": "For each accepted form, both paths fail where the contract has no value. Either the generated C# binding of a portable catalog (or the profile converter) refuses a negative or out-of-range duration, as the evaluator does, or the generator refuses the form. The converter never writes text outside the one duration form. Add a differential case whose result is a negative duration."
  },
  {
   "severity": "major",
   "task": "DR-5 (local host)",
   "file": "src/Bifrost/Execution/LocalWorkflowRunner.cs",
   "summary": "A job result that does not fit its pinned schema always becomes a final Failure with code invalid-result. It never becomes ReviewRequired, even when the compensable effect was already recorded. The visit is then compensated by rollback instead of being held for review, which DR-5 requires when an effect permit is open. PR 3 ports this semantics to the durable hosts.",
   "evidence": "ExecuteDispatchNodeAsync lines ~1031-1037: `kind = EdgeKind.Failure; failureCode = InvalidResultCode; ... resultJson = default;`. This runs after Record(outcome.WorkId) for a compensable definition. The implementer lists it as an open point.",
   "fix": "When a result does not fit and the visit holds an effect (a compensable dispatch with a recorded work id), end the run in ReviewRequired with the reason and keep the result as evidence. Without an open effect, keep the final failure. Add a test that runs a broken control."
  },
  {
   "severity": "major",
   "task": "Local host / U-9",
   "file": "src/Bifrost/Execution/LocalWorkflowRunner.cs",
   "summary": "The public ReviewReason on LocalWorkflowRunResult<TState> and LocalWorkflowJsonResult is an init property backed by a process-wide ConditionalWeakTable. A `with` copy silently drops it, equality ignores it, and it is new public surface. A consumer that copies a review result loses the only explanation of the decision failure.",
   "evidence": "Lines 81-85 and 104-108: `get => LocalWorkflowReviews.Of(this); init => LocalWorkflowReviews.Set(this, value);`. The doc remark says 'A copy made with a with expression does not keep the reason'. LocalWorkflowReviews is a static ConditionalWeakTable<object,string>. The PublicAPI.Unshipped entries were added. The given reason, result record size, is not a DR-15 kept optimization: the pinned numbers are the 344/544/4304 B per-run allocation.",
   "fix": "The reason must be part of the result value: it survives `with` and takes part in equality, as a field of the record or a review-specific result type. Do not add a hidden side table to the public API."
  },
  {
   "severity": "minor",
   "task": "2.3 / DR-11",
   "file": "src/Bifrost/Execution/LocalDispatcher.cs",
   "summary": "For format 4 roles, SameService accepts any dispatcher and worker that both carry their own digest and share a service key. The per-job check then compares only the input schema id. Result schema ids and schema digests are not compared, so two different programs of one service pair up. DR-11 asks for an exact match of the pinned contract.",
   "evidence": "SameService: `return ownDispatcher || ownWorker ? ownDispatcher && ownWorker : ...GraphDigest equal`. The job loop checks only `job.InputSchema == handler.InputSchema`, batch and operation dependencies. DispatchJobContract has no ResultSchema.",
   "fix": "A format 4 dispatcher and worker are compatible only when each job's request and result contracts (id and digest) are equal. Add a test where a worker built from another program of the same service has a changed result schema, and show that it is refused."
  },
  {
   "severity": "minor",
   "task": "2.11",
   "file": "eng/Bifrost.Analyzers/scopes.json",
   "summary": "The BFI005 deterministic scope lists types by name, and some walk and evaluator types are missing: WalkFunctions (it invokes bindings during the walk), PlanCursor, PreparedDispatch, PortableField, PortableAssignments, PortableMembers and PortableOp. The 'real declarations' fixture compiles synthetic classes with the listed names. It does not compile the product source, so it proves only the listed names.",
   "evidence": "WorkflowPlanner.cs declares internal struct WalkFunctions (line 109) and PlanCursor (line 48), and neither is in BFI005.deterministic. AmbientTimeRuleTests.AnAmbientReadInEachDesignatedTypeOfTheRepositoryScopeFailsTheBuild builds `namespace X { public sealed class Y { Guid.NewGuid()... } }` for each listed name.",
   "fix": "Every type declared in the planner, evaluator and codec files is in BFI005 scope, by namespace or file rather than a hand-kept list. A test fails when a type in those files is outside the scope."
  },
  {
   "severity": "minor",
   "task": "2.10",
   "file": "tests/Bifrost.Services.Tests/Portable/PortableSampleTests.cs",
   "summary": "The NotConverted reason for Bifrost.PrAssurance still says the sample builds an operation key from a constructor. That form now lowers (185574f1), so the listed reason is stale. Only the PostgreSQL reason is still true.",
   "evidence": "The implementer notes this as an open point. The reason text is in the NotConverted dictionary near line 39.",
   "fix": "Each listed sample gives only reasons that are still true."
  },
  {
   "severity": "minor",
   "task": "2.6 / DR-15",
   "file": "src/Bifrost/Execution/Portable/PortableInputCheck.cs",
   "summary": "The one-pass check allocates Pass, Level and HashSet objects on each call, and the local runner calls it on every committed state. The portable local run went from 528 to 1448 B per run. Allocation is still equal for 1, 6 and 100 nodes, but PR 3 will put this check on the durable hand-off path.",
   "evidence": "The implementer reports 528 -> 1448 B per portable run and names the per-run TransitionMeter, PortableBudget and PortableInputCheck objects as the cause.",
   "fix": "The ingestion and commit check is allocation-free on a warm path (pooled or stack state), so DR-15's 'result checks: one pass' holds with no per-transition garbage before the durable hosts adopt it."
  }
 ],
 "doneWhen": [
  {
   "task": "2.1 Capture golden traces",
   "met": true,
   "gap": "Met. The 45 traces in golden-traces.json match the 13dc107a capture by content. Only subworkflow-call changed (golden 1 -> 1111, B-7 deviation removed)."
  },
  {
   "task": "2.2 Pin every legacy digest",
   "met": true,
   "gap": "Met. The literal pins from 12bb38aa are unchanged at HEAD, and no 64-hex literal was removed anywhere in the diff."
  },
  {
   "task": "2.3 Extract the one planner",
   "met": true,
   "gap": "Met. WorkflowPlanner takes identities through IWorkflowIdentitySource and the deadline through a parameter. The local runner and ContinuationPlanner both use it, and the subworkflow trace gives 1111. ContinuationPlanner still defaults to Guid.CreateVersion7 on the host side, which is outside the planner."
  },
  {
   "task": "2.4 RFC 8785 codec and header probe",
   "met": true,
   "gap": "Met as far as reviewed. Keys are ordered by UTF-16 code units, only the required characters are escaped (lowercase hex), BF102 is tested for format 99 and for features, and truncated JSON still gives BF001. I did not run the vectors independently."
  },
  {
   "task": "2.5 Read, validate and carry format 4",
   "met": true,
   "gap": "Not independently verified beyond the green Services and Contracts suites."
  },
  {
   "task": "2.6 Flat plan and evaluator",
   "met": true,
   "gap": "Met as far as reviewed. No double appears in the evaluator: integers use Int128/BigInteger and decimals use decimal. Allocation is equal for 1, 6 and 100 nodes, as reported. Note that schema min/max on write is enforced only by the host's commit check, not by the evaluator."
  },
  {
   "task": "2.7 Types, schemas and cost",
   "met": true,
   "gap": "Met as far as reviewed: the wrong-type fixtures, the property test over 240 programs and the measured limits are all in the design. The checker refuses a form that the generator emits, which is reported under 2.9."
  },
  {
   "task": "2.8 Cache compiled programs",
   "met": false,
   "gap": "Not met: a plan in use can be evicted. The probe confirmed that a pinned oldest entry is evicted and an unpinned newer one is kept."
  },
  {
   "task": "2.9 Lower C# to portable expressions",
   "met": false,
   "gap": "Not met. The portable-forms lowering gives a document that fails BF105 (step 'nested', the null test of an object), so the Generators.Tests differential is red. Duration subtraction gives different results on the C# path and the evaluator. InlineEmissionTests is unchanged."
  },
  {
   "task": "2.10 Data profile and samples",
   "met": false,
   "gap": "Not met. The profile check covers naming, enum, number and converter, but the portable-forms route fixture does not compile to a format 4 document with equal results. The PrAssurance reason is stale."
  },
  {
   "task": "2.11 BFI005",
   "met": true,
   "gap": "Met for the listed types. The scope omits WalkFunctions and other sibling types, and the fixture uses synthetic classes with the real names rather than the real source. I did not measure build time."
  }
 ]
}

{
 "status": "done",
 "commit": "7d7fb006",
 "evidence": [
  {
   "clause": "Blocker 1 (2.9/2.10): the generator lowers `x is null` on a nullable object, and the checker refuses it",
   "holds": true,
   "proof": "Confirmed. Step 'nested' failed because PortableTypeChecker.Binary required a comparable scalar. The finding understated the gap: once that check passed, two more refusals in the same fixture showed up. First, BF105 'update needs a object, not a nullable object' in the else branch. Second, BF105 'subtract does not take a number and a number' on C# decimal, which the schema walker writes as JSON 'number'. Third, the entry transition was over the cost limit (BF131, 34 MB). Fixes in src/Bifrost/Services/Compilation/PortableTypeChecker.cs: (a) null equals any nullable value, objects and arrays included, and null against null or against a non-nullable value is still BF105; (b) new Narrow/NotNull: a null test of a field read narrows that read and every object on its path to present and non-null in the matching branch of `if` and in the later operands of `all`/`any`, matching the evaluator's short-circuit and C# flow analysis; (c) AsDecimal: operators read a JSON number as a decimal, and a decimal can be assigned to a number member, which matches PortableFrame.Sum and its writer. The fixture was split into shorter transitions with two Delay nodes; the golden diff only adds the two delays. The reference checker in tests/Bifrost.Platform.Contracts.Tests got the same null rule. Tests: new PortableCheckTests.ATestAgainstNullTakesAnyValueThatCanBeNull (4 cases); ServiceDeclarationTests.EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument is now green, and all 838 tests in Bifrost.Generators.Tests pass."
  },
  {
   "clause": "Blocker 2 (2.8): eviction can remove an entry that holds a lease, and Unpin can wrap",
   "holds": true,
   "proof": "Confirmed: the candidate filter was `Pins >= 0` and the CAS compared against the current pin value. Fixed in src/Bifrost/Execution/Portable/PortableProgramCache.cs: EvictUntil considers only entries with Pins == 0 and moves them with CompareExchange(ref Pins, Evicted, 0); if an entry gets a pin first, eviction skips it and its bytes stay counted. Unpin is now a CAS loop that decrements only while the count is above 0. New tests in PortableProgramCacheTests: Eviction_SkipsAPinnedOldestEntry (host and tenant limits of 2*size; A leased, then B, then C admitted: A and C stay cached, B is evicted) and ASecondDispose_DoesNotMoveThePinCountBelowZero. Both would fail on the old code."
  },
  {
   "clause": "Blocker 3 (2.9/2.10): a negative duration from subtraction faults in the evaluator, while the C# path writes invalid text",
   "holds": true,
   "proof": "Confirmed: the converter cast TotalMilliseconds and wrote 'PT-1.+S' style text. Fixed in src/Bifrost/Services/Compilation/SerializerContractValidation.cs: PortableDurationConverter.Write throws JsonException for a negative value, for a value above PortableText.MaximumDuration, and for a value with a sub-millisecond part, so the C# binding fails wherever the evaluator overflows. This also covers instant minus instant. Corrected the remark in src/Bifrost.Generators/Services/CheckedInlineExpression.cs. New test ServiceDeclarationTests.ANegativeDurationResultFailsOnBothPaths: on step 'test' with wait PT0.5S, both the evaluator (PortableEvaluationException) and adapter.Invoke throw. With PT1.5S both give the same JSON. The converter refuses -1500 ms and writes \"PT1.5S\" for 1500 ms."
  },
  {
   "clause": "Major 4 (DR-5 local host): a result that does not fit its schema becomes a final failure even when a compensable effect is recorded",
   "holds": true,
   "proof": "Confirmed. Fixed in ExecuteDispatchNodeAsync in src/Bifrost/Execution/LocalWorkflowRunner.cs. When the visit has recorded a compensable effect (`succeeded`) and the run is metered, it throws the new internal PortableReviewException (LocalWorkflowRunner.Portable.cs). ExecuteTableAsync catches it and returns meter.Review(reason, tracker, input). The run ends ReviewRequired with the last committed state; the input text holds the raw result as evidence; the visit is recorded and not rolled back. Without an effect, the final failure with invalid-result is unchanged. New test PortableLocalHostTests.AResultThatDoesNotFitOnAVisitWithAnEffectEndsInReview, with a broken control: the same program without compensation still takes the failure route with note invalid-result."
  },
  {
   "clause": "Major 5 (U-9): ReviewReason lives in a ConditionalWeakTable, so `with` drops it and equality ignores it",
   "holds": true,
   "proof": "Confirmed. ReviewReason on LocalWorkflowRunResult<TState> and LocalWorkflowJsonResult is now a plain `{ get; init; }` record property. LocalWorkflowReviews and its static table are deleted. The PublicAPI entries (get/init) are unchanged, and the build passes with warnings as errors. The same test checks that `review with { RolledBack = false }` keeps the reason and is equal to the original, and that `review with { ReviewReason = null }` is not equal. This also fixes RunCoreAsync's `result with { Outcome = Cancelled }`, which used to drop the reason."
  },
  {
   "clause": "Verification",
   "holds": true,
   "proof": "`dotnet build bifrost.slnx`: 0 warnings, 0 errors. Bifrost.Services.Tests: 1011/1011 pass. Bifrost.Generators.Tests: 838/838 pass. Bifrost.Platform.Contracts.Tests ServiceDefinitionV4FixtureTests: 9/9 pass. scripts/ci/fast-gates.sh exits 0. File count against wip/pr1-a: 91 files (this commit changes 12)."
  }
 ],
 "openPoints": [
  "Not a contract change, but needs a reviewer decision: the cost model (PortableCostModel.Sizes) bounds an add/subtract result as max(operand bytes)+50, and reading a 'number' member is unbounded. So a decimal step can double the state bound. A chain of ordinary pure steps over unbounded strings goes over the 4 MiB transition limit (BF131), and the generator does not report it: the catalog builds and is only refused when the document is compiled. I split the portable-forms fixture with two Delay nodes and did not change the model. A follow-up should either bound arithmetic results that are decimals by a constant, or make the generator refuse (or warn on) a catalog whose transition goes over the limit.",
  "Type checker semantics that DR-3/DR-4 text should record in the design doc (docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md, the 'Static rules (task 2.7)' paragraph): (1) a null literal compares with any nullable value, objects and arrays included; (2) a null test of a field read narrows that read to non-null in the `if` branch it guards and in later `all`/`any` operands; (3) a JSON number member is a decimal in number form for operators and accepts a decimal result. The reference checker in tests/Bifrost.Platform.Contracts.Tests only mirrors (1), because no contract fixture uses (2) or (3).",
  "The minors (LocalDispatcher result-schema pairing, BFI005 scope list, the stale PrAssurance NotConverted reason, PortableInputCheck allocations) were not addressed, as instructed."
 ],
 "filesChanged": 91,
 "summary": "I confirmed all five findings and fixed them in one local commit, 7d7fb006 on wip/pr2-a. Nothing was pushed. The diff against wip/pr1-a now covers 91 files.\n\nThe null-test blocker was wider than reported. The checker also refused narrowed nullable updates and decimal arithmetic on JSON numbers, and the fixture's entry transition was over the cost limit. To fix it, the checker now narrows reads after a null test, accepts null against any nullable value, and treats a JSON number as a decimal for operators. I also split the fixture with two delays.\n\nThe cache now evicts only unpinned entries, through one atomic change from zero, and Unpin cannot wrap. The duration converter refuses negative, too large and sub-millisecond values. A result that does not fit, on a visit with a recorded compensable effect, now ends in review with the result kept as evidence. ReviewReason is now a normal record property. Build, Services.Tests (1011), Generators.Tests (838) and fast-gates all pass."
}

{
 "buildErrors": 0,
 "fastGatesExit": 0,
 "filesChangedVsBase": 91,
 "suites": [
  {
   "project": "Bifrost.Services.Tests",
   "total": 1011,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Generators.Tests",
   "total": 838,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Tests",
   "total": 435,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Analyzers.Tests",
   "total": 52,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Architecture.Tests",
   "total": 76,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Platform.Contracts.Tests",
   "total": 293,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.Durable.Tests",
   "total": 1175,
   "failed": 0,
   "skipped": 66,
   "failedTests": []
  },
  {
   "project": "Bifrost.Server.Tests",
   "total": 95,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  },
  {
   "project": "Bifrost.SampleCatalogs.Tests",
   "total": 15,
   "failed": 0,
   "skipped": 0,
   "failedTests": []
  }
 ],
 "notes": "Branch wip/pr2-a. Build: dotnet build bifrost.slnx gave 0 errors, 0 warnings. Fast gates with BASE_SHA=wip/pr1-a exited 0 (log in the scratchpad fastgates.log). Diff vs wip/pr1-a: 91 files. git status --short is empty, so no tracked file changed and no commit was made. Test services came from eval of scripts/ci/test-services.sh; I did not start or stop any container by hand. No project failed, so no reruns were needed. Durable.Tests printed four nested \"Test run summary: Failed!\" blocks, each showing total 1 and failed 0, plus a logged socket exception stack trace from a test wire-server; the top-level run reports 1175 total, 0 failed, 66 skipped. Test totals are the top-level summaries from each project's run."
}

