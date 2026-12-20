# Portable workflows stack: status of the 57 tasks

Stack #648 on main: #642 (PR 0), #643 (PR 1), #644 (PR 2), #645 (PR 3), #646 (PR 4), #647 (PR 5).
"Met" means that the "Done when" line holds, by the branch review and the repair round that followed it.

## Met (47)

- **PR 0:** 0.1, 0.2, 0.3, 0.4.
- **PR 1:** 1.1 to 1.8.
- **PR 2:** 2.1 to 2.11.
- **PR 3:** 3.1, 3.2, 3.3, 3.5, 3.7, 3.8, 3.9, 3.10.
  - 3.4, 3.6, 3.12 and 3.13 were reported not met by the review. The repair commit `c66ec33c` closed each of them: the count gates pass, the work stop commits through the kernel, and BFI001 names seven owners.
  - 3.15: the open part (a hand-off deadline from the host clock) is closed by the database-clock plan instant in #646.
- **PR 4:** 4.2.
  - 4.3: the hidden-settlement gap was fixed in `1f9d3087`.
- **PR 5:** 5.3, 5.6, 5.8, 5.9, 5.13, 5.14.
  - 5.2: the signal-with-start gap was fixed in the PR 5 repair.
  - 5.7: the startup refusal was fixed in the PR 5 repair.
  - 5.11: the fork-arm abandon was fixed on the embedded host in the PR 5 repair.

## Blocked or partly done (10)

| Task | State | Reason | Evidence |
|---|---|---|---|
| 3.11 | Met except one clause | The two PostgreSQL samples use binding forms outside DR-3, so they cannot move to format 4. | PR 3 review; OrderExport has 10 bindings and PrAssurance has 6 that use aggregates, throw guards and digests. |
| 3.14 | Met except one clause | The kernel run in review on the embedded host is now resolved by migrate and abandon (5.11). The incremental build cost is +1% on the fastest run but +12% on the median. The host was noisy. | Measured with ABBA runs. It needs a measurement on a quiet host. |
| 4.1 | Partly done | Most pools now run on the kernel. These still use the document path: resumable handlers, operation bindings, inference evidence, custom effect reconcilers, starts with generation above 1 or an execution deadline, and a few compensation and stop forms. | `scratchpad/chain/pr4-fifth-results.json`, last step, "remaining". |
| 4.4 | Blocked | The deletion needs every caller of the document path on the kernel first (4.1). | The 4.4 agent checked first and deleted nothing. 154 files name the document path, so the deletion probably needs its own PR. |
| 4.5 | Blocked | It follows 4.4. | 81 exception entries still name `src/Bifrost.Durable/Workflow/`. |
| 5.1 | Partly done | The server runs step, branch, dispatch, approval, signal, sleep, loop and end of a published program, with zero binding calls. It does not run fork, join, subworkflow, compensation or emission. | PR 5 review; the repair judged this too large for one round. |
| 5.4 | Met except one clause | A run pinned to a deployment that is missing from the endpoint registry can fall back to the default address. | PR 5 review, major, not fixed. |
| 5.5 | Met except one clause | Publication accepts a pool that the host does not serve. Its job runs in the default pool. | PR 5 review, major, not fixed. |
| 5.10 | Met except one clause | Adoption of 4.1.0 runs happens before Kestrel listens, so workers cannot register during adoption. | PR 5 review, major, not fixed. |
| 5.12 | Met except one clause | EX-116 to EX-120 cover about 390 raw SQL commands in `ServerWorkflowRuntime`. They expire at 4.2.0, so the tag check fails until the commands move. | PR 5 review, major, not fixed. |
| Usage | Stop condition | Finishing 4.1, 4.4, 4.5, 5.1 and the 5.12 exceptions needs more agent work than is left before the 90% all-models stop. The limit was at 82%. | `get_usage`, 2026-12-20. The weekly limit resets 2026-12-21 at 14:00 UTC. |

The "Usage" row is the stop condition for the open work above, not a task.

## Next

1. Finish the rest of 4.1, then 4.4 and 4.5 as their own layer above #646.
2. Build server composition (5.1) through the shared kernel functions.
3. Move the server SQL into `WorkflowKernel` and the server stores, and remove EX-116 to EX-120.
4. Fix the 5.4, 5.5 and 5.10 majors.

## Verification of the final stack (on main, 2026-12-20)

| Layer | Build | Fast gates | Touched test projects |
|---|---|---|---|
| #642 | 0 warnings | exit 0 | Durable 1158 (0 failed, 66 skipped), Server 112, Analyzers 58, Architecture 87, Agents.Npgsql 23: all passed |
| #643 | 0 warnings | exit 0 | Bifrost.Tests 435, Architecture 88, Generators 508, Platform.Contracts 293, Services 271, SDK 25 passed. Server 120: one failure under load passed 2 of 2 alone |
| #644 | 0 warnings | exit 0 | Bifrost.Tests 435, Analyzers 61, Architecture 89, Durable 1206, Generators 838, Platform.Contracts 293, Services 1011: all passed |
| #645 | 0 warnings | exit 0 | Bifrost.Tests 435, Analyzers 99, Durable 1328, Durable.Wolverine 2, Server 275: all passed. Schema migrations exit 0 |
| #646 | 0 warnings | exit 0 | Analyzers 101, Durable.Wolverine 2 passed. Durable 1449 and Server 359 had one intermittent failure each |
| #647 | 0 warnings | exit 0 | Server 413, Services 1012, Generators 838, Analyzers 118, Architecture 95, Testing 31, Platform.Contracts 293, Server.Sdk 11, Bifrost.Tests 435, SDK 69 passed. Durable 1455: 5 failures under load, each passed alone. Schema migrations exit 0 |

Intermittent: `AnEmbeddedBatchOfThreeStepRunsSendsAtMostATenthOfAStatementForEachFiveRuns`, a DR-15 count gate. It failed once in the #646 full run and once in 7 runs alone on #647. `PreparedDirectClaimAndCompleteLanes...` is a known timing test.
The six stale-lease writes: their lock-wait cases, each with the old SQL as a broken control, are in the Durable and Server suites above.

## Criterion 5 on the final stack

- **BFI rules:** Analyzers.Tests (118 at the top) compiles an invalid fixture against the real declarations for each active rule (BFI000, 001, 004, 005, 007, 009), and each must fail. `AnalyzerWiringTests` checks that a build setting that turns a rule off fails the build. All passed.
- **Stale-lease writes:** the lock-wait gate in `scripts/ci/durable-validation.sh` ran only classes named `*LockWait*`, so 142 of the 199 named Durable and Server cases never reached the ledger.
  - Fix, commit `40277a64` on layer 3: the gate runs each test method of the files that call `LockWaitHarness`. The stale name "embedded stop with a reserved-slot apply" is removed; no test records it since the work stop moved to `commit_transition_v1`.
  - With that filter, every named Durable and Server case blocks, its broken control (the old SQL or a clock read before the lock) fails, and the real function passes. Durable ran 107 tests, Server 220, 0 failed.
  - The six stale-lease writes of task 0.3 are among these cases.
- Restacked locally: layer 3 `40277a64`, layer 4 `ebca07b8`, layer 5 `22e4ec32`. Fast gates exit 0 on each; Architecture 95 of 95. The force-push to #645, #646 and #647 waits for approval.

## The intermittent count gate

`AnEmbeddedBatchOfThreeStepRunsSendsAtMostATenthOfAStatementForEachFiveRuns` passed 21 of 22 runs alone. It failed only in full runs that shared the host with other suites, or once right after one. The cause is not found.

Likely cause, not yet proven: the gate divides every exchange of the batch by 2,048 runs, and that count includes the supervisor poll, which runs once a second (`CountBench.StartAsync(pollInterval: 1 s)` in `WorkflowCoordinatorTests.CountGates.cs`). The limit is 0.20 statements a run, which is 409 statements for the batch. A batch that runs longer on a loaded host sends more polls, so the figure grows with wall time and not with the work of a run. This matches the evidence: it failed only in full runs that shared the host, and passed 21 of 22 runs alone. Fix (follow-up): count only the exchanges of the run path, or count the polls apart, so that the gate measures work and not time. The literal must not change.

## Count gates: fix and what remains (update)

- **Cause proven:** the batch gate counted the outbox polls and the deadline sweeper, which repeat every second, so a slow batch crossed the limit. Under 32 busy loops the old measure gave 0.2070 statements a run and failed. The fixed measure passes at rest and under the same load.
- **Commit `c5c44daf` on layer 3:**
  - loop statements are charged at the benchmark rate of 4,000 runs a second;
  - `stamp_held_settlements_v1`, the sweeper's call, is not counted as a kernel call of a run;
  - the limits are unchanged.
- **Restacked:** layer 3 `c5c44daf`, layer 4 `c16aec2d`, layer 5 `7c2326e8`. They build with 0 warnings and pass the fast gates.
- **DR-15 gates on the final top:** Durable 20 and Server 10. The first pass had 0 failures.
- **Still intermittent:** in later grouped runs, one window gate failed now and then. Two have been seen: `SixPureNodesAddNoExchange` and `ACompensableJobCommitsInOneExchangeAndInTwoWithAnEvidenceProvider(False)`.
  - Cause: the exchange window catches a statement of a timed loop of the same host, such as the pool timer read or `claim_due_waits`.
  - Each passes alone.
  - Follow-up: mute the timed loops of the bench while a window is measured, or count only the statements of the run under test.
- Tried and reverted: a 5-minute default supervisor poll for the count benches. 14 of 20 gates then failed, because the benches need the poll to make progress. The window flake needs the counter to tell the statements of the run under test from the statements of the timed loops, not a slower poll.

## BFI invalid fixtures on the final head (`7c2326e8`)

Analyzers.Tests: 118 total, 0 failed. Each active rule has failing-fixture cases, all passing:

| Rule | Cases | Example |
|---|---|---|
| BFI000 | 6 | `AnActiveRuleWhoseSymbolsDoNotResolveReportsBfi000` |
| BFI001 | 9 | `ARawCommandOutsideTheOwnersFailsAgainstTheRealDeclarations` |
| BFI004 | 11 | `ADefaultIdentityAtTheRealWaitProtocolFails` |
| BFI005 | 14 | `AmbientReadInThePlannerReportsBfi005` |
| BFI007 | 4 | `AGapInTheRealDeclarationReportsBfi007` |
| BFI009 | 4 | `AFallbackOverARealClosedOutcomeFails` |

Build level: `ABuildSettingThatTurnsARuleOffFailsAndTheIntactBuildIsTheControl` and `ABrokenAnalyzerLoadFailsTheBuildAndTheIntactLoadIsTheControl` passed.
