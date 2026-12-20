# Handoff: portable workflows stack (v4.2.0), 2026-12-20


All references (the design and the plan, the original and the current text, the sources, the PRs, the blockers with evidence, the agent reports) are indexed in [REFERENCES.md](REFERENCES.md).
Plan: `docs/plans/2026-12-17-portable-workflows-dotnet-runtime.md` (revision 6). Design: `docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md` (revision 13). Repository: lvlup-sw/bifrost.

## Where things are

**On GitHub.** Stack #648 on `main` (`0e2d22d7`):

| PR | Branch | Head |
|---|---|---|
| #642 | `portable/0-convention` | `97c30e1d` |
| #643 | `portable/1-contract` | `a4229b76` |
| #644 | `portable/2-plan` | `1fa8508d` |
| #645 | `portable/3-kernel` | `1da28816` |
| #646 | `portable/4-all-kernel` | `503e77c6` |
| #647 | `portable/5-serve-sdk` | `0f7831b6` |

- All PRs are open for review. No `/bk` is posted.
- Each layer is one squashed commit.
- Contracts are at 0.32.0, because main already took 0.31.0.

**Local only, not pushed.** Three branches are ahead of GitHub, in the worktree `.claude/worktrees/restack`:
- `c5c44daf`: #645 plus the lock-wait gate fix and the count-gate fix. Its parent is `40277a64`, which carries the lock-wait gate fix.
- `c16aec2d`: #646 restacked.
- `7c2326e8`: #647 restacked.

To publish them, point `portable/3-kernel`, `portable/4-all-kernel` and `portable/5-serve-sdk` at these commits, then force-push. Use `--force-with-lease` against `1da28816`, `503e77c6` and `0f7831b6`.
The owner has not yet approved this force-push.

These three commits are also on the remote as `portable/3-kernel-next` (`c5c44daf`), `portable/4-all-kernel-next` (`c16aec2d`) and `portable/5-serve-sdk-next` (`7c2326e8`). The open PRs still point at the old heads.

**Running when handed off.** Workflow `close-a` (run `wf_f560eea7-6f1`) in session `eb924309`.
- It works on branch `wip/close-a` in worktree `restack`, from `7c2326e8`.
- It has three Opus steps, in order:
  1. a count-gate counter fix, so that window gates count only the exchanges of the run under test;
  2. 4.1 part: resumable handlers, operation bindings, inference evidence and custom effect reconcilers;
  3. 4.1 part: starts with generation above 1 or an `ExecutionDeadline`, special bindings in direct pools, and the remaining carrier forms. This step lists what is still sent to the document path.
- Each step makes one commit on `wip/close-a` and appends to `scratchpad/pr4-notes.md`.
- If you archive that session, stop the workflow first. Then check `git -C .claude/worktrees/restack status` for uncommitted work.
- After it ends, move each commit into its layer:
  - the count-gate test fix goes to layer 3, `tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CountGates.cs`;
  - the 4.1 work goes to layer 4.
- Then restack, gate and push.

**Old working branches.** `wip/pr*` in `.claude/worktrees/pr*-*` hold the history before the move onto main.
- `portable-premain/*` keep the old local layers.
- These are not needed for the stack. Remove them when you no longer need the history.

## How to work in this repository (lessons from this run)

- **Merges:** merge and cherry-pick with `git -c core.attributesFile=/dev/null -c merge.weave.driver=false -c rerere.enabled=false`. The weave merge driver corrupts co-edited files.
- **Migrations:** migration 8 (`20261217000008_PortableWorkflows`) is edited in place.
  - After any merge that touches it, run `eval "$(scripts/ci/test-services.sh)"` again to get fresh databases.
  - Then run `DOTNET_ROOT=$HOME/.dotnet bash scripts/ci/durable-validation.sh schema-migrations`. It prints "Unrecognized workflow schema shape <digest>". Put that digest in `src/Bifrost.Schema/StoreDefinition.cs`.
  - A stale database gives hundreds of false Durable failures.
- **One job per worktree:** never run two verification jobs in one worktree, and never check out another layer under a running job.
- **Fast gates:** `BASE_SHA=<branch below> scripts/ci/fast-gates.sh`. The gates reject comments inside C# function bodies.
- **TypeScript SDK:** Server tests that use the SDK need `npm ci && npm run build` in `contracts/` and in `contracts/sdk/` first.
- **Node:** this host has Node 20 and 24 only. Node 22 runs in a podman `node:22` container.
- **Lock-wait gate:** `verify_lock_wait_cases` in `scripts/ci/durable-validation.sh` must select the methods of the files that call `LockWaitHarness`, not classes named `*LockWait*`. That is fixed in `40277a64`, which is local only.
- **Speed:** agents that run the whole Durable and Server projects before each commit cost 20 to 40 minutes each. Verify inside a task with the build, the scoped classes and the count gates, and run the full suites once per branch.

## What is next, in order

1. Approve and run the force-push above. Then let the delivery steward start CI.
2. Finish the `close-a` chain, then move its commits into their layers.
3. Task 4.4 (delete the document path) and task 4.5 (remove the exceptions).
   - Put them in their own layer above #646, under the plan's split rule. 154 files name the document path.
   - Start only when the 4.1 list of document-path kinds is empty.
4. Task 5.1, server composition: fork, join, subworkflow, compensation and emission of published programs. Build it through the shared kernel functions and add a server host to `golden-traces.json`.
5. Remove the server exceptions EX-116 to EX-120 by moving the raw SQL of `ServerWorkflowRuntime` into `WorkflowKernel` or the server stores. Otherwise the 4.2.0 tag check fails.
6. Fix the open majors of 5.4, 5.5 and 5.10. Remeasure the 3.14 build cost on a quiet host.
7. One review and one repair round for each changed layer. Then the full suites once per branch.

Out of scope for this stack: the timed gates on the T2 VM, the release steps, and the second stack.

---

# Task status and evidence (from the session)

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
