# Bifrost recovery under network faults

**Design decision · 30 December 2026** · [Epic #752](https://github.com/lvlup-sw/bifrost/issues/752) · [Release qualification #335](https://github.com/lvlup-sw/bifrost/issues/335)

Can Bifrost finish an accepted workflow when the connection to its worker breaks just after the worker saves a substep result? Can it keep making progress over a longer run? Test these separately so a slow soak cannot obscure a failed recovery.

**Run the long soak on Cloudflare.** Buildkite submits the run and exits after Cloudflare saves the request. A reviewer can open the result link at any time. Keep the existing PR checks, timeouts and release criteria unchanged.

Both environments are required. Use the same reviewed revision for the short control and the Cloudflare suite. Record results against each of the three checklists in #752.

| Environment | Where it runs | Question |
| --- | --- | --- |
| A · Short control | Local machine or isolated Buildkite job | Does the same workflow recover from both a simulated abort and a TCP disconnect? |
| B · Deployment qualification | Private Cloudflare Worker, Durable Object and Container with dedicated managed PostgreSQL | Does the deployed application sustain progress, recover from the disconnect and wake after going idle? |

## Buildkite budget

Target **15 minutes or less** for each new QA pipeline, with a **20-minute ceiling** from the first agent start through the last job. Count setup, retries, uploads and cleanup against the same budget. Set job timeouts so sequential work fits within it. Record both elapsed time and total agent minutes, including parallel jobs. Keep approvals outside agent jobs.

| Work | Time limit | When it ends |
| --- | --- | --- |
| Short control or protected deployment | 15-minute target, 20-minute maximum per pipeline | Test evidence saved or reviewed image installed. Reuse the installed image for subsequent runs. |
| Launch | 2 minutes maximum | Save the durable receipt and status link. On an ambiguous response, retry with the same ID within budget. |
| One-shot collection | 3 minutes maximum | Fetch and verify one result. If still running, report pending and exit without a passing verdict. |
| Each standard Cloudflare soak | 30 minutes of workload, 45 minutes overall | Cloudflare uploads the verdict or records an incomplete run. **Zero Buildkite agent minutes while waiting.** |

Launch and collection are separate invocations. Never keep a build open across the soak or schedule recurring CI polls. If a control exceeds its budget, report it as incomplete and move the long case to Cloudflare. Do not split the same wait across jobs. These limits apply to the new QA work only.

## A · Local and CI control

### Reuse the current test

[ServerRecoveryAndSoakTests](../../tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs) already starts the .NET server and SDK worker on loopback, clones a [migrated PostgreSQL template](../../tests/Bifrost.Server.Tests/ServerTemplateDatabase.cs) and verifies recovery after an intentional HTTP stream abort. Keep that fast case as the control. For the network variant, change only the worker address and the action taken at the checkpoint.

```text
                            Chaos Toolkit
                                  │ control API
                                  ▼
TUnit ──► Bifrost Server ──► Toxiproxy ──► SDK worker
                │    ▲                          │
                │    └───── memo callback ──────┘
                ▼
            PostgreSQL
```

Only server-to-worker HTTP/2 traffic crosses the TCP proxy. The worker calls the server directly to save its memo. The test client and database stay reachable throughout. Run the Toxiproxy binary in the test's network namespace so it can reach the worker's ephemeral loopback port. A separate container's loopback would point at the wrong process.

### One repeatable experiment

1. **Arrange.** Reuse the mid-step recovery test and its two lease modes, one at a time. Start a private Toxiproxy process with [AsyncResourceStack](../../tests/Shared/AsyncResourceStack.cs). Create a proxy named `worker` with the SDK worker as its upstream. Use the returned loopback listener as the server's handler address. Bound startup and fail on any port conflict.
2. **Admit.** Require HTTP 201. Use [ServerLeaseFaultHarness](../../src/Bifrost.Testing/ServerLeaseFaultHarness.cs) to park attempt one at `AfterMemoWrite` in step two. Keep the existing ten-second checkpoint deadline. This proves the original path worked and the memo committed.
3. **Disconnect.** At the barrier, invoke `chaos run` with a per-case journal. In this variant leave the handler parked until the connection cancels it. Never call `barrier.Interrupt()` as a fallback. Otherwise a broken proxy setup could pass using the original simulated abort.
4. **Recover.** Require cancellation of the parked request and a later attempt that replays the memo. Attach to the original scope without submitting it again. Give the test 30 seconds from reconnection to observe recovery.
5. **Check.** Reuse the existing assertions. The run succeeds at revision 4 with value 40. The memo body executes once and the retry replays it once. Steps one and three each execute once. The persisted history contains exactly steps one, two and three in order. A retry is expected. Repeating the committed substep is a failure.

### What Chaos Toolkit owns

Use one JSON file with the [built-in HTTP provider](https://github.com/chaostoolkit/chaostoolkit-lib/blob/master/chaoslib/provider/http.py) and the [Toxiproxy HTTP API](https://github.com/Shopify/toxiproxy#http-api). Pass only the local control URL to the experiment. Use JSON request bodies, bounded HTTP timeouts and explicit response checks.

| Phase | Action | Required observation |
| --- | --- | --- |
| Steady state before and after | GET `/proxies/worker` | HTTP 200 and `enabled = true` |
| Method | POST `{"enabled":false}` to the same path, then GET | Successful update and `enabled = false` |
| Method | POST `{"enabled":true}` to the same path | Listener restored before the final steady-state check |
| Rollback | Repeat the enable operation | Safe even if already restored |

Use `--rollback-strategy always`. The explicit restore in the method lets the final probe check recovery. The test owns teardown even if the CLI dies. A passing journal proves the proxy changed state. Only the C# assertions establish workflow recovery. No Python extension, application control endpoint or new database is needed.

## B · Cloudflare deployment

Provision one reusable QA deployment with **one active run at a time**. Keep it in Bifrost. Reuse the [steward's protected deployment sequence](https://github.com/lvlup-sw/.github/tree/main/infra/delivery#deploy) for reviewed revisions. Terraform owns durable resources and grants. The `cf` CLI deploys the Worker and its Container image pinned by digest. Ordinary runs use the installed revision. Reject a mismatched digest and prevent redeployment during a run.

```text
Buildkite launch job ──► Access ──► QA Worker ──► HostObject ──► private Container
       ◄── run ID + status URL ───────┘            ▲               │
       exits                           alarm + 5 min probe         │
                                                                  │
Reviewer ──► Access ──► QA Worker ──► private R2 ◄── QA binding ───┤
                                                                  ▼
                                                    dedicated PostgreSQL primary
```

### What to reuse

| Existing component | QA use |
| --- | --- |
| [Steward Worker and HostObject](https://github.com/lvlup-sw/.github/blob/main/infra/delivery/workers/steward/src/index.ts) | Compose [`createCloudflareHost`](../../contracts/sdk/src/cloudflare.ts) in one SQLite Durable Object. Reuse durable ingress, duplicate detection, generation checks, exit monitoring and the controller's alarm. The independent five-minute scheduled Worker calls `probe()` even if the Container is absent. |
| [Steward lifecycle adapter](https://github.com/lvlup-sw/.github/blob/main/infra/delivery/service/Delivery.Steward/Lifecycle.cs) | Follow the [on-demand hosting contract](../operations/on-demand-hosting.md) for readiness, committed ingress receipts, tickets and suspension. Register `AddBifrostOnDemandHosting` on the server. Use the private outbound binding for lifecycle calls and evidence uploads. |
| [Steward infrastructure](https://github.com/lvlup-sw/.github/blob/main/infra/delivery/workers/steward/cloudflare.config.ts) | Give QA its own Access policy, disabled switch, Secrets Store entries, namespace, private R2 bucket and isolated PlanetScale PostgreSQL branch. Leave the steward disabled and its resources untouched. Omit the launcher, status Worker, AI services and GitHub or Buildkite credentials. |

Run the .NET host, SDK worker, Toxiproxy and Chaos Toolkit **inside the same QA Container**. The Worker handles short requests only. Share the three-step workload, checkpoint and outcome checks with TUnit. Use a thin host entry point to run them against the deployed server. Keep proxy control and worker traffic on loopback. This tests the Container lifecycle and managed database path. It cannot establish cross-Container network behavior.

Use a protected migration step to prepare the branch and [install the wake probe](../../scripts/install-wake-probe.sql) with the server's actual pools, limits and lease settings. Connect directly to the primary with verified TLS. Give the Worker a probe-only login and the Container a runtime login. Keep database creation, destructive fixture cleanup, manual vacuum and the local page-count assertion in A. In B, use run-specific scopes and cap admitted work. Reset the disposable branch in the next protected preparation step only after the previous host has exited and its evidence is safe.

### Launch, run and collect

1. **Launch.** On-demand, scheduled and release-candidate runs reuse the same protected Buildkite job. It sends an Access-authenticated `POST /runs` with the Buildkite build ID as the stable run ID, reviewed SHA, expected image digest and an allowed profile. The Worker bounds duration and workload. Reserve the active ID, request digest and absolute deadline in Durable Object storage and submit that ID through `controller.accept`. Return 202 with the status URL only after durable acceptance. Resume an interrupted submission with the same ID. Return the original receipt on identical retries and reject conflicting payloads or overlapping runs.
2. **Release the agent.** Annotate the build with the receipt and link, then exit. A green launch means **accepted**. Cloudflare finishes and cleans up even if nobody collects the evidence through Buildkite.
3. **Execute.** Commit the ingress receipt and run request together in PostgreSQL before acknowledging the controller. Execute bounded workload windows in the Container. Track active work with `DurableWorkerDrain.TryBeginActivity()` through the final evidence write. Record progress after each window, including the generation, elapsed time, accepted scopes and verified outcomes. A process loss during a continuous soak makes that sample incomplete. Never restart its clock and report a pass.
4. **Publish.** Send scrubbed evidence through a generation-checked private binding. Write immutable R2 objects under the run ID, then a final manifest with their digests, revision, timings and verdict. Identical retries are harmless. Reject stale generations and conflicting writes. Authenticated `GET /runs/{id}` reads the stored status and evidence without waking the Container. A collector passes only for a matching, complete, verified result. A missing journal on a fault run, missing windows or an expired deadline cannot pass.
5. **Stop.** Release the activity and let the normal idle handoff stop the Container. Bound every run locally and check the deadline independently on the scheduled probe. On cancellation, expiry or lost progress, fence further work and late success, stop the QA process and retain partial evidence. Reconcile pending input before reopening the slot. Keep a QA-only emergency stop and R2 expiry policy. Neither cleanup nor cancellation depends on a Buildkite agent.

The Cloudflare deadline starts at acceptance and includes startup and evidence upload. The status link shows `accepted`, `running`, then `passed`, `failed`, `incomplete` or `cancelled`. Only a final verified manifest can produce `passed`. An authorized operator can cancel through `POST /runs/{id}/cancel` even after the launch build ends. No Buildkite callback token or second alarm is needed.

### Prove Cloudflare adds coverage

First exercise duplicate launch, lost acknowledgement, stale upload and deadline expiry locally using the [steward cold-host test](https://github.com/lvlup-sw/.github/blob/main/infra/delivery/workers/steward/test/cold-host.mjs) as a reference. Then run a separate live wake check modeled on [the server's cold-process test](../../tests/Bifrost.Server.Tests/OnDemandHostingTests.cs). Commit a timer beyond the idle interval, release all activity and observe actual Container exit. Require a new generation to complete the same workflow once. Repeat with the normal alarm suppressed in QA and require the scheduled probe to recover it. Record due time, wake source, generation and completion time. Probe again with no due work and require the Container to stay stopped. Continuous traffic alone cannot prove scale-to-zero.

## Required qualification runs

Run each case separately on the same deployed image digest. Compare the two standard soaks with identical workload settings. The 45-minute deadline applies independently to each standard soak.

| Run | Procedure | Required evidence |
| --- | --- | --- |
| Disconnect | Run the control and network variant in A. Repeat the network case in B. | Both lease modes recover. Omitting the disconnect in A fails the interruption check. |
| Clean baseline | Run the workload from `ContinuousWorkflowSoakSustainsZeroForkedCursorsZeroLostStepsAndFlatHeapAndBTreePageCounts` for 30 minutes on Cloudflare. For a local comparison select that test with `BIFROST_SOAK_DURATION=30m`. | Record throughput, latency and verified scopes per window. Keep the existing short CI default. |
| Randomized degradation | Run the same workload for 30 minutes. Use Chaos Toolkit to add a bounded Toxiproxy latency toxic with jitter during the middle of the run. Verify it is active, remove it and check restoration. Also remove it on rollback. | Record the journal, settings and actual fault timeline. Compare progress before, during and after degradation with the clean baseline. Jitter does not guarantee exact replay. |
| Cold recovery | Run the two live wake cases above with and without the normal alarm. | One continuation per case after confirmed shutdown. Idle probes cause no starts. |
| Extended soak | Schedule a longer run through the same launch job. Set the workload duration, admission cap and absolute time limit in the reviewed profile before acceptance. | Account for all windows through publication. The longer profile changes only the Cloudflare budget. |

Keep hard disconnects separate from the continuous workload. It expects each start and attach to succeed. Swallowing errors would hide lost work. For each window require every submitted scope to receive an acknowledgement. Compare the exact expected scopes against the persisted runs for that window before any pruning. Fail on missing, duplicate, unexpected or incomplete runs. The existing query checks only the rows it finds.

## Execution and evidence

- **Local first.** Use [existing services](../../scripts/ci/test-services.sh), `BIFROST_ALLOCATION_TEST_CONN` and TUnit's `--treenode-filter`. Opt into the network variant explicitly. A requested run fails on missing tools, a skipped test, an unobserved fault, a timeout or a failed assertion.
- **Short checks only on agents.** Reuse [service setup](../../scripts/ci/services.sh) and the validation image in a credential-free job for A. Keep the [20-minute server test timeout](../../scripts/ci/coverage.sh). Separate protected deployment and launch jobs from PR execution. Pin the proxy binary by checksum and lock the Toolkit CLI and its Python dependencies. Keep both out of product packages.
- **Keep the existing outputs.** Save TUnit TRX for A, the Toolkit journal for fault runs and a scrubbed summary for both. Use `ci-out/` locally and for collected artifacts. Include revision, tool versions, lease mode, timings, attempts and outcome. Exclude connection strings, lease tokens and captured credentials. Dispose the proxy on every exit.
- **Report qualification.** Verify the launch job exits on receipt and Cloudflare finishes with no agent attached. Confirm an interrupted run cannot pass. Compare defects, flakiness, diagnosis time, agent minutes and Cloudflare and database cost against A. Attach scrubbed summaries and private evidence links to #752. Send candidate-matched resilience and sustained-load results to sections 1 and 3 of #335. Multi-replica load, database failover, restore, witnessed handover and the steward’s own live activation checks remain separate.
