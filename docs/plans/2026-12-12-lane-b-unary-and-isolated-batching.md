# Lane B implementation plan for unary execution and isolated batching

2026-12-12 · #528, #533, #534 · `claude/workflow-group-commit-fusion-a7c947`

[T-02c in the kernel design](../designs/2026-12-11-embedded-workflows-on-the-shared-kernel.md)
remains open. This plan implements the recovery work under the
[#528 campaign](2026-12-11-issue-528-gate-campaign.md). It does not change its gates.
The deliverable is one verified production build. Every execution strategy in that
build must preserve the same attempt semantics.

## Starting evidence

Use `fe46b012` as the code and evidence checkpoint, `713e688c` as the original
performance control and `8469a795` as the frozen integration control. Confirm the
actual branch head and diff before work. Keep the negotiated endpoint on
`codex/528-duplex-prototype` at `a788e691` as an isolated comparator. It has
permission for experiments only.

| Five-round series | 2,048 vs original | 20,000 vs original | Other finding |
|---|---:|---:|---|
| Unary `piperepeat`, 64 warm-ups | −5.78% | −1.71% | Shallow gain over frozen below the noise threshold |
| Unary `pipewarm`, extended | −5.96% | −0.15% | Embedded 20,000 fell 3.65% vs frozen |
| Duplex `reuse64`, 64 warm-ups | −6.44% | +12.49% | Shallow rate 2,032.5 against a floor of 2,107.2 runs/s |
| Duplex `reusewarm`, extended | +3.90% | +13.70% | 5,178 median grouped requests for 60,000 steps |

These are separate experiments. Their percentages cannot establish a crossover
between paths. Repeat contenders together. The [raw summaries](../architecture/benchmarks/528-t02c-summary.csv)
also show that extended warm-up can conceal a shallow miss. Keep both protocols.

## Execution order

Establish the common tests and counters first. Develop unary improvements,
ready-work batching and fault injection in parallel against the same base. Keep
each change independently measurable. Combine only the survivors, then decide
whether workload selection adds value. Neither track waits for Lane A.

### 1. Define the common attempt boundary

- Trace `ServerWorkflowRuntime` → `HttpStepExecutor.ExecuteCoreInternalAsync` →
  SDK → `ServerStepStore` and the fenced lane transition. Retain one implementation
  of outcome, permit and retry decisions. Avoid introducing another durable queue.
- Give each attempt its own identity, lease, generation, expected revision, deadline,
  trace, cancellation, heartbeat, memo state, continuation, response and completion.
  Never key lifetime by work ID alone. Preserve the effect identity on legitimate retries.
- Resolve the current deployment for each attempt. Recheck eligibility after any
  queue wait. Drop superseded or expired work before sending. Keep the existing
  database fences even when all local checks pass.
- Record queue time, batch occupancy, attempt count, sends, HTTP streams, actual
  writes where observable, bytes allocated, CPU, permit lookups, recovery time
  and latency percentiles. Keep expensive tracing in separate diagnostic runs.
  Verify that instrumentation leaves the baseline within campaign noise.

### 2. Optimize unary execution

Profile the 64-warm-up 2,048 case first. Separate startup and steady-state samples.
Use `HttpStepExecutor.cs`, the SDK handler registration and the workflow runtime
to isolate request construction, serialization, response parsing, routing waits
and continuation scheduling. Compare one change at a time against unchanged unary.

Reproduce promising parts of `trialspan` from the retained evidence before combining
them. Test fragmented UTF-8 and trailing data, signed requests, memo ordering,
cancellation and buffer lifetime. Preserve the existing wire bytes where signing
requires them. Do not skip fresh deployment reads or effect checks. Keep immediate
unary execution available for every supported peer.

### 3. Batch ready work with independent HTTP/2 streams

Start with compatible workflow attempts already ready at the same scheduling turn.
Do not delay a lone request to fill a group. Bound preparation by count, bytes and
remaining deadline. Compare small group limits against immediate unary. Keep pool
and tenant admission authoritative in the kernel.

- Group preparation only across compatible tenant, destination, deployment,
  job version and transport settings. Preserve per-attempt credentials and tracing.
- Share immutable preparation and scheduling where profiling supports it. Issue
  one ordinary request per attempt on its own HTTP/2 stream. Start each independently
  and deliver results as they arrive. No shared cancellation token, response decoder,
  completion barrier, buffer lifetime or retry decision across attempts.
- Isolate synchronous setup failures and individual queue saturation. Bound pending
  bytes and outstanding sends per destination. Prevent one stalled route from
  occupying all capacity. Release each reservation exactly once on every exit.
- Measure whether the HTTP stack actually coalesces writes. Do not equate fewer
  scheduling operations with fewer requests or assume control over socket flushes.
  If grouping brings no signal, retain the evidence and remove the added machinery.

A stream reset must affect only its owner. A connection or worker can already fail
across streams. Compare the affected attempts and recovery time to unary under the
same failure. Never replay a group. Once a send may have occurred, only the existing
fenced recovery path can authorize another attempt.

Use the isolated duplex branch to reproduce the difference, including a bad
correlation ID, a response above 4 MiB and a reader lagging by more than 64 queued
frames. Its shared decoder can terminate healthy siblings. Do not promote that
path as failure-isolated. If independent streams cannot meet the target, document
the residual cost and get a decision before changing the wire contract, durable
acceptance protocol or public SDK. Continue independent work in the meantime.

### 4. Prove fault isolation

Add deterministic, barrier-driven cases in `Bifrost.Server.Tests` and
`Bifrost.Server.Sdk.Tests`. Run the same fixtures with immediate unary, forced
grouping and any selected policy. Use real HTTP/2 and PostgreSQL for boundary
cases. Count handler entries and external calls and inspect durable outcomes,
revisions, leases, checkpoints, slot counts and remaining work after recovery.

| Injected condition | Required assertion |
|---|---|
| Throw during setup or handler execution, malformed or oversized result, reset one stream | Only that attempt fails. A healthy sibling commits once without retry. |
| Slow reader, stalled handler or full queue | Memory and outstanding work stay bounded. A healthy sibling and another tenant progress before the stall clears. |
| Cancel before submission, during upload and after a heartbeat | An unsent item never runs. A running item sees its own cancellation. Its sibling remains live. |
| Same work ID on two leases, late old result, revision or generation change | Old frames cannot advance, cancel or erase the newer attempt. |
| Deployment changes while queued, mixed SDK versions, signed or custom transport | Fresh route and supported protocol on every send. No downgrade or ambiguous inline resend. |
| Connection loss or worker restart after a partial set of results | Committed results stay committed. Reconcile each unresolved attempt independently, including a result received before its commit. |
| External permit granted before disconnect or inserted at transition | Unconfirmed effect enters review. No advancement, acknowledgement or duplicate external call. |
| Two hosts at capacity, replacement and recovery | Pool and tenant caps hold. Open carriers plus slots equal active count. No sharding with kernel leases. Keep the two-host test at its cap. |

Include negative controls that demonstrate the tests detect cross-attempt failure.
Run the dedicated grant and completion crash checks. Block promotion on any safety
failure regardless of throughput.

### 5. Decide whether to select by workload

On the same build compare forced unary and forced grouping across sparse arrivals,
bursts, sustained concurrency, small and large payloads, short and slow handlers,
mixed routes and a degraded endpoint. Record p50, p95, p99, throughput, CPU, queue
wait and saturation. Distinguish the cost of preparation from the cost of selection.

Only build a selector if the winning path varies reproducibly by workload and the
campaign gain rule supports the difference. Start with a deterministic rule based
on compatible ready count, bytes and deadline slack. Use unary for sparse arrivals,
unknown capability, unsupported transports or overload before submission. Never use
benchmark labels, run depth, warm-up count or future arrivals. Test the threshold
on both sides and under shifting load. Verify against the best fixed strategy on
held-out mixed workloads and include the selector overhead. Reject it if a simpler
fixed strategy performs as well within noise or any guard fails.

## Acceptance and handoff

1. Build Release cleanly. With `BIFROST_ALLOCATION_TEST_CONN` set, run Server,
   Server SDK, Durable, Architecture and affected suites. Report skips by fixture,
   run both crash checks and `bash scripts/ci/fast-gates.sh`. Preserve public APIs,
   schema and durability for T-02c. Keep Durable independent of Platform.Contracts.
2. Follow [campaign sections 3 and 7](2026-12-11-issue-528-gate-campaign.md#3-measurement-protocol).
   Use the Lane B benchmarks and `verification/benchmarks/postgres-dispatch/ab.py`.
   Interleave original, frozen and candidate on a dedicated T1 Azure VM. Include
   forced modes in diagnostic comparisons. Qualify the actual shipping configuration
   in a fresh five-round comparison. No picking different binaries per cell.
3. Run three exploratory rounds at 2,048 and five acceptance rounds at 2,048 and
   20,000, separately for `--warmup 64` and `--warmup 2048,2048,2048`. Include
   embedded and HTTP/2 workflows plus hosted FIFO and Relaxed 20,000-job controls
   in each batch. Retain the campaign latency and drain guards. Discard invalid
   sessions in full, including missing completions, residual work, failed attempts
   outside fault tests or fdatasync drift over 25%. Preserve the rejected data.
4. In every server depth and warm-up combination require median throughput ≥97%
   and WAL/run ≤103% of the matched original. Apply the campaign retention rule
   against the declared comparison arm, including frozen for the recovery claim.
   Gains must reach 3% and twice the session CV. No guard may regress over 3%.
   Report both baseline ratios, ranges, spread and CV. Do not average away a miss.
5. Retain manifests, binary hashes, raw rounds, WAL windows and telemetry. Update
   `528-campaign.csv`, the T-02c rounds, summary and compressed telemetry, the
   design and campaign plan. Commit verified changes and evidence locally.
   If the winning build passes, close T-02c and follow T-03 through T-07 in design
   order. Respect the U-1 decision before T-04, T-05 visibility requirement and
   T-07 certification and major-release boundary. Combined claims belong to phase 7.

Lane A owns dispatcher, allocator except fused workflow paths, allocator migrations,
`BifrostBench` and `compare.py`. Coordinate only for shared interfaces, invariants,
`workflow_pending` or a required allocator change. Keep controls stable during runs.
Integrate agreed handoffs at task boundaries. No continuous rebases.

At this checkpoint estimated compute inside Lane B's $30 reservation is $7.232,
leaving $22.768 before ancillary charges. The earlier $0.904 sync is already in
the shared ledger. Check actual spend before provisioning. Record hours and costs,
export evidence, delete each dedicated resource group and verify absence. Coordinate
before extending the reservation and ask before exceeding $90 combined. No push,
PR or changelog change.
