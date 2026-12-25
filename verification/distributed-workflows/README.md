# Reproduce the distributed workflow checks

[Revision 14](../../docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md) defines the architecture, guarantees, assumptions and measured results. This directory contains executable protocol models, SQL fixtures and observations. No Bifrost library host, application database or deployment is needed.

## Prerequisites

Run from this directory on Linux. The checked environment used Python 3, Lean 4.36.0, Z3 4.16.0, OpenJDK 25 and TLC 2.19 from [TLA+ tools v1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4). Put `java`, `z3` and `lean` on PATH or set `LEAN` to the Lean executable. Supply `TLA2TOOLS_JAR` pointing at the local jar. Its tested SHA-256 is `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.

For live checks set `PG_BIN` to the directory containing PostgreSQL 16 server and client binaries. The recorded runs used 16.10. Use an unprivileged account with temporary storage for private clusters. The drivers initialize disposable data directories, use Unix sockets, interrupt replication, stop their own writers and promote standbys. They do not accept an existing connection string.

## Verify

```sh
sha256sum --quiet -c verification.sha256
python3 -B verify.py --suite all --logs /tmp/bifrost-replay
```

The default suite compiles the entire Lean inventory, audits dependencies, runs Z3, checks positive TLC configurations and requires specific counterexamples and reachability witnesses. It replays saved observations. To capture new PostgreSQL observations for caller transactions, payload and membership, and final-arm recovery, run the following instead.

```sh
python3 -B verify.py --suite all --pg-bin "$PG_BIN" --logs /tmp/bifrost-live
```

`--suite five` selects the five joint guarantees and their supporting replays. `--suite proofs` runs Lean and Z3 without TLC. Use `--suite models` or `--suite controls` to isolate TLC checks. See `python3 -B verify.py --help` for protocol-specific selections. To replay a live capture, replace `--pg-bin "$PG_BIN"` with `--history /tmp/bifrost-live/history.json --capture /tmp/bifrost-live/capture.json --arms /tmp/bifrost-live/arms.json` and use a different log directory. The checked-in inputs stay unchanged.

## Check the running Bifrost kernel locally

Run this opt-in suite from this directory with the repository .NET SDK, Lean and TLC on PATH (set `TLA2TOOLS_JAR` as above).
Set `BIFROST_ALLOCATION_TEST_CONN` and `BIFROST_RECOVERY_CONTROL_TEST_CONN` to disposable databases on **two distinct local PostgreSQL clusters**.
The managed recovery fixture creates and drops databases on both. Use roles with database creation rights.
The first connection also needs schema creation rights. No remote deployment is required.
Use a fresh database for each schema version. The existing Durable tests migrate it and leave test data behind.

```sh
python3 -B verify.py --suite runtime --logs /tmp/bifrost-runtime
```

The runner selects the existing TUnit cases, runs them serially and reads only new observations from a temporary directory.
Missing data or a failed test stops the run. The optional log directory retains `runtime.json` and TLC output.
The ordinary test run keeps its concurrent arm release. Neither CI nor `--suite all` starts the local runtime suite.

The seventeen arrays in `runtime.json` are in this order.

| Source | Rows | What the models check |
| --- | --- | --- |
| `ExpiredLeaseCannotWriteBeforeOrAfterReplacementAndOutcomeCanRollBack` | Lease ordinal, live bit, revision, outcome count, occupied slots | The expired holder and the replaced holder leave state unchanged. Rollback restores the prior state. Valid completion and replay leave one result and release one slot. |
| `KernelTwoHostFourArmForkJoinConcurrencyRaceParityAsync` | Remaining count, joined flag, sorted terminal arm indices | Four handlers enter on two hosts. Release indices 2, 0, 3, 1, reading a committed snapshot between releases. Each settlement consumes one arm. The parent joins after the fourth. The test separately counts post-join executions. |
| `GrantNextHonorsTenantAndKeyTurnsBusyFencesAndCapacity` | Tenant ordinal, occupied slots after grant and after completion | The strict allocator receives four requests per tenant in three consecutive groups. Nine productive turns with one slot keep all three tenants backlogged. Each misses at most two selections. |
| Managed recovery endpoint switch | Initial, persisted and follower epochs, renewal count and 40 delivered epochs | The host renews once. The first 20 sends use the first epoch. Every send prepared before the switch and dispatched afterwards uses the renewed epoch. A separate TUnit case rejects in-flight writes before and after renewal. |
| Transactional admission | Remaining quota, converted reservations, pinned inputs and work | While a concurrent duplicate waits, a separate session sees no effect. The winning transaction consumes one quota unit and creates one work item. Conflicting, invalid and full requests add nothing. |
| Caller-owned and standalone completion | Outcome notices and result documents | Retrying through either entry point and changing the payload preserve one notice and one result per visit. |
| Elastic then protected capacity (two arrays) | Allocations for tenants A, B and C | Two grant calls race. Check borrowing, reservation protection, handoff to returning tenants and conservation across a stale retry. |
| Capacity change | Revision, ceiling, allocated and waiting | Pending and active work prevent a change. After drain the limit shrinks from two to one, then grows to three after another drain. |
| Supervision at 32 and 160 items (two arrays) | Reclaimed ordinal and occupancy, then final page size and occupancy | Each one-item page finds an expired lease. Reclaim and finish both, leaving one live allocation. |
| Kernel pacing | Depth, elapsed and quiet microseconds, flush decision, then capped start targets | Sample the production predicates at synthetic monotonic timestamps around 50 µs of silence, 1000 µs of elapsed time and 128 items. |
| `AdaptiveFillingProbesAllBoundariesAndReconcilesAmbiguousCommitsAtomically` | Depth, elapsed, quiet, ordinary head age, recovery head age, flush decision; plus doubled targets and durable lane version | Exercises `AdaptiveLanePolicy` (`target = min(cap, max(low, 2 * previous))`, separate ordinary and recovery head age cutoffs) and atomic `commit_lane_batch_v1` crash reconciliation with receipt idempotence. |
| `ClaimMixedFloorBatchGuaranteesRecoveryBoundUnderOrdinaryFloodAndPreservesCursor` | Batch cap, recovery floor, available ordinary/recovery counts, selected counts, cursor-preserved flag | Exercises `bifrost_allocation.claim_mixed_floor_batch` (`ordinary = min(n, B - min(F, r))`, `recovery = min(r, B - ordinary)`), FIFO recovery order, mutual slot lending, and ordinary cursor preservation across recovery-only drains. |
| `MultiCellEscrowConservesCapacityUnderRetriesFreezesAndOnlineResize` | Total units, free, granted, in-transit, budget/floor/conservation violation counts | Exercises multi-cell `CapacityEscrowCoordinator` across two PostgreSQL databases: debit/credit certificates, duplicate credit open during freeze, lost-ack retries with zero timeout refund, unsafe shrink refusal, and safe online shrink/grow. |
| `CrossDomainInvocationAndReplyAreExactlyOnceUnderDuplicatesReorderingCrashesAndSupersededVisits` | Target starts, source advances, durable inbox receipts, applied outbox rows | Exercises cross-domain `domain_invocation_outbox` and `domain_invocation_inbox` across two PostgreSQL databases under duplicates, conflicts, restarts, and superseded visits (`Bifrost.Server.Tests` separately exercises HTTP/2 relay and epoch routing). |
| `BucketOwnershipMovePreservesSingleWriterZeroLostWritesAndUncertainChargesAcrossInterruptions` | Epoch, move phase, source/target write-accept bits, acknowledged writes, uncertain work charges | Exercises `Prepare -> Seal -> Copy -> CAS Decide (e -> e+1) -> Enable`, stale-epoch fencing, and uncertain work charge preservation (`RealPostgresStreamingReplicationPromotionPreservesProtectedPrefixAndUncertainCharges` separately exercises live PostgreSQL 16 `pg_basebackup -R` and `pg_ctl promote`). |

Lean applies `Kernel.transaction`, `Continuity.Step.serve`, `Shared.accepts`, `Shared.combine` and `Adaptive` (`Wait`, `target`, `ordinary`, `repairs`).
TLC uses `Contract.Scalar`, `Snapshot`, the `Continuity` selector, `Adaptive.Due`, and the five Revision 14 production replay invariants.
The replay also checks the concrete schedules and accounting above. Both tools must reject each of 21 deliberately corrupted histories (16 baseline + 5 Revision 14 negative controls).

### Scope of local production checks vs formal models

All five Revision 14 guarantees from issue #652 are exercised by local PostgreSQL acceptance suites and replayed against Lean 4 and TLC above:

| Area | Production runtime path verified | Separate standalone / model checks |
| --- | --- | --- |
| Ownership | `WorkflowKernel.BucketMoves.cs` (`Prepare -> Seal -> Copy -> CAS Decide -> Enable`, fenced writes, protected-prefix recovery) + `Bifrost.Server` bucket-epoch routing middleware + live PostgreSQL 16 `pg_basebackup -R` / `pg_ctl promote` test. | Multi-region network partition injection remains modeled in `Five.tla` / `Continuity.tla` (`--suite five`). |
| Invocation | `WorkflowKernel.CrossDomain.cs` (`domain_invocation_outbox` / `domain_invocation_inbox`) across two PostgreSQL databases + `Bifrost.Server` HTTP/2 relay endpoints (`/bifrost/v1/domains/{invocations,replies}`). | Unbounded adversarial message reordering across 3+ domains remains modeled in `Five.tla` (`--suite five`). |
| Capacity | `WorkflowKernel.CapacityEscrow.cs` (`capacity_policy`, `capacity_unit`, `capacity_transfer_outbox`, `capacity_transfer_receipt`) across two PostgreSQL databases with HMAC certificates, credits open during freeze, and coordinated online resize. | Arbitrary multi-cell transfer graphs remain proved in `Escrow.lean` / `Five.tla` (`--suite five`). |
| Recovery | `AdaptiveLaneAdmissionQueue` + `bifrost_allocation.claim_mixed_floor_batch` enforcing `0 < F < B`, FIFO per class, mutual slot lending, and preserved ordinary cursor across recovery-only drains. | Symbolic `floor(k/F)+1` progress over unbounded steps remains proved in `Adaptive.lean` (`--suite adaptive`). |
| Batching | `AdaptiveLanePolicy` (`target = min(cap, max(low, 2 * previous))`, separate ordinary/recovery head ages) + `DurableLaneBatchCommitter` (`commit_lane_batch_v1`) with ambiguous-commit crash reconciliation. | Probes check decision boundaries at synthetic monotonic timestamps, with no claim about OS timer jitter. |

The separate `five` suite covers the unbounded protocol models and SQL fixtures. Its results complement (and do not substitute for) these production runtime histories.

## Additional physical schedules

These standalone probes add concrete database histories beyond the live captures. The shared-bucket runs compile a libpq pipeline client using `cc` and the PostgreSQL installation's sibling `include` and `lib` directories.

```sh
python3 -B postgres_probe.py --pg-bin "$PG_BIN" --output /tmp/bifrost-projection
python3 -B cells_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-cells
python3 -B shared_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-combined
python3 -B shared_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-handoff --handoff
python3 -B continuity_probe.py --pg-bin "$PG_BIN"
```

## Terminal-lane benchmark

Recompute the historical comparison without starting a database.

```sh
python3 -B test_compact_report.py
python3 -B compact_report.py
```

For fresh data use the .NET 10 SDK, available NuGet dependencies and PostgreSQL as above. Build the non-publishable fixture. Run serially on an otherwise idle host. Set `CORES` to four available physical cores. The original comparison used `4,6,8,10`. Isolation used the default affinity.

```sh
dotnet build ../benchmarks/postgres-dispatch/CombinerBench -c Release
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode sweep --smoke --output /tmp/bifrost-smoke.csv
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode compare --cursor-only
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode compare --warning-only
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode isolate --output /tmp/isolate.csv
for mode in compare low-spin timers sweep; do
    taskset -c "$CORES" python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode "$mode" --output "/tmp/$mode.csv"
done
python3 -B compact_report.py --isolate /tmp/isolate.csv --compare /tmp/compare.csv \
  --low-spin /tmp/low-spin.csv --timers /tmp/timers.csv --sweep /tmp/sweep.csv
```

The report requires matched windows, correct ordering, complete job counts, valid fault outcomes and CPU samples. Smoke data cannot substitute for timed windows. The FIFO control reconstructs revision 13 pacing. The switches that disable individual policies exist only in the isolation experiment.
