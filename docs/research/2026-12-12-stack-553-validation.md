# Workflow correctness after the three initiatives

The review covers [authoring](https://github.com/lvlup-sw/bifrost/pull/549),
[consumption](https://github.com/lvlup-sw/bifrost/pull/550) and
[the prototype](https://github.com/lvlup-sw/bifrost/pull/552). The original
stack tip was `14a883ec`. Remit prepared the approved extra file lists in
`stack-553-correctness` v2. The checks below separate the repairs from the
decisions still needed before rollout.

## What failed and what now detects it

| Finding | Failure before repair | Regression evidence |
| --- | --- | --- |
| A1 | Generation changes could obscure a completed run. | WorkflowRunStatusTests and history tests compare recorded outcomes, rollback and supersession. |
| A2 | A retry could acquire a later invocation ID. | WorkflowAdmissionReplayTests compare the full receipt before and after progress and exercise legacy conflict. |
| A3 | Local cancellation could abandon a late effect. | LocalWorkflowHostTests pause policy, dispatch and unwind and check permission and compensation counts. |
| A4 | Signal version alone could change without a new activation. | TypedSignalIngressTests and TypedSignalTests vary reader order, version, options, retained deployments and static initialization. |
| A5 | A policy could hold a delivery lock or shutdown could dispose an active gate. | Contended starts, one-connection staging, stale grants and blocked local signals exercise the boundaries. |
| A6 | Restart could repeat an email or lose a dependency permit. | WorkflowHarnessTests restart twice in backoff, check one email and two attempts, then compare state. |
| B1 | A conversion could run unverified user code. | Inline binding, fragment, branch and architecture tests require checked lowering across generated roles. |
| B2 | Field and nested decision payloads could escape reader validation. | SerializerContractTests exercise configured fields, collections, recursion and opaque readers. |
| B3 | The convention scan missed two fields alongside a property. Package smoke ran only on .NET 10. | Symbol fixtures cover generated fields and extensions. Both exact package targets must report every required case. |
| B4 | A source break and gaps in reader and retry checks needed separate verification. | Old binaries, rebuilt subclasses, composition, whitespace fixtures, inaccessible members and alternate retry paths exercise the boundaries. |
| B5 | A .NET 10 consumer loaded .NET 11 references and failed with CS1705. | Both host targets now check reference metadata and exchange checkpoints in both directions. |
| C1 | A timeout decision could fail instead of following rejection. | ApprovalResolutionTests, durable recovery and harness tests cover all decisions. |
| C2 | The editing comparison had no participants or observations. | Keep the decline. The protocol below identifies the evidence still absent. |

## Runtime and recovery

The combined changes through signal activation (`ace781b6`) built with SDK
11.0.100 with zero errors and warnings. The solution run passed 6,777 tests,
skipped 108 and failed none. The skips included separate recovery, migration,
provider, child-process and opt-in benchmark fixtures. The 31 Docker worker
and template checks ran. Fast gates and the local CI image's secret scan and
quality step passed. The first standalone foundation run timed out reading
PostgreSQL schema metadata. The isolated test passed and the subsequent
durable project run passed 672 with 52 skips.

On .NET 10.0.11 and 11.0.0, `736808a1` passed 36 local client and host
cases, 20 compensation cases, six PostgreSQL parity cases and 130 repeated
host cases. The typed local host refuses compensation on non-dispatch nodes
and in child workflows. A compensable handler that never returns can delay
shutdown. On the original combined branch at `669d5e5b`, 46 testing-library cases passed with no skips.
The original backoff, dependency and timeout cases failed on each target.

We admitted an approval-first integer workflow with state 42 on PostgreSQL
17.12 using the original binaries. After that process exited, the new reader
reopened the same ID and state. Replay returned Conflict. The database still
held one delivery and one run. Two live processes then shared a fresh schema.
The new reader refused the old unversioned receipt. After approval of a new
start, the old reader incorrectly returned a populated first invocation.
The new reader returned the original null. The two deliveries had two runs.
The graph and activation stayed at `60b123b35d6e` and `968a9ee986de`
respectively. Separately, the signal tests require a new activation on a
version-only edit and preserve the old wait under its original reader.

**Do not mix replay traffic.** Follow the [cutover procedure](../operations/service-release.md#cut-over-workflow-admission-and-signal-readers).
The baseline is unsafe for rollback after new writes. These disposable
schemas do not establish which deployments or unversioned deliveries exist
in production. Operators must inventory them before enabling admissions.

### Cost of admission and compilation

Release .NET 10 with four logical processors, local PostgreSQL and two writer
connections. We alternated baseline and candidate in ABBA order with two
processes per revision. Each worker warmed up ten times and performed 60
fresh starts and 60 matched replays per process, using the same approval
workflow and in-memory grant. All measured calls succeeded. Each cell gives
median and p95 milliseconds. Pool time measures writer connection checkout
including queueing. It excludes the Marten read pool.

| Clients and operation | Calls per revision | Original | Through T-07 | Original pool | T-07 pool |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 fresh | 120 | 6.294 / 6.646 | 6.248 / 7.152 | .0053 / .0107 | .0032 / .0053 |
| 1 replay | 120 | .542 / .944 | .722 / 1.259 | .0037 / .0065 | .0033 / .0057 |
| 4 fresh | 480 | 16.468 / 26.684 | 14.093 / 26.079 | 7.504 / 13.323 | 6.799 / 12.780 |
| 4 replay | 480 | 1.188 / 1.696 | 1.071 / 1.537 | .535 / .809 | .311 / .524 |

Uncontended replay cost increased. Four-client checkout times fell in this
sample. These measurements on a shared machine give no production guarantee.
Sixty fresh coordinator compilations of the same typed invoice per revision
had median/p95 times of 179.57/290.55 and 151.26/228.08 ms including parsing
and diagnostics. Five alternating Release builds of Bifrost.RuntimeParity
with warm dependencies, a touched catalog and shared compilation disabled
had medians of 2.42 and 2.58 seconds. Mean times were 2.52 and 2.48 seconds.
There is no clear end-to-end build speed change.

## Independent review corrections

The first combined review at `f2ecb7fd` exposed four additional failure paths.
The fixes through `178d5d97` covered these cases.

- A version and reader pin could hide a scalar, nested type or union case
  substitution. Activation now includes a canonical digest of the recursive
  reader shape. Equivalent recursive readers retain their identity. The two
  targets passed 69 signal, generator, serializer and payment checks.
- Timed compensable dispatches could lose late results. Typed local preflight
  refuses them. Hosted shutdown now drains workflows before stopping the
  dispatcher, subject to the host deadline. A reentrant shutdown test failed
  in the solution run before the lease checked closure after authorization.
  Both targets passed 34 host checks and 170 repeat cases after repair.
- Concurrent fork arms could record results in a different order from replay.
  Each node occurrence now keeps its own effect and attempt cursor.
- Shutdown could wait forever for an idle dispatcher with a fork arm in
  retry backoff. The idle wait now observes closure. Both targets passed
  all 50 testing-library checks, including the two-pool ordering and shutdown
  barriers.

At `22bd3856`, the two targets passed 54 harness cases. A paused fork
can no longer authorize restart while another arm is executing. Replay
preserves invocation and rollback IDs used to build compensation requests.
Both cases failed on the preceding implementation. All 32 PostgreSQL signal
cases passed across the two targets. Retained readers distinguish sequences,
sets, stacks, maps and constructor defaults. Unknown collection semantics
fail preflight. Freezing metadata changed the missing-reader exception in
the full run. After restoring NotSupportedException at `a41d7caf`, the six
local signal cases passed on .NET 10.

The PostgreSQL failover fixture needs distinguishable endpoints. With the
default rootless network both clusters advertised the same address, port
and timeline. The baseline and candidate both failed the stale-write test.
Both passed the unchanged test with a bridge-networked witness. See the
[recovery assumptions](../operations/postgresql-recovery.md) for providers
that preserve endpoint identity. The EF migration tool needed an explicit
net10.0 target for the multi-target schema project.

## Combined verification

The corrected product tree at `0c4294d7` passed fast gates and built without
warnings or errors. The solution passed 6,773 tests with 108 skips and no
failures. The pinned validation image passed secret scanning, conventions,
quality, contract generation and tests, and TypeScript conventions after
the contract job selected the image's SDK 11. The npm installs still
reported advisories in the existing dependency locks.

The additional source validation script initially referenced a deleted
generator test assembly. At `b0b7f75b` it ran the current 438 generator tests
and finished successfully. The PostgreSQL durable suite passed 736 cases
with 11 skips. All 12 native payment checks passed on .NET 11. The run
also exercised schema upgrades, managed replay, runtime parity, Order
Export and PR Assurance. These suites overlap the solution run.

## Consumer compatibility

With Contracts 0.28.0, the .NET 11 compiler rejects a third-party
WorkflowStartResult subclass with CS9382. Four unchanged binaries compiled
against 0.23.0 or `7d063d37` loaded the replacement on both runtimes.
An exhaustive .NET 11 switch threw SwitchExpressionException for an old
plugin subclass. An explicit fallback handled it. Composition compiled on
both targets. Omitting Rejected or Superseded produced CS8509 on .NET 11.
The package owner still needs to decide whether to accept the source break.
No package publication or registry reservation is implied by these checks.

The package probe packed 24 archives from the runtime at `c945e663`
with test version `3.0.0-r3.gc945e6639ddf`. Each target passed all six
Basileus cases against byte-checked archives. The previous check ran only
five .NET 10 cases. The delivery template passed all 24 cases. We used a
temporary rootless Docker daemon with host networking for the image build.
The worker isolation checks ran unchanged. The Contracts JavaScript suite
passed all six checks and the documentation build generated 92 pages.
The .NET 10 and 11 public-surface suites passed three and four checks
respectively. They permit only the three known closed families on .NET 11
and no public unions on either target.

## Initiative C remains declined

On the original combined branch at `669d5e5b`, the experimental suite passed 111 cases per target with no
skips. The packaging isolation probe passed. Running
`BIFROST_CPU_SET=8-11 bash scripts/measure-imperative-probe.sh /tmp/comparison.csv`
gave eight paired rounds of 128 runs per form, workflow and target, or 8,192
runs. Each pair below gives plan then method. Values are medians across rounds.
Roslyn versions were 4.14.0 and 5.12.0. Graph prefixes matched across forms
and runtimes for Invoice (`3a92f0f80b38`) and Order (`91b8cee3e540`).

| Target and workflow | Clean ms | Edit ms | Local p95 µs |
| --- | ---: | ---: | ---: |
| .NET 10 Invoice | 30.98 / 63.48 | 35.95 / 52.19 | 81.50 / 94.50 |
| .NET 10 Order | 34.39 / 54.31 | 32.22 / 42.98 | 128.00 / 132.60 |
| .NET 11 Invoice | 49.87 / 68.70 | 44.01 / 55.11 | 94.35 / 92.45 |
| .NET 11 Order | 51.88 / 67.88 | 44.49 / 55.95 | 103.30 / 111.50 |

The timeout discrepancy in the [original comparison](https://github.com/lvlup-sw/bifrost/blob/14a883ecba5054e02a2005b3dbb099840520f884/docs/research/2026-12-12-imperative-comparison.md)
has been repaired. That does not establish better editing outcomes. No paired
human study ran for [issue 547](https://github.com/lvlup-sw/bifrost/issues/547).
Before reconsidering adoption, have each participant edit both forms with
the order counterbalanced. Include a second reminder and record unsupported
edits, time to first correct run, errors and recovery time. Verify equivalent
events and final state and repeat the runtime and compilation study on that
revision. Keep the experiment out of shipping packages.
