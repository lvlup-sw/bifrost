# On-demand hosting and Worker placement

**26 December 2026 · Local evidence · Keep delivery disabled**

The .NET kernel can recover a committed wait after process loss without a working notification or alarm.
The initial studies used `50cdf2fa`. The final integration base is [`4bf4da5e`](https://github.com/lvlup-sw/bifrost/tree/4bf4da5edbbf77ce63f14504e26d824fa2484154).
Keep the resident deployment as the control. No result here qualifies a Cloudflare region or an image for production.

| Question | Current choice | Evidence that would change it |
| --- | --- | --- |
| Where is the next wake recorded? | Read PostgreSQL directly. Keep alarms advisory. | A projection with complete writer coverage and a net saving on the deployment mix. |
| When should an idle host stop? | Test 30 seconds of quiet with a five-second keep-warm window. | Measured cold starts, billing and deadline misses from the target region. |
| How is a missing alarm repaired? | Use an independent primary read. Stage a five-minute interval. | A cheaper interval meeting the product's recovery budget, including database wake costs. |
| Where should a job execute? | Keep .NET local by default. Exercise a read-only status lookup on the private Worker path. | A repeatable benefit for that job after accounting for dispatch, callbacks and retries. |
| How does a parked PR progress? | Verified events prompt a fresh read. Reconcile after two minutes. | A tighter loss budget or unacceptable read load at five concurrent PRs. |
| Who runs calendar work? | Use the same PostgreSQL journal on wake. Keep the Quartz adapter resident. | Separate downtime tests must show occurrence, misfire and cost parity for the intended calendars. |

The [plan](../../plans/2026-12-26-scale-to-zero-and-worker-handlers.md) fixes the thresholds.
The [operator guide](../../operations/on-demand-hosting.md) describes the failure boundaries.

## What was checked

| Property | Evidence | Limit |
| --- | --- | --- |
| Earliest actionable instant | Lean coverage and minimum lemmas. TLC explored 7,680 resource states. Real PostgreSQL fixtures check locked rows, rollbacks, lease expiry, orphaned slots, saturation, timers, messages, receipts and schedules. | The proof assumes the SQL faithfully enumerates each enabled obligation. A new position needs a BFI007 binding and a storage test. |
| Execution capacity | TLC explored 1,344 states at two slots and 4,860 at three. The installed reader agreed with the real claimant in five cases. A restart test checked refusal with a direct lease and one successor after cleanup. | Occupancy counts must be consistent. A fixed probe needs the current deployment limits. Rolling between incompatible owners requires a drain. |
| Pause, exit and ingress | Lean handoff and retention results. TLC explored 12,272 lifecycle states, including a lost stop acknowledgement and replay of the original ticket. A TUnit parent kills a real child after timer commit, withholds the hint and starts recovery from the database. | Storage and alarm atomicity are adapter assumptions. An ambiguous stop holds the pause until a definitive reply or process exit. Crash injection covers selected boundaries. |
| Fenced writes | Lean authority checks, 192 effect states, synthetic stale heads, disabled delivery, duplicate notifications and unknown outcomes. | A provider must supply authoritative reconciliation or idempotency. The launcher refuses epoch-bearing mutations without an independent authority. |
| Progress after failure | TLC explored 3,963 progress states and 5,542, 6,136 and 8,583 in the extended bounds. Removing the independent probe yields a counterexample. | Requires recurring successful probes, an available primary, stable enablement, valid authority, eventual startup, clock progress, capacity and fair service. This gives no latency guarantee. |
| Model correspondence | The full audit covers 1,379 declarations and 144 required roots. The new TLC suites include 26 broken controls and seven reachability witnesses. The replay requires both checkers to accept the 23 runtime series and independently reject all 55 corruptions, including a second send, a receipt after lease expiry and reopening admission on a lost acknowledgement. | Bounded states are per configuration. The data includes real PostgreSQL and local workerd observations. Provider internals remain unobserved. |

See the [action-to-implementation matrix](../../../verification/distributed-workflows/README.md#suspension-and-recovery). The `runtime` verification suite is separate from `all`.

## PostgreSQL discovery

PostgreSQL 16.2, private Unix socket, forced generic prepared plans. Six mirrored blocks, 100 calls per window,
12 windows per arm and condition. The four arms are the existing resident horizon, an exhaustive queue and lease
scan, split index probes, and the deployment function. Only the last includes every configured source.
The resident horizon omits a null-ready row and an orphaned slot by design. It is unsuitable for deciding whether to boot.

| Deployment fixture | Other rows | Median µs | p95 µs | p99 µs | Buffers before / after vacuum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Empty | 0 | 479.00 | 2,274 | 3,307 | 23 / 23 |
| Empty | 10,000 | 497.25 | 2,205 | 3,793 | 25 / 25 |
| Null-ready | 0 | 514.00 | 2,351 | 4,194 | 29 / 29 |
| Null-ready | 10,000 | 526.75 | 2,206 | 3,333 | 25 / 25 |
| One timed item | 0 | 496.25 | 2,273 | 3,740 | 37 / 37 |
| One timed item | 10,000 | 599.50 | 2,163 | 3,510 | 36 / 36 |
| 1,000 timed items | 0 | 4,191.00 | 7,029 | 13,734 | 3,051 / 3,051 |
| 1,000 timed items | 10,000 | 4,562.75 | 7,467 | 9,747 | 3,053 / 3,053 |
| Previous owner's lease | 0 | 469.00 | 1,864 | 2,905 | 41 / 41 |
| Previous owner's lease | 10,000 | 497.00 | 2,034 | 3,289 | 29 / 29 |
| Orphan in a full pool | 0 | 502.75 | 2,527 | 3,411 | 32 / 32 |
| Orphan in a full pool | 10,000 | 460.25 | 1,714 | 2,838 | 20 / 20 |

All twelve deployment minima matched the scan before timing and after vacuum.
The four arms made 57,600 timed calls in total.
The deployment included supervisor retirement and child history checks. No calendars were registered.
With 10,000 unrelated rows, the one-timer scan took 2,738.75 µs at the median and
the narrower split probes 175.50 µs. The deployment includes additional sources.
First calls also paid for planning and catalog access (2,801–5,880 shared buffers).
All twelve fixtures had identical warm buffer counts before and after vacuum. Recheck real churn and autovacuum
before claiming a fixed read cost. The deployment median CV ranged from 4.3% to 37.6%.
All timings here are exploratory.

The execute-only role returned idle, timed and ready answers without table privileges. Positive infinity
was capped at a year and negative infinity prompted immediate repair. The installer refused stale grants
on the schema and function, grant options, raw column access, application grants and DDL. A missing,
contradictory, null or infinite primary sample could never certify idle.

We installed the fixed probe using five different pool, tenant and pending limits. Every predicted
immediate wake matched a real grant. A full pool and a full tenant returned the running lease’s
expiry. The other tenant could still start, as could a job with spare execution room and a pending
limit of one. Empty, duplicate, zero and missing limits all aborted installation.

A one-writer projection reduced read latency and increased write cost. Each arm has 12 windows of
100 calls. The first two columns of results are medians. Ratios use the geometric mean of paired
block ratios. Each pair compares the two-window means in one mirrored block. Intervals are the
95% percentile bootstrap over the six complete blocks, enumerated exactly.

| Metric | Direct | Projected | Projected / direct [95% CI] |
| --- | ---: | ---: | ---: |
| Read µs | 621.50 | 55.00 | 0.086 [0.069, 0.109] |
| Write µs | 661.25 | 1,819.50 | 2.604 [2.426, 2.840] |
| Write WAL bytes | 368.92 | 505.80 | 1.368 [1.363, 1.374] |

The median costs imply roughly 2.04 reads per write to repay elapsed time before contention.
A writer outside that transaction made the projection stale. Keep it in the disposable experiment only.

### Admission deadlines

**Use the existing queue and workflow run keys.** The deployment read looks up each waiting
run in scope when there is no immediate demand. This preserves heap-only updates on ordinary
workflow writes and requires no table rewrite. The cost is a longer read of a full pool.
Measure the largest physical pool before deployment, including services that share it.

We compared four queries against the same populated PostgreSQL 16.2 store. The two shown
below are the partial index on a generated flag and a correlated lookup by the primary key.
Two lateral lookups had similar costs to the latter. All four returned the expected result on
13 fixtures. Four mirrored blocks rotated the order. Each arm had 80 calls per fixture.
The medians are over eight window medians, the p99 over 80 client times. Buffer counts
refer to the deadline subquery alone. Timings cover the complete function. The common
test schema still had the index so the discarded candidate could be timed in place.

| Waiting in pool | Other pools | Flag median ms | Keys median ms | Keys p99 ms | Keys buffers |
| --- | ---: | ---: | ---: | ---: | ---: |
| None | 100,000 | 0.47 | 0.57 | 3.21 | 3 |
| One deadline | 100,000 | 0.51 | 0.52 | 2.69 | 8 |
| 1,000 full, one deadline | 10,000 | 0.47 | 4.54 | 6.75 | 3,022 |
| 10,000 full, one deadline | 10,000 | 0.65 | 47.29 | 119.18 | 40,184 |
| One deadline with 10,000 from another service | 0 | 38.55 | 72.65 | 129.56 | 30,198 |

The empty and single-entry cases were noisy. The shared-pool and full-pool costs justify
revisiting this choice for deployments with deep backlogs. The complete read above uses
the final schema. A saturated pool must still expose a deadline that a grant cannot service.

#### Write costs and alternatives

The deadline is inside a changing dispatch payload. The index trial asks for the first actionable
admission deadline and measures the WAL for 1,000 updates. With 10,000 unrelated rows and a changing deadline, these
are the PostgreSQL measurements for one run per strategy.

| Strategy | WAL bytes/update | Heap-only updates | Shared buffers |
| --- | ---: | ---: | ---: |
| Existing lateral lookup | 160.5 | 1,002 / 1,002 | 3,023 |
| Partial B-tree | 402.2 | 2 / 1,002 | 25 |
| BRIN on deadline | 162.3 | 1,002 / 1,002 | 9 |
| BRIN on scope and presence, four pages | 161.7 | 1,002 / 1,002 | 9 |
| BRIN on scope and presence, sixteen pages | 160.7 | 1,002 / 1,002 | 21 |

The four-page index kept writes cheap, but broader testing exposed maintenance scans.
An embedded test runs 2,048 three-step workflows after 64 warmups. In a 24-window
comparison the scan counter rose during autovacuum with the original BRIN, a partial BRIN
and a BRIN with automatic summarization disabled. Dropping the index avoided those scans.
The sampled query plans included schema setup. They did not identify a hot-path query
responsible for the counter changes.

The next trial indexed a generated flag while a running workflow had a deadline and neither
a work ID nor a lease. Indexing the presence of a deadline on all jobs took the embedded
workload above 5,200 WAL bytes per run and cut heap-only updates to two thirds.
In the next comparison, all four windows with the narrower flag had zero sequential scans
and 100% heap-only updates. Median WAL was 4,526 bytes per run, below the 4,750 limit.

That candidate still changed the flag from false to null when an untimed job started.
PostgreSQL had to maintain indexes even though neither value matched the partial index.
We tried false for every run without a pending deadline. In two trials per case this preserved
all 1,000 heap-only updates at start, finish and release, up from zero with the nullable
flag. Mean WAL bytes per update fell from 339 to 136 at start, 355 to 144 at finish and
309 to 96 at release. Adding a deadline still required index maintenance in both variants.

That index raised write costs when a queued run gained or lost a deadline. In a separate
1,000-row trial with 10,000 unrelated rows the new probe read one shared buffer with no
pending deadlines, five with one deadline, and 101 with 1,000 deadlines. Adding deadlines
cost 477 WAL bytes per update, changing existing deadlines cost 160 and removing them
cost 381. A change to an untimed payload cost 128. These index probes used generic plans
with sequential scans discouraged. The complete deployment trials above exercised the
actual reader. Remeasure under realistic churn. The earlier index comparison includes
setup updates in the heap-only counts.

The decisive difference showed up when workflows forked. The 32-arm shape gave 264 updates
to workflow runs across four measured runs in each window. The flag index turned 128 of
those into ordinary updates. Removing the index restored all 264 heap-only updates.
Removing the generated column saved additional WAL. These are median WAL bytes per run
over six windows per arm. The three schema variants shared three mirrored blocks. The base
and final implementation ran separately as controls. Every window includes all WAL.

| Store | Two arms | Eight arms | 32 arms |
| --- | ---: | ---: | ---: |
| Base | 13,662 | 40,773 | 148,705 |
| Flag and index | 15,035 | 45,615 | 167,126 |
| Flag only | 14,203 | 42,806 | 155,738 |
| Neither, removed after setup | 13,597 | 40,825 | 146,594 |
| Final migration | 13,714 | 40,614 | 147,100 |

An earlier coverage check on the indexed design recorded 1.477 times the incremental
WAL per arm against the limit of 1.25. The 32-arm log interval alone contained 191,822
bytes of statistics, vacuum and visibility records. That exceeds the 111,424-byte overrun.
We retained the failure. In separate stress tests with a one-second autovacuum interval,
both the base and candidate sometimes failed. Running analyze or vacuum before warmup
did not reliably prevent the failures. All six windows on the final migration passed the original test, with ratios from
0.971 to 1.052. The gate and its thresholds are unchanged.

Migration 12 installs only a function. On PostgreSQL 16.2 the upgrade from migration 11
preserved the heap and every column of 11,001 runs, 11,001 checkpoints, 11,000 queue
entries and one occupied slot. The reader returned the expected admission deadline.
The v4.1 upgrade also returned the existing lease expiry. Reapplying migration 12 changed
nothing. See the [migration steps](../../operations/on-demand-hosting.md#register-one-deployment).

### Embedded statement budget

The 0.20 statements per run limit remains in force. A coverage run with the boolean index
recorded 430 statements for 2,048 runs (0.210), 4,525 WAL bytes per run, 100% heap-only updates
and no sequential scans. Four earlier paired fresh processes per arm also missed the statement
limit on both the original code (0.206–0.255) and the earlier candidate (0.201–0.242).

We tested increasing the lane round cap from 2 ms to 8 ms in a disposable driver. The other settings
stayed at 50 µs of quiet and four minimum starts. The first four windows used the default cap. The
first exceeded the statement budget (0.208) and the third missed the 99% heap-only threshold (98.6%).
All 16 subsequent measured windows passed both. Four mirrored blocks gave these paired ratios
using the same interval method as the projection trial.

| Observation | 2 ms median | 8 ms median | 8 ms / 2 ms [95% CI] |
| --- | ---: | ---: | ---: |
| Handoffs | 172.5 | 134.5 | 0.796 [0.774, 0.816] |
| Statements per run | 0.174 | 0.161 | 0.917 [0.868, 0.957] |
| Elapsed seconds | 1.686 | 1.797 | 1.074 [1.021, 1.131] |
| Application CPU ms | 861 | 720 | 0.885 [0.830, 0.989] |

Keep the 2 ms cap. Batching more reduced calls and increased elapsed time. Elapsed CV was
5.2% and 8.5% and CPU CV exceeded 16% for both. These shared-host diagnostics cannot
establish a throughput improvement or clear the independent performance gate.

A full coverage attempt before the execution-limit correction recorded 434 statements (0.212 per run).
WAL was 4,666 bytes per run, with 100% heap-only updates, zero scans and zero intents.
We compared the base with candidate `030e511a` using the unmodified method in four mirrored blocks.
Each block ran two processes per revision. Every process measured four fresh databases.
Each database got the same 64 warmups before the 2,048 measured runs. The intervals
resample paired ratios of block means. The counts show how often the 0.20 limit was missed.

| Window | Base median | Candidate median | Candidate / base [95% CI] | Base misses | Candidate misses |
| --- | ---: | ---: | ---: | ---: | ---: |
| First per process | 0.232 | 0.228 | 1.010 [0.954, 1.077] | 8/8 | 8/8 |
| Next three | 0.182 | 0.185 | 0.997 [0.964, 1.045] | 5/24 | 3/24 |

One later candidate window also missed the heap-only update limit at 98.76%.
All 64 passed the WAL, scan and intent limits. A separate series ran the five
original tests in fresh processes. All six trials with coverage and all six
without it missed the statement limit (medians 0.266 and 0.252). Disabling tiered
compilation still missed in three of four trials. Keep the defaults. Both revisions
exceeded the absolute statement budget. The comparison cannot establish a regression
or qualify either revision on this host.

### Calendar recovery

The [catch-up test](../../../tests/Bifrost.Quartz.Tests/QuartzWakeTests.Registration.cs) advances
five ticks across 22 tenants and three misfire policies. Both journal wake and clustered Quartz
produced the same 132 occurrences for 66 schedules in both orders. The primary path read pages of
64 and two schedules. The two elapsed samples were 444 and 475 ms on primary wake, 649 and 360 ms
on Quartz, including a 100 ms scheduling interval. This verifies the occurrence set. There are
too few samples to infer a latency advantage. Keep the hosted Quartz scheduler resident and run
journal catch-up on the primary when an on-demand deployment wakes.

## Idle and remote waits

The baseline is [Bifrost 50cdf2fa](https://github.com/lvlup-sw/bifrost/tree/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584).
Two four-second windows per arm in ABBA order on PostgreSQL 16.16 Alpine yielded these aggregate SQL counts.
The short windows measure resident traffic. Do not extrapolate an idle-day bill or a no-regression claim.

| Idle hosts | Original polling | Candidate polling | Original notifications | Candidate notifications |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 136, 112 | 106, 148 | 12, 12 | 12, 10 |
| 20 | 2,511, 2,814 | 2,832, 2,838 | 212, 208 | 214, 206 |

A separate experiment runs the actual queue handlers from [the steward baseline](https://github.com/lvlup-sw/.github/tree/595ebed4823beea116dc823509368e6fe38af143/infra/delivery)
and the staged consumer against a fake HTTP provider. It starts with a queued PR and advances a virtual clock.
One run at each delay of 1, 29, 31, 119, 120, 121, 379, 900 and 3,599 seconds measures GraphQL reads and
detection lag. Each PR has one terminal merge. The event arm delivers the merge hint at the completion instant.

| Observation policy | Reads for nine PRs | Reads for nine groups of five | Maximum lag |
| --- | ---: | ---: | ---: |
| 30-second polling | 189 | 945 | 29 s |
| Event and two-minute check | 58 | 290 | 0 s |
| Every event lost | 58 | 290 | 119 s |

The reduction is 69.3% on this schedule. A merge at 379 seconds takes 14 reads with polling, five with the
event and five with the event lost. Lag is 11, zero and 101 seconds respectively. These are queue observations.
Token refresh, policy reads, other PR phases, delivery jitter and provider rate limits require separate accounting.

## Local process loss

Thirty serial trials, with new PostgreSQL databases, new .NET 10 processes, a loopback HTTP/2 binding
and the same installed binaries. The first process commits a ten-minute timer and is killed before any
handoff. The driver advances the stored deadline, suppresses both alarm and hint, and reads the primary.
Only the ready answer triggers a second process. Each trial observed one continuation, a settled run
and two subsequent idle samples. The table excludes the one functional warmup and includes all 30 windows.

| Elapsed from the relevant process launch | Median ms | p95 ms | p99 ms | Max ms |
| --- | ---: | ---: | ---: | ---: |
| Initial launch to parked notification | 4,852 | 5,321 | 5,464 | 5,495 |
| Replacement to observed continuation | 3,891 | 4,438 | 4,752 | 4,855 |
| Replacement to clean process exit | 4,525 | 5,109 | 5,553 | 5,680 |

These are process-cold, filesystem-warm samples on a shared host. The continuation is observed at the
binding **after** the claim. Durations include TUnit startup. Percentiles use inclusive interpolation.
Thirty windows cannot qualify a 99th percentile. Repeat with an isolated image, a ready signal,
a claim timestamp and provider jitter before sizing the warm grace period.

### Durable Object restart

Three local workerd processes opened the same SQLite directory. The first accepted a delivery
and lost its alarm. After a forced exit, the second rejected a payload conflict, deduplicated the
original, started one host, forwarded once and committed a stop alarm. After another forced exit
the third observed the same alarm. We removed it and ran the independent probe. The repaired
alarm fired in workerd and started a host with zero redeliveries. This test uses a real local
alarm, SQLite storage and simulated primary and Container responses.

### Steward restart

In a separate local run the Cloudflare adapter started a packaged .NET host, forwarded a verified
synthetic PR and lost the response **after** the ingress receipt committed. The synthetic PR used
Bifrost's merge queue. Its CI runs on the group, so there was no extra admission build. The process
parked until a queue update or the two-minute reconciliation deadline. The test discarded the alarm,
recreated the controller, checked the repair and discarded the alarm again. Both starts also exercised
the private signed `ci-status` job against local workerd and rejected a replay of the same attempt.

| Queue notification | Host starts | Forwards | Signed checks | Approvals | Enqueues | Terminal reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Delivered twice | 2 | 3 | 2 | 1 | 1 | 1 |
| Lost, database deadline advanced | 2 | 2 | 2 | 1 | 1 | 1 |

All provider writes used doubles. Each test finished with no actionable work. An earlier start under
concurrent compilers and model checkers exceeded the 30-second readiness limit. Keep that observation
as a timeout. The passing rerun used the same deadline. No cold-start percentile follows from these
four starts. Separate database tests exercise lost approval responses, ambiguous enqueue receipts
and recovery of a pending PR on the resident host.

## Stop and repair policy

The deterministic harness runs 135 synthetic deployment-days through **each** controller. It uses
zero startup and service time, instantaneous primary queries and no billing rounding. Each controller
produced the same counts. The table uses alarms, five-minute probes and 30 seconds of grace.
The last row was held out of the initial policies. Count all reads and final confirmations.

| Demand | Items | Starts | Active seconds | Primary reads | Confirmations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Empty | 0 | 0 | 0 | 288 | 0 |
| Sparse | 5 | 5 | 150 | 298 | 5 |
| Bursts of five | 30 | 2 | 100.880 | 292 | 2 |
| Sustained | 300 | 1 | 3,654.777 | 302 | 1 |
| Held out | 40 | 4 | 122.101 | 295 | 4 |

The held-out run needs 1,447, 295 or 103 primary reads at one, five or fifteen minutes, plus four
confirmations each. With every alarm lost, the five-minute repair path adds up to 299,999 ms before
startup. Alarm delivery under the virtual clock produced zero lateness. Empty days have zero starts.
A real alarm or a scheduled Worker can be late. A primary that scales down may stay awake on this traffic.

Immediate stop took eight starts on the held-out run. Thirty seconds took four and 120 seconds took
three at 392.102 active seconds. In fixed running-cost units, a saved boot must be worth 30.525 seconds
to justify the first increase in grace, then 270.001 seconds for the second. Include the differences in
reads and confirmations in the actual decision.

### Cost calculation

Use [Containers](https://developers.cloudflare.com/containers/platform/pricing/) and
[Workers and Durable Objects](https://developers.cloudflare.com/workers/platform/pricing/) paid
marginal USD rates checked 26 December 2026. Apply included usage at the account level first.
For example, standard-1 provisions 4 GiB and 8 GB of disk. Fixed cost is $0.00001056 per active second
rounded to 10 ms, or $0.912384 per resident day. Add $0.000020 per active vCPU-second and regional
egress ($0.025 per GB in North America and Europe). These are example inputs, independent of instance selection.

Add $0.30 per million Worker requests, $0.02 per million Worker CPU ms, $0.15 per million Object requests
and $12.50 per million Object GB-seconds. For SQLite, use $0.001 per million rows read, $1 per million rows
written and $0.20 per GB-month. Count scheduled, alarm, retry, dispatch and callback traffic separately.
Include the actual PostgreSQL compute, connection, storage, WAL and transfer costs, including any lost sleep.
Divide the total by successful workflows only. Report an empty day separately.

For example, 288 scheduled requests and 288 Object requests cost $0.0001296 per empty day at those
marginal rates before duration, CPU, storage and database charges. For 40 held-out items the fixed
container term alone is approximately $0.0000323 per item before startup and service. Neither is an
all-in quote. If a start plus extra traffic costs `C` dollars and idle running costs `R` dollars per second,
a gap must exceed `grace + C/R` to repay a stop. At `N` non-overlapping arrivals per day with active work
lasting `S` seconds each and daily incremental fixed cost `P`, the crossover is
`N = (86400 × R − P) / ((S + grace) × R + C)` versus an always-on **fixed** charge, with common
variable work cancelled. Recompute from the event trace when arrivals overlap.

## Matched warm hosts

PostgreSQL 16.16 Debian, fsync, synchronous commit and full-page writes on, one database per window,
no standby. The database is pinned to CPU 0 and workers to 1–3 under a shared four-CPU quota.
All arms run the same three-dispatch portable program, 32 warmups and 8,192 measured workflows per cell.
The stock binary uses the original runtime. Both current arms prepare the schema before the window.
A requested stop inside a warm window fails the run. All 147,456 workflows completed.

| Host | Workflows/s | Median p99 ms | Host CPU ms/run | Database CPU ms/run | WAL B/run | Statements/run |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 859 | 176.30 | 1.659 | 0.817 | 4,327 | 3.64 |
| Resident | 814 | 170.56 | 1.700 | 0.828 | 4,333 | 3.64 |
| On demand | 909 | 141.36 | 1.641 | 0.757 | 4,329 | 3.63 |

Each row reports separate medians over six windows. Latency spans persisted start through last update.
These server counts include remote dispatch. The three-step embedded statement and WAL gates use their
own workload. The measurements below use medians **within** each mirrored block, then the geometric
mean of the three ratios. Intervals are the 95% percentile bootstrap over whole blocks, enumerated exactly.

| Comparison | Throughput | p99 | Combined CPU |
| --- | ---: | ---: | ---: |
| Resident / original | 0.942 [0.826, 1.017] | 0.962 [0.920, 1.030] | 1.060 [0.976, 1.229] |
| On demand / original | 0.964 [0.904, 1.004] | 0.991 [0.841, 1.177] | 1.057 [0.986, 1.151] |
| On demand / resident | 1.023 [0.909, 1.195] | 1.031 [0.817, 1.279] | 0.997 [0.847, 1.179] |

| Population CV | Throughput | p99 | Host CPU | Database CPU | Combined CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 9.63% | 16.47% | 6.38% | 14.61% | 8.93% |
| Resident | 8.39% | 9.33% | 12.05% | 10.54% | 7.99% |
| On demand | 16.77% | 38.36% | 14.91% | 29.51% | 19.72% |

**Inconclusive.** The variance limits are 1.5% for throughput and 5% for latency and CPU.
All timed samples are included. For on demand versus the original the pilot suggests
27 blocks for a 3% throughput change and 25 for a 10% p99 change at 80% power and two-sided
5% significance. This normal approximation is unstable with three blocks. Reduce variance on a
dedicated T2 machine and recalculate before the full run.

The first warm smoke exposed a real bug. The dispatcher tried to refresh a kernel claim in the allocator
intent table. The fixed path keeps the handler tracked under the kernel lease. Both server modes must
complete the signed three-dispatch case in 30 seconds under a two-minute lease, before expiry could hide the bug.

## Handler placement

Three mirrored blocks, 1,024 measured workflows per window, six windows per placement. All
30,720 persisted workflows reached revision four with the four expected checkpoints. Each runs three
small arithmetic jobs with no external wait, memo or effect call. The in-process control uses the
existing local job hook. The .NET HTTP arm uses a loopback listener. The original Node arm uses sessions.
Signed Node and Fetch share the same typed jobs, validators and transport key size. Fetch also requires
a durable attempt reservation, a private bridge and a Worker service binding on local workerd.

| Placement | Runs/s | p50 ms | p99 ms | CPU ms/run | WAL B/run | Statements/run | Host / child peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| .NET in process | 594 | 47.6 | 301.4 | 2.82 | 4,251 | 3.75 | 236 / 0 |
| .NET HTTP | 370 | 103.1 | 456.0 | 6.07 | 4,304 | 3.87 | 261 / 0 |
| Node sessions | 323 | 111.5 | 524.0 | 6.53 | 4,307 | 3.92 | 250 / 92 |
| Signed Node | 286 | 151.6 | 548.2 | 8.13 | 4,434 | 3.99 | 269 / 110 |
| Signed Fetch | 123 | 3,531.8 | 5,986.0 | 20.17 | 5,233 | 4.16 | 281 / 222 |

Columns show medians across windows. CPU sums medians of host including handler, and database.
Separate peak working sets include setup and can occur at different instants. The Fetch handler bundle was
474,309 bytes minified, uncompressed. The isolated measurements omit inter-region traffic, image transfer,
real provider latency and platform billing. Every measured Fetch workflow had three job requests, three
service calls and three replay reservations. Discovery runs once during setup per window.

| Comparison to in process | Throughput | p99 | Combined CPU |
| --- | ---: | ---: | ---: |
| .NET HTTP | 0.706 [0.644, 0.833] | 1.590 [0.859, 2.318] | 1.751 [1.313, 2.276] |
| Node sessions | 0.707 [0.626, 0.839] | 1.640 [1.432, 1.856] | 1.714 [1.290, 2.320] |
| Signed Node | 0.557 [0.475, 0.684] | 2.175 [1.609, 2.853] | 2.419 [1.875, 3.045] |
| Signed Fetch | 0.246 [0.200, 0.289] | 19.331 [10.543, 33.706] | 5.460 [4.560, 7.553] |

Throughput CV was 33.3%–46.5%, tail CV 42.1%–60.4% and combined CPU CV 36.9%–58.1%.
The paired comparisons use the same method and untrimmed samples as the host experiment.
Keep small computation in process. Use the signed binding when isolation or a measured workload
advantage justifies it.

### CI status placement

The delivery steward uses one typed `ci-status` contract in both placements. Each already admitted
attempt must return the expected status and spend exactly one read against the same synthetic
Buildkite endpoint. The local .NET job calls the private generation-checked reader. The other arm
uses signed Fetch, a durable replay reservation, a service binding and the same one-use reader.
The remote executor also checks the PostgreSQL effect journal. No provider access or mutation is needed.

Each concurrency level has 16 warmup groups per arm and five matched blocks, alternating ABBA and BAAB.
A window contains 120 groups of one or five attempts. All 14,400 timed attempts in the 40 windows
succeeded and resulted in 14,400 reads. Cell values are medians of window statistics. Latency uses
the nearest-rank p99. CPU adds the .NET and workerd process times per lookup. It excludes PostgreSQL,
startup, deployment cost, the public network and provider latency.

| Concurrency | Placement | Reads/s | p50 ms | p99 ms | CPU ms/read |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | .NET | 626 | 1.11 | 4.43 | 2.10 |
| 1 | Signed Fetch | 238 | 3.87 | 12.09 | 6.49 |
| 5 | .NET | 1,502 | 2.27 | 8.73 | 0.78 |
| 5 | Signed Fetch | 392 | 10.17 | 43.03 | 2.81 |

| Signed Fetch / .NET | Throughput | p99 | CPU |
| --- | ---: | ---: | ---: |
| 1 concurrent | 0.355 [0.287, 0.421] | 2.921 [2.009, 4.248] | 3.068 [2.306, 4.628] |
| 5 concurrent | 0.267 [0.239, 0.299] | 3.267 [1.756, 5.199] | 3.229 [2.706, 3.755] |

Ratios use the geometric mean of paired block medians. Intervals enumerate all 3,125 block bootstrap
resamples. A separate initial screen with a hand-bound .NET control observed 1,599 and 388 reads/s
at five concurrent attempts. The table uses the repeated experiment with the real handler registrations.
Keep these experiments separate. In the repeat, throughput CV ranged from 7.7% to 20.4%, p99 CV
from 26.1% to 105.3% and CPU CV from 8.9% to 31.2%. **Inconclusive for qualification.** Keep the .NET
registration as the default. An isolated deployment can opt into Fetch for a paired regional trial
with the same provider account, build distribution and tracked egress. The default never loads the
Fetch key into the host. The status Worker has no public address.

### Replay guard

Four mirrored blocks, 512 workflows per window, eight windows per strategy. All 8,192 workflows
completed. Both strategies require the same one-use check. The second partitions by the first hex digit
of the stable attempt digest. Partitioning must remain stable across restarts and key changes.

| Guard | Runs/s | p99 ms | Combined CPU ms/run |
| --- | ---: | ---: | ---: |
| One object | 74.4 | 4470.6 | 30.09 |
| Sixteen objects | 66.6 | 5132.0 | 32.58 |
| Sixteen / one | 0.915 [0.816, 1.038] | 1.088 [0.888, 1.333] | 1.049 [0.932, 1.168] |

Throughput CV was 9.2%–13.8%, tail CV 20.2%–24.1% and combined CPU CV 11.3%–18.3%.

The interval includes a small benefit and a material slowdown. Keep one guard for this deployment
until contention at representative load justifies a change. Keep the sixteen-way routing experiment
inside the benchmark. Never weaken replay protection to increase throughput.

### Measurement checks

The three comparisons cover 186,368 measured workflows, 559,104 job dispatches and 745,472 expected
checkpoints. A separate SQL read after each window checked every scope and revision, the checkpoint
counter sequence 0, 1, 2, 3, and the absence of retries, decision failures, queued items and held slots.
Recomputing p99 from the retained durations is mandatory. All 64 windows passed those checks.

The first local trials used the Docker cgroup CPU total. The rootless engine shared its cgroup with
the host and accepted CPU affinity settings without applying them. Exclude those results. The final
runs pinned the PostgreSQL processes as their own OS user, verified an actual backend's allowed CPUs
and counted the database processes' user, system and exited-child ticks at 100 Hz. The control uses
the same counter. Very short windows can lose a fraction of a tick. Start-up, connection and reset
costs outside the measured windows need separate accounting. The placement trials caught an embedded
result-schema mismatch. The client now preserves the registered result schema and the signed dispatch
test checks the stored result. Retain the full cold and regional qualification gates.


## Reproduce locally

For the synthetic PR and status experiments, follow the steward fixture instructions in `lvlup-sw/.github/infra/delivery/README.md`
in the corresponding delivery checkout. Supply only disposable loopback database access. Run
`node --experimental-strip-types status/test/placement.mjs --report "$OUT/status.json"` from
`infra/delivery/workers` to reconstruct the status table from retained observations.

Use the [benchmark harness](../../../verification/benchmarks/postgres-dispatch), disposable databases
and unused output paths. Keep credentials outside arguments and logs when archiving evidence. The harness
creates its own loopback PostgreSQL container. Build the SDK before running the JavaScript arms. Use
Node 24.22.3, esbuild 0.27.4, workerd 2026-12-07, .NET SDK 10.0.405 and PostgreSQL 16.16 Debian.
Use the Debian PostgreSQL image pinned for linux/amd64 at
`sha256:73e58c1416f6a41db12def341b6ae0b2da6f279e7a8474c866ea7f81c5634986`.
The local engine used the same exported filesystem flattened to a single layer.

```sh
b=verification/benchmarks/postgres-dispatch
# CONTROL points to a clean external checkout of 4bf4da5e.
# OUT is a new empty evidence directory. IMAGE identifies the pinned image.
dotnet build "$b/BifrostServerBench" -c Release
dotnet build "$CONTROL/$b/BifrostServerBench" -c Release \
  -p:CustomAfterMicrosoftCommonTargets="$PWD/$b/placement-control.targets"
python3 -B "$b/placement.py" "$OUT/hosts" --store-processes --pg-image "$IMAGE" \
  --baseline-dll "$CONTROL/$b/BifrostServerBench/bin/Release/net10.0/BifrostServerBench.dll" \
  --arms stock resident on-demand --runs 8192 --blocks 3
python3 -B "$b/placement_report.py" "$OUT/hosts" --control stock
python3 -B "$b/placement_report.py" "$OUT/hosts" --control resident
python3 -B "$b/placement.py" "$OUT/placement" --store-processes --pg-image "$IMAGE" \
  --runs 1024 --blocks 3
python3 -B "$b/placement_report.py" "$OUT/placement" --control localjobs
python3 -B "$b/placement.py" "$OUT/guards" --store-processes --pg-image "$IMAGE" \
  --arms fetchworker sharded --runs 512 --blocks 4
python3 -B "$b/placement_report.py" "$OUT/guards" --control fetchworker
node "$b/wake-workload.mjs" "$OUT/workload.json"
# SCHEMA is a schema-only dump after allocator, workflow and effects migrations.
python3 -B "$b/suspension.py" --pg-bin "$PG_BIN" --schema "$SCHEMA" \
  --out "$OUT/discovery.json" --calls 100 --blocks 6
```

The control target substitutes only the CPU measurement file. On an engine with isolated cgroups
the original control and default CPU reader can be used together. Never combine a shared cgroup
counter with process CPU. Rerun the reference after a base revision, provider, hardware or workload change.
