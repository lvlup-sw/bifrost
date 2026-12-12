# Fifo ordered claim: benchmark notes (#525)

> The results below describe migration 34. Migration 36 replaces its two-stage claim with a single ordered scan. See the [Azure follow-up](2026-12-11-dispatch-bounds.md).

Date: 2026-12-11. Design: [2026-12-11-fifo-ordered-claim.md](../../designs/2026-12-11-fifo-ordered-claim.md).

## Host

One cloud VM: 4 vCPU Intel Xeon at 2.10 GHz (KVM), 16 GiB, Docker 29.9.3, PostgreSQL 16 with the `compare.py` settings. The store ran on CPUs 0 and 1, the worker on CPUs 2 and 3. `pg_test_fsync` measured about 25,000 fsync calls per second on the data volume. The host file of the change session is [postgres-dispatch-2026-12-11-fifo-host.json](postgres-dispatch-2026-12-11-fifo-host.json).

This is not the host of the #525 gates. The gates (for example `Bifrost Fifo strict4` at 20,000 jobs at or above 3,400 jobs/s) were set on the benchmark host of the 4.2.0 qualification. Read the numbers below as a ratio of base to change on one host. Checking the absolute gates needs a run on the benchmark host.

## Command

The same command ran on the base (`2b377347`, the head of #538) and on the change. The change run used the final form, the claims inside the store functions of migration 34. Its host file names `b7980672` with the uncommitted edits that the change commits:

```console
python3 verification/benchmarks/postgres-dispatch/compare.py <out> --engine docker \
  --depths 2048,20000 --bifrost-modes strict4,hosted --bifrost-policies Fifo \
  --bifrost-server-modes none --bifrost-server-workflow-depths none --bifrost-workflow-depths none \
  --external-modes none --restate-modes none --dbos-modes none --skip-warp --latency-rates none \
  --repeats 5 --store-cpus 0,1 --worker-cpus 2,3 --seed 525
```

Summaries: [base](postgres-dispatch-2026-12-11-fifo-base-summary.csv), [change](postgres-dispatch-2026-12-11-fifo-change-summary.csv).

## Results

Jobs per second, five rounds each. Store CPU is milliseconds of PostgreSQL container CPU per job (median).

| Cell | Base median | Base min / max | Base spread | Change median | Change min / max | Change spread | Store CPU base → change |
|---|---:|---:|---:|---:|---:|---:|---:|
| `Fifo strict4` 2,048 | 2,812.8 | 2,683.1 / 2,912.0 | 1.09 | 2,432.3 | 2,192.5 / 2,709.7 | 1.24 | 0.269 → 0.307 |
| `Fifo strict4` 20,000 | 912.3 | 900.1 / 920.2 | 1.02 | **2,107.6** | 2,040.2 / 2,144.7 | 1.05 | 0.977 → **0.374** |
| `Fifo hosted` 2,048 | 13,044.6 | 12,292.9 / 13,376.9 | 1.09 | 11,197.4 | 9,026.0 / 11,845.0 | 1.31 | 0.050 → 0.060 |
| `Fifo hosted` 20,000 | 12,824.6 | 12,291.1 / 13,133.7 | 1.07 | **13,194.4** | 12,328.2 / 13,969.4 | 1.13 | 0.063 → 0.061 |

- At 20,000 jobs, strict4 runs 2.3 times faster, and its store CPU per job is 1.22 times the 2,048-job value (3.63 times on the base).
- At 2,048 jobs, strict4 is 14% slower and hosted is 14% slower. The claim joins and sorts the window rows that it does not grant (a window slack of 32 cost about 20%, so the window is the claim size plus 4).
- The pin forms cost the same within noise. With the transaction-local pin (one more statement for each claim), the same cells gave 2,409.1, 2,085.7, 10,969.5 and 13,321.8 jobs/s. With the first session-wide pin, on the base of #531, the 2,048-job cells were 8 to 10% under that base.
- No cell was bimodal on either side. The base did not reproduce the bimodal hosted rounds of #525 item 2 on this host, so this run does not show whether the change removes them.

## Planning time

`pg_stat_statements.track_planning` on, 20,000 jobs. This run used the first form of the pin, a session `SET` on the dispatcher connection, on the base of #531. The store functions select the same generic plans through their `SET` clause, which `FifoClaimFunctionsRunOnCachedGenericPlans` checks. The flat store CPU per job at 20,000 jobs shows that the plans stay cached.

| Cell | Statement | Calls | Execute ms | Plan ms |
|---|---|---:|---:|---:|
| strict4 | handoff | 5,044 / 5,035 / 5,035 | 4,776 / 5,618 / 4,991 | 58.3 / 7.8 / 40.0 |
| hosted | grant | 314 | 1,020 | 3.1 |
| hosted | complete | 313 | 678 | 0.2 |

On the base, the strict4 drain spent 12,092 ms planning against 6,989 ms executing. The plan time that is left comes from autovacuum `ANALYZE` runs during the drain, which replace the cached plan as intended. It was 0.14% to 1.22% of execution in three runs, so one run missed the design's 1% target.

## Not covered

- The tail statement, which runs only when the whole window is not eligible, keeps the join-then-order shape of the old claim. A pool whose head stays blocked for a long time pays that cost on each claim. No cell here measures that case.
