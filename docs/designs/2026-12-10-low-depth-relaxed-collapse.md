# A low-depth Relaxed pool collapses to one shard pump

> The follow-up uses both grants and handoffs to detect low depth. A full batch or lease window triggers expansion, and parked pumps finish outstanding work without replacing leases. See the [Azure follow-up](../architecture/benchmarks/2026-12-11-dispatch-bounds.md).

Date: 2026-12-10. Status: proposed. Source: [issue 525](https://github.com/lvlup-sw/bifrost/issues/525), item 1 ("Embedded `Relaxed` open-loop tail latency under paced arrivals"), checked against the head of PR 531.

## Design & Rationale

### Problem Statement

Under paced arrivals, embedded `Bifrost Relaxed` has a longer pre-handler tail than `Bifrost Fifo` (issue 525: `p99` 74.46 ms against 10.33 ms at 4,000/s on the 2-vCPU bench host). `RunShardedRelaxedCoreAsync` runs one pump per shard (two by default). At low depth both pumps wake on each `pg_notify`, and each runs its own grant and its own handoff. On a 2-CPU store, each of these statements costs about 2 ms, and most of that cost is fixed per statement.

A local profile at 4,000/s (PostgreSQL 16 with 2 CPUs, `pg_stat_statements` and `auto_explain`) showed the following:

- Planning is under 2% of the shard statements' time, so the generic-plan pin that the Fifo work adds does not apply here.
- Two shards issue 4,859 dispatch statements for about 44,000 jobs (225 µs of store time per job). One shard issues 2,149 (160 µs per job). Fifo issues 1,853 (167 µs per job).
- A fixed single shard cuts the p99 tail at 4,000/s, but it costs about 30% of the 20k hosted drain (12.4k/s to 8.7k/s).

The invariants that apply: **U-1** (the change is durable runtime behavior in `Bifrost.Durable` and an allocator migration; `src/Bifrost` does not change), **U-9** (no public API changes; the collapse is internal behavior).

### Chosen Approach

At low depth, shard 0's pump owns dispatch for the whole pool and the other pumps park. Shard 0's session sets `bifrost.relaxed_collapse` to the pool's full stripe range. Then its grant and its handoff each read every stripe in one core call and do not steal. When a grant or handoff fills half a shard window, the run fans out again: the setting clears and the parked pumps wake.

### DR-1: A collapsed session grants and hands off across every stripe in one call

Source: issue 525 item 1, remediation "low-depth adaptive stripe collapse / direct wake drain".

Allocator migration `20261204000035_LowDepthRelaxedCollapse` adds `bifrost_allocation.collapsed_stripe_bound(pool, part)`, which reads the session setting `bifrost.relaxed_collapse` (`pool|first|last`). `grant_relaxed_shard_batch` and `handoff_relaxed_shard_batch` use that range in place of the shard's own range when the setting names their pool, and they do not steal. Capacity, key turns and lease accounting stay on the calling shard's row, as they do for a steal. A session whose setting is empty or names another pool runs as before.

**Acceptance criteria:**
- Given a two-shard pool with six reservations on shard 0's first stripe and six on shard 1's last stripe, when a session with the setting for that pool calls the grant on shard 0, then one call grants all twelve and shard 0's `active_count` is 12.
- Given the same pool with the setting cleared, or naming another pool, when the session calls the grant on shard 0, then it grants only shard 0's six.

### DR-2: The dispatcher collapses at low depth and fans out on a deep grant

Source: issue 525 item 1, "when observed shard yield < B_shard / 4".

A live run (not `DrainAsync`) with more than one shard on a pool without fairness keys starts collapsed. Shard 0's pump sets the session setting before its next grant or handoff whenever the collapse state changes. It collapses again when a plain grant that asked for at least a quarter of its shard window returns less than that quarter. Any pump whose grant or handoff returns at least half a shard window ends the collapse and wakes the parked pumps. A parked pump still completes and hands off its own open leases, and it waits on its pump wake instead of on the pool's `pg_notify`. Keyed pools do not collapse, because the per-shard key capacity would hold one pump below the pool's key concurrency.

**Acceptance criteria:**
- Given a live two-shard run that receives jobs two at a time with a wake and then a backlog of 200, when the run reaches its target, then every job is handled once, no pending row remains, and every shard's `active_count` is 0.

### DR-3: The paced-latency benchmark gates KeyedRelaxed

Source: issue 525 item 1, "also add `Bifrost KeyedRelaxed` to `--latency-rates`".

`compare.py` runs `Bifrost KeyedRelaxed` in the paced-latency block next to `Relaxed` and `Fifo`, and the benchmark README lists it.

**Acceptance criteria:**
- Given `compare.py` with the default latency rates, when the Bifrost latency block runs, then it runs the `Relaxed`, `Fifo` and `KeyedRelaxed` arms.

### Technical Design

- `PostgresAllocator.SetRelaxedCollapseSql` writes the setting from the pool's `pool_shard` rows, so the range always matches the topology. `PreparedShardSession` clears the setting when it is created, so a pooled connection never carries a stale range into a new run.
- `ShardedPumpState.Collapsed` holds the run's state. Only shard 0 sets it. Any pump can clear it.
- Measured results and their limits are in the PR. The gain at 4,000/s is within round-to-round noise on the local host, and the 20k drain was about 4% lower. Item 1's gate must be re-measured on the bench host.

### Alternatives considered

- A one-commit wake drain (grant, inline handler and completion in one transaction): no gain over three A/B rounds.
- A steal that fills the wanted count across ranges: p50 0.5 to 1.5 ms worse, because each grant still made two or more core calls.
- `MaxShardSessions = 1` for every Relaxed pool: cuts the p99 tail, but costs about 30% of the 20k drain.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Grant and hand off across every stripe for a collapsed session",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Schema/Allocator/Migrations/20261204000035_LowDepthRelaxedCollapse.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/PostgresAllocatorTests.LowDepthCollapse.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A collapsed session on shard 0 grants all twelve split reservations in one call and charges them to shard 0.",
        "A cleared setting, or a setting for another pool, grants only shard 0's own six."
      ],
      "instructions": "Run the LowDepthCollapse grant tests against PostgreSQL 16 with BIFROST_ALLOCATION_TEST_CONN set.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Collapse the sharded pumps at low depth and fan out on a deep grant",
      "implements": ["DR-2"],
      "blockedBy": ["T-01"],
      "files": ["src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/PostgresAllocatorTests.LowDepthCollapse.cs"],
      "riskTier": "high",
      "boundaryTouching": false,
      "testLayer": "integration",
      "acceptance": [
        "A live two-shard run with a trickle and then a 200-job backlog handles every job once, leaves no pending row, and returns every shard's active_count to 0.",
        "The existing PostgresAllocatorTests sharded Relaxed and KeyedRelaxed tests pass."
      ],
      "instructions": "Run the LowDepthCollapse run test and the full PostgresAllocatorTests class against PostgreSQL 16.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Add KeyedRelaxed to the paced-latency arms",
      "implements": ["DR-3"],
      "blockedBy": [],
      "files": [
        "verification/benchmarks/postgres-dispatch/compare.py",
        "verification/benchmarks/postgres-dispatch/README.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": ["LATENCY_BIFROST_POLICIES lists Relaxed, Fifo and KeyedRelaxed, and the README names the three arms."],
      "instructions": "Check the constant and the README line.",
      "parallelizable": true
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Add a store migration so low-depth Relaxed grants drain every stripe in one call?",
      "default": "Migration plus adaptive collapse.",
      "status": "answered",
      "answer": "A: Migration plus adaptive collapse.",
      "appliesTo": ["DR-1", "DR-2"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Ship the full-range collapse even though the measured gain is within noise?",
      "default": "Stop and record the findings.",
      "status": "answered",
      "answer": "Ship the collapse, and document the analysis in the PR with a warning that the gain is within noise.",
      "appliesTo": ["DR-1", "DR-2"],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Collapse thresholds and keyed pools.",
      "default": "Collapse below a quarter of a shard window, fan out at half, keyed pools never collapse.",
      "status": "delegated",
      "appliesTo": ["DR-2"],
      "round": 1
    }
  ]
}
```
