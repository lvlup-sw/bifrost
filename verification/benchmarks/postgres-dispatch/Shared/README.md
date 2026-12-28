# Shared .NET library of the suite drivers

The library implements the parts of [CONTRACT.md](../CONTRACT.md) that do not depend on an engine. `BenchCpu.cs`,
`BenchWal.cs`, `BenchLatency.cs` and `WorkflowCensus.cs` also serve the baseline modes.

## Link it

Import `Suite.props` in the driver project and remove its single links to the `Bench*.cs` files. The project needs Npgsql.

```xml
<Import Project="../Shared/Suite.props" />
```

## Files

| File | Contents |
| --- | --- |
| `BenchProfile.cs` | `BenchProfile.FromEnvironment()`, its `Sha256`, and typed reads by path: `Int`, `Number`, `Text`, `Get`, `Has`. An absent key throws. |
| `SuiteCommand.cs` | `suite-probe` and `suite-run`. The driver gives one `SuiteArm(Probe, Run)` for each arm name. A cell with a param that the driver did not read fails. |
| `SuiteLoad.cs` | Warm-up, the closed, open, parked, timer, fixed-count and backlog loads (`contract.producers` clients fill the first backlog), the drain, the names of the missing runs, and the load columns. |
| `SuiteTenants.cs` | The columns of `noisy-neighbor`. |
| `SuiteOutbox.cs` | The two application tables of `tx-admit-emit`, the terminal time of a run with an outbox row, and `delivery_lag`. |
| `SuiteBifrost.cs` | For both Bifrost drivers: the list of the open work, the wait for it, and the parked proof. |
| `HandlerLog.cs` | Handler entries and the duration of each body in memory, `SuiteDelay.WaitAsync`, and `SuiteCensus.Same`, `Equal` and `Delayed`, which throw on a difference. |
| `SuiteRow.cs` | The row header, nearest-rank percentiles, and the checks before a row is written. |
| `SuitePool.cs` | `FillAsync` opens all connections of a pool of the engine. Call it after the engine started and before the warm-up. |
| `SuiteRuntime.cs` | The garbage collector mode, which must be the server one, and the peak memory of a process. |
| `SuiteCounters.cs` | `SuiteDatabase` (one new database for each cell), `SuiteClients` (the connection limit of the clients), the PostgreSQL counters, the check for commits without a flush, and `SuiteContainer` with the CPU, the peak memory and a free port for other stores. |
| `SuitePayload.cs` | The payload generator. `suite-probe` checks the reference vectors. |

## Write a driver

```csharp
if (SuiteCommand.Matches(args))
{
    return await SuiteCommand.RunAsync(args, arms, _ => new SuiteEffective(limits.CpuSlots, retry.MaxAttempts, retry.DelayMs));
}
```

A closed cell on PostgreSQL has this order. `Execute`, `Start`, `StopAsync` and the SQL belong to the driver.

```csharp
static async Task<SuiteRow> RunFork4(SuiteContext cell)
{
    await using var database = await SuiteDatabase.CreateAsync(cell.Profile, cell.Store.Text("postgres.npgsql"), "fork4");
    await using var counters = new SuiteCounters(cell.Profile, [database], BenchCpu.ProcessCpuNs);
    // Start the engine with database.Worker("bifrost-worker"). Each handler does:
    //   using (cell.Log.Enter(run, "arm-0", attempt)) { ... }
    //   and the last handler of a run ends with cell.Load.RunReturned(run).

    cell.Load.Finished = warmUp => ReadFinishedRunsAsync(database.Harness, warmUp ? "warm" : "run");
    await cell.Load.WarmUpAsync(run => Start("warm", run), () => ScalarAsync(database.Harness, WarmTerminalSql));
    await counters.BeforeAsync(enginePool);
    cell.Log.Reset();

    await cell.Load.ClosedAsync(cell.Cell.Depth, cell.Cell.Number("ramp_s"), cell.Cell.Number("window_s"), run => Start("run", run));
    await cell.Load.DrainAsync(() => counters.PollAsync(TerminalSql));
    await SuiteBifrost.CheckNothingIsOpenAsync(
        () => counters.PollAsync(database, SuiteBifrost.OpenWork(), SuiteBifrost.Kind), leaseS, killed: false, cell.Load.ClientPollMs);
    SuiteCost cost = await counters.AfterAsync(cell.Load.Started, StopAsync);

    IReadOnlyList<RunTimes> times = await ReadTimesAsync(database.Harness);
    SuiteCensus.Same("results", Expected(cell.Load.Started), await ReadResultsAsync(database.Harness));
    SuiteCensus.Same("handler entries", ExpectedEntries(cell.Load.Started), cell.Log.Entries.Select(entry => (entry.Run, entry.Step)));

    return cell.Row("bifrost", "postgres-16").Set(cell.Load.Measure(times)).Set(cost).Set("peak_handlers", cell.Log.Peak).CensusPassed();
}
```

- Between `BeforeAsync` and `AfterAsync`, use only `PollAsync` for harness queries. It is the only traffic that is subtracted.
- `BeforeAsync` waits up to 11 seconds for idle worker connections that this process cannot reach. Give it the pools of the engine to make the wait short.
- Give the exact expected data to the census. An expectation that comes from the observed data cannot fail.
- A worker in another process has no `RunReturned`. Read its counter and call `RunsReturned(total)`.
- `ClosedAsync` and `FixedAsync` start one client for each run in flight. All other loads have `contract.producers` clients. Your client must stay below `contract.producers` connections in both cases, and its wait for a connection must have no time limit.
- An engine in this process uses `database.Embedded(name)` in place of `database.Worker(name)`, and each client call goes through `SuiteClients.CallAsync`.
- `SuiteCommand` stops a cell or a probe at `session.cell_timeout_s`. The error names the runs that `Load.Finished` did not return, and each start call that is still open. `Finished` needs its own connection, because the cell can still wait on the other one. Without `Finished`, the text uses the runs that `RunReturned` named.
- Give your own wait loops the limit `Load.Left`, and throw `await Load.TimeoutAsync("what you waited for")`. A probe that starts a run itself uses `Load.StartOneAsync`.
- `SuiteCounters.CheckCommitsAsync` fails if a statement of the engine turned off `synchronous_commit`. Call it after the runs.
- `SuiteCounters.CheckPendingLimitAsync` fails if an embedded start locked its pool for a pending limit. The contract allows no such limit.
- A second `SuiteLoad(profile, producers)` drives work next to the measured load. In `noisy-neighbor` each load has half of the producers, and the open load runs inside `BacklogAsync` of the other one. Give each load a `Name` and set `Beside`, so that a timeout names the runs of both.
- `Context.Load.WarmUpRuns` is the `warmup_runs` of the cell. Do not read the value of the contract, because a workload can set its own.
- `SuiteCounters.BeforeAsync` runs the one `ANALYZE` of each cell database. Do not add another one.
- `Load.IsMeasured(run)` selects the runs of `delivery_lag` in a closed or open load.
- The drain counts terminal runs and does not look at slots. `SuiteBifrost.CheckNothingIsOpenAsync` comes after it and before the engine stops. It waits half a lease, or two leases after a kill. Give the queue tables of a transport as more kinds to `SuiteBifrost.OpenWork`.
- The parked proof is `(await counters.PollAsync(database, SuiteBifrost.Parked("run-%", "workflow_timer"), SuiteBifrost.Proof)).Single()`. For one warm-up run, use its scope and look only at `Parked`.
- In `tx-admit-emit` the drain counts a terminal run only when its outbox row exists. The body that writes the row calls `Load.RunReturned`, and `SuiteOutbox.Set` replaces `row.Set(load.Measure(times))`.
- A body that waits `handler_delay_ms`, `chunk_delay_ms` or `hold_ms` uses `SuiteDelay.WaitAsync` and not `Task.Delay`, which can end up to one tick of the kernel too early. The census then calls `SuiteCensus.Delayed(expected, delayMs, log.Bodies)`. A worker process answers its `Bodies` to the driver.
- Read each param of the workload with `cell.Cell.Int`, `Number`, `Text` or `Get`, also one that this arm only passes on. `Has` is no read.
- For a store that is not PostgreSQL, wait `contract.settle_ms` after the warm-up and then read the CPU. Build `SuiteCost` directly and give null for each value that does not exist.
- A run that ended or a timer that fired more than 2 ms before its due time fails the cell. So does a negative cost.
- A lag has its own columns: `SetLatency("wake_lag_", values)`.
- Any exception fails the cell and stops the driver. Do not catch it.

## Test it

```bash
dotnet run -c Release --project tests/Bifrost.DispatchBenchmarks.Tests
```

The counter tests are skipped until `SUITE_TEST_NPGSQL` names an idle server. With `BENCH_REQUIRE_SERVER=1` a missing server fails them.
The CI step `dispatch-benchmarks` runs all tests with a server, and the `coverage` step runs them without one. The counter tests compare the counters with work of a known size:

```bash
docker run -d --name suite-test -e POSTGRES_PASSWORD=bench -p 127.0.0.1:55416:5432 postgres:16 \
  -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.max=100 -c autovacuum=off
docker exec suite-test psql -U postgres -c 'CREATE EXTENSION pg_stat_statements'
BENCH_REQUIRE_SERVER=1 SUITE_TEST_NPGSQL='Host=127.0.0.1;Port=55416;Username=postgres;Password=bench' \
  dotnet run -c Release --project tests/Bifrost.DispatchBenchmarks.Tests -- --treenode-filter '/*/*/SuiteCountersTests/*'
```
