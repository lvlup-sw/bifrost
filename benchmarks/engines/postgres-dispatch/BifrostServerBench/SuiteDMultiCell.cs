// =============================================================================
// <copyright file="SuiteDMultiCell.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Server;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// The arms of two Bifrost cells. Each cell has a server process, a worker process and a database, and the cells talk
/// only through the routes and relays of the product. Both databases are on the one PostgreSQL server of the harness, so a row
/// says nothing about a second store or a second host.
/// </summary>
internal sealed class SuiteMultiCell(SuiteContext context, SuiteProbe? probe)
{
    private const string Source = "domain-a";
    private const string Target = "domain-b";
    private const string Shared = "shared";
    private const string Units = "bench";
    private const string WarmUnits = "warm";

    private readonly BenchProfile _profile = context.Profile;
    private readonly SuiteCell _cell = context.Cell;
    private readonly SuiteLoad _load = context.Load;
    private readonly SuiteKeys _keys = SuiteKeys.Create(manyTenants: context.Cell.Entry == "drained-cutover");
    private readonly double _leaseS = context.Cell.Number("lease_s");
    private readonly SuiteGate _checkers = new(SuitePool.CheckConnections);
    private SuiteWorkload _workload = null!;
    private SuiteCellNode _a = null!;
    private SuiteCellNode _b = null!;
    private SuiteDatabase? _entries;
    private string _checks = string.Empty;
    private SuiteCounters _counters = null!;
    private SuiteWorkerReport _reportA = null!;
    private SuiteWorkerReport _reportB = null!;

    /// <summary>Runs the cell. The entries of a killed process are in a database of their own, so its counters are not the counters of the cells.</summary>
    public async Task<SuiteRow> RunAsync()
    {
        int capacity = _profile.Int("contract.max_executing_handlers");
        string npgsql = context.Store.Text("postgres.npgsql");
        bool forwards = _cell.Entry is "forward-reply" or "cell-crash";
        _workload = SuiteWorkload.Create(_profile, _cell, capacity, capacity);
        if (forwards)
        {
            _workload = _workload with { Measured = $"{Target}:{SuiteStore.Measured}" };
        }

        await using SuiteDatabase databaseA = await SuiteDatabase.CreateAsync(_profile, npgsql, "cell_a");
        await using SuiteDatabase databaseB = await SuiteDatabase.CreateAsync(_profile, npgsql, "cell_b");
        await SuitePool.CheckStoreAsync(databaseA.Harness, SuitePool.Needed(_profile, pools: 2, killedWorkers: _cell.Entry == "cell-crash" ? 1 : 0));
        int[] ports = SuiteServer.FreePorts(6);
        var clients = new SuiteClients(_profile);
        using SuiteCellNode a = _a = new SuiteCellNode("cell-a", forwards ? Source : Shared, databaseA, _keys, ports[..3], context, clients);
        using SuiteCellNode b = _b = new SuiteCellNode("cell-b", forwards ? Target : Shared, databaseB, _keys, ports[3..], context, clients);

        await using SuiteDatabase? entries = _entries = _cell.Entry == "cell-crash" ? await SuiteDatabase.CreateAsync(_profile, npgsql, "entries") : null;
        if (entries is not null)
        {
            await SuiteStore.ReadAsync(entries.Harness, SuiteEntryTable.Create, _ => 0);
        }

        await Task.WhenAll(StartAsync(a, b), StartAsync(b, a));
        await DeployAsync([SuiteClient.Tenant]);
        await using SuiteCounters counters = _counters = new SuiteCounters(
            _profile,
            [databaseA, databaseB],
            () => a.WorkerCpuNs() + b.WorkerCpuNs(),
            () => Task.FromResult(a.ServerCpuNs() + b.ServerCpuNs()),
            () => Task.WhenAll(a.FlushServerPoolAsync(), b.FlushServerPoolAsync()));
        SuiteRow row = await (_cell.Entry switch
        {
            "forward-reply" => ForwardReplyAsync(),
            "escrow-transfer" => EscrowTransferAsync(),
            "drained-cutover" => DrainedCutoverAsync(),
            "cell-crash" => CellCrashAsync(),
            _ => throw new ArgumentException($"There is no multi-cell entry '{_cell.Entry}'."),
        });
        if (probe is not null)
        {
            string entered = _cell.Entry == "escrow-transfer" ? string.Empty : "At each handler entry a second connection found the run at this step with its input committed. ";
            probe.Evidence += $" {entered}fsync, full_page_writes and synchronous_commit are on in the server sessions of both cells.{_checks}";
        }

        return row.CensusPassed();
    }

    /// <summary>Cell A takes starts for the domain of cell B and gets the replies.</summary>
    private async Task<SuiteRow> ForwardReplyAsync()
    {
        await WarmUpForwardAsync();
        await BeginAsync();
        await (probe is null
            ? _load.OpenAsync(_cell.Depth, _cell.Number("ramp_s"), _cell.Number("window_s"), ForwardAsync)
            : _load.FixedAsync(probe.Runs, probe.Runs, ForwardAsync));
        await _load.DrainAsync(() => _counters.PollAsync(_a.Database, Replied(SuiteStore.Measured)));
        SuiteCost cost = await EndAsync(_load.Started);
        (SuiteFindings found, RunTimes[] replies) = await CheckForwardedAsync(_reportB.Entries);
        SuiteRow row = Row(cost, found);
        if (probe is not null)
        {
            probe.Evidence = $"Cell A stored {_load.Started} starts for the domain of cell B before each call returned, and ran none of them. Each one is one run in cell B, and its reply is in both cells.";
            return row;
        }

        Dictionary<int, long> terminal = found.Runs[SuiteClient.Tenant].ToDictionary(run => run.Run, run => run.TerminalNs);
        return row.SetLatency("delivery_lag_", replies.Where(reply => _load.IsDueInWindow(reply.Run)).Select(reply => (reply.TerminalNs - terminal[reply.Run]) / 1e6)).Set(_load.Measure(replies));
    }

    /// <summary>
    /// Cell A borrows units of a pool from cell B, and the relay of cell B delivers each one to the ledger of cell A. The dispatch
    /// of Bifrost does not use the units, so the row is about the ledger and not about capacity.
    /// </summary>
    private async Task<SuiteRow> EscrowTransferAsync()
    {
        int transfers = probe?.Runs ?? Math.Max(_cell.Depth, _cell.Int("min_samples"));
        int warmUps = _load.WarmUpRuns;
        await SeedUnitsAsync(WarmUnits, warmUps);
        await SeedUnitsAsync(Units, transfers);
        ConcurrentDictionary<int, string> warm = new();
        ConcurrentDictionary<int, string> lent = new();
        _load.Finished = async warmUp => await CreditedAsync(warmUp ? WarmUnits : Units, warmUp ? warmUps : transfers);
        await _load.WarmUpAsync(run => BorrowAsync(WarmUnits, run, warm), async () => (await SuiteStore.ReadAsync(_a.Database.Harness, Credited(WarmUnits), row => row.GetInt64(0))).Single());
        await CheckBorrowRulesAsync(warmUps, warm);
        await BeginAsync();
        long begin = Stopwatch.GetTimestamp();
        long[] beganNs = new long[transfers];
        Task load = _load.FixedAsync(_cell.Depth, transfers, transfer =>
        {
            beganNs[transfer] = BenchLatency.NowUnixNs();
            return BorrowAsync(Units, transfer, lent);
        });
        while (!load.IsCompleted)
        {
            _load.RunsReturned(await _counters.PollAsync(_a.Database, Credited(Units)));
            await Task.Delay(_load.ClientPollMs);
        }

        await load;
        await _load.DrainAsync(() => _counters.PollAsync(_a.Database, Credited(Units)));
        double elapsedS = Stopwatch.GetElapsedTime(begin).TotalSeconds;
        SuiteCost cost = await EndAsync(transfers);
        await CheckLedgerAsync(WarmUnits, warm);
        Dictionary<Guid, long> creditedNs = await CheckLedgerAsync(Units, lent);
        SuiteFindings found = await CheckRunsAsync(_a, [], _reportA.Entries);
        await CheckRunsAsync(_b, [], _reportB.Entries);
        if (probe is not null)
        {
            probe.Evidence = $"Cell B committed each of {transfers} loans before the call returned, and cell A got each unit once. A repeated request got the same unit, and a request with a wrong signature or to an empty pool got none.";
        }

        return Row(cost, found).Set(LoadResult.Fixed(
            elapsedS, [.. beganNs.Select((began, transfer) => (creditedNs[TransferOf(Units, transfer)] - began) / 1e6)], _cell.Int("min_samples")));
    }

    /// <summary>
    /// Moves the buckets of some tenants from cell A to cell B while the other tenants of cell A go on. A move takes no runs with
    /// it, so the client of a moving tenant holds its starts, waits until cell A has no open run of the tenant, moves the bucket
    /// and gives the held starts to cell B. The sample is the time that the starts were held.
    /// </summary>
    private async Task<SuiteRow> DrainedCutoverAsync()
    {
        int moves = probe is null ? _cell.Depth : 2;
        int side = _cell.Int("side_runs");
        double movesPerS = _cell.Number("moves_per_s");
        HashSet<string> buckets = [BucketOf(SuiteClient.Tenant)];
        string[] moving = TenantsOfTheirOwn("moving", moves, buckets);
        string[] staying = TenantsOfTheirOwn("staying", _cell.Int("background_per_s"), buckets);
        await DeployAsync([.. moving, .. staying]);
        foreach (SuiteCellNode cell in (SuiteCellNode[])[_a, _b])
        {
            _load.Finished = _ => SuiteStore.FinishedIndexesAsync(cell.Database.Harness, SuiteStore.WarmUp);
            await _load.WarmUpAsync(
                run => cell.Client.StartRunAsync(SuiteClient.Tenant, _workload.Program, SuiteStore.WarmUp + run, _workload.Start(SuiteWorkload.WarmBase + run)),
                () => ReadSingleInt64Async(cell.Database.Harness, SuiteStore.Finished(SuiteStore.WarmUp)));
        }

        await using NpgsqlDataSource storeA = BifrostNpgsqlDataSourceDefaults.CreatePooled(_a.Database.Worker("bifrost-operator"));
        await using NpgsqlDataSource storeB = BifrostNpgsqlDataSourceDefaults.CreatePooled(_b.Database.Worker("bifrost-operator"));
        await AssignBucketsAsync(storeA, storeB, [.. moving, .. staying]);
        await BeginAsync(storeA, storeB);
        ConcurrentBag<int> moved = [];
        var background = new SuiteLoad(_profile, _load.Producers - 1) { Name = "runs of the other tenants" };
        var operatorLoad = new SuiteLoad(_profile, 1) { Name = "moves", Finished = _ => Task.FromResult<IEnumerable<int>>(moved) };
        background.Finished = _ => SuiteStore.FinishedIndexesAsync(_a.Database.Harness, SuiteStore.Measured, "staying-%");
        _load.Finished = async _ => (await Task.WhenAll(
            SuiteStore.FinishedIndexesAsync(_a.Database.Harness, SuiteStore.Measured, "moving-%"), SuiteStore.FinishedIndexesAsync(_b.Database.Harness, SuiteStore.Measured, "moving-%"))).SelectMany(runs => runs);
        (_load.Beside, background.Beside) = (background, operatorLoad);
        double windowS = moves / movesPerS;
        double[] pausesMs = new double[moves];
        long lastNs = 0;
        await Task.WhenAll(
            background.OpenAsync(_cell.Number("background_per_s"), 0, windowS, run => StartAsync(_a, staying[run % staying.Length], run)),
            operatorLoad.OpenAsync(movesPerS, 0, windowS, async move =>
            {
                (string tenant, int first) = (moving[move], move * 2 * side);
                await Task.WhenAll(Enumerable.Range(first, side).Select(run => _load.StartOneAsync(run, each => StartAsync(_a, tenant, each))));
                long heldNs = BenchLatency.NowUnixNs();
                await SuiteStore.UntilAsync(_load, () => _counters.PollAsync(_a.Database, SuiteStore.Finished(SuiteStore.Measured, tenant)), side, $"runs of {tenant} are terminal");

                if (!await CrossDomainRelayAndEpochRouting.ExecuteBucketMoveAsync(storeA, storeB, BucketOf(tenant), _a.Name, _b.Name, 1))
                {
                    throw new InvalidOperationException($"The bucket of {tenant} did not move.");
                }

                await Task.WhenAll(Enumerable.Range(first + side, side).Select(run => _load.StartOneAsync(run, each => StartAsync(_b, tenant, each))));
                lastNs = BenchLatency.NowUnixNs();
                pausesMs[move] = (lastNs - heldNs) / 1e6;
                moved.Add(move);
            }));
        await background.DrainAsync(async () => await _counters.PollAsync(_a.Database, SuiteStore.Finished(SuiteStore.Measured)) - (moves * side));
        await SuiteStore.UntilAsync(_load, () => _counters.PollAsync(_b.Database, SuiteStore.Finished(SuiteStore.Measured)), moves * side, "runs in cell B are terminal");
        await CheckOldOwnerAsync(moving, moves * 2 * side);
        SuiteCost cost = await EndAsync(background.Started + (moves * 2 * side), storeA, storeB);
        await CheckBucketsAsync(moving, staying);
        IEnumerable<(string, int)> Side(int from) => moving.SelectMany((tenant, move) => Enumerable.Range((move * 2 * side) + from, side).Select(run => (tenant, run)));
        SuiteFindings foundA = await CheckRunsAsync(_a, [.. Side(0), .. Enumerable.Range(0, background.Started).Select(run => (staying[run % staying.Length], run))], _reportA.Entries);
        SuiteFindings foundB = await CheckRunsAsync(_b, [.. Side(side)], _reportB.Entries);
        LoadResult beside = background.Measure([.. foundA.Runs.Where(tenant => staying.Contains(tenant.Key)).SelectMany(tenant => tenant)]);
        if (probe is not null)
        {
            probe.Evidence = $"{moves} drained buckets moved from cell A to cell B while cell A served {staying.Length} other tenants. Cell A then refused each moved tenant, with and without the old epoch, and stored nothing.";
        }

        LoadResult pauses = LoadResult.Fixed(windowS, pausesMs, _cell.Int("min_samples"));
        return Row(cost, foundA with { Retries = foundA.Retries + foundB.Retries })
            .Set(pauses with { WorkVerified = pauses.WorkVerified && beside.OnTime && lastNs <= background.Window.EndNs });
    }

    /// <summary>
    /// SIGKILL ends the server and the worker of cell B while all runs of a trial are inside a step there. Cell A takes more starts
    /// while cell B is down. Then the cell starts again on the same ports and the same database, with nothing warm.
    /// The store has no event for a dispatch that died with its server, so the retries are the second attempts that the census proved.
    /// </summary>
    private async Task<SuiteRow> CellCrashAsync()
    {
        int trials = probe is null ? _cell.Int("trials") : 1;
        int depth = _cell.Depth;
        if (depth > _profile.Int("contract.max_executing_handlers"))
        {
            throw new InvalidOperationException($"{depth} runs cannot all be inside a handler.");
        }

        var entriesDatabase = _entries ?? throw new InvalidOperationException("Missing entries database.");
        await WarmUpForwardAsync();
        await BeginAsync();
        long begin = Stopwatch.GetTimestamp();
        long[] killedNs = new long[trials];
        for (int trial = 0; trial < trials; trial++)
        {
            int first = trial * 2 * depth;
            await _load.FixedAsync(depth, depth, ForwardAsync);
            await SuiteStore.UntilAsync(_load, () => ReadSingleInt64Async(entriesDatabase.Harness, SuiteEntryTable.Inside("hold", trial, first)), depth, "runs entered hold");
            await SuiteStore.CheckHeldAsync(_counters, _b.Database, _workload, "hold", Enumerable.Range(first, depth), 0);
            killedNs[trial] = BenchLatency.NowUnixNs();
            _b.Crash();
            await _load.FixedAsync(depth, depth, ForwardAsync);
            await StartAsync(_b, _a);
            await _load.DrainAsync(() => _counters.PollAsync(_a.Database, Replied(SuiteStore.Measured)));
            await CheckNothingIsOpenAsync(killed: true);
        }

        double elapsedS = Stopwatch.GetElapsedTime(begin).TotalSeconds;
        SuiteCost cost = await EndAsync(_load.Started);
        List<SuiteEntry> entries = await SuiteEntryTable.ReadAsync(entriesDatabase.Harness);
        (SuiteFindings found, _) = await CheckForwardedAsync([.. entries.Select(entry => new SuiteCellEntry(SuiteClient.Tenant, entry.Run, entry.Step, entry.Attempt))]);
        SuiteCensus.Same(
            "processes of the steps",
            ExpectedCrashStepProcesses(_workload, _load.Started, depth),
            entries.Select(entry => (entry.Run, entry.Step, entry.Attempt, entry.Worker)));
        double[] takeoverMs = [.. killedNs
            .Select((killed, trial) => (entries.Where(entry => entry.Step == "hold" && entry.Attempt == 2 && entry.Run / (2 * depth) == trial).Min(entry => entry.AtNs) - killed) / 1e6).Order()];
        if (probe is not null)
        {
            probe.Evidence = $"All {depth} runs were held in cell B when it got SIGKILL, with the step before committed. Cell A took {depth} more starts while cell B was down. "
                + "The next process of cell B did only the held step again, and all runs replied once.";
        }

        return Row(cost, found with { Retries = entries.Count(entry => entry.Attempt > 1) }).Set("re_executions", entries.Count - entries.DistinctBy(entry => (entry.Run, entry.Step)).Count())
            .Set(LoadResult.Fixed(elapsedS, takeoverMs, _cell.Int("min_samples"))).Set("takeover_ms", SuiteRow.NearestRank(takeoverMs, 50));
    }

    private static async Task<long> ReadSingleInt64Async(string connectionString, string sql) =>
        (await SuiteStore.ReadAsync(connectionString, sql, static row => row.GetInt64(0))).Single();

    private static IEnumerable<(int Run, string Step, int Attempt, int Worker)> ExpectedCrashStepProcesses(SuiteWorkload workload, int started, int depth) =>
        Enumerable.Range(0, started).SelectMany(run => ExpandCrashRunProcesses(workload, run, depth));

    private static IEnumerable<(int Run, string Step, int Attempt, int Worker)> ExpandCrashRunProcesses(SuiteWorkload workload, int run, int depth) =>
        workload.Facts(run).Steps.SelectMany(step => Enumerable.Range(1, step.Attempts)
            .Select(attempt => (run, step.Step, attempt, ResolveCrashStepWorker(run, step.Step, attempt, depth))));

    private static int ResolveCrashStepWorker(int run, string step, int attempt, int depth)
    {
        bool firstProcess = run / depth % 2 == 0 && (step == "prepare" || (step == "hold" && attempt == 1));
        return (run / (2 * depth)) + (firstProcess ? 0 : 1);
    }

    /// <summary>Only the worker of cell B is killed. The one of cell A keeps its entries, and the census checks that it has none of a forwarded run.</summary>
    private Task StartAsync(SuiteCellNode cell, SuiteCellNode peer) => cell.StartAsync(peer, cell == _b ? _entries : null, probe is not null);

    private async Task DeployAsync(string[] tenants)
    {
        foreach (SuiteCellNode cell in (SuiteCellNode[])[_a, _b])
        {
            SuiteArms.Applies(cell.Running.Ready.Pool, _workload);
            foreach (string tenant in tenants)
            {
                await cell.Client.DeployAsync(tenant, _workload.Program, cell.Worker);
            }
        }
    }

    private async Task ForwardAsync(int run)
    {
        await _a.Client.StartRunAsync(SuiteClient.Tenant, _workload.Program, _workload.Measured + run, _workload.Start(run));
        await CheckCommittedAsync(_a, $"start {run}", $"SELECT count(*) FROM bifrost_server.domain_invocation_outbox WHERE request_payload->>'scope' = '{_workload.Measured}{run}'");
    }

    /// <summary>The barrier of a probe for a call that a client makes: when the call returns, a second connection must find its one row.</summary>
    private async Task CheckCommittedAsync(SuiteCellNode cell, string what, string count)
    {
        if (probe is null)
        {
            return;
        }

        SuiteCensus.Equal($"committed rows when {what} returned", 1, await _checkers.CallAsync(() => ReadSingleInt64Async(cell.Database.Harness, count)));
    }

    private Task StartAsync(SuiteCellNode cell, string tenant, int run) => cell.Client.StartRunAsync(tenant, _workload.Program, _workload.Measured + run, _workload.Start(run));

    /// <summary>Warms both cells. A forwarded run is finished when cell A has its reply, also in the text of a timeout.</summary>
    private Task WarmUpForwardAsync()
    {
        _load.Finished = async warmUp => await SuiteStore.ReadAsync(
            _a.Database.Harness, Forwarded("split_part(request_payload->>'scope', '-', 3)::int", warmUp ? SuiteStore.WarmUp : SuiteStore.Measured), row => row.GetInt32(0));
        return _load.WarmUpAsync(
            run => _a.Client.StartRunAsync(SuiteClient.Tenant, _workload.Program, $"{Target}:{SuiteStore.WarmUp}{run}", _workload.Start(SuiteWorkload.WarmBase + run)),
            async () => (await SuiteStore.ReadAsync(_a.Database.Harness, Replied(SuiteStore.WarmUp), row => row.GetInt64(0))).Single());
    }

    private async Task BeginAsync(params NpgsqlDataSource[] pools)
    {
        foreach (SuiteCellNode cell in (SuiteCellNode[])[_a, _b])
        {
            await SuiteStore.CheckWarmUpAsync(cell.Database, _leaseS, _load.ClientPollMs);
        }

        await _counters.BeforeAsync(pools);
        await Task.WhenAll(_a.ResetAsync(), _b.ResetAsync());
    }

    /// <summary>Checks that nothing is open in both cells, then stops them. The last process of each cell reports its handler entries.</summary>
    private async Task<SuiteCost> EndAsync(int started, params NpgsqlDataSource[] pools)
    {
        await CheckNothingIsOpenAsync(killed: _entries is not null);
        (_reportA, _reportB) = (await _a.ReportAsync(), await _b.ReportAsync());
        if (probe is not null)
        {
            foreach (SuiteCellNode cell in (SuiteCellNode[])[_a, _b])
            {
                await cell.Running.CheckSettingsAsync();
                _checks += $" In {cell.Name}: {await cell.Running.CheckSignaturesAsync()} {cell.Running.Place}";
            }
        }

        return await _counters.AfterAsync(started, async () =>
        {
            _a.Stop();
            _b.Stop();
            foreach (NpgsqlDataSource pool in pools)
            {
                await pool.DisposeAsync();
            }
        });
    }

    private async Task CheckNothingIsOpenAsync(bool killed)
    {
        await SuiteStore.CheckNothingIsOpenAsync(_counters, _a.Database, _leaseS, killed, _load.ClientPollMs);
        await SuiteStore.CheckNothingIsOpenAsync(_counters, _b.Database, _leaseS, killed, _load.ClientPollMs);
    }

    private SuiteRow Row(SuiteCost cost, SuiteFindings found) => context.Row("bifrost-server", "postgres").Set(cost)
        .Set("peak_handlers", _entries is null ? Math.Max(_reportA.Peak, _reportB.Peak) : null)
        .Set("retries", found.Retries).Set("compensations", found.Compensations).Set("children", found.Children);

    /// <summary>The census of the runs of one cell. A run or a handler entry that belongs to the other cell is one too many here.</summary>
    private Task<SuiteFindings> CheckRunsAsync(SuiteCellNode cell, IEnumerable<(string Tenant, int Run)> started, IEnumerable<SuiteCellEntry> entries) =>
        SuiteStore.CensusAsync(cell.Database.Harness, _workload, started, entries.Select(entry => (entry.Tenant, entry.Run, entry.Step, entry.Attempt)));

    /// <summary>
    /// The census of the forwarded runs. Cell A has one start and one reply for each run and did no work. Cell B has the same
    /// invocations, one run for each, and delivered the same replies. The times are from the start in cell A to its reply there.
    /// </summary>
    private async Task<(SuiteFindings Found, RunTimes[] Replies)> CheckForwardedAsync(SuiteCellEntry[] entriesB)
    {
        await CheckRunsAsync(_a, [], _reportA.Entries);
        SuiteFindings found = await CheckRunsAsync(_b, Enumerable.Range(0, _load.Started).Select(run => (SuiteClient.Tenant, run)), entriesB);
        string mine = $"request_payload->>'scope' LIKE '{_workload.Measured}%'";
        var sent = await SuiteStore.ReadAsync(
            _a.Database.Harness,
            $"""
            SELECT split_part(request_payload->>'scope', '-', 3)::int, source_domain, target_domain, state, invocation_id, source_run_id, encode(sha256(convert_to(reply_payload::text, 'UTF8')), 'hex'),
                   (extract(epoch FROM created_at) * 1000000000)::bigint, (extract(epoch FROM reply_applied_at) * 1000000000)::bigint,
                   reply_payload->>'status', (reply_payload->'state'->'payload'->>'value')::bigint
            FROM bifrost_server.domain_invocation_outbox WHERE {mine}
            """,
            row => (Run: row.GetInt32(0), From: row.GetString(1), To: row.GetString(2), State: row.GetInt16(3), Invocation: (row.GetGuid(4), row.GetGuid(5), row.GetString(6)),
                Times: new RunTimes(row.GetInt32(0), row.GetInt64(7), row.GetInt64(8)), Status: row.GetString(9), Value: row.GetInt64(10)));
        SuiteCensus.Same(
            "replies in cell A",
            Enumerable.Range(0, _load.Started).Select(run => (run, Source, Target, (short)1, _workload.Facts(run).Status, _workload.Facts(run).Result)),
            sent.Select(start => (start.Run, start.From, start.To, start.State, start.Status, start.Value)));
        await SuiteStore.SameAsync(
            _b.Database.Harness,
            "invocations in cell B",
            sent.Select(start => start.Invocation),
            $"""
            SELECT i.invocation_id, i.source_run_id, encode(sha256(convert_to(i.reply_payload::text, 'UTF8')), 'hex')
            FROM bifrost_server.domain_invocation_inbox i JOIN bifrost_server.workflow_run r ON r.run_id = (i.reply_payload->>'runId')::uuid WHERE r.scope LIKE '{_workload.Measured}%'
            """,
            row => (row.GetGuid(0), row.GetGuid(1), row.GetString(2)));
        return (found, [.. sent.Select(start => start.Times)]);
    }

    /// <summary>Counts the starts for cell B whose scope has this prefix and that have a reply.</summary>
    private static string Replied(string prefix) => Forwarded("count(*)", prefix);

    private static string Forwarded(string columns, string prefix) =>
        $"SELECT {columns} FROM bifrost_server.domain_invocation_outbox WHERE state = 1 AND request_payload->>'scope' LIKE '{Target}:{prefix}%'";

    /// <summary>Gives cell B all units of a pool. No route of the server creates a pool.</summary>
    private async Task SeedUnitsAsync(string pool, int units)
    {
        await using NpgsqlDataSource storeA = BifrostNpgsqlDataSourceDefaults.CreatePooled(_a.Database.Harness);
        await using NpgsqlDataSource storeB = BifrostNpgsqlDataSourceDefaults.CreatePooled(_b.Database.Harness);
        await CrossDomainRelayAndEpochRouting.SeedEscrowPoolAsync(storeA, pool, units, null, 0, []);
        await CrossDomainRelayAndEpochRouting.SeedEscrowPoolAsync(storeB, pool, units, null, 0, UnitsOf(units));
    }

    private static string[] UnitsOf(int units) => [.. Enumerable.Range(0, units).Select(unit => $"unit-{unit}")];

    private static Guid TransferOf(string pool, int transfer) => new(SHA256.HashData(Encoding.UTF8.GetBytes($"{pool}-{transfer}")).AsSpan(0, 16));

    private static string Credited(string pool) => $"SELECT count(*) FROM bifrost_allocation.capacity_transfer_receipt WHERE pool = '{pool}'";

    /// <summary>The transfers of a pool that cell A credited, of <paramref name="count"/> in all.</summary>
    private async Task<IEnumerable<int>> CreditedAsync(string pool, int count)
    {
        HashSet<Guid> credited = [.. await SuiteStore.ReadAsync(
            _a.Database.Harness, $"SELECT transfer_id FROM bifrost_allocation.capacity_transfer_receipt WHERE pool = '{pool}'", row => row.GetGuid(0))];
        return Enumerable.Range(0, count).Where(transfer => credited.Contains(TransferOf(pool, transfer)));
    }

    /// <summary>Asks cell B for one unit in the name of cell A, and keeps the unit that it lent.</summary>
    private async Task BorrowAsync(string pool, int transfer, ConcurrentDictionary<int, string> lent)
    {
        (HttpStatusCode code, EscrowDebitStatus? status, string? unit) = await AskForUnitAsync(pool, transfer, _keys.Escrow);
        if (code != HttpStatusCode.OK || status != EscrowDebitStatus.Debited || !lent.TryAdd(transfer, unit!))
        {
            throw new InvalidOperationException($"Transfer {transfer} of the pool {pool} was refused with {(int)code} {status}.");
        }

        await CheckCommittedAsync(_b, $"transfer {transfer}", $"SELECT count(*) FROM bifrost_allocation.capacity_transfer_outbox WHERE transfer_id = '{TransferOf(pool, transfer)}'");
    }

    private async Task<(HttpStatusCode Code, EscrowDebitStatus? Status, string? Unit)> AskForUnitAsync(string pool, int transfer, byte[] key)
    {
        Guid id = TransferOf(pool, transfer);
        SuiteAnswer answer = await _b.Client.PostAsync(SuiteClient.Tenant, "escrow/borrow", new
        {
            transferId = id,
            pool,
            requestingCell = _a.Name,
            authMacBase64 = Convert.ToBase64String(new CapacityEscrowCoordinator(key).SignBorrowRequest(id, pool, _a.Name)),
        });
        if (answer.Status != HttpStatusCode.OK)
        {
            return (answer.Status, null, null);
        }

        JsonElement body = JsonDocument.Parse(answer.Body).RootElement;
        JsonElement certificate = body.GetProperty("certificate");
        return (answer.Status, (EscrowDebitStatus)body.GetProperty("status").GetInt16(), certificate.ValueKind == JsonValueKind.Null ? null : certificate.GetProperty("unitId").GetString());
    }

    /// <summary>The rules of a borrow, on the pool of the warm-up. The census of that pool shows that none of these requests moved a unit.</summary>
    private async Task CheckBorrowRulesAsync(int units, ConcurrentDictionary<int, string> lent)
    {
        SuiteCensus.Same(
            "answers to a repeated, a forged and an unserved borrow",
            [("repeated", 200, $"{EscrowDebitStatus.IdempotentReplay}", lent[0]), ("forged", 401, string.Empty, string.Empty), ("unserved", 200, $"{EscrowDebitStatus.Unavailable}", string.Empty)],
            [Answer("repeated", await AskForUnitAsync(WarmUnits, 0, _keys.Escrow)), Answer("forged", await AskForUnitAsync(WarmUnits, units, _keys.Lease)), Answer("unserved", await AskForUnitAsync(WarmUnits, units, _keys.Escrow))]);

        static (string, int, string, string) Answer(string what, (HttpStatusCode Code, EscrowDebitStatus? Status, string? Unit) answer) =>
            (what, (int)answer.Code, $"{answer.Status}", answer.Unit ?? string.Empty);
    }

    /// <summary>The census of one pool: each unit is free in cell A and spent in cell B, by one transfer that both ledgers have. It returns when each transfer arrived.</summary>
    private async Task<Dictionary<Guid, long>> CheckLedgerAsync(string pool, ConcurrentDictionary<int, string> lent)
    {
        const int Free = 0;
        const int InTransit = 2;
        string units = $"SELECT unit_id, state FROM bifrost_allocation.capacity_unit WHERE pool = '{pool}'";
        string[] seeded = UnitsOf(lent.Count);
        await SuiteStore.SameAsync(_a.Database.Harness, $"{pool} units in cell A", seeded.Select(unit => (unit, Free)), units, row => (row.GetString(0), (int)row.GetInt16(1)));
        await SuiteStore.SameAsync(_b.Database.Harness, $"{pool} units in cell B", seeded.Select(unit => (unit, InTransit)), units, row => (row.GetString(0), (int)row.GetInt16(1)));
        (Guid, string, string, string)[] transfers = [.. lent.Select(transfer => (TransferOf(pool, transfer.Key), transfer.Value, _b.Name, _a.Name))];
        await SuiteStore.SameAsync(
            _b.Database.Harness,
            $"{pool} transfers that cell B sent",
            transfers,
            $"SELECT transfer_id, unit_id, source_cell, target_cell FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = '{pool}' AND acked_at IS NOT NULL",
            row => (row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetString(3)));
        var received = await SuiteStore.ReadAsync(
            _a.Database.Harness,
            $"SELECT transfer_id, unit_id, source_cell, target_cell, (extract(epoch FROM credited_at) * 1000000000)::bigint FROM bifrost_allocation.capacity_transfer_receipt WHERE pool = '{pool}'",
            row => (Transfer: (Id: row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetString(3)), AtNs: row.GetInt64(4)));
        SuiteCensus.Same($"{pool} transfers that cell A got", transfers, received.Select(receipt => receipt.Transfer));
        return received.ToDictionary(receipt => receipt.Transfer.Id, receipt => receipt.AtNs);
    }

    private static string BucketOf(string tenant) => WorkflowKernel.ComputeLogicalBucketId(tenant, Shared, 256);

    /// <summary>Names of tenants that share no bucket with each other or with <paramref name="taken"/>, because a move takes the whole bucket.</summary>
    private static string[] TenantsOfTheirOwn(string kind, int count, HashSet<string> taken) =>
        [.. Enumerable.Range(0, int.MaxValue).Select(number => $"{kind}-{number}").Where(tenant => taken.Add(BucketOf(tenant))).Take(count)];

    /// <summary>
    /// Makes cell A the owner of the buckets. The server neither creates the tables nor assigns a bucket, and cell A fences only
    /// what its last poll read, so the cell must poll once more before the first move.
    /// </summary>
    private async Task AssignBucketsAsync(NpgsqlDataSource storeA, NpgsqlDataSource storeB, string[] tenants)
    {
        foreach (NpgsqlDataSource store in (NpgsqlDataSource[])[storeA, storeB])
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(store);
            var connection = connectionScope.Connection;
            await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync();
            await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), transaction);
            await FencedCommit.CommitOnceAsync(transaction);
        }

        foreach (string tenant in tenants)
        {
            await CrossDomainRelayAndEpochRouting.InitializeBucketAsync(storeA, BucketOf(tenant), _a.Name);
        }

        await PolledAsync();
    }

    /// <summary>
    /// The old owner must refuse a start of each moved tenant. The starts without an epoch go first, because an epoch in the request
    /// makes the cell read the directory. The redirect to the new owner needs a poll after the move: until then the gate in the
    /// store refuses the old epoch. A start that the cell takes is one run too many for the census.
    /// </summary>
    private async Task CheckOldOwnerAsync(string[] moved, int first)
    {
        for (int move = 0; move < moved.Length; move++)
        {
            SuiteAnswer plain = await _a.Client.PostAsync(moved[move], "workflows:start", Late(move));
            if ((int)plain.Status < 300 || !plain.Body.Contains(nameof(BucketEpochFenceException), StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"The old owner answered a start of {moved[move]} with {(int)plain.Status}: {plain.Body}");
            }
        }

        await PolledAsync();
        for (int move = 0; move < moved.Length; move++)
        {
            SuiteAnswer stale = await _a.Client.PostAsync(
                moved[move], "workflows:start", Late(move), headers: [(CrossDomainRelayAndEpochRouting.BucketIdHeader, BucketOf(moved[move])), (CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1")]);
            if (stale.Status != HttpStatusCode.TemporaryRedirect || stale.Location is not { } location || !_b.Server.IsBaseOf(location))
            {
                throw new InvalidOperationException($"The old owner answered a start of {moved[move]} with the old epoch with {(int)stale.Status} to '{stale.Location}': {stale.Body}");
            }
        }

        ServerWorkflowStartRequest Late(int move) => SuiteClient.StartRequest(_workload.Program, _workload.Measured + (first + move), _workload.Start(first + move));
    }

    /// <summary>Waits until both cells polled the directory again.</summary>
    private Task PolledAsync() => Task.Delay(2 * _cell.Int("relay_poll_ms"));

    private async Task CheckBucketsAsync(string[] moving, string[] staying)
    {
        const string Gates = "SELECT cell_id, bucket_id, epoch, accepting_writes FROM bifrost_recovery_control.local_bucket_gate";
        static (string, string, long, bool) Gate(NpgsqlDataReader row) => (row.GetString(0), row.GetString(1), row.GetInt64(2), row.GetBoolean(3));
        await SuiteStore.SameAsync(
            _a.Database.Harness,
            "bucket owners",
            [.. moving.Select(tenant => (BucketOf(tenant), _b.Name, 2L, (int)BucketMovePhase.Active)), .. staying.Select(tenant => (BucketOf(tenant), _a.Name, 1L, (int)BucketMovePhase.Active))],
            "SELECT bucket_id, owner_cell, epoch, phase FROM bifrost_recovery_control.bucket_directory",
            row => (row.GetString(0), row.GetString(1), row.GetInt64(2), (int)row.GetInt16(3)));
        await SuiteStore.SameAsync(
            _a.Database.Harness, "gates in cell A", [.. moving.Select(tenant => (_a.Name, BucketOf(tenant), 1L, false)), .. staying.Select(tenant => (_a.Name, BucketOf(tenant), 1L, true))], Gates, Gate);
        await SuiteStore.SameAsync(_b.Database.Harness, "gates in cell B", moving.Select(tenant => (_b.Name, BucketOf(tenant), 2L, true)), Gates, Gate);
    }
}
