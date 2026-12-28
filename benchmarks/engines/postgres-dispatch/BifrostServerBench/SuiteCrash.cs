// =============================================================================
// <copyright file="SuiteCrash.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// The cells that kill their worker. The workers and the server are processes of their own, and the client stays in the driver.
/// All workers are warm and share one address: the driver moves the address to the next worker, then it sends SIGKILL.
/// The victim of trial <c>n</c> is worker <c>n</c>. The next worker does the held step again and all later ones.
/// A replay enters no step again, because only the code outside its turns runs a second time.
/// </summary>
internal sealed class SuiteCrash(SuiteContext context, SuiteProbe? probe)
{
    private readonly BenchProfile _profile = context.Profile;
    private readonly SuiteCell _cell = context.Cell;
    private readonly SuiteLoad _load = context.Load;

    public async Task<SuiteRow> RunAsync()
    {
        bool replay = _cell.Entry == "memo-replay";
        string held = replay ? "turns" : "hold";
        int trials = probe is not null || replay ? 1 : _cell.Int("trials");
        int depth = _cell.Depth;
        int capacity = _profile.Int("contract.max_executing_handlers");
        if (depth > capacity)
        {
            throw new InvalidOperationException($"{depth} runs cannot all be inside a handler.");
        }

        SuiteWorkload workload = SuiteWorkload.Create(_profile, _cell, capacity, capacity);
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(_profile, context.Store.Text("postgres.npgsql"), "server");
        await SuitePool.CheckStoreAsync(database.Harness, SuitePool.Needed(_profile, pools: 1, killedWorkers: trials + 1));
        await SuiteStore.ReadAsync(database.Harness, SuiteEntryTable.Create, _ => 0);
        using var address = new Address();
        (double leaseS, SuiteKeys keys) = (_cell.Number("lease_s"), SuiteKeys.Create(manyTenants: false));
        var settings = new SuiteServerSettings(database.Worker("bifrost-server"), database.Harness, leaseS, SuiteServer.FreePorts(1).Single(), address.Uri, keys);
        using SuiteServer server = await SuiteServer.StartAsync(context.Store, settings);
        using var client = new SuiteClient(settings.Clients, _profile, new SuiteClients(_profile));
        SuiteArms.Applies(server.Ready.Pool, workload);
        List<SuiteProcess> workers = [];
        try
        {
            return await ExecuteCrashSuiteAsync(
                workload,
                database,
                address,
                server,
                client,
                keys,
                settings.Callbacks,
                workers,
                replay,
                held,
                trials,
                depth,
                leaseS);
        }
        finally
        {
            workers.ForEach(static worker => worker.Dispose());
        }
    }

    private async Task<SuiteRow> ExecuteCrashSuiteAsync(
        SuiteWorkload workload,
        SuiteDatabase database,
        Address address,
        SuiteServer server,
        SuiteClient client,
        SuiteKeys keys,
        Uri callbacks,
        List<SuiteProcess> workers,
        bool replay,
        string held,
        int trials,
        int depth,
        double leaseS)
    {
        List<HandlerBody> holds = [];
        for (int worker = 0; worker <= trials; worker++)
        {
            workers.Add(await SuiteWorkerProcess.StartAsync(new SuiteWorkerSettings(_cell.Json, 0, callbacks, keys, database.Harness, probe is not null)
            {
                Number = worker, TrialRuns = depth, Entries = database.Harness,
            }));
        }

        address.MoveTo(workers[0]);
        await client.DeployAsync(SuiteClient.Tenant, workload.Program, address.Uri);
        await using var counters = new SuiteCounters(_profile, [database], () => workers.Sum(worker => worker.CpuNs()), () => Task.FromResult(server.CpuNs()), server.FlushPoolAsync);
        int warmUps = _load.WarmUpRuns;
        int firstWarm = 0;
        _load.Finished = async warmUp => warmUp
            ? (await SuiteStore.FinishedIndexesAsync(database.Harness, SuiteStore.WarmUp)).Select(run => run - firstWarm)
            : await SuiteStore.FinishedIndexesAsync(database.Harness, SuiteStore.Measured);
        for (int worker = trials; worker >= 0; worker--)
        {
            (int first, int before) = (SuiteWorkload.WarmBase + (worker * warmUps), (trials - worker) * warmUps);
            firstWarm = first;
            address.MoveTo(workers[worker]);
            address.Disconnect();
            await _load.WarmUpAsync(
                run => client.StartRunAsync(SuiteClient.Tenant, workload.Program, SuiteStore.WarmUp + (first + run), workload.Start(first + run)),
                async () => await ReadSingleInt64Async(database.Harness, SuiteStore.Finished(SuiteStore.WarmUp)) - before);
            await SuiteStore.CheckWarmUpAsync(database, leaseS, _load.ClientPollMs);
        }

        await counters.BeforeAsync();
        long begin = Stopwatch.GetTimestamp();
        long[] killedNs = new long[trials];
        for (int trial = 0; trial < trials; trial++)
        {
            await _load.FixedAsync(depth, depth, run => client.StartRunAsync(SuiteClient.Tenant, workload.Program, SuiteStore.Measured + run, workload.Start(run)));
            await SuiteStore.UntilAsync(_load, () => counters.PollAsync(SuiteEntryTable.Inside(held, trial, trial * depth)), depth, $"runs entered {held}");
            holds.AddRange((await SuiteWorkerProcess.ReportAsync(workers[trial])).Holds);
            await SuiteStore.CheckHeldAsync(
                counters, database, workload, held, Enumerable.Range(trial * depth, depth), _cell.Has("turns") ? _cell.Int("turns") : 0);
            address.MoveTo(workers[trial + 1]);
            killedNs[trial] = BenchLatency.NowUnixNs();
            SuiteProcess.Crash(workers[trial]);
            await _load.DrainAsync(() => counters.PollAsync(SuiteStore.Finished(SuiteStore.Measured)));
            await SuiteStore.CheckNothingIsOpenAsync(counters, database, leaseS, killed: true, _load.ClientPollMs);
        }

        double elapsedS = Stopwatch.GetElapsedTime(begin).TotalSeconds;
        holds.AddRange((await SuiteWorkerProcess.ReportAsync(workers[trials])).Holds);
        string checks = string.Empty;
        if (probe is not null)
        {
            await server.CheckSettingsAsync();
            checks = $"{await server.CheckSignaturesAsync()} {server.Place}";
        }

        SuiteCost cost = await counters.AfterAsync(_load.Started, () =>
        {
            workers.ForEach(static worker => worker.Kill());
            client.Dispose();
            server.Process.Kill();
            return Task.CompletedTask;
        });

        SuiteEntry[] entries = [.. await SuiteEntryTable.ReadAsync(database.Harness)];
        SuiteFindings found = await SuiteStore.CensusAsync(
            database.Harness, workload, Enumerable.Range(0, _load.Started).Select(run => (SuiteClient.Tenant, run)), entries.Select(entry => (SuiteClient.Tenant, entry.Run, entry.Step, entry.Attempt)));

        SuiteCensus.Same(
            "workers of the steps",
            ExpectedCrashStepWorkers(workload, _load.Started, depth, held),
            entries.Select(entry => (entry.Run, entry.Step, entry.Attempt, entry.Worker)));
        if (replay)
        {
            await SuiteStore.CheckMemosAsync(database.Harness, _profile, _cell, _load.Started);
            SuiteCensus.Same(
                "turns that ran",
                Enumerable.Range(0, _load.Started).SelectMany(run => ((int, int, int)[])[(run, 1, _cell.Int("turns")), (run, 2, 0)]),
                entries.Select(entry => (entry.Run, entry.Attempt, entry.Turns)));
        }
        else
        {
            SuiteCensus.Delayed(_load.Started, _cell.Int("hold_ms"), holds);
        }

        double[] measuredMs = [.. (replay
            ? entries.Where(entry => entry.Attempt == 2).Select(entry => entry.ElapsedMs)
            : killedNs.Select((killed, trial) => (entries.Where(entry => entry.Step == held && entry.Worker == trial + 1 && entry.Run / depth == trial).Min(entry => entry.AtNs) - killed) / 1e6)).Order()];
        SuiteRow row = context.Row("bifrost-server", "postgres").Set(cost with { Commits = cost.Commits - entries.Length })
            .Set("retries", found.Retries).Set("compensations", found.Compensations).Set("children", found.Children)
            .Set("re_executions", replay ? 0 : entries.Length - entries.DistinctBy(entry => (entry.Run, entry.Step)).Count())
            .Set(LoadResult.Fixed(elapsedS, measuredMs, _cell.Int("min_samples")))
            .Set(replay ? "overhead_ms" : "takeover_ms", SuiteRow.NearestRank(measuredMs, 50));
        if (probe is not null)
        {
            probe.Evidence = $"All {depth} runs were held in {held} when the worker got SIGKILL, with a lease that did not end and every earlier step{(replay ? " and turn" : string.Empty)} committed. "
                + $"The next worker did only {held} again{(replay ? ", with no turn," : string.Empty)} and what follows it, and the runs passed the census. At each handler entry a second connection found "
                + $"the run at this step with its input committed. fsync, full_page_writes and synchronous_commit are on in the server sessions. {checks}";
        }

        return row.CensusPassed();
    }

    private static async Task<long> ReadSingleInt64Async(string connectionString, string sql) =>
        (await SuiteStore.ReadAsync(connectionString, sql, static row => row.GetInt64(0))).Single();

    private static IEnumerable<(int Run, string Step, int Attempt, int Worker)> ExpectedCrashStepWorkers(
        SuiteWorkload workload,
        int started,
        int depth,
        string held)
    {
        int heldIndex = Array.IndexOf(workload.Jobs, held);
        return Enumerable.Range(0, started).SelectMany(run => ExpandCrashRunWorkers(workload, run, depth, heldIndex));
    }

    private static IEnumerable<(int Run, string Step, int Attempt, int Worker)> ExpandCrashRunWorkers(
        SuiteWorkload workload,
        int run,
        int depth,
        int heldIndex) =>
        workload.Facts(run).Steps.SelectMany((step, at) => Enumerable.Range(1, step.Attempts)
            .Select(attempt => (run, step.Step, attempt, (run / depth) + (attempt > 1 || at > heldIndex ? 1 : 0))));

    /// <summary>The one address of all workers. It forwards the bytes of each new connection to the current worker.</summary>
    private sealed class Address : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly List<TcpClient> _clients = [];
        private volatile IPEndPoint? _target;

        public Address()
        {
            _listener.Start();
            _ = AcceptAsync();
        }

        public Uri Uri => new($"http://{_listener.LocalEndpoint}/");

        /// <summary>Sends all new connections to <paramref name="worker"/>. The open ones stay.</summary>
        public void MoveTo(SuiteProcess worker) => _target = new IPEndPoint(IPAddress.Loopback, worker.Ready.GetInt32());

        public void Disconnect()
        {
            lock (_clients)
            {
                _clients.ForEach(client => client.Dispose());
                _clients.Clear();
            }
        }

        public void Dispose()
        {
            _listener.Stop();
            Disconnect();
        }

        /// <summary>Copies the bytes of one direction. A worker that was killed or the end of the cell stops it, and the other side must see that.</summary>
        private static async Task CopyAsync(TcpClient from, TcpClient to)
        {
            try
            {
                await from.GetStream().CopyToAsync(to.GetStream());
            }
            catch (Exception fault) when (fault is IOException or ObjectDisposedException or InvalidOperationException)
            {
            }

            from.Dispose();
            to.Dispose();
        }

        private async Task AcceptAsync()
        {
            while (true)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync();
                }
                catch (Exception fault) when (fault is SocketException or ObjectDisposedException)
                {
                    return;
                }

                _ = ForwardAsync(client);
            }
        }

        private async Task ForwardAsync(TcpClient client)
        {
            var worker = new TcpClient { NoDelay = true };
            client.NoDelay = true;
            lock (_clients)
            {
                _clients.AddRange([client, worker]);
            }

            try
            {
                await worker.ConnectAsync(_target!);
            }
            catch (Exception fault) when (fault is SocketException or ObjectDisposedException)
            {
                client.Dispose();
                return;
            }

            await Task.WhenAll(CopyAsync(client, worker), CopyAsync(worker, client));
        }
    }
}
