using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;

using Bifrost.Execution;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

/// <summary>The arm <c>bifrost-d1-agent-stream</c>: a closed load of durable runs whose one step streams a mock model answer through the agent step.</summary>
internal static class AgentStream
{
    private const string Measured = "run";
    private const string WarmUp = "warm";
    private const string WarmTerminal = $"SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE '{WarmUp}-%' AND status IN ('Succeeded', 'Failed', 'Cancelled')";
    private const string MeasuredTerminal = $"SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE '{Measured}-%' AND status IN ('Succeeded', 'Failed', 'Cancelled')";

    public static async Task<SuiteRow> RunAsync(SuiteContext context)
    {
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(context.Profile, context.Store.Text("postgres.npgsql"), "agent_stream");
        await using var counters = new SuiteCounters(context.Profile, [database], BenchCpu.ProcessCpuNs);
        using var agent = new StreamedAgent(context.Profile, context.Cell);
        var attempts = new ConcurrentDictionary<Guid, int>();
        await using NpgsqlDataSource pool = AgentHost.Pool(database);
        using IHost host = await AgentHost.StartAsync(context.Profile, pool, async (run, attempt, cancellation) =>
        {
            AgentReply reply;
            using (context.Log.Enter(run, "agent", attempts.AddOrUpdate(attempt.EffectId, 1, static (_, earlier) => earlier + 1)))
            {
                reply = await agent.AnswerAsync(run, cancellation);
            }

            context.Load.RunReturned(run);
            return reply;
        });
        DateTimeOffset deadline = DateTimeOffset.UtcNow + context.Load.Left;
        var clients = new SuiteClients(context.Profile);
        await using var scopes = new ClientScopes(host.Services);
        context.Load.Finished = async warmUp => (await ReadAsync(database.Harness, warmUp ? WarmUp : Measured)).Where(run => run.Status is "Succeeded" or "Failed" or "Cancelled").Select(run => run.Run);
        await using (var harnessScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Harness))
        {
            var harness = harnessScope.Connection;
            await context.Load.WarmUpAsync(
                run => StartAsync(clients, scopes, WarmUp, run, deadline),
                async () =>
                {
                    await using var cmd = new NpgsqlCommand(WarmTerminal, harness);
                    return await cmd.ExecuteScalarAsync() is long terminalCount ? terminalCount : 0L;
                });
        }

        await CheckNothingIsOpenAsync(context, () => OpenWorkAsync(database.Harness));
        await counters.BeforeAsync(pool);
        context.Log.Reset();
        agent.Reset();
        await context.Load.ClosedAsync(context.Cell.Depth, context.Cell.Number("ramp_s"), context.Cell.Number("window_s"), run => StartAsync(clients, scopes, Measured, run, deadline));
        await context.Load.DrainAsync(() => counters.PollAsync(MeasuredTerminal));
        await CheckNothingIsOpenAsync(context, () => counters.PollAsync(database, SuiteBifrost.OpenWork(), SuiteBifrost.Kind));
        SuiteCost cost = await counters.AfterAsync(context.Load.Started, async () =>
        {
            await scopes.DisposeAsync();
            await StopAsync(host, pool);
        });
        await SuiteCounters.CheckCommitsAsync(database);
        RunTimes[] times = await CensusAsync(database.Harness, context, agent);
        return context.Row("bifrost", "postgres").Set(context.Load.Measure(times)).Set(cost)
            .Set("retries", 0).Set("peak_handlers", context.Log.Peak).CensusPassed();
    }

    /// <summary>
    /// The step barrier: when the model starts, another session sees the admitted run without a result. When the product API
    /// reports the run as complete, another session already sees the stored reply, and the engine flushes each commit.
    /// </summary>
    public static async Task<SuiteVerdict> ProbeAsync(SuiteContext context)
    {
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(context.Profile, context.Store.Text("postgres.npgsql"), "agent_probe");
        using var agent = new StreamedAgent(context.Profile, context.Cell);
        (string Status, AgentReply? Reply)? entered = null;
        await using NpgsqlDataSource pool = AgentHost.Pool(database);
        using IHost host = await AgentHost.StartAsync(context.Profile, pool, async (run, _, cancellation) =>
        {
            entered = (await ReadAsync(database.Harness, Measured)).Select(stored => (stored.Status, stored.Reply)).Single();
            return await agent.AnswerAsync(run, cancellation);
        });
        await using AsyncServiceScope scope = host.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        using var timeout = new CancellationTokenSource(context.Load.Left);
        WorkflowRun<AgentRunState> run = await AdmitAsync(client, Measured, 0, DateTimeOffset.UtcNow.AddMinutes(1), timeout.Token);
        await run.WaitForCompletionAsync(timeout.Token);
        StoredRun completed = (await ReadAsync(database.Harness, Measured)).Single();
        await using NpgsqlCommand flushes = pool.CreateCommand("SELECT concat_ws(' ', current_setting('fsync'), current_setting('full_page_writes'), current_setting('synchronous_commit'))");
        string commit = (string)(await flushes.ExecuteScalarAsync(timeout.Token))!;
        await CheckNothingIsOpenAsync(context, () => OpenWorkAsync(database.Harness));
        await StopAsync(host, pool);
        await SuiteCounters.CheckCommitsAsync(database);
        await SuiteCounters.CheckPendingLimitAsync(database);
        return new SuiteVerdict(
            entered is ("Running", null) && completed.Status == "Succeeded" && commit == "on on on" && completed.Reply == agent.Reply(0) && agent.Streamed.SequenceEqual([agent.Expected(0)]),
            $"From another session: when the model started, the run was {entered?.Status ?? "absent"} {(entered?.Reply is null ? "without" : "with")} a reply. "
                + $"When the client saw the completion, it was {completed.Status} and the stored reply was {(completed.Reply == agent.Reply(0) ? "exact" : "missing or wrong")}. fsync, full_page_writes and synchronous_commit are {commit}.");
    }

    /// <summary>Waits until the finished runs hold nothing, by the lease that <see cref="AgentHost"/> applies.</summary>
    private static Task CheckNothingIsOpenAsync(SuiteContext context, Func<Task<List<(string Kind, long Count)>>> read) =>
        SuiteBifrost.CheckNothingIsOpenAsync(read, context.Profile.Int("contract.lease_s"), killed: false, context.Load.ClientPollMs);

    /// <summary>Reads the open work outside the counters of the cell.</summary>
    private static async Task<List<(string Kind, long Count)>> OpenWorkAsync(string harness)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(SuiteBifrost.OpenWork(), connection);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<(string Kind, long Count)> open = [];
        while (await reader.ReadAsync())
        {
            open.Add(SuiteBifrost.Kind(reader));
        }

        return open;
    }

    private static async Task StartAsync(SuiteClients clients, ClientScopes scopes, string scope, int run, DateTimeOffset deadline)
    {
        (AsyncServiceScope Scope, IWorkflowRunClient Client) entry = scopes.Rent();
        try
        {
            await clients.CallAsync(() => AdmitAsync(entry.Client, scope, run, deadline, CancellationToken.None));
        }
        finally
        {
            await scopes.ReturnAsync(entry);
        }
    }

    private static async Task<WorkflowRun<AgentRunState>> AdmitAsync(IWorkflowRunClient client, string scope, int run, DateTimeOffset deadline, CancellationToken cancellationToken)
    {
        string key = string.Create(CultureInfo.InvariantCulture, $"{scope}-{run}");
        return await client.StartAsync(AgentService.Workflows.AgentStreamV1, new AgentRunState(run, deadline, null), key, cancellationToken) switch
        {
            WorkflowStartResult<AgentRunState>.Accepted { Replayed: false } accepted => accepted.Run,
            var other => throw new InvalidOperationException($"The start of {key} returned {other}."),
        };
    }

    /// <summary>The host owns a connection for notifications, so it must also be disposed.</summary>
    private static async Task StopAsync(IHost host, NpgsqlDataSource pool)
    {
        await host.StopAsync();
        await ((IAsyncDisposable)host).DisposeAsync();
        await pool.DisposeAsync();
    }

    private static async Task<RunTimes[]> CensusAsync(string harness, SuiteContext context, StreamedAgent agent)
    {
        int[] runs = [.. Enumerable.Range(0, context.Load.Started)];
        List<StoredRun> stored = await ReadAsync(harness, Measured);
        SuiteCensus.Same("runs, status and reply",
            runs.Select(run => ($"{Measured}-{run}", "Succeeded", agent.Reply(run).ToString())),
            stored.Select(run => (run.Scope, run.Status, $"{run.Reply}")));
        SuiteCensus.Same("handler entries", runs.Select(run => (run, "agent")), context.Log.Entries.Select(entry => (entry.Run, entry.Step)));
        SuiteCensus.Same("streamed tokens and completions", runs.Select(agent.Expected), agent.Streamed);
        SuiteCensus.Delayed(runs.Length, context.Cell.Int("chunks") * context.Cell.Number("chunk_delay_ms"), context.Log.Bodies);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var connection = connectionScope.Connection;
        await using var retries = new NpgsqlCommand($"""
            SELECT (SELECT count(*) FROM bifrost_server.workflow_attempt_event a JOIN bifrost_server.workflow_run r USING (run_id) WHERE a.attempt > 1 AND r.scope LIKE '{Measured}-%')
                       + (SELECT count(*) FROM bifrost_allocation.supervisor_launch WHERE scope LIKE '{Measured}-%')
            """, connection);
        SuiteCensus.Equal("retries and launches outside the workflow kernel", 0, (long)(await retries.ExecuteScalarAsync())!);
        return [.. stored.Select(run => new RunTimes(run.Run, run.StartNs, run.TerminalNs))];
    }

    /// <summary>Reads each run with the state and the time of its last checkpoint.</summary>
    private static async Task<List<StoredRun>> ReadAsync(string harness, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand("""
            SELECT r.scope, r.status, c.state_envelope::text,
                   (extract(epoch FROM r.started_at) * 1000000)::bigint * 1000, (extract(epoch FROM c.recorded_at) * 1000000)::bigint * 1000
            FROM bifrost_server.workflow_run r
            CROSS JOIN LATERAL (SELECT * FROM bifrost_server.workflow_checkpoint c WHERE c.run_id = r.run_id ORDER BY c.revision DESC LIMIT 1) c
            WHERE r.scope LIKE $1
            """, connection);
        PgParamBuilder.For(command.Parameters).Text(scope + "-%");
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<StoredRun> runs = [];
        while (await reader.ReadAsync())
        {
            AgentReply? reply = JsonSerializer.Deserialize(reader.GetString(2), AgentJson.Default.AgentRunState)!.Reply;
            runs.Add(new StoredRun(reader.GetString(0), reader.GetString(1), reply, reader.GetInt64(3), reader.GetInt64(4)));
        }

        return runs;
    }

    /// <summary>
    /// The service scopes that the clients use again. A cell that fails still disposes them before its host, and a scope that a
    /// client then holds is disposed when the client returns it.
    /// </summary>
    private sealed class ClientScopes(IServiceProvider services) : IAsyncDisposable
    {
        private readonly ConcurrentQueue<(AsyncServiceScope Scope, IWorkflowRunClient Client)> _idle = new();
        private volatile bool _closed;

        public (AsyncServiceScope Scope, IWorkflowRunClient Client) Rent()
        {
            if (_idle.TryDequeue(out var entry))
            {
                return entry;
            }

            AsyncServiceScope scope = services.CreateAsyncScope();
            return (scope, scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>());
        }

        public async ValueTask ReturnAsync((AsyncServiceScope Scope, IWorkflowRunClient Client) entry)
        {
            _idle.Enqueue(entry);
            if (_closed)
            {
                await DisposeAsync();
            }
        }

        public async ValueTask DisposeAsync()
        {
            _closed = true;
            while (_idle.TryDequeue(out var entry))
            {
                await entry.Scope.DisposeAsync();
            }
        }
    }

    private sealed record StoredRun(string Scope, string Status, AgentReply? Reply, long StartNs, long TerminalNs)
    {
        public int Run => int.Parse(Scope.AsSpan(Scope.LastIndexOf('-') + 1), CultureInfo.InvariantCulture);
    }
}
