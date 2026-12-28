using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

// Optional observation of a disposable benchmark database. Statements include lock waits.
// Wait samples are backend observations, so neither quantity is additive with client wall time.
internal sealed class DispatchDatabaseProfile : IAsyncDisposable
{
    private readonly NpgsqlConnection observer;
    private readonly CancellationTokenSource stop = new();
    private readonly string file;
    private readonly string cell;
    private readonly CancellationToken ct;
    private readonly Dictionary<(string State, string Query), long> samples = [];
    private readonly Dictionary<string, (long Calls, double Execution, double Plan)> before;
    private readonly Task sampling;

    private DispatchDatabaseProfile(NpgsqlConnection observer, string file, string cell, CancellationToken ct,
        Dictionary<string, (long Calls, double Execution, double Plan)> before)
    {
        this.observer = observer;
        this.file = file;
        this.cell = cell;
        this.ct = ct;
        this.before = before;
        this.sampling = this.SampleAsync();
    }

    public static async Task<DispatchDatabaseProfile?> StartAsync(NpgsqlDataSource source, int round, int clients, int keys, string policy, CancellationToken ct)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_PG_PROFILE_CSV") is not { Length: > 0 } file) return null;
        var observer = await WorkflowConnectionScope.OpenRetainedAsync(source, ct);
        try
        {
            var before = await StatementsAsync(observer, ct);
            return new(observer, file, $"{round},{clients},{keys},{policy}", ct, before);
        }
        catch
        {
            await observer.DisposeAsync();
            throw;
        }
    }

    private const string Category = """
        CASE WHEN query ILIKE '%pg_stat_%' THEN 'observer'
             WHEN query LIKE 'SELECT generation%FOR UPDATE%' THEN 'generation lock'
             WHEN query LIKE 'SELECT pool%FOR UPDATE%' THEN 'pool lock'
             WHEN query LIKE 'WITH activity AS MATERIALIZED%' THEN 'select turn'
             WHEN query LIKE 'SELECT count(*) <%' THEN 'capacity'
             WHEN query LIKE 'COMMIT%' THEN 'commit'
             ELSE 'other' END
        """;

    private static async Task<Dictionary<string, (long Calls, double Execution, double Plan)>> StatementsAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand($"""
            SELECT {Category}, sum(calls)::bigint, sum(total_exec_time), sum(total_plan_time)
            FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname=current_database())
            GROUP BY 1
            """, conn);
        await using var rows = await cmd.ExecuteReaderAsync(ct);
        var result = new Dictionary<string, (long Calls, double Execution, double Plan)>();
        while (await rows.ReadAsync(ct)) result.Add(rows.GetString(0), (rows.GetInt64(1), rows.GetDouble(2), rows.GetDouble(3)));
        return result;
    }

    private async Task SampleAsync()
    {
        await using var command = new NpgsqlCommand($"""
            SELECT coalesce(wait_event_type, 'executing'), {Category}, count(*)::bigint
            FROM pg_stat_activity WHERE datname=current_database() AND pid <> pg_backend_pid()
                AND application_name='bifrost-dispatch-client' AND state='active' GROUP BY 1,2
            """, this.observer);
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(5));
        try
        {
            while (await timer.WaitForNextTickAsync(this.stop.Token))
            {
                await ExecuteCommandAsync(command);
            }
        }
        catch (OperationCanceledException) when (this.stop.IsCancellationRequested)
        {
        }

        async ValueTask ExecuteCommandAsync(NpgsqlCommand command)
        {
            await using var rows = await command.ExecuteReaderAsync(this.ct);
            while (await rows.ReadAsync(this.ct))
            {
                var key = (rows.GetString(0), rows.GetString(1));
                this.samples[key] = this.samples.GetValueOrDefault(key) + rows.GetInt64(2);
            }
        }
    }

    // This instance owns the sampler and cancels its timer before awaiting it.
    public async ValueTask DisposeAsync()
    {
        try
        {
            this.stop.Cancel();
#pragma warning disable VSTHRD003
            await this.sampling;
#pragma warning restore VSTHRD003
            var after = await StatementsAsync(this.observer, this.ct);
            bool header = !File.Exists(this.file);
            await using var output = new StreamWriter(this.file, append: true);
            if (header) await output.WriteLineAsync("round,clients,keys,policy,kind,query,wait,count,exec_ms,plan_ms");
            foreach (var (query, current) in after)
            {
                if (query == "observer") continue;
                var old = this.before.GetValueOrDefault(query);
                await output.WriteLineAsync(string.Create(CultureInfo.InvariantCulture,
                    $"{this.cell},statement,{query},,{current.Calls - old.Calls},{current.Execution - old.Execution:F3},{current.Plan - old.Plan:F3}"));
            }

            foreach (var (key, count) in this.samples)
                await output.WriteLineAsync($"{this.cell},sample,{key.Query},{key.State},{count},,");
        }
        finally
        {
            this.stop.Dispose();
            await this.observer.DisposeAsync();
        }
    }
}
