using System.Text.Json;
using System.Diagnostics.Metrics;

using Bifrost.Durable.Workflow.Supervisor;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Optional post-commit telemetry shared by trusted local and supervised hosts.</summary>
/// <remarks>Drain pending failures after restart. Deduplicate external effects by launch ID if the process
/// exits after the callback but before acknowledgment. Duration observations remain at most once.</remarks>
public sealed class ExecutionDiagnostics : IDisposable
{
    private readonly NpgsqlDataSource source;
    private readonly Action<WorkerFailure> observer;
    private readonly HashSet<string> services;
    private readonly Meter meter = new(BifrostDurableTelemetry.ScalingMeterName);
    private readonly Counter<long> starts;
    private readonly Histogram<double> duration;

    /// <summary>Configures a fixed set of service labels. Unknown services share the overflow series.</summary>
    public ExecutionDiagnostics(NpgsqlDataSource source, IReadOnlyCollection<string> serviceNames, Action<WorkerFailure> observer)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(serviceNames);
        ArgumentNullException.ThrowIfNull(observer);
        if (serviceNames.Count > 32 || serviceNames.Any(name => string.IsNullOrWhiteSpace(name) || name.Length > 48 ||
            name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('-' or '_' or '.'))))
            throw new ArgumentException("Provide at most 32 short service labels.", nameof(serviceNames));
        this.source = source;
        this.observer = observer;
        this.services = new(serviceNames, StringComparer.Ordinal);
        this.starts = this.meter.CreateCounter<long>("bifrost.workflow.starts");
        this.duration = this.meter.CreateHistogram<double>("bifrost.workflow.logical.duration", "s");
    }

    /// <summary>Creates the post-commit receipt store on the diagnostics database.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var sql = this.source.CreateCommand("""
            SELECT pg_advisory_xact_lock(581003);
            CREATE SCHEMA IF NOT EXISTS bifrost_diagnostics;
            CREATE TABLE IF NOT EXISTS bifrost_diagnostics.receipt(
                tenant text NOT NULL, kind text NOT NULL, id uuid NOT NULL, elapsed interval,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(tenant,kind,id));
            ALTER TABLE bifrost_diagnostics.receipt ADD COLUMN IF NOT EXISTS pending jsonb;
            CREATE INDEX IF NOT EXISTS pending_failure ON bifrost_diagnostics.receipt(recorded_at) WHERE pending IS NOT NULL
            """);
        await sql.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Records a start without accepting arbitrary dimension keys or run identities.</summary>
    /// <remarks>A listener is never part of a workflow decision.</remarks>
    public void RecordStart(string service)
    {
        try
        {
            this.starts.Add(1, new KeyValuePair<string, object?>("service", this.services.Contains(service) ? service : "other"));
        }
        catch (Exception)
        {
        }
    }

    /// <summary>Reports a committed failure, suppressing duplicate observations across restarts.</summary>
    /// <remarks>A failing observer cannot turn a committed failure into another attempt.</remarks>
    public async Task ReportFailureAsync(string tenant, WorkerFailure failure, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(failure);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        if (WorkerFailure.Validate(failure, failure.LaunchId) is null || failure.LaunchId == Guid.Empty)
            throw new ArgumentException("Invalid failure.", nameof(failure));
        await this.EnqueueFailureAsync(tenant, failure, cancellationToken);
        await this.DeliverAsync(tenant, failure.LaunchId, cancellationToken);
    }

    /// <summary>Connects a local runner to this host's failure policy.</summary>
    public Task ReportLocalAsync(string tenant, Guid workId, Exception error) =>
        this.ReportFailureAsync(tenant, WorkerFailure.Capture(workId, error));

    internal async Task EnqueueFailureAsync(string tenant, WorkerFailure failure, CancellationToken token)
    {
        await using var insert = this.source.CreateCommand("""
            INSERT INTO bifrost_diagnostics.receipt(tenant,kind,id,pending) VALUES ($1,'failure',$2,$3::jsonb)
            ON CONFLICT DO NOTHING
            """);
        insert.Parameters.AddWithValue(tenant);
        insert.Parameters.AddWithValue(failure.LaunchId);
        insert.Parameters.AddWithValue(JsonSerializer.Serialize(failure));
        await insert.ExecuteNonQueryAsync(token);
    }

    /// <summary>Delivers a bounded batch of notifications left pending after receipt by a terminated host.</summary>
    public async Task<int> ReplayPendingAsync(int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 1000);
        int count = 0;
        while (count < limit && await this.DeliverAsync(null, Guid.Empty, cancellationToken)) count++;
        return count;
    }

    private async Task<bool> DeliverAsync(string? tenant, Guid id, CancellationToken token)
    {
        await using var db = await this.source.OpenConnectionAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        await using var take = new NpgsqlCommand("""
            WITH next AS (
                SELECT tenant,kind,id,pending FROM bifrost_diagnostics.receipt WHERE pending IS NOT NULL AND kind='failure'
                  AND ($1::text IS NULL OR (tenant=$1 AND id=$2)) ORDER BY recorded_at LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE bifrost_diagnostics.receipt r SET pending=NULL FROM next n
            WHERE (r.tenant,r.kind,r.id)=(n.tenant,n.kind,n.id) RETURNING n.pending::text
            """, db, tx);
        take.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)tenant ?? DBNull.Value);
        take.Parameters.AddWithValue(id);
        if (await take.ExecuteScalarAsync(token) is not string payload) return false;
        var failure = JsonSerializer.Deserialize<WorkerFailure>(payload)!;
        try
        {
            this.observer(failure);
        }
        catch (Exception)
        {
        }

        await tx.CommitAsync(token);
        return true;
    }

    /// <summary>Reports one interval from committed run timestamps, including waits, irrespective of attempts.</summary>
    public async Task ReportDurationAsync(string tenant, Guid runId, DateTimeOffset startedAt,
        DateTimeOffset completedAt, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentOutOfRangeException.ThrowIfEqual(runId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan(completedAt, startedAt);
        var elapsed = completedAt - startedAt;
        if (!await this.FirstAsync(tenant, "duration", runId, elapsed, cancellationToken)) return;
        this.PublishDuration(elapsed);
    }

    internal void PublishDuration(TimeSpan elapsed)
    {
        try
        {
            this.duration.Record(elapsed.TotalSeconds);
        }
        catch (Exception)
        {
        }
    }

    /// <inheritdoc/>
    public void Dispose() => this.meter.Dispose();

    private async Task<bool> FirstAsync(string tenant, string kind, Guid id, TimeSpan? elapsed, CancellationToken token)
    {
        await using var insert = this.source.CreateCommand("""
            INSERT INTO bifrost_diagnostics.receipt(tenant, kind, id, elapsed) VALUES ($1,$2,$3,$4)
            ON CONFLICT DO NOTHING
            """);
        insert.Parameters.AddWithValue(tenant);
        insert.Parameters.AddWithValue(kind);
        insert.Parameters.AddWithValue(id);
        insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Interval, (object?)elapsed ?? DBNull.Value);
        return await insert.ExecuteNonQueryAsync(token) == 1;
    }
}
