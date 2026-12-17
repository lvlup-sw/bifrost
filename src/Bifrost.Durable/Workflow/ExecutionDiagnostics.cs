using System.Diagnostics.Metrics;

using Bifrost.Durable.Workflow.Supervisor;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Optional post-commit telemetry shared by trusted local and supervised hosts.</summary>
/// <remarks>Failure and duration notifications are at most once. The receipt is durable before invoking user code.
/// A crash between those steps can omit a notification. The durable failure remains available for inspection.</remarks>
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
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(tenant,kind,id))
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
        if (!await this.FirstAsync(tenant, "failure", failure.LaunchId, null, cancellationToken)) return;
        try
        {
            this.observer(failure);
        }
        catch (Exception)
        {
        }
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
