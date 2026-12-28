using System.Data;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

using Npgsql;

namespace Bifrost.Durable.Hosting;

/// <summary>Registers the health check for PostgreSQL schedule delivery.</summary>
public static class PostgresScheduleHealthChecks
{
    /// <summary>Adds a check that the PostgreSQL schedule journal delivers due work within <paramref name="maxLag"/>.</summary>
    /// <remarks>
    /// Reports Degraded when an active schedule's cursor or an undelivered occurrence has been due for longer than
    /// <paramref name="maxLag"/>, naming the oldest schedule key, and Unhealthy when the journal cannot be read.
    /// </remarks>
    /// <param name="checks">The health checks builder.</param>
    /// <param name="name">The check name.</param>
    /// <param name="maxLag">How long due work may wait before the check reports Degraded.</param>
    /// <param name="service">Limits the check to one schedule service; null checks every service in the journal.</param>
    /// <param name="timeout">The check timeout; five seconds when null.</param>
    /// <param name="tags">The check tags.</param>
    /// <returns>The builder.</returns>
    public static IHealthChecksBuilder AddBifrostPostgresScheduleHealth(this IHealthChecksBuilder checks, string name = "bifrost.schedules",
        TimeSpan? maxLag = null, string? service = null, TimeSpan? timeout = null, IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var lag = maxLag ?? TimeSpan.FromMinutes(5);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(lag, TimeSpan.Zero, nameof(maxLag));
        var limit = timeout ?? TimeSpan.FromSeconds(5);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(limit, TimeSpan.Zero, nameof(timeout));
        return checks.Add(new HealthCheckRegistration(name,
            ServiceFactory.Bind((lag, service), static (provider, settings) =>
                new PostgresScheduleHealthCheck(DurableWorkflowRegistration.DataSource(provider), settings.lag, settings.service)),
            HealthStatus.Unhealthy, tags, limit));
    }
}

internal sealed class PostgresScheduleHealthCheck(NpgsqlDataSource database, TimeSpan maxLag, string? service) : IHealthCheck
{
    // The oldest due work of an active calendar: either a cursor that was never reconciled or an occurrence never settled.
    private const string OldestDue = """
        SELECT kind, service, tenant, schedule_key, due_at, now() - due_at FROM (
            SELECT 'cursor' AS kind, s.service, s.tenant, s.schedule_key, s.next_at AS due_at
            FROM bifrost_schedule.schedule s
            WHERE s.next_at IS NOT NULL AND s.next_at <= now() - $1 AND ($2::text IS NULL OR s.service = $2)
              AND COALESCE((s.body->>'Lifecycle')::integer, 0) = $3
            UNION ALL
            SELECT 'occurrence', o.service, o.tenant, o.schedule_key, o.nominal_at
            FROM bifrost_schedule.occurrence o
            JOIN bifrost_schedule.schedule s ON s.service = o.service AND s.tenant = o.tenant AND s.schedule_key = o.schedule_key
            WHERE o.disposition = 0 AND o.nominal_at <= now() - $1 AND ($2::text IS NULL OR o.service = $2)
              AND COALESCE((s.body->>'Lifecycle')::integer, 0) = $3
        ) due ORDER BY due_at, service, tenant, schedule_key LIMIT 1
        """;

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var data = new Dictionary<string, object>(StringComparer.Ordinal) { ["maxLag"] = maxLag.ToString("c") };
        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
            var connection = scope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
            await readOnly.ExecuteNonQueryAsync(cancellationToken);

            await using var command = new NpgsqlCommand(OldestDue, connection, transaction);
            PgParamBuilder.For(command.Parameters)
                .Interval(maxLag)
                .Text(service)
                .Int((int)ScheduleLifecycle.Active);
            await using var row = await command.ExecuteReaderAsync(cancellationToken);
            if (!await row.ReadAsync(cancellationToken))
            {
                return HealthCheckResult.Healthy("Schedule delivery is within its allowed lag.", data);
            }

            var reader = PgRowReader.Over(row);
            var scheduleKey = reader.String(3);
            data["kind"] = reader.String(0);
            data["service"] = reader.String(1);
            data["tenant"] = reader.String(2);
            data["schedule"] = scheduleKey;
            data["dueAt"] = reader.DateTimeOffset(4);
            data["lag"] = reader.TimeSpan(5).ToString("c");
            return HealthCheckResult.Degraded(
                $"Schedule '{scheduleKey}' has had due work undelivered for longer than {maxLag:c}.", data: data);
        }
        catch (Exception error) when (error is NpgsqlException or InvalidOperationException or TimeoutException)
        {
            return HealthCheckResult.Unhealthy("The schedule journal cannot be read.", error, data);
        }
    }
}
