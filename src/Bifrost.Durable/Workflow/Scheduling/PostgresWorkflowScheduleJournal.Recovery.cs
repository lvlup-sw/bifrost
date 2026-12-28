using System.Runtime.CompilerServices;
using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private const int DiscoveryPageSize = 64;
    private const int ExpirationLimit = 100;

    /// <inheritdoc />
    public async ValueTask<int> ReconcileDueAsync(
        string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        await this.RefreshOwnersAsync(service, now, Math.Min(DiscoveryPageSize, limit), cancellationToken);
        ScheduleWake? after = null;
        var reconciled = new HashSet<ScheduleScope>();
        int occurrences = 0;
        int remaining = limit;
        while (remaining > 0)
        {
            int pageSize = this.RecoveryEnabled ? DiscoveryPageSize : Math.Min(DiscoveryPageSize, remaining);
            var page = await this.ReadDuePageAsync(service, now, after, pageSize, cancellationToken);
            foreach (var wake in page)
            {
                if (reconciled.Contains(wake.Scope))
                {
                    continue;
                }

                var (ok, added) = await this.TryReconcileWakeAsync(wake, now, cancellationToken);
                if (!ok)
                {
                    continue;
                }

                occurrences += added;
                reconciled.Add(wake.Scope);
                if (--remaining == 0)
                {
                    return occurrences;
                }
            }

            if (page.Count < pageSize)
            {
                break;
            }

            after = page[^1];
        }

        return occurrences;
    }

    private async ValueTask<(bool Reconciled, int Count)> TryReconcileWakeAsync(
        ScheduleWake wake, DateTimeOffset now, CancellationToken cancellationToken)
    {
        try
        {
            return (true, await this.ReconcileAsync(wake, now, cancellationToken));
        }
        catch (RecoveryGateException error) when (error.ScopeQuarantined)
        {
            return (false, 0);
        }
    }

    private async Task<ScheduleDeliveryClaim?> ClaimProtectedAsync(string service, string[]? graphs, DateTimeOffset now,
        DateTimeOffset expiresAt, Guid token, CancellationToken cancellationToken)
    {
        var quarantined = new HashSet<RecoveryScope>();
        var expired = 0;
        await foreach (var candidate in this.DiscoverAsync(service, graphs, now, expire: true, cancellationToken))
        {
            if (await this.TryMutateCandidateAsync(candidate, now, expiresAt, token, expire: true, quarantined, cancellationToken) is not null && ++expired == ExpirationLimit)
            {
                break;
            }
        }

        await foreach (var candidate in this.DiscoverAsync(service, graphs, now, expire: false, cancellationToken))
        {
            var body = await this.TryMutateCandidateAsync(candidate, now, expiresAt, token, expire: false, quarantined, cancellationToken);
            if (body is not null)
            {
                return new(JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowOccurrence)
                    ?? throw new InvalidOperationException("Recovered schedule occurrence deserialized to null."), token, expiresAt);
            }
        }

        return null;
    }

    private async IAsyncEnumerable<ScheduleCandidate> DiscoverAsync(string service, string[]? graphs, DateTimeOffset now,
        bool expire, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ScheduleCandidate? cursor = null;
        while (true)
        {
            var page = await this.ReadCandidatePageAsync(service, graphs, now, expire, cursor, cancellationToken);
            foreach (var candidate in page)
            {
                yield return candidate;
            }

            if (page.Count < DiscoveryPageSize)
            {
                yield break;
            }

            cursor = page[^1];
        }
    }

    // Release the discovery connection before waiting on the independent permit or opening a write transaction.
    private async Task<List<ScheduleCandidate>> ReadCandidatePageAsync(string service, string[]? graphs, DateTimeOffset now,
        bool expire, ScheduleCandidate? cursor, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var command = new NpgsqlCommand("""
            SELECT o.tenant, o.schedule_key, o.generation, o.id, rank.due_at
            FROM bifrost_schedule.occurrence o
            CROSS JOIN LATERAL (SELECT CASE WHEN $4 THEN o.deadline ELSE o.nominal_at END AS due_at) rank
            WHERE o.service = $1 AND o.disposition = 0 AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $2)
              AND ($3 IS NULL OR o.body->>'GraphDigest' = ANY($3))
              AND (($4 AND o.deadline <= $2) OR (NOT $4 AND o.available_at <= $2 AND o.deadline > $2
                AND EXISTS (SELECT 1 FROM bifrost_schedule.schedule s WHERE
                    (s.service, s.tenant, s.schedule_key, s.generation) = (o.service, o.tenant, o.schedule_key, o.generation))))
              AND ($5 IS NULL OR (rank.due_at, o.tenant, o.schedule_key, o.id) > ($5, $6, $7, $8))
            ORDER BY rank.due_at, o.tenant, o.schedule_key, o.id LIMIT $9
            """, connectionScope.Connection);
        PgParamBuilder.For(command.Parameters).Text(service);
        Timestamp(command, now);
        BindGraphs(command, graphs);
        PgParamBuilder.For(command.Parameters).Bool(expire);
        Timestamp(command, cursor?.DueAt);
        PgParamBuilder.For(command.Parameters)
            .Text(cursor?.Scope.Tenant ?? string.Empty)
            .Text(cursor?.Scope.Key ?? string.Empty)
            .Text(cursor?.Id ?? string.Empty)
            .Int(DiscoveryPageSize);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        var page = new List<ScheduleCandidate>(DiscoveryPageSize);
        while (await rows.ReadAsync(cancellationToken))
        {
            page.Add(new(new(service, rows.GetString(0), rows.GetString(1)), rows.GetInt64(2), rows.GetString(3), ReadUtc(rows, 4)));
        }

        return page;
    }

    private async ValueTask<IRecoveryMutationPermit?> EnterCandidateAsync(
        ScheduleCandidate candidate, RecoveryScope scope, bool expire,
        HashSet<RecoveryScope> quarantined, CancellationToken cancellationToken)
    {
        try
        {
            return await this.EnterRecoveryAsync(scope, expire ? RecoveryMutation.WorkflowWrite : RecoveryMutation.Claim,
                OperationId(candidate.Id), cancellationToken)
                ?? throw new InvalidOperationException("A protected schedule candidate requires a recovery permit.");
        }
        catch (RecoveryGateException error) when (error.ScopeQuarantined)
        {
            quarantined.Add(scope);
            return null;
        }
    }

    private async Task<string?> TryMutateCandidateAsync(ScheduleCandidate candidate, DateTimeOffset now, DateTimeOffset expiresAt,
        Guid token, bool expire, HashSet<RecoveryScope> quarantined, CancellationToken cancellationToken)
    {
        var scope = GetRecoveryScope(candidate.Scope);
        if (quarantined.Contains(scope))
        {
            return null;
        }

        await using var permit = await this.EnterCandidateAsync(candidate, scope, expire, quarantined, cancellationToken);
        if (permit is null)
        {
            return null;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var write = new NpgsqlCommand("""
            WITH candidate AS (
                SELECT o.id FROM bifrost_schedule.occurrence o
                WHERE (o.service, o.tenant, o.schedule_key, o.generation, o.id) = ($1, $2, $3, $4, $5)
                  AND o.disposition = 0 AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $6)
                  AND (($7 AND o.deadline <= $6) OR (NOT $7 AND o.available_at <= $6 AND o.deadline > $6
                    AND EXISTS (SELECT 1 FROM bifrost_schedule.schedule s WHERE
                        (s.service, s.tenant, s.schedule_key, s.generation) = (o.service, o.tenant, o.schedule_key, o.generation))))
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE bifrost_schedule.occurrence o SET disposition = CASE WHEN $7 THEN 2 ELSE 0 END,
                reason = CASE WHEN $7 THEN 'DeadlineElapsed' END,
                lease_token = CASE WHEN $7 THEN NULL ELSE $8 END, lease_expires_at = CASE WHEN $7 THEN NULL ELSE $9 END
            FROM candidate WHERE o.id = candidate.id
            RETURNING CASE WHEN $7 THEN 'null'::jsonb ELSE o.body END
            """, connection, transaction);
        BindScope(write, candidate.Scope);
        PgParamBuilder.For(write.Parameters)
            .BigInt(candidate.Generation)
            .Text(candidate.Id);
        Timestamp(write, now);
        PgParamBuilder.For(write.Parameters)
            .Bool(expire)
            .Uuid(token);
        Timestamp(write, expiresAt);
        if (await write.ExecuteScalarAsync(cancellationToken) is not string body)
        {
            await RecordNoMutationAsync(permit);
            return null;
        }

        if (expire)
        {
            await CloseScheduledPendingAsync(transaction, candidate.Scope, candidate.Generation, candidate.Id, cancellationToken);
        }

        await CommitProtectedAsync(transaction, permit, cancellationToken);
        if (expire)
        {
            DurableExecutionTelemetry.RecordScheduleSettlement(WorkflowOccurrenceStatus.NeedsReview, 1);
        }

        return body;
    }

    private sealed record ScheduleCandidate(ScheduleScope Scope, long Generation, string Id, DateTimeOffset DueAt);
}
