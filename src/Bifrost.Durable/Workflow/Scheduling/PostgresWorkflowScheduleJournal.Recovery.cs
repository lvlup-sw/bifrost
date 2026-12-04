using System.Runtime.CompilerServices;
using System.Text.Json;

using Npgsql;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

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
        ScheduleWake? after = null;
        var reconciled = new HashSet<ScheduleScope>();
        int occurrences = 0;
        int remaining = limit;
        while (remaining > 0)
        {
            int pageSize = this.RecoveryEnabled ? DiscoveryPageSize : Math.Min(DiscoveryPageSize, remaining);
            var page = await this.ReadDuePageAsync(service, now, after, pageSize, cancellationToken).ConfigureAwait(false);
            foreach (var wake in page)
            {
                if (reconciled.Contains(wake.Scope))
                {
                    continue;
                }

                try
                {
                    occurrences += await this.ReconcileAsync(wake, now, cancellationToken).ConfigureAwait(false);
                }
                catch (RecoveryGateException error) when (error.ScopeQuarantined)
                {
                    continue;
                }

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

    private async Task<ScheduleDeliveryClaim?> ClaimProtectedAsync(string service, string[]? graphs, DateTimeOffset now,
        DateTimeOffset expiresAt, Guid token, CancellationToken cancellationToken)
    {
        var quarantined = new HashSet<RecoveryScope>();
        var expired = 0;
        await foreach (var candidate in this.DiscoverAsync(service, graphs, now, expire: true, cancellationToken).ConfigureAwait(false))
        {
            if (await this.TryMutateCandidateAsync(candidate, now, expiresAt, token, expire: true, quarantined, cancellationToken)
                .ConfigureAwait(false) is not null && ++expired == ExpirationLimit)
            {
                break;
            }
        }

        await foreach (var candidate in this.DiscoverAsync(service, graphs, now, expire: false, cancellationToken).ConfigureAwait(false))
        {
            var body = await this.TryMutateCandidateAsync(candidate, now, expiresAt, token, expire: false, quarantined, cancellationToken)
                .ConfigureAwait(false);
            if (body is not null)
            {
                return new(JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowOccurrence)!, token, expiresAt);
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
            var page = await this.ReadCandidatePageAsync(service, graphs, now, expire, cursor, cancellationToken).ConfigureAwait(false);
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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand("""
            SELECT o.tenant, o.schedule_key, o.generation, o.id, rank.due_at
            FROM strategos_schedule.occurrence o
            CROSS JOIN LATERAL (SELECT CASE WHEN $4 THEN o.deadline ELSE o.nominal_at END AS due_at) rank
            WHERE o.service = $1 AND o.disposition = 0 AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $2)
              AND ($3 IS NULL OR o.body->>'GraphDigest' = ANY($3))
              AND (($4 AND o.deadline <= $2) OR (NOT $4 AND o.available_at <= $2 AND o.deadline > $2
                AND EXISTS (SELECT 1 FROM strategos_schedule.schedule s WHERE
                    (s.service, s.tenant, s.schedule_key, s.generation) = (o.service, o.tenant, o.schedule_key, o.generation))))
              AND ($5 IS NULL OR (rank.due_at, o.tenant, o.schedule_key, o.id) > ($5, $6, $7, $8))
            ORDER BY rank.due_at, o.tenant, o.schedule_key, o.id LIMIT $9
            """, connection);
        command.Parameters.AddWithValue(service);
        Timestamp(command, now);
        BindGraphs(command, graphs);
        command.Parameters.AddWithValue(expire);
        Timestamp(command, cursor?.DueAt);
        command.Parameters.AddWithValue(cursor?.Scope.Tenant ?? string.Empty);
        command.Parameters.AddWithValue(cursor?.Scope.Key ?? string.Empty);
        command.Parameters.AddWithValue(cursor?.Id ?? string.Empty);
        command.Parameters.AddWithValue(DiscoveryPageSize);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var page = new List<ScheduleCandidate>(DiscoveryPageSize);
        while (await rows.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            page.Add(new(new(service, rows.GetString(0), rows.GetString(1)), rows.GetInt64(2), rows.GetString(3), ReadUtc(rows, 4)));
        }

        return page;
    }

    private async Task<string?> TryMutateCandidateAsync(ScheduleCandidate candidate, DateTimeOffset now, DateTimeOffset expiresAt,
        Guid token, bool expire, HashSet<RecoveryScope> quarantined, CancellationToken cancellationToken)
    {
        var scope = GetRecoveryScope(candidate.Scope);
        if (quarantined.Contains(scope))
        {
            return null;
        }

        IRecoveryMutationPermit? entered;
        try
        {
            entered = await this.EnterRecoveryAsync(scope, expire ? RecoveryMutation.WorkflowWrite : RecoveryMutation.Claim,
                OperationId(candidate.Id), cancellationToken).ConfigureAwait(false);
        }
        catch (RecoveryGateException error) when (error.ScopeQuarantined)
        {
            quarantined.Add(scope);
            return null;
        }

        await using var permit = entered ?? throw new InvalidOperationException("A protected schedule candidate requires a recovery permit.");
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var write = new NpgsqlCommand("""
            WITH candidate AS (
                SELECT o.id FROM strategos_schedule.occurrence o
                WHERE (o.service, o.tenant, o.schedule_key, o.generation, o.id) = ($1, $2, $3, $4, $5)
                  AND o.disposition = 0 AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $6)
                  AND (($7 AND o.deadline <= $6) OR (NOT $7 AND o.available_at <= $6 AND o.deadline > $6
                    AND EXISTS (SELECT 1 FROM strategos_schedule.schedule s WHERE
                        (s.service, s.tenant, s.schedule_key, s.generation) = (o.service, o.tenant, o.schedule_key, o.generation))))
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE strategos_schedule.occurrence o SET disposition = CASE WHEN $7 THEN 2 ELSE 0 END,
                reason = CASE WHEN $7 THEN 'DeadlineElapsed' END,
                lease_token = CASE WHEN $7 THEN NULL ELSE $8 END, lease_expires_at = CASE WHEN $7 THEN NULL ELSE $9 END
            FROM candidate WHERE o.id = candidate.id
            RETURNING CASE WHEN $7 THEN 'null'::jsonb ELSE o.body END
            """, connection, transaction);
        BindScope(write, candidate.Scope);
        write.Parameters.AddWithValue(candidate.Generation);
        write.Parameters.AddWithValue(candidate.Id);
        Timestamp(write, now);
        write.Parameters.AddWithValue(expire);
        write.Parameters.AddWithValue(token);
        Timestamp(write, expiresAt);
        if (await write.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not string body)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return null;
        }

        if (expire)
        {
            await CloseScheduledPendingAsync(transaction, candidate.Scope, candidate.Generation, candidate.Id, cancellationToken)
                .ConfigureAwait(false);
        }

        await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        if (expire)
        {
            DurableExecutionTelemetry.RecordScheduleSettlement(WorkflowOccurrenceStatus.NeedsReview, 1);
        }

        return body;
    }

    private sealed record ScheduleCandidate(ScheduleScope Scope, long Generation, string Id, DateTimeOffset DueAt);
}
