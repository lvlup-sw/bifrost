using Npgsql;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    /// <summary>Claims admitted work or replaces an expired worker lease with a new fence.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">Allocated work to claim.</param>
    /// <param name="duration">Duration of this lease.</param>
    /// <param name="cancellationToken">Cancellation for the attempt.</param>
    /// <returns>The new lease if this invocation can be claimed.</returns>
    public async Task<AllocationLease?> ClaimAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, TimeSpan duration,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        var generation = await LockWorkScopeAsync(transaction, tenant, workId, cancellationToken).ConfigureAwait(false);
        if (generation is null)
        {
            return null;
        }

        var leaseId = Guid.NewGuid();
        await using var claim = Command(
            transaction,
            """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)
            UPDATE strategos_allocation.intent i SET lease_id = $3, lease_expires_at = timing.now + $4
            FROM timing
            WHERE i.tenant = $1 AND i.work_id = $2 AND i.generation = $5 AND outcome_kind IS NULL
                AND (lease_expires_at IS NULL OR lease_expires_at <= timing.now)
            RETURNING lease_expires_at, payload
            """,
            tenant, workId, leaseId, duration, generation.Value);
        await using var reader = await claim.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? new(workId, leaseId, AsUtc(reader.GetDateTime(0)), reader.GetString(1))
            : null;
    }

    /// <summary>Stages an outcome from the active unexpired worker lease.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">The allocated work.</param>
    /// <param name="leaseId">Fence token of the worker attempt.</param>
    /// <param name="outcome">The effective disposition.</param>
    /// <param name="cancellationToken">Cancellation for the outcome write.</param>
    /// <returns>Whether the outcome applied or was already recorded.</returns>
    public Task<OutcomeResult> CompleteAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid leaseId, AllocationOutcome outcome,
        CancellationToken cancellationToken = default)
    {
        ValidateId(leaseId, nameof(leaseId));
        ValidateOutcome(outcome);
        if (outcome.Kind == AllocationOutcomeKind.Cancelled)
        {
            throw new ArgumentException("Cancellation requires an authorized decision.", nameof(outcome));
        }

        return WriteOutcomeAsync(transaction, tenant, workId, leaseId, outcome, null, cancellationToken);
    }

    /// <summary>Records a revision-checked cancellation or resolves work under review.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">The allocated work to resolve.</param>
    /// <param name="decision">Decision and expected revision.</param>
    /// <param name="cancellationToken">Cancellation for the decision write.</param>
    /// <returns>Whether the decision applied or was already recorded.</returns>
    public Task<OutcomeResult> DecideAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, AllocationDecision decision,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ValidateId(decision.DecisionId, nameof(decision.DecisionId));
        ValidateKey(decision.Actor, nameof(decision.Actor));
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Reason);
        ArgumentOutOfRangeException.ThrowIfNegative(decision.ExpectedRevision);
        ValidateOutcome(decision.Outcome);
        if (decision.Outcome.Kind == AllocationOutcomeKind.ReviewRequired)
        {
            throw new ArgumentException("The decision must resolve the allocation.", nameof(decision));
        }

        return WriteOutcomeAsync(transaction, tenant, workId, Guid.Empty, decision.Outcome, decision, cancellationToken);
    }

    /// <summary>Reads a specific committed or staged outcome revision for continuation.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">The allocated work.</param>
    /// <param name="revision">The precise revision named by the notification.</param>
    /// <param name="cancellationToken">Cancellation for the lookup.</param>
    /// <returns>The matching outcome if present in the tenant.</returns>
    public async Task<AllocationOutcomeReceipt?> FindOutcomeAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, long revision,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateId(workId, nameof(workId));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(revision);
        await using var command = Command(
            transaction,
            """
            SELECT revision, outcome_kind, result_reference, reason, recorded_at
            FROM strategos_allocation.outcome WHERE tenant = $1 AND work_id = $2 AND revision = $3
            """,
            tenant, workId, revision);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadOutcome(reader) : null;
    }

    private static async Task<OutcomeResult> WriteOutcomeAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid leaseId, AllocationOutcome outcome,
        AllocationDecision? decision, CancellationToken cancellationToken)
    {
        var generation = await LockWorkScopeAsync(transaction, tenant, workId, cancellationToken).ConfigureAwait(false);
        if (generation is null)
        {
            return new(OutcomeStatus.UnknownWork);
        }

        var decisionId = decision?.DecisionId ?? Guid.Empty;
        await using var replay = Command(
            transaction,
            """
            SELECT revision, outcome_kind, result_reference, reason, recorded_at,
                expected_revision, actor, decision_reason
            FROM strategos_allocation.outcome WHERE tenant = $1 AND work_id = $2
                AND (lease_id = $3 OR decision_id = $4)
            """,
            tenant, workId, leaseId, decisionId);
        await using (var reader = await replay.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var prior = ReadOutcome(reader);
                bool matches = prior.Outcome == outcome && (decision is null ||
                    (reader.GetInt64(5) == decision.ExpectedRevision
                        && reader.GetString(6) == decision.Actor && reader.GetString(7) == decision.Reason));
                return matches ? new(OutcomeStatus.Duplicate, prior) : new(OutcomeStatus.Conflict);
            }
        }

        await using var write = Command(
            transaction,
            """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now), revised AS (
                UPDATE strategos_allocation.intent i
                SET outcome_kind = $3, revision = revision + 1, lease_id = NULL, lease_expires_at = NULL
                FROM timing
                WHERE i.tenant = $1 AND i.work_id = $2 AND (
                    ($7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.outcome_kind IS NULL
                        AND i.generation = $11 AND i.lease_id = $6 AND i.lease_expires_at > timing.now)
                    OR ($7 <> '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = $8
                        AND (i.outcome_kind = 4 OR ($3 = 3 AND i.outcome_kind IS NULL)))
                )
                RETURNING i.tenant, i.work_id, i.revision, timing.now
            )
            INSERT INTO strategos_allocation.outcome (
                tenant, work_id, revision, outcome_kind, result_reference, reason,
                lease_id, decision_id, expected_revision, actor, decision_reason, recorded_at)
            SELECT revised.tenant, revised.work_id, revised.revision, $3, NULLIF($4, ''), NULLIF($5, ''),
                NULLIF($6, '00000000-0000-0000-0000-000000000000'::uuid),
                NULLIF($7, '00000000-0000-0000-0000-000000000000'::uuid), NULLIF($8, -1),
                NULLIF($9, ''), NULLIF($10, ''), revised.now FROM revised
            RETURNING revision, outcome_kind, result_reference, reason, recorded_at
            """,
            tenant, workId, (short)outcome.Kind, outcome.ResultReference ?? string.Empty, outcome.Reason ?? string.Empty,
            leaseId, decisionId, decision?.ExpectedRevision ?? -1, decision?.Actor ?? string.Empty,
            decision?.Reason ?? string.Empty, generation.Value);
        await using var written = await write.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await written.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? new(OutcomeStatus.Applied, ReadOutcome(written))
            : new(OutcomeStatus.Stale);
    }

    private static async Task<long?> LockWorkScopeAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, CancellationToken cancellationToken)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateId(workId, nameof(workId));
        await using var scope = Command(
            transaction,
            "SELECT scope FROM strategos_allocation.intent WHERE tenant = $1 AND work_id = $2",
            tenant, workId);
        var name = await scope.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
        return name is null
            ? null
            : await LockGenerationAsync(transaction, tenant, name, cancellationToken).ConfigureAwait(false);
    }

    private static void ValidateOutcome(AllocationOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        if (!Enum.IsDefined(outcome.Kind))
        {
            throw new ArgumentOutOfRangeException(nameof(outcome));
        }

        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outcome.ResultReference);
        }
        else
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outcome.Reason);
            if (outcome.ResultReference is not null)
            {
                throw new ArgumentException("Only success can attach a result reference.", nameof(outcome));
            }
        }

        if (outcome.Reason is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outcome.Reason);
        }
    }

    private static AllocationOutcomeReceipt ReadOutcome(NpgsqlDataReader reader) =>
        new(reader.GetInt64(0),
            new((AllocationOutcomeKind)reader.GetInt16(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3)),
            AsUtc(reader.GetDateTime(4)));
}
