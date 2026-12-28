using Npgsql;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    // The scope lock pins fast_lease_id. Without it the journal consists solely of physical events.
    private const string ClaimWithTimingSql = ClaimPrefixSql + " bifrost_allocation.read_attempt_journal($1, $2) " + ClaimSuffixSql;
    private const string ClaimStoredSql = ClaimPrefixSql + " bifrost_allocation.attempt_event WHERE tenant=$1 AND work_id=$2 " + ClaimSuffixSql;
    private const string ClaimPrefixSql = """
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        eligible AS MATERIALIZED (
            SELECT i.lease_id AS prior_lease, timing.now, i.fast_lease_id, i.admitted_at AS granted_at
            FROM bifrost_allocation.intent i CROSS JOIN timing
            WHERE i.tenant = $1 AND i.work_id = $2 AND i.generation = $5 AND i.outcome_kind IS NULL
                AND bifrost_allocation.allow_grant(i.pool)
                AND (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= timing.now)
                AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= timing.now)
                AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= timing.now)
        ), claimed AS (
            UPDATE bifrost_allocation.intent i SET external_recheck_at = NULL, fast_claim = false, lease_id = $3, lease_expires_at = eligible.now + $4,
                supervised_lease = CASE WHEN $6 THEN $3 ELSE i.supervised_lease END
            FROM eligible
            WHERE i.tenant = $1 AND i.work_id = $2
            RETURNING i.lease_expires_at, i.payload, eligible.prior_lease, eligible.now, i.admitted_at,
                eligible.fast_lease_id, eligible.granted_at
        ), tracked AS (
            SELECT c.now, a.lease_fingerprint IS NOT NULL AND a.lease_fingerprint = sha256(uuid_send(c.prior_lease)) AS observed_expiration,
                coalesce(a.sequence, 0) AS sequence, coalesce(a.attempt, 0) AS attempt,
                c.fast_lease_id IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM bifrost_allocation.attempt_event WHERE tenant = $1 AND work_id = $2) AS virtual_head,
                c.fast_lease_id, c.granted_at
            FROM claimed c LEFT JOIN LATERAL (
                SELECT sequence, attempt, lease_fingerprint FROM
        """;

    private const string ClaimSuffixSql = """
                ORDER BY sequence DESC LIMIT 1
            ) a ON true
        ), journal AS (
            INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, replica)
            SELECT $1, $2, 1, 1, 1, granted_at, sha256(uuid_send(fast_lease_id)), NULL::text FROM tracked WHERE virtual_head
            UNION ALL
            SELECT $1, $2, sequence + 1, attempt, 2, now, NULL::bytea, NULL::text FROM tracked WHERE observed_expiration
            UNION ALL
            SELECT $1, $2, sequence + CASE WHEN observed_expiration THEN 2 ELSE 1 END, attempt + 1, 1, now, sha256(uuid_send($3)), nullif(current_setting('application_name'),'')
            FROM tracked
        )
        SELECT c.lease_expires_at, c.payload,
            CASE WHEN c.prior_lease IS NULL AND t.sequence = 0 THEN c.now - c.admitted_at END
        FROM claimed c CROSS JOIN tracked t
        """;

    private const string FindOutcomeSql = """
        SELECT revision, outcome_kind, result_reference, reason, recorded_at
        FROM bifrost_allocation.read_work_outcomes($1, $2) WHERE revision = $3
        """;

    private const string ObserveVisitSql = """
        SELECT o.revision, o.outcome_kind, o.result_reference, o.reason, o.recorded_at,
               i.generation, i.work_id
        FROM bifrost_allocation.intent i
        LEFT JOIN LATERAL (
            SELECT ro.revision, ro.outcome_kind, ro.result_reference, ro.reason, ro.recorded_at
            FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS ro
            WHERE ro.revision = i.revision
        ) o ON i.work_id IS NOT NULL AND i.revision > 0
        WHERE i.tenant = $1 AND i.scope = $2 AND i.invocation_id = $3
        """;

    private const string FindRetainedInvocationSql = """
        SELECT invocation_id FROM bifrost_allocation.intent
        WHERE tenant = $1 AND work_id = $2 AND pruned_at IS NULL
        """;

    private const string FindStatusSql = """
        SELECT invocation_id, work_id, admitted_at, revision, outcome_kind,
               COALESCE(lease_expires_at > statement_timestamp(), false),
               CASE WHEN $7 THEN COALESCE((SELECT MAX(a.attempt)
                   FROM bifrost_allocation.read_attempt_journal(i.tenant, i.work_id) AS a), 0) ELSE 0 END,
               supervisor_waiting, supervisor_retry_at <= statement_timestamp()
        FROM bifrost_allocation.intent i
        WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4
          AND pool = $5 AND operation_key = $6 AND work_id IS NOT NULL AND pruned_at IS NULL
        """;

    private const string OutcomeChangesSql = ReviseOutcomeSql + JournalOutcomeSql;

    private const string ReviseOutcomeSql = """
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now), revised AS MATERIALIZED (
            UPDATE bifrost_allocation.intent i
            SET external_recheck_at = NULL, outcome_kind = $3, revision = revision + 1, lease_id = NULL, lease_expires_at = NULL,
                completed_at = CASE WHEN $7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = 0 AND i.fast_claim AND i.fast_lease_id = $6 THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN $7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = 0 AND i.fast_claim AND i.fast_lease_id = $6 THEN CASE WHEN $4 = '{}' AND pg_catalog.to_regprocedure('bifrost_allocation.find_unconfirmed_effect_permits(text[],uuid[],uuid[])') IS NOT NULL THEN NULL ELSE NULLIF($4, '') END ELSE i.result_reference END,
                outcome_reason = CASE WHEN $7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = 0 AND i.fast_claim AND i.fast_lease_id = $6 THEN NULLIF($5, '') ELSE i.outcome_reason END
            FROM timing
            WHERE i.tenant = $1 AND i.work_id = $2 AND i.generation = $11
                AND NOT EXISTS (
                    SELECT 1 FROM bifrost_allocation.read_work_outcomes($1, $2) AS prior
                    WHERE (($6 <> '00000000-0000-0000-0000-000000000000'::uuid AND prior.lease_id = $6)
                        OR ($7 <> '00000000-0000-0000-0000-000000000000'::uuid AND prior.decision_id = $7))
                )
                AND (
                    ($7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.outcome_kind IS NULL
                        AND i.lease_id = $6 AND i.lease_expires_at > timing.now)
                    OR ($7 <> '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = $8
                        AND (($13 > 0 AND $3 = 3 AND i.outcome_kind = 3 AND (($13 = 2 AND i.foreign_leased IS FALSE) OR (i.ever_leased IS FALSE
                                AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.read_attempt_journal(i.tenant, i.work_id)))))
                            OR ($12 AND i.outcome_kind IS NULL
                                AND (($3 = 3 AND i.lease_id IS NULL AND i.external_recheck_at IS NULL AND i.ever_leased IS FALSE)
                                    OR ($3 = 4 AND (i.lease_id IS NOT NULL OR i.external_recheck_at IS NOT NULL OR i.ever_leased IS DISTINCT FROM false))))
                            OR ($14 <> '00000000-0000-0000-0000-000000000000'::uuid AND $3 = 2 AND i.outcome_kind = 2
                                AND EXISTS (SELECT 1 FROM bifrost_allocation.outcome reviewed
                                    WHERE reviewed.tenant = i.tenant AND reviewed.work_id = i.work_id
                                      AND reviewed.revision = i.revision AND reviewed.decision_id = $14))

                            OR (NOT $12 AND $13 = 0 AND $14 = '00000000-0000-0000-0000-000000000000'::uuid AND (i.outcome_kind = 4 OR ($3 = 3 AND i.outcome_kind IS NULL)))))
                )
            RETURNING i.tenant, i.work_id, i.revision, timing.now,
                      ($7 = '00000000-0000-0000-0000-000000000000'::uuid AND i.revision = 1 AND i.fast_claim AND i.fast_lease_id IS NOT NULL AND i.fast_lease_id = $6) AS virtual_outcome
        )
        """;

    private const string JournalOutcomeSql = """
        , written AS (
            INSERT INTO bifrost_allocation.outcome (
                tenant, work_id, revision, outcome_kind, result_reference, reason,
                lease_id, decision_id, expected_revision, actor, decision_reason, recorded_at)
            SELECT revised.tenant, revised.work_id, revised.revision, $3, CASE WHEN $4 = '{}' AND pg_catalog.to_regprocedure('bifrost_allocation.find_unconfirmed_effect_permits(text[],uuid[],uuid[])') IS NOT NULL THEN NULL ELSE NULLIF($4, '') END, NULLIF($5, ''),
                NULLIF($6, '00000000-0000-0000-0000-000000000000'::uuid),
                NULLIF($7, '00000000-0000-0000-0000-000000000000'::uuid), NULLIF($8, -1),
                NULLIF($9, ''), NULLIF($10, ''), revised.now
            FROM revised
            WHERE NOT revised.virtual_outcome
            RETURNING tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at
        ), finished AS (
            INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
            SELECT w.tenant, w.work_id, a.sequence + 1, a.attempt, 3, w.recorded_at, w.revision
            FROM written w CROSS JOIN LATERAL (
                SELECT sequence, attempt, lease_fingerprint FROM bifrost_allocation.attempt_event
                WHERE tenant = w.tenant AND work_id = w.work_id ORDER BY sequence DESC LIMIT 1
            ) a
            WHERE a.lease_fingerprint = sha256(uuid_send(w.lease_id))
        )
        """;

    // A first ordinary worker completion has no earlier revision or virtual outcome to reconcile.
    // Take the same generation and work locks before sampling server time. Recheck every fence
    // in UPDATE so a concurrent renewal, expiry or decision cannot authorize a stale completion.
    private const string FirstChangesSql = "WITH locked AS MATERIALIZED (" + LockWorkScopeSql + """
        ), timing AS MATERIALIZED (
            SELECT generation, invocation_id, clock_timestamp() AS now FROM locked
        ), revised AS MATERIALIZED (
            UPDATE bifrost_allocation.intent i
            SET external_recheck_at=NULL, outcome_kind=$3, revision=1, lease_id=NULL, lease_expires_at=NULL
            FROM timing
            WHERE i.tenant=$1 AND i.work_id=$2 AND i.generation=timing.generation
              AND i.invocation_id=timing.invocation_id AND i.revision=0 AND i.outcome_kind IS NULL
              AND i.fast_claim IS FALSE AND i.lease_id=$6 AND i.lease_expires_at > timing.now
              AND NOT EXISTS (SELECT FROM bifrost_allocation.outcome WHERE tenant=$1 AND work_id=$2)
            RETURNING i.tenant, i.work_id, i.revision, timing.now, false AS virtual_outcome, i.invocation_id
        )
        """ + JournalOutcomeSql;

    private const string FirstOutcomeSql = FirstChangesSql + "\nSELECT revised.revision," + OutcomeColumnsSql
        + ", revised.invocation_id FROM revised";
    private const string FirstTimedOutcomeSql = FirstChangesSql + """
        , measured AS (
            INSERT INTO bifrost_diagnostics.receipt(tenant,kind,id,elapsed)
            SELECT tenant,'duration',$11,greatest(now-$12,interval '0') FROM revised
            ON CONFLICT DO NOTHING RETURNING elapsed
        )
        SELECT revised.revision,
        """ + OutcomeColumnsSql + ", revised.invocation_id, (SELECT elapsed FROM measured) FROM revised";

    private const string WriteOutcomeSql = OutcomeChangesSql + "\nSELECT revised.revision," + OutcomeColumnsSql + " FROM revised";
    private const string TimedOutcomeSql = OutcomeChangesSql + """
        , measured AS (
            INSERT INTO bifrost_diagnostics.receipt(tenant,kind,id,elapsed)
            SELECT tenant,'duration',$15,greatest(now-$16,interval '0') FROM revised
            ON CONFLICT DO NOTHING RETURNING elapsed
        )
        SELECT revised.revision,
        """ + OutcomeColumnsSql + ", (SELECT elapsed FROM measured) FROM revised";

    private const string OutcomeColumnsSql = """
               $3::smallint AS outcome_kind,
               CASE WHEN $3 = 1 THEN coalesce(NULLIF($4, ''), '{}') ELSE NULLIF($4, '') END AS result_reference,
               NULLIF($5, '') AS reason,
               revised.now AS recorded_at
        """;

    private const string ReplayOutcomeSql = """
        SELECT revision, outcome_kind, result_reference, reason, recorded_at,
            expected_revision, actor, decision_reason
        FROM bifrost_allocation.read_work_outcomes($1, $2)
        WHERE (($3 <> '00000000-0000-0000-0000-000000000000'::uuid AND lease_id = $3)
            OR ($4 <> '00000000-0000-0000-0000-000000000000'::uuid AND decision_id = $4))
        """;

    private const string LockWorkScopeSql = """
        SELECT g.generation, i.invocation_id
        FROM bifrost_allocation.intent AS i
        JOIN bifrost_allocation.generation AS g ON g.tenant = i.tenant AND g.scope = i.scope
        WHERE i.tenant = $1 AND i.work_id = $2
        FOR SHARE OF g
        FOR NO KEY UPDATE OF i
        """;

    private const string LockClaimScopeSql = """
        SELECT g.generation, i.invocation_id, i.pool, p.virtual_policy, i.fast_lease_id IS NOT NULL
        FROM bifrost_allocation.intent AS i
        LEFT JOIN bifrost_allocation.pool p ON p.pool = i.pool
        JOIN bifrost_allocation.generation AS g ON g.tenant = i.tenant AND g.scope = i.scope
        WHERE i.tenant = $1 AND i.work_id = $2
        FOR SHARE OF g
        FOR NO KEY UPDATE OF i
        """;

    /// <summary>Claims admitted work or replaces an expired worker lease with a new fence.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">Allocated work to claim.</param>
    /// <param name="duration">Duration of this lease.</param>
    /// <param name="cancellationToken">Cancellation for the attempt.</param>
    /// <returns>The new lease if this invocation can be claimed.</returns>
    public async Task<AllocationLease?> ClaimAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, TimeSpan duration,
        CancellationToken cancellationToken = default) =>
        (await this.ClaimWithTimingAsync(transaction, tenant, workId, duration, cancellationToken)).Lease;

    internal async Task<AllocationLease?> ClaimSupervisedAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, TimeSpan duration, CancellationToken cancellationToken) =>
        (await this.ClaimWithTimingAsync(transaction, tenant, workId, duration, cancellationToken, supervised: true)).Lease;

    // supervised marks the lease as the attempt supervisor's. Only the supervisor records launches, so a stop can prove that
    // claimed work never ran only when every lease of the work carried this mark.
    internal async Task<(AllocationLease? Lease, TimeSpan? FirstClaimDelay)> ClaimWithTimingAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, TimeSpan duration, CancellationToken cancellationToken,
        bool supervised = false)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        if (await LockWorkScopeAsync(transaction, tenant, workId, cancellationToken, forClaim: true) is not { } scope)
        {
            return default;
        }

        if (scope.Policy?.StartsWith(CapacityDeployment.Prefix, StringComparison.Ordinal) == true &&
            !await CanClaimCapacityAsync(transaction, scope.Pool, scope.Policy, workId, cancellationToken)) return default;

        var leaseId = Guid.NewGuid();
        await using var claim = Command(transaction, scope.HasFastLease ? ClaimWithTimingSql : ClaimStoredSql);
        PgParamBuilder.For(claim.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Uuid(leaseId)
            .Interval(duration)
            .BigInt(scope.Generation)
            .Bool(supervised);
        AllocationLease result;
        TimeSpan? delay;
        await using (var reader = await claim.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return default;
            }

            var row = PgRowReader.Over(reader);
            result = new(workId, leaseId, AsUtc(reader.GetDateTime(0)), row.String(1));
            delay = row.TimeSpanOrNull(2);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Admit, scope.InvocationId, "lease", cancellationToken);
        return (result, delay);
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
        ArgumentNullException.ThrowIfNull(outcome);

        ValidateCompleteInputs(leaseId, outcome);
        return this.WriteWorkerOutcomeAsync(transaction, tenant, workId, leaseId, outcome, null, cancellationToken);
    }

    /// <summary>Completes a standalone terminal job and commits its transaction with a logical duration receipt.</summary>
    /// <remarks>Install diagnostics on the same database. Only Applied commits. Dispose the transaction on all other
    /// results. Use the same tenant, run ID and original start time across retries. Publish only after commit.</remarks>
    public async Task<OutcomeResult> CompleteAndCommitWithDurationAsync(
        NpgsqlTransaction transaction, string tenant, AllocationLease lease, AllocationOutcome outcome,
        Workflow.ExecutionDiagnostics diagnostics, Guid runId, DateTimeOffset startedAt, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentNullException.ThrowIfNull(diagnostics);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentOutOfRangeException.ThrowIfEqual(runId, Guid.Empty);
        ValidateCompleteInputs(lease.LeaseId, outcome);
        if (outcome.Kind == AllocationOutcomeKind.ReviewRequired)
            throw new ArgumentException("A review hold is not terminal.", nameof(outcome));
        var timing = new LogicalTiming(runId, startedAt);
        var result = await this.WriteWorkerOutcomeAsync(transaction, tenant, lease.WorkId, lease.LeaseId,
            outcome, timing, cancellationToken);
        if (result.Status == OutcomeStatus.Applied)
        {
            await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
            if (timing.Elapsed is { } elapsed) diagnostics.PublishDuration(elapsed);
        }

        return result;
    }

    private sealed record LogicalTiming(Guid Id, DateTimeOffset Start)
    {
        internal TimeSpan? Elapsed { get; set; }
    }

    internal Task<OutcomeResult> CompleteLockedScopeAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        long activeGeneration,
        Guid workId,
        Guid leaseId,
        AllocationOutcome outcome,
        CancellationToken cancellationToken)
    {
        ValidateKey(address.Tenant, "tenant");
        ValidateId(workId, nameof(workId));
        ValidateCompleteInputs(leaseId, outcome);
        return this.WriteScopedOutcomeAsync(
            transaction,
            address.Tenant,
            workId,
            new WorkScope(activeGeneration, address.InvocationId),
            leaseId,
            outcome,
            decision: null,
            cancellationToken);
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
        ValidateDecideInputs(decision);
        return this.WriteOutcomeAsync(transaction, tenant, workId, Guid.Empty, decision.Outcome, decision, cancellationToken);
    }

    internal Task<OutcomeResult> DecideLockedScopeAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        long activeGeneration,
        Guid workId,
        AllocationDecision decision,
        CancellationToken cancellationToken)
    {
        ValidateKey(address.Tenant, "tenant");
        ValidateId(workId, nameof(workId));
        ValidateDecideInputs(decision);
        return this.WriteScopedOutcomeAsync(
            transaction,
            address.Tenant,
            workId,
            new WorkScope(activeGeneration, address.InvocationId),
            Guid.Empty,
            decision.Outcome,
            decision,
            cancellationToken);
    }

    private static void ValidateCompleteInputs(Guid leaseId, AllocationOutcome outcome)
    {
        ValidateId(leaseId, nameof(leaseId));
        ValidateOutcome(outcome);
        if (outcome.Kind is AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.Superseded)
        {
            throw new ArgumentException("Worker leases cannot record cancellation or supersession.", nameof(outcome));
        }
    }

    private static void ValidateDecideInputs(AllocationDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ValidateId(decision.DecisionId, nameof(decision.DecisionId));
        ValidateKey(decision.Actor, nameof(decision.Actor));
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Reason);
        ArgumentOutOfRangeException.ThrowIfNegative(decision.ExpectedRevision);
        ValidateOutcome(decision.Outcome);
        if (decision.Outcome.Kind is AllocationOutcomeKind.ReviewRequired or AllocationOutcomeKind.Superseded)
        {
            throw new ArgumentException("The decision must resolve the allocation.", nameof(decision));
        }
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
        await using var command = Command(transaction, FindOutcomeSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .BigInt(revision);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadOutcome(reader) : null;
    }

    /// <summary>Reads a visit's current outcome while holding its generation lock.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">The workflow generation scope.</param>
    /// <param name="invocationId">The exact dispatch visit.</param>
    /// <param name="cancellationToken">Cancellation for the guarded read.</param>
    /// <returns>The visit and current revision if the scope and visit exist.</returns>
    /// <remarks>Hold this transaction through the workflow continuation write.</remarks>
    public async Task<AllocationVisitSnapshot?> ObserveVisitAsync(
        NpgsqlTransaction transaction, string tenant, string scope, Guid invocationId,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(scope, nameof(scope));
        ValidateId(invocationId, nameof(invocationId));
        await using var batch = Batch(transaction);
        var lockGen = new NpgsqlBatchCommand(LockGenerationForUpdateSql);
        PgParamBuilder.For(lockGen.Parameters)
            .Text(tenant)
            .Text(scope);
        batch.BatchCommands.Add(lockGen);

        var observe = new NpgsqlBatchCommand(ObserveVisitSql);
        PgParamBuilder.For(observe.Parameters)
            .Text(tenant)
            .Text(scope)
            .Uuid(invocationId);
        batch.BatchCommands.Add(observe);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var activeGeneration = reader.GetInt64(0);
        if (!await reader.NextResultAsync(cancellationToken) ||
            !await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        var outcome = row.IsNull(0) ? null : ReadOutcome(reader);
        var generation = row.Int64(5);
        Guid? workId = row.GuidOrNull(6);
        return new AllocationVisitSnapshot(activeGeneration, generation, workId, outcome);
    }

    internal static async Task<Guid?> FindRetainedInvocationAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, CancellationToken cancellationToken)
    {
        await using var command = ReadCommand(transaction, FindRetainedInvocationSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(workId);
        return await command.ExecuteScalarAsync(cancellationToken) as Guid?;
    }

    internal async Task<AllocationStatusSnapshot?> FindStatusAsync(
        NpgsqlTransaction transaction, DispatchIntent intent, string pool, CancellationToken cancellationToken, bool includeAttempts = false)
    {
        await using var command = ReadCommand(transaction, FindStatusSql);
        PgParamBuilder.For(command.Parameters)
            .Text(intent.Run.Tenant)
            .Text(intent.Run.Scope)
            .BigInt(intent.Run.Generation)
            .Uuid(intent.InvocationId)
            .Text(pool)
            .Text(intent.OperationKey)
            .Bool(includeAttempts);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        AllocationOutcomeKind? outcome = row.Int16OrNull(4) is { } kind
            ? (AllocationOutcomeKind)kind
            : null;
        return new(
            ReadReceipt(reader),
            row.Int64(3),
            outcome,
            row.Boolean(5),
            row.Int64(6),
            row.BooleanOrNull(7),
            row.BooleanOrNull(8));
    }

    // A cancellation replaces unstarted work. Without launchFree the allocator proves that no lease was ever granted. With it the
    // caller proved, under the scope generation lock, that no supervisor launch exists, and the allocator proves that every lease
    // was a supervisor lease, so no lease ran anything.
    internal Task<OutcomeResult> RecordUnstartedReplacementAsync(NpgsqlTransaction transaction, string tenant, Guid workId,
        AllocationDecision decision, bool launchFree, CancellationToken cancellationToken) =>
        this.WriteOutcomeAsync(transaction, tenant, workId, Guid.Empty, decision.Outcome, decision, cancellationToken,
            replaceUnstarted: launchFree ? UnstartedProof.NoLaunch : UnstartedProof.NoLease);

    internal Task<OutcomeResult> RecordReviewedReplacementAsync(NpgsqlTransaction transaction, string tenant, Guid workId,
        AllocationDecision decision, Guid priorReview, CancellationToken cancellationToken) =>
        this.WriteOutcomeAsync(transaction, tenant, workId, Guid.Empty, decision.Outcome, decision, cancellationToken, repeatReview: priorReview);

    private async Task<OutcomeResult> WriteWorkerOutcomeAsync(NpgsqlTransaction transaction, string tenant, Guid workId,
        Guid leaseId, AllocationOutcome outcome, LogicalTiming? timing, CancellationToken token)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateId(workId, nameof(workId));
        var (applied, invocation) = await TryWriteFirstWorkerOutcomeAsync(transaction, tenant, workId, leaseId, outcome, timing, token);
        if (applied is { } receipt)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Outcome, invocation, "outcome", token);
            return new(OutcomeStatus.Applied, receipt);
        }

        if (await LockWorkScopeAsync(transaction, tenant, workId, token) is not { } scope)
        {
            return new(OutcomeStatus.UnknownWork);
        }

        return await this.WriteScopedOutcomeAsync(transaction, tenant, workId, scope, leaseId, outcome, null, token, timing: timing);
    }

    private static async Task<(AllocationOutcomeReceipt? Applied, Guid InvocationId)> TryWriteFirstWorkerOutcomeAsync(
        NpgsqlTransaction transaction,
        string tenant,
        Guid workId,
        Guid leaseId,
        AllocationOutcome outcome,
        LogicalTiming? timing,
        CancellationToken token)
    {
        await using var write = Command(transaction, timing is null ? FirstOutcomeSql : FirstTimedOutcomeSql);
        BindOutcome(write, tenant, workId, leaseId, outcome, null);
        if (timing is not null)
        {
            PgParamBuilder.For(write.Parameters)
                .Uuid(timing.Id)
                .TimestampTz(timing.Start.ToUniversalTime().UtcDateTime);
        }

        await using var reader = await write.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
        {
            return (null, default);
        }

        var row = PgRowReader.Over(reader);
        var applied = ReadOutcome(reader);
        Guid invocation = row.Guid(5);
        if (timing is not null && row.TimeSpanOrNull(6) is { } elapsed)
        {
            timing.Elapsed = elapsed;
        }

        return (applied, invocation);
    }

    private static void BindOutcome(NpgsqlCommand write, string tenant, Guid workId, Guid leaseId, AllocationOutcome outcome,
        AllocationDecision? decision)
    {
        PgParamBuilder.For(write.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .SmallInt((short)outcome.Kind)
            .Text(outcome.ResultReference ?? string.Empty)
            .Text(outcome.Reason ?? string.Empty)
            .Uuid(leaseId)
            .Uuid(decision?.DecisionId ?? Guid.Empty)
            .BigInt(decision?.ExpectedRevision ?? -1L)
            .Text(decision?.Actor ?? string.Empty)
            .Text(decision?.Reason ?? string.Empty);
    }

    private async Task<OutcomeResult> WriteOutcomeAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid leaseId, AllocationOutcome outcome,
        AllocationDecision? decision, CancellationToken cancellationToken, bool stop = false, UnstartedProof replaceUnstarted = UnstartedProof.None,
        Guid? repeatReview = null)
    {
        if (await LockWorkScopeAsync(transaction, tenant, workId, cancellationToken) is not { } scope)
        {
            return new(OutcomeStatus.UnknownWork);
        }

        return await this.WriteScopedOutcomeAsync(
            transaction, tenant, workId, scope, leaseId, outcome, decision, cancellationToken, stop, replaceUnstarted, repeatReview);
    }

    private async Task<OutcomeResult> WriteScopedOutcomeAsync(
        NpgsqlTransaction transaction,
        string tenant,
        Guid workId,
        WorkScope scope,
        Guid leaseId,
        AllocationOutcome outcome,
        AllocationDecision? decision,
        CancellationToken cancellationToken,
        bool stop = false,
        UnstartedProof replaceUnstarted = UnstartedProof.None,
        Guid? repeatReview = null, LogicalTiming? timing = null)
    {
        var decisionId = decision?.DecisionId ?? Guid.Empty;
        var applied = await TryWriteScopedOutcomeAttemptAsync(
            transaction,
            tenant,
            workId,
            scope,
            leaseId,
            outcome,
            decision,
            stop,
            replaceUnstarted,
            repeatReview,
            timing,
            cancellationToken);
        if (applied is { } receipt)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Outcome, scope.InvocationId, "outcome", cancellationToken);
            return new(OutcomeStatus.Applied, receipt);
        }

        await using var replay = Command(transaction, ReplayOutcomeSql);
        PgParamBuilder.For(replay.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Uuid(leaseId)
            .Uuid(decisionId);
        await using (var reader = await replay.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                var prior = ReadOutcome(reader);
                bool matches = prior.Outcome == outcome && (decision is null ||
                    (reader.GetInt64(5) == decision.ExpectedRevision
                        && reader.GetString(6) == decision.Actor && reader.GetString(7) == decision.Reason));
                return matches ? new(OutcomeStatus.Duplicate, prior) : new(OutcomeStatus.Conflict);
            }
        }

        return new(OutcomeStatus.Stale);
    }

    private static async Task<AllocationOutcomeReceipt?> TryWriteScopedOutcomeAttemptAsync(
        NpgsqlTransaction transaction,
        string tenant,
        Guid workId,
        WorkScope scope,
        Guid leaseId,
        AllocationOutcome outcome,
        AllocationDecision? decision,
        bool stop,
        UnstartedProof replaceUnstarted,
        Guid? repeatReview,
        LogicalTiming? timing,
        CancellationToken cancellationToken)
    {
        await using var write = Command(transaction, timing is null ? WriteOutcomeSql : TimedOutcomeSql);
        BindOutcome(write, tenant, workId, leaseId, outcome, decision);
        PgParamBuilder.For(write.Parameters)
            .BigInt(scope.Generation)
            .Bool(stop)
            .SmallInt((short)replaceUnstarted)
            .Uuid(repeatReview ?? Guid.Empty);
        if (timing is not null)
        {
            PgParamBuilder.For(write.Parameters)
                .Uuid(timing.Id)
                .TimestampTz(timing.Start.ToUniversalTime().UtcDateTime);
        }

        await using var reader = await write.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        var applied = ReadOutcome(reader);
        if (timing is not null && row.TimeSpanOrNull(5) is { } elapsed)
        {
            timing.Elapsed = elapsed;
        }

        return applied;
    }

    private const string PrunableReceiptPredicate =
        "i.outcome_kind IN (1, 2, 3, 5) AND i.pruned_at IS NULL AND i.receipt_replay_until <= timing.now";

    private const string PreviewReceiptPruningSql =
        "WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)\n" +
        "SELECT i.work_id\n" +
        "FROM bifrost_allocation.intent AS i CROSS JOIN timing\n" +
        "WHERE i.tenant = $1 AND i.pool = $2 AND " + PrunableReceiptPredicate + "\n" +
        "ORDER BY i.receipt_replay_until, i.work_id LIMIT $3";

    private const string PruneReceiptSql =
        "WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)\n" +
        "UPDATE bifrost_allocation.intent i SET payload = NULL, pruned_at = timing.now\n" +
        "FROM timing\n" +
        "WHERE i.tenant = $1 AND i.work_id = $2 AND " + PrunableReceiptPredicate;

    /// <summary>Previews one bounded batch of closed receipts eligible for pruning in an authorized tenant and pool.</summary>
    /// <remarks>Run with the trusted allocator role. The preview holds no claims and each explicit prune rechecks eligibility.</remarks>
    public async Task<IReadOnlyList<Guid>> PreviewReceiptPruningAsync(NpgsqlTransaction transaction,
        string tenant, string pool, int limit, CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(pool, nameof(pool));
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 1000);
        await using var preview = Command(transaction, PreviewReceiptPruningSql);
        PgParamBuilder.For(preview.Parameters)
            .Text(tenant)
            .Text(pool)
            .Int(limit);
        var work = new List<Guid>();
        await using var rows = await preview.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            work.Add(rows.GetGuid(0));
        }

        return work;
    }

    /// <summary>Prunes an expired closed receipt and its payload while retaining its deduplication identity.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="workId">The allocated work to prune.</param>
    /// <param name="cancellationToken">Cancellation for the pruning operation.</param>
    /// <returns>Whether the caller staged a prune operation.</returns>
    public async Task<bool> PruneReceiptAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, CancellationToken cancellationToken = default)
    {
        if (await LockWorkScopeAsync(transaction, tenant, workId, cancellationToken) is not { } scope)
        {
            return false;
        }

        await using var prune = Command(transaction, PruneReceiptSql);
        PgParamBuilder.For(prune.Parameters)
            .Text(tenant)
            .Uuid(workId);
        if (await prune.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            return false;
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Outcome, scope.InvocationId, "pruned-receipt", cancellationToken);
        return true;
    }

    private static async Task<WorkScope?> LockWorkScopeAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, CancellationToken cancellationToken, bool forClaim = false)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateId(workId, nameof(workId));
        await using var scope = Command(transaction, forClaim ? LockClaimScopeSql : LockWorkScopeSql);
        PgParamBuilder.For(scope.Parameters)
            .Text(tenant)
            .Uuid(workId);
        await using var reader = await scope.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        long generation = row.Int64(0);
        Guid invocation = row.Guid(1);
        if (!forClaim)
        {
            return new WorkScope(generation, invocation);
        }

        return new WorkScope(generation, invocation, row.String(2), row.StringOrNull(3), row.Boolean(4));
    }

    private readonly record struct WorkScope(long Generation, Guid InvocationId, string Pool = "", string? Policy = null, bool HasFastLease = false);

    // How a cancelled replacement proves that the work never started.
    private enum UnstartedProof : short
    {
        None = 0,
        NoLease = 1,
        NoLaunch = 2,
    }

    private static void ValidateOutcome(AllocationOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        if (outcome.Kind == AllocationOutcomeKind.None || !Enum.IsDefined(outcome.Kind))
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

    private static AllocationOutcomeReceipt ReadOutcome(NpgsqlDataReader reader)
    {
        var row = PgRowReader.Over(reader);
        return new(
            row.Int64(0),
            new((AllocationOutcomeKind)row.Int16(1), row.StringOrNull(2), row.StringOrNull(3)),
            AsUtc(reader.GetDateTime(4)));
    }
}
