using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    /// <inheritdoc />
    public ValueTask<ScheduleDeliveryClaim?> ClaimAsync(
        string service, DateTimeOffset now, TimeSpan lease, CancellationToken cancellationToken = default) =>
        this.ClaimCoreAsync(service, graphDigests: null, now, lease, cancellationToken);

    /// <summary>Claims work only for graph activations this dispatcher can deliver.</summary>
    public ValueTask<ScheduleDeliveryClaim?> ClaimCompatibleAsync(
        string service, IReadOnlyCollection<string> graphDigests, DateTimeOffset now, TimeSpan lease,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(graphDigests);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(graphDigests.Count);
        return this.ClaimCoreAsync(service, [.. graphDigests], now, lease, cancellationToken);
    }

    private async ValueTask<ScheduleDeliveryClaim?> ClaimCoreAsync(
        string service, string[]? graphDigests, DateTimeOffset now, TimeSpan lease, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ScheduleDeliveryRules.ValidateLease(lease);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var expiresAt = ScheduleDeliveryRules.ExpireAt(now, lease);
        var token = Guid.NewGuid();
        if (this.RecoveryEnabled)
        {
            return await this.ClaimProtectedAsync(service, graphDigests, now, expiresAt, token, cancellationToken);
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var expire = new NpgsqlCommand(
            """
            WITH expired AS (
                SELECT id FROM bifrost_schedule.occurrence
                WHERE service = $1 AND disposition = 0 AND deadline <= $2
                    AND (lease_expires_at IS NULL OR lease_expires_at <= $2)
                    AND ($3 IS NULL OR body->>'GraphDigest' = ANY($3))
                ORDER BY deadline, id LIMIT 100 FOR UPDATE SKIP LOCKED
            )
            UPDATE bifrost_schedule.occurrence AS o SET disposition = 2, reason = 'DeadlineElapsed', lease_token = NULL, lease_expires_at = NULL
            FROM expired WHERE o.id = expired.id
            RETURNING o.service, o.tenant, o.schedule_key, o.generation, o.id
            """, connection, transaction);
        PgParamBuilder.For(expire.Parameters).Text(service);
        Timestamp(expire, now);
        BindGraphs(expire, graphDigests);
        var expired = new List<ScheduledPendingIdentity>();
        await using (var rows = await expire.ExecuteReaderAsync(cancellationToken))
        {
            while (await rows.ReadAsync(cancellationToken))
            {
                expired.Add(PendingIdentity(new(rows.GetString(0), rows.GetString(1), rows.GetString(2)), rows.GetInt64(3), rows.GetString(4)));
            }
        }

        await PostgresAllocator.CloseScheduledPendingAsync(transaction, expired, cancellationToken);

        await using var claim = new NpgsqlCommand(
            """
            WITH next AS (
                SELECT o.id FROM bifrost_schedule.occurrence AS o
                JOIN bifrost_schedule.schedule AS s USING (service, tenant, schedule_key, generation)
                WHERE o.service = $1 AND o.disposition = 0 AND o.available_at <= $2 AND o.deadline > $2
                    AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $2)
                    AND ($5 IS NULL OR o.body->>'GraphDigest' = ANY($5))
                ORDER BY o.nominal_at, o.tenant, o.schedule_key, o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE bifrost_schedule.occurrence AS o SET lease_token = $3, lease_expires_at = $4
            FROM next WHERE o.id = next.id RETURNING o.body
            """, connection, transaction);
        PgParamBuilder.For(claim.Parameters).Text(service);
        Timestamp(claim, now);
        PgParamBuilder.For(claim.Parameters).Uuid(token);
        Timestamp(claim, expiresAt);
        BindGraphs(claim, graphDigests);
        var result = await claim.ExecuteScalarAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        DurableExecutionTelemetry.RecordScheduleSettlement(WorkflowOccurrenceStatus.NeedsReview, expired.Count);
        return result is string body
            ? new(JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowOccurrence)
                ?? throw new InvalidOperationException("Claimed schedule occurrence deserialized to null."), token, expiresAt)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<bool> SettleAsync(ScheduleDeliveryClaim claim, ScheduleSettlement settlement,
        DateTimeOffset now, DateTimeOffset? retryAt = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var retry = ScheduleDeliveryRules.RetryAt(settlement, now, retryAt);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(claim.Occurrence.Scope), RecoveryMutation.WorkflowWrite,
            OperationId(claim.Occurrence.Id), cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken))
        {
            await RecordNoMutationAsync(permit);
            return false;
        }

        if (retry is null || retry >= claim.Occurrence.AdmissionDeadline)
        {
            var occurrence = claim.Occurrence;
            await CloseScheduledPendingAsync(transaction, occurrence.Scope, occurrence.Generation, occurrence.Id, cancellationToken);
        }

        var status = await SettleRowAsync(connection, transaction, claim, settlement, retry, null, null, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        ObserveSettlement(status, claim.Occurrence, now);
        return true;
    }

    internal ScheduledVisitIssuer? VisitIssuer { get; init; }

    /// <summary>Stages scheduled allocation and delivery settlement in one PostgreSQL transaction.</summary>
    /// <param name="claim">The current delivery lease.</param>
    /// <param name="route">The trusted deployment route for the occurrence's graph and job.</param>
    /// <param name="payload">Serialized input from the bound occurrence projection.</param>
    /// <param name="now">Current calendar time.</param>
    /// <param name="retryDelay">Delay before offering this exact occurrence again if the pool is full.</param>
    /// <param name="cancellationToken">Cancellation for the transactional delivery.</param>
    /// <returns>The admission disposition, or null if the generation or lease no longer owns the occurrence.</returns>
    public Task<AdmissionResult?> AdmitAsync(ScheduleDeliveryClaim claim, DurableJobRoute route, JsonElement payload,
        DateTimeOffset now, TimeSpan retryDelay, CancellationToken cancellationToken = default) =>
        this.AdmitBoundAsync(claim, route, payload, fairnessKey: null, now, retryDelay, cancellationToken);

    // A typed execution entitlement is issued only under the database's current schedule lease.
    // Allocation may wait on the pool. Lock the occurrence only after allocation and recheck
    // the exact lease before committing either the work identity or its delivery settlement.
    internal async Task<AdmissionResult?> AdmitBoundAsync(ScheduleDeliveryClaim claim, DurableJobRoute route, JsonElement payload,
        string? fairnessKey, DateTimeOffset now, TimeSpan retryDelay, CancellationToken cancellationToken,
        PostgresScheduleBindings.Binding? binding = null)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(route);
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay.Ticks, TimeSpan.TicksPerMicrosecond, nameof(retryDelay));
        var occurrence = claim.Occurrence;
        if (route.GraphDigest != occurrence.GraphDigest || route.Job != occurrence.Job)
        {
            throw new ArgumentException("The allocation route does not match the pinned schedule and job.", nameof(route));
        }

        if (VisitIssuer is null && (occurrence.ExecutionTimeout is not null || occurrence.AttemptRetry is not null))
        {
            return new(AdmissionStatus.InvalidPolicy);
        }

        if (VisitIssuer is not null && binding is null)
        {
            binding = VisitIssuer.Find(occurrence);
            if (binding?.Route is null || binding.Route.Pool != route.Pool || binding.Route.Limits != route.Limits)
            {
                return new(AdmissionStatus.InvalidPolicy);
            }
        }

        if (binding is null && (route.Limits.FairnessKey is null) != (fairnessKey is null))
        {
            throw new ArgumentException("A keyed schedule requires its registered fairness projection.", nameof(route));
        }

        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var id = OperationId(occurrence.Id);
        var scope = GetRecoveryScope(occurrence.Scope);

        await using var permit = await this.EnterRecoveryAsync(scope, RecoveryMutation.Claim, id, cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken, lockDelivery: false))
        {
            await RecordNoMutationAsync(permit);
            return null;
        }

        await using var session = binding is not null && VisitIssuer is { } sessionIssuer ? sessionIssuer.Open(transaction) : null;
        AdmissionResult admission;
        if (session is not null && binding is not null && VisitIssuer is { } boundIssuer)
        {
            var (completed, earlyResult) = await this.AdmitBoundSessionAsync(
                session, connection, transaction, claim, payload, now, id, permit, cancellationToken, boundIssuer, binding);
            if (completed || earlyResult is not { } boundAdmission)
            {
                return earlyResult;
            }

            admission = boundAdmission;
        }
        else
        {
            var request = new AllocationRequest(scope.Tenant, scope.Scope, occurrence.Generation, id, route.Pool,
                occurrence.Id, payload.GetRawText(), occurrence.AdmissionDeadline) { FairnessKey = fairnessKey, WorkClass = route.AllocationClass };
            admission = await this.AdmitOccurrenceAsync(transaction, request, route, cancellationToken);
        }

        if (admission.Receipt is not null)
        {
            await this.ObserveAsync(ExecutionTransaction.Admit, id.ToString("N"), "scheduled-receipt", cancellationToken);
        }

        var disposition = admission.Status switch
        {
            AdmissionStatus.Accepted or AdmissionStatus.Duplicate when admission.Receipt is not null => ScheduleSettlement.Delivered,
            AdmissionStatus.Full when occurrence.RejectOnFull => ScheduleSettlement.Rejected,
            AdmissionStatus.Full => ScheduleSettlement.Deferred,
            _ => ScheduleSettlement.Reconcile,
        };
        var retry = disposition == ScheduleSettlement.Deferred
            ? ScheduleDeliveryRules.ExpireAt(now, retryDelay) : (DateTimeOffset?)null;
        if (UsesSharedPending(route.Limits) && (retry is null || retry >= occurrence.AdmissionDeadline))
        {
            await CloseScheduledPendingAsync(transaction, occurrence.Scope, occurrence.Generation, occurrence.Id, cancellationToken);
        }

        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken) ||
            (session is not null && !await IsLeaseLiveAsync(transaction, claim, cancellationToken)))
        {
            await transaction.RollbackAsync(CancellationToken.None);
            await RecordNoMutationAsync(permit);
            return null;
        }

        string? reason = admission.Status switch
        {
            AdmissionStatus.Accepted or AdmissionStatus.Duplicate => null,
            AdmissionStatus.Full when disposition == ScheduleSettlement.Deferred => null,
            AdmissionStatus.Expired => "DeadlineElapsed",
            _ => admission.Status.ToString(),
        };
        var status = await SettleRowAsync(connection, transaction, claim, disposition, retry, admission.Receipt?.WorkId, reason, cancellationToken);
        await this.ObserveAsync(ExecutionTransaction.Admit, id.ToString("N"), "scheduled-settlement", cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        ObserveSettlement(status, occurrence, now);
        return admission;
    }

    private async Task<(bool Completed, AdmissionResult? Result)> AdmitBoundSessionAsync(
        VisitAndResultSession session,
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        ScheduleDeliveryClaim claim,
        JsonElement payload,
        DateTimeOffset now,
        Guid id,
        IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken,
        ScheduledVisitIssuer visitIssuer,
        PostgresScheduleBindings.Binding binding)
    {
        var occurrence = claim.Occurrence;
        if (!visitIssuer.Recognizes(occurrence, binding) ||
            !await IsLeaseLiveAsync(transaction, claim, cancellationToken))
        {
            await RecordNoMutationAsync(permit);
            return (true, null);
        }

        var prepared = await visitIssuer.PrepareAsync(session, transaction, occurrence, binding, id, cancellationToken);
        if (prepared.Failure is { } failure)
        {
            await SettlePreparedFailureAsync(connection, transaction, claim, failure, now, permit, cancellationToken);
            return (true, null);
        }

        var visit = prepared.Visit;
        if (visit is not null && payload.ValueKind != JsonValueKind.Undefined &&
            !JsonElement.DeepEquals(
                payload,
                JsonSerializer.Deserialize(
                    visit.Visit.Intent.InputBytes.AsSpan(),
                    DurableDefaultJsonContext.Default.JsonElement)))
        {
            await RecordNoMutationAsync(permit);
            return (true, new(AdmissionStatus.Conflict));
        }

        var admission = visit is null
            ? new(AdmissionStatus.InvalidPolicy)
            : await this.AdmitOccurrenceAsync(transaction, DurableDispatchRoutes.Request(visit), visit.Route, cancellationToken);
        if (visit is not null && admission.Status is AdmissionStatus.Full or AdmissionStatus.Accepted or AdmissionStatus.Duplicate)
        {
            var issued = admission.Receipt is { } linked ? visit.LinkReceipt(linked) : visit;
            session.Store(issued);
            await session.SaveChangesAsync(cancellationToken);
            await this.ObserveAsync(ExecutionTransaction.Admit, id.ToString("N"), "scheduled-visit", cancellationToken);
        }

        return (false, admission);
    }

    private static async Task SettlePreparedFailureAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        ScheduleDeliveryClaim claim,
        Kernel.WorkflowKernel.DecisionFailureOutcome failure,
        DateTimeOffset now,
        IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken) ||
            !await IsLeaseLiveAsync(transaction, claim, cancellationToken))
        {
            await RecordNoMutationAsync(permit);
            return;
        }

        var rejected = await SettleRowAsync(connection, transaction, claim, ScheduleSettlement.Rejected,
            null, null, FailedInputReason(failure), cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        ObserveSettlement(rejected, claim.Occurrence, now);
    }

    // Keep the original payload and key even while the shared queue has no pending capacity.
    private async Task<AdmissionResult> AdmitOccurrenceAsync(NpgsqlTransaction transaction, AllocationRequest request,
        DurableJobRoute route, CancellationToken cancellationToken)
    {
        bool sharedPending = UsesSharedPending(route.Limits);
        var intent = sharedPending
            ? await this.allocator.RecordWorkflowIntentAsync(transaction, request, route.Pending, route.Priority, route.Limits,
                cancellationToken, adoptExisting: true)
            : await this.allocator.RecordIntentAsync(transaction, request, cancellationToken);
        if (intent == IntentStatus.PendingOverloaded)
        {
            intent = await this.allocator.RecordIntentAsync(transaction, request, cancellationToken);
            if (intent == IntentStatus.Recorded)
            {
                return new(AdmissionStatus.Full);
            }
        }

        return intent switch
        {
            IntentStatus.Recorded or IntentStatus.Duplicate when !sharedPending =>
                await this.allocator.AdmitAsync(transaction, request, route.Limits, cancellationToken),
            IntentStatus.Recorded or IntentStatus.Duplicate =>
                await this.allocator.AdmitWorkflowAsync(transaction, request, route.Limits, cancellationToken),
            IntentStatus.Conflict => new(AdmissionStatus.Conflict),
            IntentStatus.Superseded => new(AdmissionStatus.Superseded),
            _ => new(AdmissionStatus.UnknownInvocation),
        };
    }

    private static async Task<bool> IsLeaseLiveAsync(NpgsqlTransaction transaction, ScheduleDeliveryClaim claim, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT clock_timestamp() < $1", transaction.Connection, transaction);
        PgParamBuilder.For(command.Parameters).TimestampTz(claim.ExpiresAt.ToUniversalTime());
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static bool UsesSharedPending(AllocationLimits limits) =>
        limits.FairnessKey is not null || limits.RelaxedPriority is not null || limits.FirstInFirstOut || limits.VirtualPriority is not null;

    private static Task CloseScheduledPendingAsync(NpgsqlTransaction transaction,
        ScheduleScope schedule, long generation, string id, CancellationToken cancellationToken) =>
        PostgresAllocator.CloseScheduledPendingAsync(transaction, [PendingIdentity(schedule, generation, id)], cancellationToken);

    private static ScheduledPendingIdentity PendingIdentity(ScheduleScope schedule, long generation, string id)
    {
        var scope = GetRecoveryScope(schedule);
        return new(scope.Tenant, scope.Scope, generation, OperationId(id), id);
    }

    private static async Task<bool> CheckClaimAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        ScheduleDeliveryClaim claim, DateTimeOffset now, CancellationToken cancellationToken, bool lockDelivery = true)
    {
        var occurrence = claim.Occurrence;
        await using var schedule = new NpgsqlCommand(
            """
            SELECT 1 FROM bifrost_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4
            FOR NO KEY UPDATE
            """, connection, transaction);
        BindScope(schedule, occurrence.Scope);
        PgParamBuilder.For(schedule.Parameters).BigInt(occurrence.Generation);
        if (await schedule.ExecuteScalarAsync(cancellationToken) is not 1)
        {
            return false;
        }

        const string lookup = """
            SELECT body FROM bifrost_schedule.occurrence
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND id = $5
                AND disposition = 0 AND lease_token = $6 AND lease_expires_at = $7 AND lease_expires_at > $8
            """;
        await using var delivery = new NpgsqlCommand(lockDelivery ? lookup + " FOR NO KEY UPDATE" : lookup, connection, transaction);
        BindLease(delivery, claim);
        Timestamp(delivery, now);
        if (await delivery.ExecuteScalarAsync(cancellationToken) is not string body)
        {
            return false;
        }

        var recorded = Bifrost.Buffers.DetachedJson.ParseElement(body);
        return JsonElement.DeepEquals(recorded,
            JsonSerializer.SerializeToElement(occurrence, ScheduleJsonContext.Default.WorkflowOccurrence));
    }

    private static void ObserveSettlement(WorkflowOccurrenceStatus status, WorkflowOccurrence occurrence, DateTimeOffset now) =>
        DurableExecutionTelemetry.RecordScheduleSettlement(status, 1,
            status == WorkflowOccurrenceStatus.Delivered ? now - occurrence.NominalAt : null);

    private static async Task<WorkflowOccurrenceStatus> SettleRowAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        ScheduleDeliveryClaim claim, ScheduleSettlement settlement, DateTimeOffset? retryAt, Guid? workId, string? reason,
        CancellationToken cancellationToken)
    {
        await using var write = new NpgsqlCommand(
            """
            UPDATE bifrost_schedule.occurrence
            SET disposition = CASE WHEN $8 < deadline THEN 0 WHEN $9 THEN 1 WHEN $11 THEN 4 ELSE 2 END,
                reason = CASE WHEN $8 >= deadline THEN 'DeadlineElapsed' ELSE $12 END,
                available_at = CASE WHEN $8 < deadline THEN $8 ELSE available_at END,
                lease_token = NULL, lease_expires_at = NULL, work_id = $10,
                publisher = CASE WHEN $9 THEN nullif(current_setting('application_name'),'') END,
                delivered_at = CASE WHEN $9 AND $10 IS NOT NULL AND NOT COALESCE($8 < deadline, false)
                    THEN statement_timestamp() END
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND id = $5
                AND disposition = 0 AND lease_token = $6 AND lease_expires_at = $7
            RETURNING disposition
            """, connection, transaction);
        BindLease(write, claim);
        Timestamp(write, retryAt);
        PgParamBuilder.For(write.Parameters)
            .Bool(settlement == ScheduleSettlement.Delivered)
            .Uuid(workId)
            .Bool(settlement == ScheduleSettlement.Rejected)
            .Text(reason);
        return await write.ExecuteScalarAsync(cancellationToken) is short status
            ? ReadDisposition(status)
            : throw new InvalidOperationException("The locked schedule delivery did not settle.");
    }

    private static void BindGraphs(NpgsqlCommand command, string[]? graphDigests) =>
        PgParamBuilder.For(command.Parameters).TextArray(graphDigests);

    private static void BindLease(NpgsqlCommand command, ScheduleDeliveryClaim claim)
    {
        var occurrence = claim.Occurrence;
        BindScope(command, occurrence.Scope);
        PgParamBuilder.For(command.Parameters)
            .BigInt(occurrence.Generation)
            .Text(occurrence.Id)
            .Uuid(claim.Token);
        Timestamp(command, claim.ExpiresAt);
    }
}
