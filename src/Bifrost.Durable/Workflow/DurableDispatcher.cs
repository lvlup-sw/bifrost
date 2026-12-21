using Npgsql;
using NpgsqlTypes;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed record ClaimedStepVisit(SupervisedClaim Claim, WorkflowVisitDocument Document)
{
    /// <summary>Gets the database lease expiry confirmed when the step was claimed, when known.</summary>
    internal DateTimeOffset? LeaseExpiresAt { get; init; }

    /// <summary>True when the claim replaced an expired grant of a submission that refuses a replay after expiry.</summary>
    internal bool RefusesReplay { get; init; }

    /// <summary>Gets the 1-based attempt number hydrated when reclaiming an expired lease.</summary>
    internal int Attempt { get; init; } = 1;
}

/// <summary>Admits a persisted intent under the original operation key, payload and deadline.</summary>
public sealed class DurableDispatcher(
    WorkflowTransactions transactions, PostgresAllocator allocator, TimeProvider? clock = null)
{
    private const string SelectSupervisedPendingCandidatesSql = """
        SELECT p.tenant, p.dispatch_scope, p.dispatch_generation, p.invocation_id
        FROM bifrost_allocation.workflow_pending AS p
        JOIN bifrost_allocation.generation AS g
            ON g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation
        JOIN bifrost_allocation.intent AS i
            ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
        WHERE p.pool = $1 AND p.dispatch_deadline > clock_timestamp() AND i.work_id IS NULL AND i.deadline > clock_timestamp()
        ORDER BY p.position LIMIT 32
        """;

    private static readonly TimeSpan Deferral = TimeSpan.FromSeconds(1);
    private readonly TimeProvider clock = clock ?? TimeProvider.System;

    /// <summary>Stages a receipt link or a durable deferral or reconciliation case.</summary>
    public Task<AdmissionResult> AdmitAsync(
        DurableAdmissionMessage message, DurableMessageEnvelope? incoming = null, CancellationToken cancellationToken = default) =>
        this.DispatchAsync(message, incoming, null, cancellationToken);

    internal async Task<(AdmissionResult Result, CallerTransactionCommit Commit)> AdmitInTransactionAsync(
        NpgsqlTransaction transaction, DurableAdmissionMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        var address = message.Address;
        ArgumentNullException.ThrowIfNull(address);
        CallerTransactionCommit? commit = null;
        var result = await DurableTracing.TraceAdmissionAsync(address, async () =>
        {
            var staged = await transactions.ExecuteInCallerTransactionAsync(ExecutionTransaction.Admit, address.InvocationId, transaction,
                (context, cancellationToken) => this.AdmitCoreAsync(context, message, null, cancellationToken), cancellationToken);
            commit = staged.Commit;
            return staged.Result;
        });
        return (result, commit!.Then(() => DurableExecutionTelemetry.RecordAdmission(result)));
    }

    internal Task<AdmissionResult> DispatchNextAsync(DurableAdmissionMessage message, DurableMessageEnvelope? incoming, CancellationToken cancellationToken) =>
        this.DispatchAsync(message, incoming, null, cancellationToken, grantNext: true);

    /// <summary>Defers a current admission while the host has paused new allocations.</summary>
    /// <remarks>Retained receipts can still be linked. Expired intents enter reconciliation.</remarks>
    public Task<AdmissionResult> DeferAdmissionAsync(
        DurableAdmissionMessage message, TimeSpan retryDelay, DurableMessageEnvelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay, TimeSpan.FromMicroseconds(1));
        return this.DispatchAsync(message, incoming, retryDelay, cancellationToken);
    }

    private Task<AdmissionResult> DispatchAsync(
        DurableAdmissionMessage message, DurableMessageEnvelope? incoming, TimeSpan? pausedRetry, CancellationToken cancellationToken,
        bool grantNext = false)
    {
        ArgumentNullException.ThrowIfNull(message);
        var address = message.Address;
        ArgumentNullException.ThrowIfNull(address);
        return DurableTracing.TraceAdmissionAsync(address, () => DurableExecutionTelemetry.ObserveAdmissionAsync(() => transactions.ExecuteScopedAsync(
            ExecutionTransaction.Admit, address.InvocationId, incoming, new RecoveryScope(address.Tenant, address.Scope),
            (context, cancellationToken) => this.AdmitCoreAsync(context, message, pausedRetry, cancellationToken, grantNext: grantNext), cancellationToken)));
    }

    // A pending scheduled visit may only be admitted together with settlement of its live occurrence claim.
    internal async Task<AdmissionResult> AdmitCoreAsync(
        WorkflowTransactionContext context, DurableAdmissionMessage message, TimeSpan? pausedRetry, CancellationToken cancellationToken,
        WorkflowVisitDocument? staged = null, bool grantNext = false)
    {
        var address = message.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken);
        var document = staged ?? await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (document is null && transactions.EmbeddedKernel is { AcceptsManualAdmission: true } kernel)
        {
            if (observed is null || observed.VisitGeneration != address.Generation)
            {
                return new(await EmbeddedWorkflowKernelStore.ReadAdmissionHoldAsync(context.Transaction, address, cancellationToken) is not null
                    ? AdmissionStatus.PendingOverloaded
                    : AdmissionStatus.UnknownInvocation);
            }

            if (observed.ActiveGeneration != address.Generation)
            {
                return new(AdmissionStatus.Superseded);
            }

            var intent = await EmbeddedWorkflowKernelStore.ReadManualIntentAsync(context.Transaction, address, cancellationToken);
            if (intent is not { } pending)
            {
                return new(AdmissionStatus.UnknownInvocation);
            }

            if (message.ReleasedWorkId is { } release)
            {
                if (!grantNext || observed.WorkId != release || observed.CurrentOutcome is null)
                {
                    return new(AdmissionStatus.UnknownInvocation);
                }

                return (await kernel.GrantManualWinnerAsync(context, pending.Pool, address, cancellationToken)).Result;
            }

            if (pending.Receipt is { } saved)
            {
                return new(AdmissionStatus.Duplicate, saved);
            }

            var stagedDispatch = await EmbeddedWorkflowKernelStore.LockCarriedDispatchAsync(context, address, cancellationToken);
            if (stagedDispatch is null)
            {
                return new(AdmissionStatus.UnknownInvocation);
            }

            if (message.WakeToken != stagedDispatch.AdmissionToken || message.WakeAt != stagedDispatch.AdmissionWake)
            {
                return new(AdmissionStatus.Full);
            }

            if (await EmbeddedWorkflowKernelStore.CheckManualAdmissionAsync(
                context, address, cancellationToken, stagedDispatch.DeadlineUtc,
                transactions.DispatchRoutes?.MaximumAdmissionWindowOf(pending.Pool)) is { } status)
            {
                return new(status);
            }

            AdmissionResult admission;
            if (grantNext)
            {
                var winner = await kernel.GrantManualWinnerAsync(context, pending.Pool, address, cancellationToken);
                admission = winner.Address == address ? winner.Result : new(AdmissionStatus.Full);
            }
            else
            {
                admission = await kernel.AdmitManualStepAsync(context.Transaction, address, pausedRetry.HasValue, false, cancellationToken);
                if (admission.Status == AdmissionStatus.Accepted)
                {
                    await context.ObserveWriteAsync("workflow-link", cancellationToken);
                }
            }

            if (admission.Status == AdmissionStatus.Full)
            {
                await EmbeddedWorkflowKernelStore.ScheduleAdmissionAsync(
                    context, message, pausedRetry ?? Deferral, grantNext, cancellationToken);
            }

            return admission;
        }

        if (document?.Visit.Intent.Address != address)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (message.ReleasedWorkId is { } released)
        {
            if (!grantNext || document.Visit.WorkId != released || observed?.WorkId != released ||
                observed.VisitGeneration != address.Generation || observed.ActiveGeneration != address.Generation || observed.CurrentOutcome is null)
            {
                return new(AdmissionStatus.UnknownInvocation);
            }

            return (await this.GrantNextAsync(context, document, cancellationToken)).Result;
        }

        if (document.Visit is { Phase: DispatchPhase.Completed, WorkId: null })
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Origin?.Schedule is not null && document.Visit.WorkId is null)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.PendingOverloaded)
        {
            return new(AdmissionStatus.PendingOverloaded);
        }

        if (observed?.VisitGeneration != address.Generation)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Visit.Phase == DispatchPhase.AwaitingAdmission &&
            (document.WakeAt != message.WakeAt || document.WakeToken != message.WakeToken))
        {
            return new(AdmissionStatus.Full);
        }

        var request = DurableDispatchRoutes.Request(document);
        if (!pausedRetry.HasValue && document.Visit.Phase == DispatchPhase.AwaitingAdmission && !document.PendingReserved &&
            document.Visit.WorkId is null && observed.ActiveGeneration == address.Generation)
        {
            var adoption = await allocator.RecordWorkflowIntentAsync(context.Transaction, request, document.Route.Pending,
                document.Route.Priority, document.Route.Limits, cancellationToken, adoptExisting: true);
            if (adoption == IntentStatus.PendingOverloaded)
            {
                await this.DeferAsync(context, document, message, Deferral, cancellationToken);
                return new(AdmissionStatus.Full);
            }

            if (adoption is IntentStatus.Recorded or IntentStatus.Duplicate)
            {
                document = document with { PendingReserved = true };
                context.Documents.Store(document);
            }
        }

        AdmissionResult? selectedResult = null;
        if (grantNext && observed.ActiveGeneration == address.Generation && IsReserved(document))
        {
            var next = await this.GrantNextAsync(context, document, cancellationToken);
            if (next.Address == address && next.Result.Status != AdmissionStatus.Full)
            {
                selectedResult = next.Result;
            }
        }

        bool allowNewAllocation = !grantNext && !pausedRetry.HasValue;
        var result = selectedResult ?? (allowNewAllocation
            ? await allocator.AdmitWorkflowAsync(context.Transaction, request, document.Route.Limits, cancellationToken, allowNewAllocation: true)
            : await allocator.InspectDeferredWorkflowAsync(
                context.Transaction, request, document.Route.Limits, observed.ActiveGeneration, cancellationToken));
        return await this.SettleAsync(context, document, message, result, pausedRetry, cancellationToken, capacityRetry: grantNext);
    }

    internal async Task<SupervisedClaim?> GrantAndClaimAsync(string pool, IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration, CancellationToken cancellationToken) =>
        (await this.GrantAndClaimCoreAsync(pool, roles, duration, cancellationToken, supervised: true))?.Claim;

    internal async Task<ClaimedStepVisit?> GrantAndClaimVisitAsync(string pool, IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration, CancellationToken cancellationToken)
    {
        var granted = await this.GrantAndClaimCoreAsync(pool, roles, duration, cancellationToken, supervised: false);
        return granted?.Visit.Match<ClaimedStepVisit?>(
            document => new(granted.Claim, document) { LeaseExpiresAt = granted.LeaseExpiresAt },
            static _ => throw new InvalidOperationException("Only the attempt supervisor grants the intent of a kernel run in a supervised pool."));
    }

    /// <summary>A grant and claim of one visit: the claim, the work that it holds and the expiry of its lease.</summary>
    private sealed record SupervisedGrant(SupervisedClaim Claim, SupervisedVisit Visit, DateTimeOffset? LeaseExpiresAt);

    /// <summary>
    /// Grants and claims the next visit of <paramref name="pool"/>. <paramref name="supervised"/> is true only for the
    /// attempt supervisor, which records a launch for each claim. Direct execution records no launch, so its leases stay
    /// unmarked and a stop never reads them as work that did not run.
    /// </summary>
    /// <remarks>
    /// A pending intent with no visit document is the intent of a kernel run (task 4.1 step (v-d)). In a supervised pool the
    /// kernel grants it for the supervisor, with the pinned choices of its intent, and the claim holds
    /// <see cref="SupervisedVisit.Kernel"/>. Direct execution never takes it.
    /// </remarks>
    private async Task<SupervisedGrant?> GrantAndClaimCoreAsync(string pool, IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration, CancellationToken cancellationToken, bool supervised)
    {
        if (transactions.Drain is { IsAccepting: false }) return null;
        var candidates = new List<DispatchAddress>();
        await using (var query = transactions.DataSource.CreateCommand(SelectSupervisedPendingCandidatesSql))
        {
            query.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            await using var reader = await query.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                candidates.Add(new(reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetGuid(3)));
            }
        }

        foreach (var source in candidates)
        {
            try
            {
                var claim = await transactions.ExecuteScopedAsync<SupervisedGrant?>(ExecutionTransaction.Admit, source.InvocationId, null,
                    new(source.Tenant, source.Scope), async (context, cancellationToken) =>
                    {
                        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(source.InvocationId, cancellationToken);
                        if (document is null && supervised && transactions.EmbeddedKernel is { } kernel)
                        {
                            return await kernel.GrantSupervisedStepAsync(context.Transaction, pool, roles, duration, cancellationToken) is { } kernelGrant
                                ? new SupervisedGrant(kernelGrant.Claim, SupervisedVisit.Kernel(kernelGrant.Step), kernelGrant.LeaseExpiresAt)
                                : null;
                        }

                        if (document?.Visit.Intent.Address != source || document.Route.Pool != pool)
                        {
                            return null;
                        }

                        var next = await this.GrantNextAsync(context, document, cancellationToken, visit => CanDispatch(roles, visit), settleSource: true);
                        if (next.Address is not { } address || next.Result.Receipt is not { } receipt)
                        {
                            return null;
                        }

                        var lease = supervised
                            ? await allocator.ClaimSupervisedAsync(context.Transaction, address.Tenant, receipt.WorkId, duration, cancellationToken)
                            : await allocator.ClaimAsync(context.Transaction, address.Tenant, receipt.WorkId, duration, cancellationToken);
                        if (lease is null)
                        {
                            return null;
                        }

                        var owner = address == source
                            ? document
                            : await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
                        if (owner is null)
                        {
                            return null;
                        }

                        var settledDoc = owner.LinkReceipt(receipt) with { WakeAt = null, WakeToken = null, CapacityRetry = false };
                        return new SupervisedGrant(new(address, receipt.WorkId, lease.LeaseId), SupervisedVisit.Standalone(settledDoc), lease.ExpiresAt);
                    }, cancellationToken);
                if (claim is not null)
                {
                    return claim;
                }
            }
            catch (RecoveryGateException error) when (error.ScopeQuarantined)
            {
                continue;
            }
        }

        return null;
    }

    // Allocation migration 28 records a lease as supervised only while this transaction-local setting is on. Only the
    // supervisor's batch grant turns it on, so a batch grant of the work dispatcher still marks its leases as foreign.
    private static async Task MarkSupervisedClaimsAsync(NpgsqlTransaction transaction, bool supervised, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT set_config('bifrost.supervised_claim', $1, true)", transaction.Connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { Value = supervised ? "on" : "off" });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    // Grants, leases and links up to `wanted` visits in one workflow transaction through the set-based grant.
    // Returns null when the pool or host cannot take a batch, or when a granted visit fails authorization: the whole
    // transaction then rolls back, so the caller falls back to GrantAndClaimAsync and no receipt is left unlinked.
    // A supervised pool whose kernel runs carry their steps (task 4.1 step (v-d)) takes no batch: its intents have no visit
    // document to link, so each is granted on its own.
    internal async Task<IReadOnlyList<SupervisedClaim>?> GrantBatchAndClaimAsync(string pool, IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration, int wanted, CancellationToken cancellationToken)
    {
        if (transactions.EmbeddedKernel?.IsSupervisedKernelPool(pool) == true)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(wanted);
            if (transactions.Drain is { IsAccepting: false }) return [];
            if (!transactions.BatchDispatchAvailable || transactions.DispatchRoutes?.GetBatchLimits(pool) is not { } limits)
            {
                return null;
            }

            try
            {
                return await transactions.ExecuteScopedAsync<IReadOnlyList<SupervisedClaim>>(
                    ExecutionTransaction.Admit, Guid.NewGuid(), null, null, async (context, token) =>
                    {
                        await MarkSupervisedClaimsAsync(context.Transaction, true, token);
                        var batch = await allocator.GrantBatchAsync(context.Transaction, pool, wanted, limits, duration, token);
                        await MarkSupervisedClaimsAsync(context.Transaction, false, token);
                        if (batch.Count == 0)
                        {
                            return [];
                        }

                        var accepted = await EmbeddedWorkflowKernelStore.ReadGrantedCarriersAsync(context, batch, roles, token)
                            ?? throw new BatchGrantRejectedException();
                        await context.ObserveWriteAsync("workflow-batch-link", token);
                        return accepted;
                    }, cancellationToken);
            }
            catch (BatchGrantRejectedException)
            {
                return null;
            }
        }

        var visits = await this.GrantBatchAndClaimVisitsAsync(pool, roles, duration, wanted, cancellationToken, supervised: true);
        if (visits is null)
        {
            return null;
        }

        if (visits.Count == 0)
        {
            return [];
        }

        var claims = new SupervisedClaim[visits.Count];
        for (int i = 0; i < visits.Count; i++)
        {
            claims[i] = visits[i].Claim;
        }

        return claims;
    }

    internal async Task<IReadOnlyList<ClaimedStepVisit>?> GrantBatchAndClaimVisitsAsync(string pool, IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration, int wanted, CancellationToken cancellationToken, bool supervised = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(wanted);
        if (transactions.Drain is { IsAccepting: false }) return [];
        if (!transactions.BatchDispatchAvailable || transactions.DispatchRoutes?.GetBatchLimits(pool) is not { } limits)
        {
            return null;
        }

        if (transactions.FastPathEnabled)
        {
            return await this.GrantBatchAndClaimVisitsFastAsync(pool, limits, roles, duration, wanted, supervised, cancellationToken);
        }

        try
        {
            return await transactions.ExecuteScopedAsync<IReadOnlyList<ClaimedStepVisit>>(ExecutionTransaction.Admit, Guid.NewGuid(), null, null,
                async (context, cancellationToken) =>
                {
                    if (supervised)
                    {
                        await MarkSupervisedClaimsAsync(context.Transaction, true, cancellationToken);
                    }

                    var grants = await allocator.GrantBatchAsync(context.Transaction, pool, wanted, limits, duration, cancellationToken);
                    if (supervised)
                    {
                        await MarkSupervisedClaimsAsync(context.Transaction, false, cancellationToken);
                    }

                    if (grants.Count == 0)
                    {
                        return [];
                    }

                    var visits = await context.Documents.LoadManyAsync<WorkflowVisitDocument>(cancellationToken, grants.Select(grant => grant.InvocationId));
                    var byId = new Dictionary<Guid, WorkflowVisitDocument>(visits.Count);
                    foreach (var visit in visits)
                    {
                        byId[visit.Visit.Intent.Address.InvocationId] = visit;
                    }

                    var claims = new List<ClaimedStepVisit>(grants.Count);
                    foreach (var grant in grants)
                    {
                        if (!byId.TryGetValue(grant.InvocationId, out var visit) || visit.Visit.Intent.Address.Tenant != grant.Tenant ||
                            !IsReserved(visit) || visit.Route.Pool != pool || visit.Route.Limits != limits || visit.ExternalWork is not null ||
                            !CanDispatch(roles, visit) || grant.Lease is not { } lease)
                        {
                            throw new BatchGrantRejectedException();
                        }

                        var linked = visit.LinkReceipt(new(grant.InvocationId, grant.WorkId, grant.AdmittedAt)) with
                        {
                            WakeAt = null,
                            WakeToken = null,
                            CapacityRetry = false,
                        };
                        context.Documents.Store(linked);
                        claims.Add(new(new(visit.Visit.Intent.Address, grant.WorkId, lease.LeaseId), linked) { LeaseExpiresAt = lease.ExpiresAt });
                    }

                    await context.ObserveWriteAsync("workflow-batch-link", cancellationToken);
                    return claims;
                }, cancellationToken);
        }
        catch (BatchGrantRejectedException)
        {
            return null;
        }
    }

    private const string HasPendingWorkflowWorkSql =
        "SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)";

    private async Task<IReadOnlyList<ClaimedStepVisit>?> GrantBatchAndClaimVisitsFastAsync(
        string pool,
        AllocationLimits limits,
        IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration,
        int wanted,
        bool supervised,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
            await using (var check = new NpgsqlCommand(HasPendingWorkflowWorkSql, connection))
            {
                check.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
                if (await check.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return [];
                }
            }

            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
            if (supervised)
            {
                await MarkSupervisedClaimsAsync(transaction, true, cancellationToken);
            }

            var grants = await allocator.GrantBatchAsync(transaction, pool, wanted, limits, duration, cancellationToken);
            if (supervised)
            {
                await MarkSupervisedClaimsAsync(transaction, false, cancellationToken);
            }

            if (grants.Count == 0)
            {
                return [];
            }

            await using var documents = transactions.OpenTransactionDocuments(transaction);
            var visits = await documents.LoadManyAsync<WorkflowVisitDocument>(cancellationToken, grants.Select(grant => grant.InvocationId));
            var byId = new Dictionary<Guid, WorkflowVisitDocument>(visits.Count);
            foreach (var visit in visits)
            {
                byId[visit.Visit.Intent.Address.InvocationId] = visit;
            }

            bool skipPhaseRewrite = transactions.DirectStepHub?.IsDirectPool(pool) == true;
            bool storedAny = false;
            var claims = new List<ClaimedStepVisit>(grants.Count);
            foreach (var grant in grants)
            {
                if (!byId.TryGetValue(grant.InvocationId, out var visit) || visit.Visit.Intent.Address.Tenant != grant.Tenant ||
                    !IsReserved(visit) || visit.Route.Pool != pool || visit.Route.Limits != limits || visit.ExternalWork is not null ||
                    !CanDispatch(roles, visit) || grant.Lease is not { } lease)
                {
                    throw new BatchGrantRejectedException();
                }

                var linked = visit.LinkReceipt(new(grant.InvocationId, grant.WorkId, grant.AdmittedAt)) with
                {
                    WakeAt = null,
                    WakeToken = null,
                    CapacityRetry = false,
                };
                if (!skipPhaseRewrite || visit.Origin is not null)
                {
                    documents.Store(linked);
                    storedAny = true;
                }

                claims.Add(new(new(visit.Visit.Intent.Address, grant.WorkId, lease.LeaseId), linked) { LeaseExpiresAt = lease.ExpiresAt });
            }

            if (storedAny)
            {
                await documents.SaveChangesAsync(cancellationToken);
            }

            cancellationToken.ThrowIfCancellationRequested();
            await transaction.CommitAsync(CancellationToken.None);
            return claims;
        }
        catch (BatchGrantRejectedException)
        {
            return null;
        }
    }

    private sealed class BatchGrantRejectedException : Exception;

    internal static bool CanDispatch(IReadOnlyCollection<HostActivationCheck> roles, WorkflowVisitDocument visit)
    {
        var run = visit.Visit.Intent.Run;
        if (roles is HostActivationCheck[] array)
        {
            for (int i = 0; i < array.Length; i++)
            {
                var role = array[i];
                if (role.Role == ServiceRole.Dispatcher && role.GraphDigest == run.GraphDigest &&
                    (role.ActivationId is null || role.ActivationId == run.ActivationId))
                {
                    return true;
                }
            }

            return false;
        }

        foreach (var role in roles)
        {
            if (role.Role == ServiceRole.Dispatcher && role.GraphDigest == run.GraphDigest &&
                (role.ActivationId is null || role.ActivationId == run.ActivationId))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsReserved(WorkflowVisitDocument document) =>
        document is { PendingReserved: true, PendingOverloaded: false, Visit.Phase: DispatchPhase.AwaitingAdmission, Visit.WorkId: null }
        && document.Origin?.Schedule is null;

    internal async Task<(DispatchAddress? Address, AdmissionResult Result)> GrantNextAsync(WorkflowTransactionContext context, WorkflowVisitDocument source,
        CancellationToken cancellationToken, Func<WorkflowVisitDocument, bool>? accepts = null, bool settleSource = false)
    {
        var address = source.Visit.Intent.Address;
        if (source.Origin is null && transactions.EmbeddedKernel is { AcceptsManualAdmission: true } kernel)
        {
            if (kernel.ExplicitWaitDelivery && !context.CompletingBatch && transactions.RefillSlot is null && accepts is not null && !settleSource)
            {
                return (null, new(AdmissionStatus.Full));
            }

            return await kernel.GrantManualWinnerAsync(context, source.Route.Pool, address, cancellationToken);
        }

        WorkflowVisitDocument? owner = null;
        IRecoveryMutationPermit? ownerPermit = null;
        int poolCeiling = Math.Max(source.Route.Limits.Pool, transactions.DispatchRoutes?.GetPoolCeiling(source.Route.Pool) ?? source.Route.Limits.Pool);
        var next = await allocator.GrantAuthorizedWorkflowAsync(context.Transaction, source.Route.Pool, source.Route.Limits,
            AuthorizeAsync, cancellationToken, poolCeiling);
        if (next.Result.Status is AdmissionStatus.Full or AdmissionStatus.ReplayWindowTooLong)
        {
            await context.ReleaseRolledBackChildScopeAsync(ownerPermit);
        }

        if (next.Address == address && !settleSource)
        {
            return next;
        }

        if (owner is not null && next.Result.Status is AdmissionStatus.Accepted or AdmissionStatus.InvalidPolicy or AdmissionStatus.Expired)
        {
            await this.SettleAsync(context, owner, new(owner.Visit.Intent.Address, owner.WakeAt, owner.WakeToken),
                next.Result, null, cancellationToken);
        }

        return next;

        async ValueTask<WorkflowGrantAuthorization?> AuthorizeAsync(DispatchAddress selected, PendingIntentFacts facts, CancellationToken cancellationToken)
        {
            owner = selected == address ? source :
                await context.Documents.LoadAsync<WorkflowVisitDocument>(selected.InvocationId, cancellationToken);
            if (owner is null || owner.Visit.Intent.Address != selected || !IsReserved(owner) ||
                owner.Route.Pool != source.Route.Pool || ((selected != address || settleSource) && owner.WakeAt.HasValue && !owner.CapacityRetry) ||
                (accepts is not null && !accepts(owner)))
            {
                return null;
            }

            var request = DurableDispatchRoutes.Request(owner);
            if (!facts.Matches(request))
            {
                return null;
            }

            if (selected != address)
            {
                try
                {
                    ownerPermit = await context.EnlistChildScopeAsync(new(selected.Tenant, selected.Scope), selected.InvocationId, cancellationToken, RecoveryMutation.Claim);
                }
                catch (RecoveryGateException exception) when (exception.ScopeQuarantined)
                {
                    return null;
                }
            }

            return new(owner.Route.Limits, request.LatestExternalAdmission);
        }
    }

    private async Task<AdmissionResult> SettleAsync(WorkflowTransactionContext context, WorkflowVisitDocument document,
        DurableAdmissionMessage message, AdmissionResult result, TimeSpan? pausedRetry, CancellationToken cancellationToken, bool capacityRetry = false)
    {
        var address = message.Address;
        if (result.Receipt is { } receipt)
        {
            if (document.Visit.WorkId is { } linked && linked != receipt.WorkId)
            {
                throw new InvalidOperationException("The allocation receipt conflicts with the workflow visit link.");
            }

            if (document.Visit.Phase == DispatchPhase.AwaitingAdmission)
            {
                context.Documents.Store(document.LinkReceipt(receipt) with { WakeAt = null, WakeToken = null, CapacityRetry = false });
                await context.ObserveWriteAsync("workflow-link", cancellationToken);
            }

            return result;
        }

        if (document.Visit.Phase != DispatchPhase.AwaitingAdmission)
        {
            return result;
        }

        if (result.Status == AdmissionStatus.ReplayWindowTooLong)
        {
            return result;
        }

        if (result.Status == AdmissionStatus.Full)
        {
            var delay = pausedRetry ?? await this.ResolveCapacityRetryDelayAsync(context, document, capacityRetry, cancellationToken);
            await this.DeferAsync(context, document, message, delay, cancellationToken, capacityRetry);
        }
        else
        {
            bool superseded = result.Status == AdmissionStatus.Superseded;
            context.Documents.Store(document with
            {
                Visit = document.Visit with { Phase = superseded ? DispatchPhase.Superseded : DispatchPhase.AwaitingReview },
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            });
            if (!superseded)
            {
                await DurableWorkflowDocuments.OpenCaseAsync(context, address, 0, result.Status.ToString(), this.clock.GetUtcNow(),
                    cancellationToken);
            }
        }

        return result;
    }

    private async Task<TimeSpan> ResolveCapacityRetryDelayAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument document, bool capacityRetry, CancellationToken cancellationToken)
    {
        if (!capacityRetry || transactions.CapacityWakes is null)
        {
            return Deferral;
        }

        int backlog = await allocator.ReadBoundedPoolPendingAsync(context.Transaction, document.Route.Pool, 2048, cancellationToken);
        if (backlog <= 8)
        {
            return Deferral;
        }

        int baseMilliseconds = Math.Min(30_000, 1_000 + (backlog * 15));
        int jitterMilliseconds = Random.Shared.Next(0, 1_000);
        return TimeSpan.FromMilliseconds(baseMilliseconds + jitterMilliseconds);
    }

    private async Task DeferAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument document, DurableAdmissionMessage message, TimeSpan retryDelay,
        CancellationToken cancellationToken, bool capacityRetry = false)
    {
        var now = this.clock.GetUtcNow();
        var deadline = document.Visit.Intent.AdmissionDeadline;
        var due = retryDelay < deadline - now ? now.Add(retryDelay) : deadline;
        var token = Guid.NewGuid();
        context.Documents.Store(document with { WakeAt = due, WakeToken = token, CapacityRetry = capacityRetry });
        await context.ScheduleTracedAsync(message with { WakeAt = due, WakeToken = token }, due);
        await context.ObserveWriteAsync("admission-retry", cancellationToken);
    }
}
