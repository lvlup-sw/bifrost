using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Optional start policy that reads grants using the caller's existing transaction.</summary>
/// <remarks>Do not commit, roll back, dispose or retain the transaction. Ordinary starts use the inherited method.</remarks>
public interface ITransactionalWorkflowStartPolicy : IDurableWorkflowStartPolicy
{
    /// <summary>Check the authenticated request before the coordinator locks its delivery.</summary>
    ValueTask<DurableWorkflowStartGrant> AuthorizeInTransactionAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal,
        string service, VersionedKey workflow, string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken);
}

internal abstract record StartAudience
{
    private StartAudience() { }

    internal sealed record Receipt : StartAudience;

    internal sealed record Typed(WorkflowRunAccess Access) : StartAudience;
}

public sealed partial class DurableCoordinator
{
    private static readonly SemaphoreSlim KernelDeliveryFenceGate = new(8, 8);

    private const string FastAcquireNewProducerScopeSql = """
        WITH lock_delivery AS (
            SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
        )
        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
        SELECT $2, $3, 1 FROM lock_delivery
        ON CONFLICT (tenant, scope) DO NOTHING
        RETURNING clock_timestamp()
        """;

    internal void ValidateStartTransaction(NpgsqlTransaction transaction) => transactions.ValidateCallerTransaction(transaction);

    internal async ValueTask<WorkflowDeliveryDocument?> ReadDeliveryAsync(RemoteJobPrincipal principal, JobKeyV1 job, string deliveryKey,
        CancellationToken token) =>
        await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
            transactions.DataSource,
            transactions.DocumentStore.Options.DatabaseSchemaName,
            DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey),
            token);

    internal async ValueTask<(WorkflowStartReceipt Receipt, JsonElement InitialState)?> ReadDeliveryInitialStateAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        string deliveryKey,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var deliveryId = DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey);
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var saved = transaction is not null
            ? await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
                transaction.Connection!, transaction, serviceSchema, deliveryId, cancellationToken)
            : await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
                transactions.DataSource, serviceSchema, deliveryId, cancellationToken);
        if (saved is not null)
        {
            if (saved.AdmissionVersion != 1 ||
                saved.AdmissionReceipt is not { } original ||
                saved.Id != deliveryId ||
                saved.DeliveryKey != deliveryKey ||
                saved.StateSchema != stateSchema ||
                saved.Service != job.Service ||
                saved.Run.Tenant != principal.TenantId ||
                saved.Run.Workflow != key ||
                original != Receipt(saved.Run, saved.Service, original.FirstInvocation))
            {
                return null;
            }

            if (saved.InitialState is { ValueKind: not JsonValueKind.Undefined } savedInitial)
            {
                return (original, savedInitial.Clone());
            }

            await using var session = transaction is not null
                ? transactions.OpenTransactionDocuments(transaction)
                : transactions.DocumentStore.QuerySession();
            var prior = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(saved.Run), cancellationToken);
            if (prior is null || prior.Run != saved.Run)
            {
                return null;
            }

            if (!string.IsNullOrEmpty(prior.InitialState))
            {
                return (original, JsonSerializer.Deserialize(prior.InitialState, DurableDefaultJsonContext.Default.JsonElement).Clone());
            }

            var seed = await session.LoadAsync<WorkflowRunSeedDocument>(prior.Id, cancellationToken);
            return seed is not null ? (original, seed.InitialState.Clone()) : null;
        }

        var kernelRow = transaction is not null
            ? await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
                transactions.DataSource,
                transaction.Connection!,
                transaction,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                principal.TenantId,
                key.Name,
                key.Version,
                deliveryId,
                cancellationToken)
            : await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdAsync(
                transactions.DataSource,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                principal.TenantId,
                key.Name,
                key.Version,
                deliveryId,
                cancellationToken);
        if (kernelRow is null ||
            kernelRow.Origin is not { } kernelOrigin ||
            kernelOrigin.Service != job.Service ||
            kernelOrigin.StateSchema != stateSchema ||
            kernelOrigin.DeliveryId != deliveryId ||
            string.IsNullOrEmpty(kernelRow.InitialStateJson))
        {
            return null;
        }

        var kernelSnapshot = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
        var kernelReceipt = Receipt(kernelSnapshot.Run, kernelOrigin.Service, kernelOrigin.FirstInvocationId);
        var kernelInitial = JsonSerializer.Deserialize(kernelRow.InitialStateJson, DurableDefaultJsonContext.Default.JsonElement).Clone();
        return (kernelReceipt, kernelInitial);
    }

    private sealed record AdmissionRequest(RemoteJobPrincipal Principal, JobKeyV1 Job, string StateSchema,
        JsonElement State, string DeliveryKey, DurableWorkflowStartGrant Grant, Guid Delivery, WorkflowRunIdentity Proposed);

    /// <remarks>
    /// Only a staged or already authorized request can reach the locked writer. The framework path
    /// carries the whole immutable delivery observed before Connect, including absence on first use.
    /// </remarks>
    private abstract record AuthorizedStart(AdmissionRequest Request)
    {
        internal sealed record Staged(AdmissionRequest Start) : AuthorizedStart(Start);

        internal sealed record DirectReceipt(AdmissionRequest Start) : AuthorizedStart(Start);

        internal sealed record Observed(AdmissionRequest Start, WorkflowDeliveryDocument? Candidate) : AuthorizedStart(Start);
    }

    private AdmissionRequest? PrepareRequest(RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant)
    {
        var delivery = DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey);
        var scope = grant.Scope ?? $"workflow-start-{delivery:N}";
        if (grant.Access != JobStartAccess.Allowed || grant.Generation < 1 || grant.Facts.ValueKind == JsonValueKind.Undefined ||
            string.IsNullOrWhiteSpace(scope) || (grant.WorkClass is { } workClass && !Enum.IsDefined(workClass)) ||
            scope.StartsWith(ChildScopePrefix, StringComparison.Ordinal) || scope.StartsWith("standalone-", StringComparison.Ordinal))
        {
            return null;
        }

        var activation = activations.Current.Manifest;
        var run = new WorkflowRunIdentity(principal.TenantId, scope, grant.Generation, key, activation.GraphDigest) { ActivationId = activation.Identity };
        return new(principal, job, stateSchema, state, deliveryKey, grant, delivery, run);
    }

    internal async Task<WorkflowStartResult> StartProducerAsync(RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key,
        string stateSchema, JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken cancellationToken) =>
        await this.TryStartProducerAsync(principal, job, key, stateSchema, state, deliveryKey, grant, new StartAudience.Receipt(),
            candidate: null, cancellationToken, candidateLoaded: false)
            ?? new WorkflowStartResult.Rejected(JobStartFailure.Conflict);

    internal async Task<WorkflowStartResult?> TryStartProducerAsync(RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key,
        string stateSchema, JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, StartAudience audience,
        WorkflowDeliveryDocument? candidate, CancellationToken cancellationToken, bool candidateLoaded = true)
    {
        if (this.PrepareRequest(principal, job, key, stateSchema, state, deliveryKey, grant) is not { } request)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        var identity = candidate?.Run ?? request.Proposed;
        switch (audience)
        {
            case StartAudience.Receipt:
                break;
            case StartAudience.Typed typed:
                if (principal != typed.Access.Principal)
                {
                    return new WorkflowStartResult.Rejected(JobStartFailure.NotFound);
                }

                if (!await typed.Access.CanConnectAsync(identity, job.Service, stateSchema, cancellationToken))
                {
                    if (!candidateLoaded && await this.ReadDeliveryAsync(principal, job, deliveryKey, cancellationToken) is { } existing && existing.Run != request.Proposed)
                    {
                        return null;
                    }

                    return new WorkflowStartResult.Rejected(JobStartFailure.NotFound);
                }

                break;
            default:
                return new WorkflowStartResult.Rejected(JobStartFailure.NotFound);
        }

        string scope = request.Proposed.Scope;
        var activation = activations.Current.Manifest;
        Guid id = WorkflowRunDocument.Key(request.Proposed);
        var origin = new WorkflowProducerOrigin(deliveryKey, stateSchema);

        if (audience is StartAudience.Receipt or StartAudience.Typed &&
            !candidateLoaded &&
            transactions.EmbeddedKernel is { IsReady: true } kernelService &&
            transactions.KernelPathEnabled &&
            (!transactions.RecordHistoryEnabled || transactions.ExplicitKernelEnabled) &&
            grant.Generation == 1)
        {
            int currentMode = grant.Scope is null
                ? 1
                : (string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal) ? 2 : 4);
            int observedModes = await kernelService.ObserveScopeModeAsync(key, currentMode, cancellationToken);
            bool needsDeliveryFence = (observedModes & ~currentMode) != 0 || currentMode == 4;

            Task<WorkflowStartResult?> RunKernelStartAsync() =>
                !DurableTracing.Source.HasListeners()
                    ? this.TryStartProducerOnKernelAsync(
                        kernelService,
                        request.Principal,
                        request.Job,
                        request.Proposed.Workflow,
                        request.StateSchema,
                        request.State,
                        request.DeliveryKey,
                        request.Grant,
                        id,
                        request.Proposed,
                        cancellationToken)
                    : DurableTracing.TraceWorkflowStartAsync(
                        key.Name,
                        key.Version,
                        grant.Generation,
                        request.Delivery,
                        () => this.TryStartProducerOnKernelAsync(
                            kernelService,
                            request.Principal,
                            request.Job,
                            request.Proposed.Workflow,
                            request.StateSchema,
                            request.State,
                            request.DeliveryKey,
                            request.Grant,
                            id,
                            request.Proposed,
                            cancellationToken));

            if (!needsDeliveryFence)
            {
                var kernelResult = await RunKernelStartAsync();
                if (kernelResult is not null)
                {
                    return kernelResult;
                }
            }
            else
            {
                bool skipKernelForExistingDocument = false;
                await KernelDeliveryFenceGate.WaitAsync(cancellationToken);
                try
                {
                    await using var fenceConn = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
                    await using var fenceTx = await fenceConn.BeginTransactionAsync(cancellationToken);
                    await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", fenceConn, fenceTx))
                    {
                        lockCmd.Parameters.AddWithValue($"workflow-delivery-{request.Delivery:N}");
                        await lockCmd.ExecuteNonQueryAsync(cancellationToken);
                    }

                    var existingDoc = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
                        fenceConn, fenceTx, transactions.DocumentStore.Options.DatabaseSchemaName, request.Delivery, cancellationToken);
                    if (existingDoc is not null)
                    {
                        kernelService.RecordDocumentScopeMode(key);
                        if (existingDoc.Run.Scope != scope || existingDoc.Run.Generation != grant.Generation)
                        {
                            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
                        }

                        if (audience is StartAudience.Typed)
                        {
                            return null;
                        }

                        skipKernelForExistingDocument = true;
                    }

                    if (!skipKernelForExistingDocument)
                    {
                        var existingByDelivery = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
                            transactions.DataSource,
                            fenceConn,
                            fenceTx,
                            transactions.DocumentStore.Options.DatabaseSchemaName,
                            principal.TenantId,
                            key.Name,
                            key.Version,
                            request.Delivery,
                            cancellationToken);
                        if (existingByDelivery is not null &&
                            !string.Equals(existingByDelivery.Scope, scope, StringComparison.Ordinal))
                        {
                            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
                        }

                        var kernelResult = await RunKernelStartAsync();
                        if (kernelResult is not null)
                        {
                            return kernelResult;
                        }
                    }
                }
                finally
                {
                    KernelDeliveryFenceGate.Release();
                }
            }
        }

        if (!candidateLoaded &&
            transactions.FastPathEnabled &&
            !transactions.RecordHistoryEnabled &&
            transactions.BatchDispatchAvailable &&
            transactions.StartBatch is { } startBatch &&
            grant.Generation == 1 &&
            (grant.Scope is null || string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal)) &&
            job.Service == activation.Service &&
            activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema))
        {
            bool freshOnly = audience is StartAudience.Typed;
            return await DurableTracing.TraceWorkflowStartAsync(
                key.Name,
                key.Version,
                grant.Generation,
                request.Delivery,
                () => startBatch.SubmitAsync(new ProducerStartBatchRequest(
                    this,
                    transactions,
                    principal,
                    job,
                    key,
                    stateSchema,
                    state,
                    deliveryKey,
                    grant,
                    request.Delivery,
                    scope,
                    activation,
                    request.Proposed,
                    id,
                    origin,
                    cancellationToken,
                    FreshOnly: freshOnly)));
        }

        AuthorizedStart authorized = audience is StartAudience.Receipt && !candidateLoaded
            ? new AuthorizedStart.DirectReceipt(request)
            : new AuthorizedStart.Observed(request, candidate);
        return await DurableTracing.TraceWorkflowStartAsync(key.Name, key.Version, grant.Generation, request.Delivery,
            () => transactions.ExecuteScopedAsync<WorkflowStartResult?>(ExecutionTransaction.Request, request.Delivery, null,
                new RecoveryScope(principal.TenantId, request.Proposed.Scope),
                (context, token) => this.StageProducerStartAsync(context, authorized, token), cancellationToken));
    }

    internal Task<WorkflowStartResult?> StageProducerStartFromBatchFallbackAsync(
        WorkflowTransactionContext context,
        ProducerStartBatchRequest req,
        CancellationToken token,
        bool allowFastScope = true)
    {
        var request = new AdmissionRequest(
            req.Principal,
            req.Job,
            req.StateSchema,
            req.State,
            req.DeliveryKey,
            req.Grant,
            req.Delivery,
            req.Run);
        AuthorizedStart authorized = req.FreshOnly
            ? new AuthorizedStart.Observed(request, Candidate: null)
            : new AuthorizedStart.DirectReceipt(request);
        return this.StageProducerStartAsync(context, authorized, token, allowFastScope);
    }

    internal async Task<(WorkflowStartResult Result, CallerTransactionCommit Commit)> StartProducerInCallerTransactionAsync(
        NpgsqlTransaction transaction, RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken cancellationToken)
    {
        if (this.PrepareRequest(principal, job, key, stateSchema, state, deliveryKey, grant) is not { } request)
        {
            return (new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest), CallerTransactionCommit.None);
        }

        if (!transactions.RecoveryEnabled &&
            transactions.EmbeddedKernel is { IsReady: true } kernelService &&
            transactions.KernelPathEnabled &&
            (!transactions.RecordHistoryEnabled || transactions.ExplicitKernelEnabled) &&
            grant.Generation == 1)
        {
            Guid runDocId = WorkflowRunDocument.Key(request.Proposed);
            var kernelCallerResult = await DurableTracing.TraceWorkflowStartAsync(
                key.Name,
                key.Version,
                grant.Generation,
                request.Delivery,
                () => this.TryStartProducerOnKernelInCallerTransactionAsync(
                    kernelService,
                    transaction,
                    request.Principal,
                    request.Job,
                    request.Proposed.Workflow,
                    request.StateSchema,
                    request.State,
                    request.DeliveryKey,
                    request.Grant,
                    request.Delivery,
                    runDocId,
                    request.Proposed,
                    cancellationToken));
            if (kernelCallerResult is { } stagedOnKernel)
            {
                return stagedOnKernel;
            }
        }

        var authorized = new AuthorizedStart.Staged(request);
        return await DurableTracing.TraceWorkflowStartAsync(key.Name, key.Version, grant.Generation, request.Delivery,
            () => transactions.ExecuteInCallerTransactionAsync<WorkflowStartResult>(ExecutionTransaction.Request, request.Delivery, transaction,
                async (context, token) => await this.StageProducerStartAsync(context, authorized, token)
                    ?? new WorkflowStartResult.Rejected(JobStartFailure.Conflict), cancellationToken));
    }

    /// <remarks>
    /// A start whose first visit is over its pending limit is refused with Full and leaves no run, visit or case: the
    /// savepoint undoes its SQL, and the staged documents and work are dropped, in this transaction or the caller's. The
    /// savepoint is taken before the generation advance, so a refused start also leaves the earlier generation active:
    /// its allocations keep their leases and open outcomes, and no supersession is committed without its notice.
    /// </remarks>
    private async Task<WorkflowStartResult?> StageProducerStartAsync(
        WorkflowTransactionContext context, AuthorizedStart authorized, CancellationToken token, bool allowFastScope = true)
    {
        var (principal, job, stateSchema, state, deliveryKey, grant, delivery, run) = authorized.Request;
        var key = run.Workflow;
        var scope = run.Scope;
        var id = WorkflowRunDocument.Key(run);
        var origin = new WorkflowProducerOrigin(deliveryKey, stateSchema);
        var activation = activations.Current.Manifest;
        bool allowFastNewScope = allowFastScope
            && transactions.FastPathEnabled
            && (authorized is not AuthorizedStart.Observed { Candidate: not null })
            && grant.Generation == 1
            && (grant.Scope is null || string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal))
            && job.Service == activation.Service
            && activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema);

        if (allowFastNewScope)
        {
            const string fastSavepoint = "bifrost_workflow_fast_start";
            await context.Transaction.SaveAsync(fastSavepoint, token);
            string docSchema = transactions.DocumentStore.Options.DatabaseSchemaName ?? string.Empty;
            const string fastSql = """
                WITH lock_delivery AS (
                    SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
                )
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                SELECT $2, $3, 1 FROM lock_delivery
                WHERE NOT EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_delivery_receipt
                    WHERE service_schema = $4 AND delivery_id = $5
                )
                ON CONFLICT (tenant, scope) DO NOTHING
                RETURNING clock_timestamp()
                """;
            await using var fastAcquire = new NpgsqlCommand(fastSql, context.Transaction.Connection, context.Transaction);
            fastAcquire.Parameters.AddWithValue($"workflow-delivery-{delivery:N}");
            fastAcquire.Parameters.AddWithValue(principal.TenantId);
            fastAcquire.Parameters.AddWithValue(scope);
            fastAcquire.Parameters.AddWithValue(docSchema);
            fastAcquire.Parameters.AddWithValue(delivery);

            if (await fastAcquire.ExecuteScalarAsync(token) is DateTime fastNowUtc)
            {
                var fastNow = new DateTimeOffset(fastNowUtc);
                context.RefuseOverloadedVisits = true;
                DispatchIntent? fastFirst;
                try
                {
                    context.Record(run, "WorkflowStarted", key.Name, fastNow, delivery);
                    fastFirst = await this.StartCoreAsync(
                        context,
                        id,
                        run,
                        state,
                        WorkflowActivationInputs.Capture(fastNow, grant.Facts),
                        principal.ActorId,
                        token,
                        origin,
                        new Allocation.GenerationAdvanceResult(true, []),
                        grant.WorkClass,
                        skipExistingRunCheck: true);
                }
                catch (WorkflowStartOverloadedException) when (!context.SharesStagedWork)
                {
                    await context.Transaction.RollbackAsync(fastSavepoint, token);
                    context.DiscardStagedWork();
                    return new WorkflowStartResult.Rejected(JobStartFailure.Full);
                }
                finally
                {
                    context.RefuseOverloadedVisits = false;
                }

                var fastReceipt = Receipt(run, job.Service, fastFirst?.InvocationId);
                await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
                    context,
                    new WorkflowDeliveryDocument(delivery, run, deliveryKey, stateSchema, job.Service)
                    {
                        InitialState = state.Clone(),
                        AdmissionVersion = 1,
                        AdmissionReceipt = fastReceipt,
                    },
                    token);
                await context.Transaction.ReleaseAsync(fastSavepoint, token);
                return new WorkflowStartResult.Accepted(fastReceipt, false);
            }

            await context.Transaction.ReleaseAsync(fastSavepoint, token);
        }
        else
        {
            await using var deliveryLock = new NpgsqlCommand("select pg_advisory_xact_lock(hashtextextended($1, 0))",
                context.Transaction.Connection, context.Transaction);
            deliveryLock.Parameters.AddWithValue($"workflow-delivery-{delivery:N}");
            await deliveryLock.ExecuteNonQueryAsync(token);
        }

        var saved = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(context, delivery, token);
        if (authorized is AuthorizedStart.Observed observed && !SameCandidate(saved, observed.Candidate))
        {
            return null;
        }

        if (saved is not null)
        {
            var prior = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(saved.Run), token);
            if (prior is null)
            {
                var kernelPrior = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                    transactions.DataSource,
                    context.Transaction.Connection!,
                    context.Transaction,
                    saved.Run.Tenant,
                    saved.Run.Workflow.Name,
                    saved.Run.Workflow.Version,
                    saved.Run.Scope,
                    token);
                if (kernelPrior is not null &&
                    string.Equals(kernelPrior.ServiceSchema, transactions.DocumentStore.Options.DatabaseSchemaName ?? string.Empty, StringComparison.Ordinal))
                {
                    prior = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelPrior) with
                    {
                        ProducerOrigin = origin,
                    };
                }
            }

            bool stateMatches = saved.InitialState is { ValueKind: not JsonValueKind.Undefined } savedInitial
                ? JsonElement.DeepEquals(savedInitial, state)
                : prior is not null && await WorkflowActivationStore.MatchesInitialStateAsync(context.Documents, prior, state, token);
            return saved.AdmissionVersion == 1 && saved.AdmissionReceipt is { } original &&
                original == Receipt(saved.Run, saved.Service, original.FirstInvocation) &&
                saved.Id == delivery && saved.DeliveryKey == deliveryKey && saved.StateSchema == stateSchema &&
                prior?.Run == saved.Run && prior.ProducerOrigin == origin && saved.Run.Tenant == principal.TenantId &&
                saved.Run.Workflow == key && saved.Run.Scope == scope && saved.Run.Generation == grant.Generation &&
                saved.Service == job.Service && stateMatches
                ? new WorkflowStartResult.Accepted(original, true)
                : new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        var existingKernelResult = await this.TryResolveExistingKernelProducerStartAsync(
            context, principal, job, key, stateSchema, state, deliveryKey, grant, scope, token);
        if (existingKernelResult is not null)
        {
            return existingKernelResult;
        }

        var existingKernelDelivery = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
            transactions.DataSource,
            context.Transaction.Connection!,
            context.Transaction,
            transactions.DocumentStore.Options.DatabaseSchemaName ?? string.Empty,
            principal.TenantId,
            key.Name,
            key.Version,
            delivery,
            token);
        if (existingKernelDelivery is not null)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        if (job.Service != activation.Service || !activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        const string savepoint = "bifrost_workflow_start";
        await context.Transaction.SaveAsync(savepoint, token);
        var generation = await allocator.AdvanceGenerationAsync(context.Transaction, principal.TenantId, scope, grant.Generation, token);
        var occupied = await context.Documents.LoadAsync<WorkflowRunDocument>(id, token);
        if (!generation.Active || occupied is not null)
        {
            await context.Transaction.ReleaseAsync(savepoint, token);
            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        if (grant.Generation > 1)
        {
            await EmbeddedWorkflowKernelStore.SupersedeKernelRunsInScopeAsync(
                transactions.DataSource,
                context.Transaction,
                principal.TenantId,
                scope,
                grant.Generation,
                transactions.DocumentStore.Options.DatabaseSchemaName ?? string.Empty,
                token);
        }

        await using var clock = new NpgsqlCommand("select clock_timestamp()", context.Transaction.Connection, context.Transaction);
        var now = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(token))!);
        var facts = grant.Facts;
        context.RefuseOverloadedVisits = true;
        DispatchIntent? first;
        try
        {
            context.Record(run, "WorkflowStarted", key.Name, now, delivery);
            first = await this.StartCoreAsync(context, id, run, state, WorkflowActivationInputs.Capture(now, facts),
                principal.ActorId, token, origin, generation, grant.WorkClass);
        }
        catch (WorkflowStartOverloadedException) when (!context.SharesStagedWork)
        {
            await context.Transaction.RollbackAsync(savepoint, token);
            context.DiscardStagedWork();
            return new WorkflowStartResult.Rejected(JobStartFailure.Full);
        }
        finally
        {
            context.RefuseOverloadedVisits = false;
        }

        await context.Transaction.ReleaseAsync(savepoint, token);
        var receipt = Receipt(run, job.Service, first?.InvocationId);
        await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
            context,
            new WorkflowDeliveryDocument(delivery, run, deliveryKey, stateSchema, job.Service)
            {
                InitialState = state.Clone(),
                AdmissionVersion = 1,
                AdmissionReceipt = receipt,
            },
            token);
        transactions.EmbeddedKernel?.RecordDocumentScopeMode(key);
        return new WorkflowStartResult.Accepted(receipt, false);
    }

    private static bool SameCandidate(WorkflowDeliveryDocument? left, WorkflowDeliveryDocument? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        if (left.Id != right.Id ||
            left.Run != right.Run ||
            !string.Equals(left.DeliveryKey, right.DeliveryKey, StringComparison.Ordinal) ||
            !string.Equals(left.StateSchema, right.StateSchema, StringComparison.Ordinal) ||
            !string.Equals(left.Service, right.Service, StringComparison.Ordinal) ||
            left.AdmissionVersion != right.AdmissionVersion ||
            left.AdmissionReceipt != right.AdmissionReceipt)
        {
            return false;
        }

        if (left.InitialState is { ValueKind: not JsonValueKind.Undefined } li &&
            right.InitialState is { ValueKind: not JsonValueKind.Undefined } ri)
        {
            return JsonElement.DeepEquals(li, ri);
        }

        return left.InitialState is not { ValueKind: not JsonValueKind.Undefined } &&
            right.InitialState is not { ValueKind: not JsonValueKind.Undefined };
    }

    private static WorkflowStartReceipt Receipt(WorkflowRunIdentity run, string service, Guid? firstInvocation) =>
        new(run.Tenant, run.Scope, run.Generation, service, run.Workflow.Name, run.Workflow.Version, run.GraphDigest, run.ActivationId!) { FirstInvocation = firstInvocation };
}
