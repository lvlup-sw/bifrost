using System.Text.Json;

using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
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
    private static readonly SemaphoreSlim KernelDeliveryFenceGate =
        new ProcessLifetime.Registration<SemaphoreSlim>(new SemaphoreSlim(8, 8)).Value;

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
        }

        var kernelRow = transaction is not null
            ? await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
                transactions.DataSource,
                transaction.Connection!,
                transaction,
                serviceSchema,
                principal.TenantId,
                key.Name,
                key.Version,
                deliveryId,
                cancellationToken)
            : await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdAsync(
                transactions.DataSource,
                serviceSchema,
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

        if (transactions.EmbeddedKernel is { } deferredKernel)
        {
            await deferredKernel.EnsureReadyAsync(cancellationToken);
        }

        if (transactions.EmbeddedKernel is not { IsReady: true } kernelService || !transactions.KernelPathEnabled)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        string scope = request.Proposed.Scope;
        var activation = activations.Current.Manifest;
        if (job.Service != activation.Service || !activations.Current.Coordinator.Workflows.Any((key, stateSchema), static (stateArg, flow) => flow.Key == stateArg.key && flow.StateSchema == stateArg.stateSchema))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        Guid id = WorkflowRunDocument.Key(request.Proposed);
        int currentMode = grant.Scope is null
            ? 1
            : (string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal) ? 2 : 4);
        int observedModes = await kernelService.ObserveScopeModeAsync(key, currentMode, cancellationToken);
        bool needsDeliveryFence = (observedModes & ~currentMode) != 0 || currentMode == 4 || candidateLoaded;

        if (!needsDeliveryFence)
        {
            var kernelResult = await this.RunKernelStartAsync(kernelService, request, id, cancellationToken);
            if (kernelResult is not null)
            {
                return kernelResult;
            }
        }

        await KernelDeliveryFenceGate.WaitAsync(cancellationToken);
        using var permit = new AsyncMutex.Lease(KernelDeliveryFenceGate);
        await using var fenceConnScope = await WorkflowConnectionScope.OpenAsync(transactions.DataSource, cancellationToken);
        var fenceConn = fenceConnScope.Connection;
        await using var fenceTx = await fenceConn.BeginTransactionAsync(cancellationToken);
        await EmbeddedWorkflowKernelStore.AcquireDeliveryLockAsync(fenceConn, fenceTx, request.Delivery, cancellationToken);

        var existingReceipt = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
            fenceConn, fenceTx, transactions.DocumentStore.Options.DatabaseSchemaName, request.Delivery, cancellationToken);
        if (existingReceipt is not null)
        {
            if (existingReceipt.Run.Scope != scope || existingReceipt.Run.Generation != grant.Generation)
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            if (audience is StartAudience.Typed && !SameCandidate(existingReceipt, candidate))
            {
                return null;
            }

            if (existingReceipt.InitialState is { ValueKind: not JsonValueKind.Undefined } savedInitial)
            {
                bool stateMatches = JsonElement.DeepEquals(savedInitial, state);
                return existingReceipt.AdmissionVersion == 1 &&
                    existingReceipt.AdmissionReceipt is { } original &&
                    original == Receipt(existingReceipt.Run, existingReceipt.Service, original.FirstInvocation) &&
                    existingReceipt.Id == request.Delivery &&
                    existingReceipt.DeliveryKey == deliveryKey &&
                    existingReceipt.StateSchema == stateSchema &&
                    existingReceipt.Run.Tenant == principal.TenantId &&
                    existingReceipt.Run.Workflow == key &&
                    existingReceipt.Run.Scope == scope &&
                    existingReceipt.Run.Generation == grant.Generation &&
                    existingReceipt.Service == job.Service &&
                    stateMatches
                    ? new WorkflowStartResult.Accepted(original, true)
                    : new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            var replay = await this.TryResolveExistingKernelProducerStartOnConnectionAsync(
                fenceConn, fenceTx, principal, job, key, stateSchema, state, deliveryKey, grant, scope, cancellationToken);
            return replay ?? new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        var existingKernel = await this.TryResolveExistingKernelProducerStartOnConnectionAsync(
            fenceConn, fenceTx, principal, job, key, stateSchema, state, deliveryKey, grant, scope, cancellationToken);
        if (existingKernel is not null)
        {
            return existingKernel;
        }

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
        if (existingByDelivery is not null)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        var fencedResult = await this.RunKernelStartAsync(kernelService, request, id, cancellationToken, fenceTx);
        if (fencedResult is not null)
        {
            return fencedResult;
        }

        return await this.TryResolveExistingKernelProducerStartOnConnectionAsync(
            fenceConn, fenceTx, principal, job, key, stateSchema, state, deliveryKey, grant, scope, cancellationToken)
            ?? new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
    }

    private Task<WorkflowStartResult?> RunKernelStartAsync(
        EmbeddedWorkflowKernelService kernelService, AdmissionRequest request, Guid id,
        CancellationToken cancellationToken, NpgsqlTransaction? existingTx = null)
    {
        if (!DurableTracing.Source.HasListeners())
        {
            return this.StartPreparedProducerAsync(kernelService, request, id, cancellationToken, existingTx);
        }

        var key = request.Proposed.Workflow;
        return DurableTracing.TraceWorkflowStartAsync(
            key.Name, key.Version, request.Grant.Generation, request.Delivery,
            (owner: this, kernelService, request, id, cancellationToken, existingTx),
            static args => args.owner.StartPreparedProducerAsync(
                args.kernelService, args.request, args.id, args.cancellationToken, args.existingTx));
    }

    private Task<WorkflowStartResult?> StartPreparedProducerAsync(
        EmbeddedWorkflowKernelService kernelService, AdmissionRequest request, Guid id,
        CancellationToken cancellationToken, NpgsqlTransaction? existingTx) =>
        this.TryStartProducerOnKernelAsync(kernelService, request.Principal, request.Job, request.Proposed.Workflow,
            request.StateSchema, request.State, request.DeliveryKey, request.Grant, id, request.Proposed, cancellationToken, existingTx);

    internal async Task<(WorkflowStartResult Result, CallerTransactionCommit Commit)> StartProducerInCallerTransactionAsync(
        NpgsqlTransaction transaction, RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken cancellationToken)
    {
        if (this.PrepareRequest(principal, job, key, stateSchema, state, deliveryKey, grant) is not { } request)
        {
            return (new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest), CallerTransactionCommit.None);
        }

        if (transactions.EmbeddedKernel is { } deferredKernel)
        {
            await deferredKernel.EnsureReadyAsync(cancellationToken);
        }

        if (transactions.EmbeddedKernel is not { IsReady: true } kernelService || !transactions.KernelPathEnabled)
        {
            return (new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest), CallerTransactionCommit.None);
        }

        Guid runDocId = WorkflowRunDocument.Key(request.Proposed);
        var kernelCallerResult = await DurableTracing.TraceWorkflowStartAsync(
            key.Name,
            key.Version,
            grant.Generation,
            request.Delivery,
            (owner: this, kernelService, transaction, request, runDocId, cancellationToken),
            static args => args.owner.TryStartProducerOnKernelInCallerTransactionAsync(
                args.kernelService,
                args.transaction,
                args.request.Principal,
                args.request.Job,
                args.request.Proposed.Workflow,
                args.request.StateSchema,
                args.request.State,
                args.request.DeliveryKey,
                args.request.Grant,
                args.request.Delivery,
                args.runDocId,
                args.request.Proposed,
                args.cancellationToken));
        return kernelCallerResult ?? (new WorkflowStartResult.Rejected(JobStartFailure.Conflict), CallerTransactionCommit.None);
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
        new(
            run.Tenant,
            run.Scope,
            run.Generation,
            service,
            run.Workflow.Name,
            run.Workflow.Version,
            run.GraphDigest,
            run.ActivationId ?? throw new InvalidOperationException("Admitted workflow run requires an activation ID."))
        { FirstInvocation = firstInvocation };
}
