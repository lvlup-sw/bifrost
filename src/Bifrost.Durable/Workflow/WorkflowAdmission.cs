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

        var kernelSnapshot = EmbeddedWorkflowKernelStore.ToRunSnapshot(kernelRow);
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

        string scope = request.Proposed.Scope;
        Guid id = DurableWorkflowRunReader.Key(request.Proposed);
        if (transactions.EmbeddedKernel is not { IsReady: true } kernelService || !transactions.KernelPathEnabled)
        {
            throw new InvalidOperationException("A ready kernel is required for workflow admission.");
        }

        if (kernelService.ManualDispatch && !transactions.RecoveryEnabled)
        {
            await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await EmbeddedWorkflowKernelStore.LockDeliveryAsync(transaction, request.Delivery, cancellationToken);
            var saved = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
                connection, transaction, transactions.DocumentStore.SchemaName, request.Delivery, cancellationToken);
            if (audience is StartAudience.Typed && !SameCandidate(saved, candidate))
            {
                return null;
            }

            var staged = await this.StartProducerInCallerTransactionAsync(
                transaction, principal, job, key, stateSchema, state, deliveryKey, grant, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            await staged.Commit.AfterCommitAsync();
            return staged.Result;
        }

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

        if (!needsDeliveryFence && !candidateLoaded && await RunKernelStartAsync() is { } created)
        {
            return created;
        }

        await KernelDeliveryFenceGate.WaitAsync(cancellationToken);
        try
        {
            await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await EmbeddedWorkflowKernelStore.LockDeliveryAsync(transaction, request.Delivery, cancellationToken);
            var schema = transactions.DocumentStore.Options.DatabaseSchemaName;
            var saved = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
                connection, transaction, schema, request.Delivery, cancellationToken);
            if (candidateLoaded && !SameCandidate(saved, candidate))
            {
                return null;
            }

            if (saved is not null && !candidateLoaded && audience is StartAudience.Typed)
            {
                return null;
            }

            if (saved is not null &&
                (saved.Id != request.Delivery || saved.Run.Scope != scope || saved.Run.Generation != grant.Generation ||
                 saved.Run.Tenant != principal.TenantId || saved.Run.Workflow != key || saved.StateSchema != stateSchema ||
                 saved.Service != job.Service || saved.DeliveryKey != deliveryKey || saved.AdmissionVersion != 1 ||
                 saved.AdmissionReceipt is not { } receipt || receipt != Receipt(saved.Run, saved.Service, receipt.FirstInvocation) ||
                 (saved.InitialState is { ValueKind: not JsonValueKind.Undefined } initial && !JsonElement.DeepEquals(initial, state))))
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            var prior = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
                transactions.DataSource, connection, transaction, schema, principal.TenantId, key.Name, key.Version, request.Delivery, cancellationToken);
            if (prior is not null && (prior.Generation != grant.Generation || prior.Scope != scope))
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            if (prior is null && saved is null && (needsDeliveryFence || candidateLoaded) &&
                await RunKernelStartAsync() is { } inserted)
            {
                return inserted;
            }

            return await this.TryResolveExistingKernelProducerStartOnConnectionAsync(
                connection, transaction, principal, job, key, stateSchema, state, deliveryKey, grant, scope, cancellationToken)
                ?? new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }
        finally
        {
            KernelDeliveryFenceGate.Release();
        }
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
            transactions.KernelPathEnabled)
        {
            Guid runDocId = DurableWorkflowRunReader.Key(request.Proposed);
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

        if (transactions.RecoveryEnabled)
        {
            throw new InvalidOperationException("A host protected by an independent recovery session cannot write workflow state in a caller-owned transaction.");
        }

        throw new InvalidOperationException("A ready kernel is required for workflow admission.");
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
