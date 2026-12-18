using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>The application validates normalized state and grants each authenticated workflow delivery, including replay.</summary>
public interface IDurableWorkflowStartPolicy
{
    ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken);
}

/// <summary>Application-authorized lineage and recorded facts supplied to deterministic bindings.</summary>
public sealed record DurableWorkflowStartGrant(JobStartAccess Access, JsonElement Facts = default, string? Scope = null, long Generation = 1)
{
    /// <summary>The caller's work class, carried by every visit of the run and its child runs.</summary>
    /// <remarks>Leave it unset to keep each route's configured class.</remarks>
    public WorkflowWorkClass? WorkClass { get; init; }
}

/// <summary>Retains the original delivery address across graph, policy and generation changes.</summary>
public sealed record WorkflowDeliveryDocument(Guid Id, WorkflowRunIdentity Run, string DeliveryKey, string StateSchema, string Service)
{
    /// <summary>The immutable initial state payload captured with this producer delivery.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public JsonElement? InitialState { get; init; }

    /// <summary>Zero denotes a legacy delivery without immutable admission evidence.</summary>
    public int AdmissionVersion { get; init; }

    /// <summary>The original receipt, including an explicitly absent initial dispatch.</summary>
    public WorkflowStartReceipt? AdmissionReceipt { get; init; }
}

/// <summary>Immutable producer identity recorded beside the first transition.</summary>
public sealed record WorkflowProducerOrigin(string DeliveryKey, string StateSchema);

/// <summary>The immutable receipt and initial state of a previously committed producer delivery.</summary>
/// <typeparam name="TState">The workflow state type.</typeparam>
/// <param name="Receipt">The original admission receipt.</param>
/// <param name="InitialState">The initial workflow state captured when the delivery was admitted.</param>
public sealed record DurableWorkflowDeliveryRecord<TState>(WorkflowStartReceipt Receipt, TState InitialState);

/// <summary>Binds typed workflow starts to a trusted application identity and its JSON metadata.</summary>
public sealed class DurableWorkflowClient(DurableCoordinator coordinator, IDurableWorkflowStartPolicy policy,
    RemoteJobPrincipal principal, JsonSerializerOptions serializers) : IWorkflowClient
{
    /// <inheritdoc />
    public ValueTask<WorkflowStartResult> StartWorkflowAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default) =>
        this.StartAuthorizedAsync(workflow, initialState, deliveryKey, new StartAudience.Receipt(), serializers, cancellationToken);

    internal async ValueTask<WorkflowStartResult> StartAuthorizedAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, StartAudience audience, JsonSerializerOptions snapshotOptions, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(workflow);

        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Unauthenticated);
        }

        if (!ReferenceEquals(snapshotOptions, serializers))
        {
            _ = DurableSerializerContracts.Reader<TState>(snapshotOptions);
        }

        var state = JsonSerializer.SerializeToElement(initialState, DurableSerializerContracts.Reader<TState>(serializers));
        var job = new JobKeyV1(workflow.Service, workflow.Workflow, workflow.Version);
        if (!IsValidJobStartKey(job, deliveryKey))
        {
            try
            {
                _ = WireJson.Serialize(new JobStartKeyV1(1, job, deliveryKey));
            }
            catch (JsonException)
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
            }
        }

        var key = new VersionedKey(workflow.Workflow, workflow.Version);
        for (var attempt = 0; attempt < 3; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bool loadCandidate = attempt > 0;
            var candidate = loadCandidate
                ? await coordinator.ReadDeliveryAsync(principal, job, deliveryKey, cancellationToken)
                : null;
            var grant = await policy.AuthorizeAsync(principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken);
            if (grant.Access != JobStartAccess.Allowed)
            {
                return new WorkflowStartResult.Rejected(grant.Access == JobStartAccess.Forbidden ? JobStartFailure.Forbidden : JobStartFailure.NotFound);
            }

            var result = await coordinator.TryStartProducerAsync(
                principal,
                job,
                key,
                workflow.StateSchema,
                state,
                deliveryKey,
                grant,
                audience,
                candidate,
                cancellationToken,
                candidateLoaded: loadCandidate);
            if (result is not null)
            {
                return result;
            }
        }

        return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
    }

    /// <summary>
    /// Authorizes and stages a durable workflow start (or idempotent replay lookup) inside an open PostgreSQL
    /// <see cref="NpgsqlTransaction"/> owned by the caller, without committing or disposing that transaction.
    /// </summary>
    /// <typeparam name="TState">The workflow state type.</typeparam>
    /// <param name="workflow">The compiled workflow handle.</param>
    /// <param name="initialState">The initial workflow state value.</param>
    /// <param name="deliveryKey">The producer delivery key.</param>
    /// <param name="transaction">The caller's open read-committed <see cref="NpgsqlTransaction"/> on the durable database.</param>
    /// <param name="cancellationToken">Cancels operations prior to the caller's commit.</param>
    /// <returns>The workflow start result together with a post-commit wake callback.</returns>
    public async ValueTask<(WorkflowStartResult Result, CallerTransactionCommit Commit)> StartWorkflowAsync<TState>(
        WorkflowHandle<TState> workflow,
        TState initialState,
        string deliveryKey,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(transaction);
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return (new WorkflowStartResult.Rejected(JobStartFailure.Unauthenticated), CallerTransactionCommit.None);
        }

        var state = JsonSerializer.SerializeToElement(initialState, DurableSerializerContracts.Reader<TState>(serializers));
        var job = new JobKeyV1(workflow.Service, workflow.Workflow, workflow.Version);
        if (!IsValidJobStartKey(job, deliveryKey))
        {
            try
            {
                _ = WireJson.Serialize(new JobStartKeyV1(1, job, deliveryKey));
            }
            catch (JsonException)
            {
                return (new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest), CallerTransactionCommit.None);
            }
        }

        var key = new VersionedKey(workflow.Workflow, workflow.Version);
        coordinator.ValidateStartTransaction(transaction);
        var grant = policy is ITransactionalWorkflowStartPolicy bound
            ? await bound.AuthorizeInTransactionAsync(transaction, principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken)
            : await policy.AuthorizeAsync(principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken);
        if (grant.Access != JobStartAccess.Allowed)
        {
            var failure = grant.Access == JobStartAccess.Forbidden ? JobStartFailure.Forbidden : JobStartFailure.NotFound;
            return (new WorkflowStartResult.Rejected(failure), CallerTransactionCommit.None);
        }

        return await coordinator.StartProducerInCallerTransactionAsync(
            transaction, principal, job, key, workflow.StateSchema, state, deliveryKey, grant, cancellationToken);
    }

    /// <summary>
    /// Reads the immutable receipt and initial state of a previously committed producer delivery for the authenticated tenant,
    /// covering delivery-backed, run-inline, separate-seed and kernel-backed storage without direct document access.
    /// </summary>
    public async ValueTask<DurableWorkflowDeliveryRecord<TState>?> ReadDeliveryAsync<TState>(
        WorkflowHandle<TState> workflow,
        string deliveryKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return null;
        }

        var job = new JobKeyV1(workflow.Service, workflow.Workflow, workflow.Version);
        if (!IsValidJobStartKey(job, deliveryKey))
        {
            return null;
        }

        var reader = DurableSerializerContracts.Reader<TState>(serializers);
        var key = new VersionedKey(workflow.Workflow, workflow.Version);
        var found = await coordinator.ReadDeliveryInitialStateAsync(
            principal, job, key, workflow.StateSchema, deliveryKey, transaction: null, cancellationToken);
        if (found is not var (receipt, initialJson))
        {
            return null;
        }

        var state = DeserializeDeliveryState(initialJson, reader);
        return new DurableWorkflowDeliveryRecord<TState>(receipt, state);
    }

    /// <summary>
    /// Reads the immutable receipt and initial state of a previously committed producer delivery inside the caller's open
    /// PostgreSQL <see cref="NpgsqlTransaction"/> without committing or disposing that transaction.
    /// </summary>
    public async ValueTask<DurableWorkflowDeliveryRecord<TState>?> ReadDeliveryAsync<TState>(
        WorkflowHandle<TState> workflow,
        string deliveryKey,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(transaction);
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return null;
        }

        var job = new JobKeyV1(workflow.Service, workflow.Workflow, workflow.Version);
        if (!IsValidJobStartKey(job, deliveryKey))
        {
            return null;
        }

        coordinator.ValidateStartTransaction(transaction);
        var reader = DurableSerializerContracts.Reader<TState>(serializers);
        var key = new VersionedKey(workflow.Workflow, workflow.Version);
        var found = await coordinator.ReadDeliveryInitialStateAsync(
            principal, job, key, workflow.StateSchema, deliveryKey, transaction, cancellationToken);
        if (found is not var (receipt, initialJson))
        {
            return null;
        }

        var state = DeserializeDeliveryState(initialJson, reader);
        return new DurableWorkflowDeliveryRecord<TState>(receipt, state);
    }

    /// <summary>
    /// Deserializes the stored initial state previously serialized by <c>StartWorkflowAsync</c> with the same
    /// <see cref="System.Text.Json.Serialization.Metadata.JsonTypeInfo{T}"/>; nullable <typeparamref name="TState"/> values
    /// round-trip as null while non-nullable values are guaranteed non-null by the admission serializer contract.
    /// </summary>
    private static TState DeserializeDeliveryState<TState>(
        JsonElement initialJson,
        System.Text.Json.Serialization.Metadata.JsonTypeInfo<TState> reader) =>
        initialJson.Deserialize(reader)!;

    /// <summary>Serializes and delivers an authenticated typed external signal to a target workflow run within the caller's tenant.</summary>
    public async ValueTask<DurableSignalDeliveryResult> SendSignalAsync<TPayload>(
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        TPayload payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.Name, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.PayloadSchema, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.DeliveryKey, nameof(signal));
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            throw new UnauthorizedAccessException("Signal delivery requires an authenticated principal with tenant and actor identities.");
        }

        if (!StringComparer.Ordinal.Equals(principal.TenantId, run.Tenant))
        {
            throw new UnauthorizedAccessException("Signal delivery cannot cross tenant boundaries.");
        }

        var payloadJson = JsonSerializer.SerializeToElement(payload, DurableSerializerContracts.Reader<TPayload>(serializers));
        return await coordinator.DeliverSignalAsync(run, signal, payloadJson, principal.ActorId, cancellationToken);
    }

    internal async ValueTask<(DurableSignalDeliveryResult Result, CallerTransactionCommit Commit)> SendSignalAsync<TPayload>(
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        TPayload payload,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.Name, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.PayloadSchema, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.DeliveryKey, nameof(signal));
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            throw new UnauthorizedAccessException("Signal delivery requires an authenticated principal with tenant and actor identities.");
        }

        if (!StringComparer.Ordinal.Equals(principal.TenantId, run.Tenant))
        {
            throw new UnauthorizedAccessException("Signal delivery cannot cross tenant boundaries.");
        }

        var payloadJson = JsonSerializer.SerializeToElement(payload, DurableSerializerContracts.Reader<TPayload>(serializers));
        return await coordinator.DeliverSignalInCallerTransactionAsync(
            transaction, run, signal, payloadJson, principal.ActorId, cancellationToken);
    }

    private static bool IsValidJobStartKey(JobKeyV1 job, string? deliveryKey) =>
        job.Version is >= 1L and <= 9_007_199_254_740_991L &&
        IsValidWireIdentifier(job.Service) &&
        IsValidWireIdentifier(job.Job) &&
        IsValidWireIdentifier(deliveryKey);

    private static bool IsValidWireIdentifier(string? value)
    {
        if (string.IsNullOrEmpty(value) || value.Length > 128 || !char.IsAsciiLetterOrDigit(value[0]))
        {
            return false;
        }

        for (int i = 1; i < value.Length; i++)
        {
            char c = value[i];
            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or ':' or '-'))
            {
                return false;
            }
        }

        return true;
    }
}
