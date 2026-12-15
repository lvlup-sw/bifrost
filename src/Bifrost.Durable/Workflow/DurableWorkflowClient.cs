using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Npgsql;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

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
}

/// <summary>Immutable producer identity recorded beside the first transition.</summary>
public sealed record WorkflowProducerOrigin(string DeliveryKey, string StateSchema);

/// <summary>Binds typed workflow starts to a trusted application identity and its JSON metadata.</summary>
public sealed class DurableWorkflowClient(DurableCoordinator coordinator, IDurableWorkflowStartPolicy policy,
    RemoteJobPrincipal principal, JsonSerializerOptions serializers) : IWorkflowClient
{
    /// <inheritdoc />
    public ValueTask<WorkflowStartResult> StartWorkflowAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default) =>
        this.StartAuthorizedAsync(workflow, initialState, deliveryKey, null, cancellationToken);

    internal async ValueTask<WorkflowStartResult> StartAuthorizedAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, WorkflowRunAccess? access, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(workflow);

        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Unauthenticated);
        }

        var state = JsonSerializer.SerializeToElement(initialState, serializers);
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
        var grant = await policy.AuthorizeAsync(principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken);
        if (grant.Access != JobStartAccess.Allowed)
        {
            return new WorkflowStartResult.Rejected(grant.Access == JobStartAccess.Forbidden ? JobStartFailure.Forbidden : JobStartFailure.NotFound);
        }

        if (grant.Generation < 1 || grant.Facts.ValueKind == JsonValueKind.Undefined || grant.Scope is { Length: 0 } ||
            (grant.WorkClass is { } workClass && !Enum.IsDefined(workClass)))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        if (access is not null && principal != access.Principal)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.NotFound);
        }

        return await coordinator.StartProducerAsync(principal, job, key, workflow.StateSchema, state, deliveryKey, grant, cancellationToken, access);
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

        var state = JsonSerializer.SerializeToElement(initialState, serializers);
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
        var grant = await policy.AuthorizeAsync(principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken);
        if (grant.Access != JobStartAccess.Allowed)
        {
            var failure = grant.Access == JobStartAccess.Forbidden ? JobStartFailure.Forbidden : JobStartFailure.NotFound;
            return (new WorkflowStartResult.Rejected(failure), CallerTransactionCommit.None);
        }

        if (grant.Generation < 1 || grant.Facts.ValueKind == JsonValueKind.Undefined || grant.Scope is { Length: 0 } ||
            (grant.WorkClass is { } workClass && !Enum.IsDefined(workClass)))
        {
            return (new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest), CallerTransactionCommit.None);
        }

        return await coordinator.StartProducerInCallerTransactionAsync(
            transaction, principal, job, key, workflow.StateSchema, state, deliveryKey, grant, cancellationToken);
    }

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

        var payloadJson = JsonSerializer.SerializeToElement(payload, serializers);
        return await coordinator.DeliverSignalAsync(run, signal, payloadJson, principal.ActorId, cancellationToken);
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

public sealed partial class DurableCoordinator
{
    internal Task<WorkflowStartResult> StartProducerAsync(RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken cancellationToken, WorkflowRunAccess? access = null)
    {
        var delivery = DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey);
        var scope = grant.Scope ?? $"workflow-start-{delivery:N}";
        if (scope.StartsWith(ChildScopePrefix, StringComparison.Ordinal) || scope.StartsWith("standalone-", StringComparison.Ordinal))
        {
            return Task.FromResult<WorkflowStartResult>(new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest));
        }

        var activation = activations.Current.Manifest;
        var run = new WorkflowRunIdentity(principal.TenantId, scope, grant.Generation, key, activation.GraphDigest) { ActivationId = activation.Identity };
        var id = WorkflowRunDocument.Key(run);
        var origin = new WorkflowProducerOrigin(deliveryKey, stateSchema);
        if (access is null &&
            transactions.EmbeddedKernel is { IsReady: true } kernelService &&
            transactions.FastPathEnabled &&
            !transactions.RecordHistoryEnabled &&
            grant.Generation == 1 &&
            (grant.Scope is null || string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal)))
        {
            if (!DurableTracing.Source.HasListeners())
            {
                return this.StartProducerOnKernelOrFallbackAsync(
                    kernelService,
                    principal,
                    job,
                    key,
                    stateSchema,
                    state,
                    deliveryKey,
                    grant,
                    delivery,
                    scope,
                    activation,
                    run,
                    id,
                    origin,
                    cancellationToken);
            }

            return DurableTracing.TraceWorkflowStartAsync(
                key.Name,
                key.Version,
                grant.Generation,
                delivery,
                () => this.StartProducerOnKernelOrFallbackAsync(
                    kernelService,
                    principal,
                    job,
                    key,
                    stateSchema,
                    state,
                    deliveryKey,
                    grant,
                    delivery,
                    scope,
                    activation,
                    run,
                    id,
                    origin,
                    cancellationToken));
        }

        if (access is null &&
            transactions.FastPathEnabled &&
            !transactions.RecordHistoryEnabled &&
            transactions.BatchDispatchAvailable &&
            transactions.StartBatch is { } startBatch &&
            grant.Generation == 1 &&
            (grant.Scope is null || string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal)) &&
            job.Service == activation.Service &&
            activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema))
        {
            return DurableTracing.TraceWorkflowStartAsync(
                key.Name,
                key.Version,
                grant.Generation,
                delivery,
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
                    delivery,
                    scope,
                    activation,
                    run,
                    id,
                    origin,
                    cancellationToken)));
        }

        return DurableTracing.TraceWorkflowStartAsync(
            key.Name,
            key.Version,
            grant.Generation,
            delivery,
            () => transactions.ExecuteScopedAsync<WorkflowStartResult>(ExecutionTransaction.Request, delivery, null,
                new RecoveryScope(principal.TenantId, scope),
                (context, token) => this.StageProducerStartAsync(context, principal, job, key, stateSchema, state, deliveryKey, grant, delivery, scope, activation, run, id, origin, token, access),
                cancellationToken));
    }

    private async Task<WorkflowStartResult> StartProducerOnKernelOrFallbackAsync(
        EmbeddedWorkflowKernelService kernelService,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        JsonElement state,
        string deliveryKey,
        DurableWorkflowStartGrant grant,
        Guid delivery,
        string scope,
        ActivationManifest activation,
        WorkflowRunIdentity run,
        Guid id,
        WorkflowProducerOrigin origin,
        CancellationToken cancellationToken)
    {
        var kernelResult = await this.TryStartProducerOnKernelAsync(
            kernelService,
            principal,
            job,
            key,
            stateSchema,
            state,
            deliveryKey,
            grant,
            id,
            run,
            cancellationToken);
        if (kernelResult is not null)
        {
            return kernelResult;
        }

        return await transactions.ExecuteScopedAsync<WorkflowStartResult>(
            ExecutionTransaction.Request,
            delivery,
            null,
            new RecoveryScope(principal.TenantId, scope),
            (context, token) => this.StageProducerStartAsync(
                context,
                principal,
                job,
                key,
                stateSchema,
                state,
                deliveryKey,
                grant,
                delivery,
                scope,
                activation,
                run,
                id,
                origin,
                token),
            cancellationToken);
    }

    internal Task<(WorkflowStartResult Result, CallerTransactionCommit Commit)> StartProducerInCallerTransactionAsync(
        NpgsqlTransaction transaction, RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken cancellationToken)
    {
        var delivery = DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey);
        var scope = grant.Scope ?? $"workflow-start-{delivery:N}";
        if (scope.StartsWith(ChildScopePrefix, StringComparison.Ordinal) || scope.StartsWith("standalone-", StringComparison.Ordinal))
        {
            return Task.FromResult((
                (WorkflowStartResult)new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest),
                CallerTransactionCommit.None));
        }

        var activation = activations.Current.Manifest;
        var run = new WorkflowRunIdentity(principal.TenantId, scope, grant.Generation, key, activation.GraphDigest) { ActivationId = activation.Identity };
        var id = WorkflowRunDocument.Key(run);
        var origin = new WorkflowProducerOrigin(deliveryKey, stateSchema);
        return DurableTracing.TraceWorkflowStartAsync(
            key.Name,
            key.Version,
            grant.Generation,
            delivery,
            () => transactions.ExecuteInCallerTransactionAsync<WorkflowStartResult>(ExecutionTransaction.Request, delivery, transaction,
                (context, token) => this.StageProducerStartAsync(context, principal, job, key, stateSchema, state, deliveryKey, grant, delivery, scope, activation, run, id, origin, token),
                cancellationToken));
    }

    // A start whose first visit is over its pending limit is refused with Full and leaves no run, visit or case: the
    // savepoint undoes its SQL, and the staged documents and work are dropped, in this transaction or the caller's. The
    // savepoint is taken before the generation advance, so a refused start also leaves the earlier generation active:
    // its allocations keep their leases and open outcomes, and no supersession is committed without its notice.
    private const string FastAcquireNewProducerScopeSql = """
        WITH lock_delivery AS (
            SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
        )
        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
        SELECT $2, $3, 1 FROM lock_delivery
        ON CONFLICT (tenant, scope) DO NOTHING
        RETURNING clock_timestamp()
        """;

    private async Task<WorkflowStartResult> StageProducerStartAsync(
        WorkflowTransactionContext context, RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, Guid delivery, string scope,
        ActivationManifest activation, WorkflowRunIdentity run, Guid id, WorkflowProducerOrigin origin, CancellationToken token, WorkflowRunAccess? access = null)
    {
        bool canUseFastNewScope = access is null
            && transactions.FastPathEnabled
            && grant.Generation == 1
            && (grant.Scope is null || string.Equals(grant.Scope, deliveryKey, StringComparison.Ordinal))
            && job.Service == activation.Service
            && activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema);

        if (canUseFastNewScope)
        {
            const string fastSavepoint = "bifrost_workflow_fast_start";
            await context.Transaction.SaveAsync(fastSavepoint, token);
            await using var fastAcquire = new NpgsqlCommand(FastAcquireNewProducerScopeSql, context.Transaction.Connection, context.Transaction);
            fastAcquire.Parameters.AddWithValue($"workflow-delivery-{delivery:N}");
            fastAcquire.Parameters.AddWithValue(principal.TenantId);
            fastAcquire.Parameters.AddWithValue(scope);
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

                await context.Transaction.ReleaseAsync(fastSavepoint, token);
                context.Documents.Insert(new WorkflowDeliveryDocument(delivery, run, deliveryKey, stateSchema, job.Service)
                {
                    InitialState = state.Clone(),
                });
                return new WorkflowStartResult.Accepted(Receipt(run, job.Service, fastFirst?.InvocationId), false);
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

        var saved = await context.Documents.LoadAsync<WorkflowDeliveryDocument>(delivery, token);
        if (access is not null && !await access.CanConnectAsync(saved?.Run ?? run, job.Service, stateSchema, token))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.NotFound);
        }

        if (saved is not null)
        {
            var prior = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(saved.Run), token);
            bool stateMatches = saved.InitialState is { ValueKind: not JsonValueKind.Undefined } savedInitial
                ? JsonElement.DeepEquals(savedInitial, state)
                : prior is not null && await WorkflowActivationStore.MatchesInitialStateAsync(context.Documents, prior, state, token);
            return prior?.ProducerOrigin == origin && saved.Run.Tenant == principal.TenantId && saved.Run.Workflow == key &&
                saved.Run.Scope == scope && saved.Run.Generation == grant.Generation &&
                saved.Service == job.Service &&
                stateMatches
                ? new WorkflowStartResult.Accepted(Receipt(saved.Run, saved.Service, prior.FirstInvocation), true)
                : new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        var existingKernelResult = await this.TryResolveExistingKernelProducerStartAsync(
            context, principal, job, key, stateSchema, state, deliveryKey, grant, scope, token);
        if (existingKernelResult is not null)
        {
            return existingKernelResult;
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
                transactions.DocumentStore.Options.DatabaseSchemaName,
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
        context.Documents.Insert(new WorkflowDeliveryDocument(delivery, run, deliveryKey, stateSchema, job.Service)
        {
            InitialState = state.Clone(),
        });
        return new WorkflowStartResult.Accepted(Receipt(run, job.Service, first?.InvocationId), false);
    }

    private static WorkflowStartReceipt Receipt(WorkflowRunIdentity run, string service, Guid? firstInvocation) =>
        new(run.Tenant, run.Scope, run.Generation, service, run.Workflow.Name, run.Workflow.Version, run.GraphDigest, run.ActivationId!) { FirstInvocation = firstInvocation };
}
