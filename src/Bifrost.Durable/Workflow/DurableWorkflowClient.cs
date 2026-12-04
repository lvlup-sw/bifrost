using System.Text.Json;

using Bifrost.Contracts;
using Npgsql;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>The application validates normalized state and grants each authenticated workflow delivery, including replay.</summary>
public interface IDurableWorkflowStartPolicy
{
    ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken);
}

/// <summary>Application-authorized lineage and recorded facts supplied to deterministic bindings.</summary>
public sealed record DurableWorkflowStartGrant(JobStartAccess Access, JsonElement Facts = default, string? Scope = null, long Generation = 1);

/// <summary>Retains the original delivery address across graph, policy and generation changes.</summary>
public sealed record WorkflowDeliveryDocument(Guid Id, WorkflowRunIdentity Run, string DeliveryKey, string StateSchema, string Service);

/// <summary>Immutable producer identity recorded beside the first transition.</summary>
public sealed record WorkflowProducerOrigin(string DeliveryKey, string StateSchema);

/// <summary>Binds typed workflow starts to a trusted application identity and its JSON metadata.</summary>
public sealed class DurableWorkflowClient(DurableCoordinator coordinator, IDurableWorkflowStartPolicy policy,
    RemoteJobPrincipal principal, JsonSerializerOptions serializers) : IWorkflowClient
{
    /// <inheritdoc />
    public async ValueTask<WorkflowStartResult> StartWorkflowAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Unauthenticated);
        }

        var state = JsonSerializer.SerializeToElement(initialState, serializers);
        var job = new JobKeyV1(workflow.Service, workflow.Workflow, workflow.Version);
        try
        {
            _ = WireJson.Serialize(new JobStartKeyV1(1, job, deliveryKey));
        }
        catch (JsonException)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        var key = new VersionedKey(workflow.Workflow, workflow.Version);
        var grant = await policy.AuthorizeAsync(principal, workflow.Service, key, workflow.StateSchema, state, deliveryKey, cancellationToken)
            .ConfigureAwait(false);
        if (grant.Access != JobStartAccess.Allowed)
        {
            return new WorkflowStartResult.Rejected(grant.Access == JobStartAccess.Forbidden ? JobStartFailure.Forbidden : JobStartFailure.NotFound);
        }

        if (grant.Generation < 1 || grant.Facts.ValueKind == JsonValueKind.Undefined || grant.Scope is { Length: 0 })
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        return await coordinator.StartProducerAsync(principal, job, key, workflow.StateSchema, state, deliveryKey, grant, cancellationToken).ConfigureAwait(false);
    }
}

public sealed partial class DurableCoordinator
{
    internal Task<WorkflowStartResult> StartProducerAsync(RemoteJobPrincipal principal, JobKeyV1 job, VersionedKey key, string stateSchema,
        JsonElement state, string deliveryKey, DurableWorkflowStartGrant grant, CancellationToken ct)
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
        return transactions.ExecuteScopedAsync<WorkflowStartResult>(ExecutionTransaction.Request, delivery, null,
            new RecoveryScope(principal.TenantId, scope), async (context, token) =>
            {
                await using var deliveryLock = new NpgsqlCommand("select pg_advisory_xact_lock(hashtextextended($1, 0))",
                    context.Transaction.Connection, context.Transaction);
                deliveryLock.Parameters.AddWithValue($"workflow-delivery-{delivery:N}");
                await deliveryLock.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                var saved = await context.Documents.LoadAsync<WorkflowDeliveryDocument>(delivery, token).ConfigureAwait(false);
                if (saved is not null)
                {
                    var prior = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(saved.Run), token).ConfigureAwait(false);
                    return prior?.ProducerOrigin == origin && saved.Run.Tenant == principal.TenantId && saved.Run.Workflow == key &&
                        saved.Run.Scope == scope && saved.Run.Generation == grant.Generation &&
                        saved.Service == job.Service && JsonElement.DeepEquals(JsonSerializer.Deserialize<JsonElement>(prior.InitialState), state)
                        ? new WorkflowStartResult.Accepted(Receipt(saved.Run, saved.Service, prior.FirstInvocation), true)
                        : new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
                }

                if (job.Service != activation.Service || !activations.Current.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == stateSchema))
                {
                    return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
                }

                var generation = await allocator.AdvanceGenerationAsync(context.Transaction, principal.TenantId, scope, grant.Generation, token).ConfigureAwait(false);
                var occupied = await context.Documents.LoadAsync<WorkflowRunDocument>(id, token).ConfigureAwait(false);
                if (!generation.Active || occupied is not null)
                {
                    return new WorkflowStartResult.Rejected(JobStartFailure.InvalidRequest);
                }

                await using var clock = new NpgsqlCommand("select clock_timestamp()", context.Transaction.Connection, context.Transaction);
                var now = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(token).ConfigureAwait(false))!);
                var facts = grant.Facts;
                var first = await this.StartCoreAsync(context, id, run, state, WorkflowActivationInputs.Capture(now, facts),
                    principal.ActorId, token, origin, generation).ConfigureAwait(false);
                context.Documents.Insert(new WorkflowDeliveryDocument(delivery, run, deliveryKey, stateSchema, job.Service));
                return new WorkflowStartResult.Accepted(Receipt(run, job.Service, first?.InvocationId), false);
            }, ct);
    }

    private static WorkflowStartReceipt Receipt(WorkflowRunIdentity run, string service, Guid? firstInvocation) =>
        new(run.Tenant, run.Scope, run.Generation, service, run.Workflow.Name, run.Workflow.Version, run.GraphDigest, run.ActivationId!) { FirstInvocation = firstInvocation };
}
