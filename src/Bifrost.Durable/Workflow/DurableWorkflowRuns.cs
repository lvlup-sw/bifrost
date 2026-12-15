using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal interface IRunObservation
{
    IAsyncEnumerable<WorkflowUpdate> ReadAsync(WorkflowRunAccess access, WorkflowRunIdentity run, WorkflowRunId id,
        WorkflowCursor? after, int limit, bool watch, CancellationToken cancellationToken);
}

internal interface IRunSignals
{
    ValueTask<WorkflowSignalDisposition> SendAsync<TPayload>(WorkflowRunIdentity run, WorkflowSignal<TPayload> signal,
        TPayload payload, string deliveryKey, CancellationToken cancellationToken);
}

internal sealed class DurableWorkflowRuns(DurableWorkflowClient client, WorkflowRunAccess access,
    DurableCoordinator coordinator, JsonSerializerOptions serializers, IRunObservation? observation = null,
    IRunSignals? signals = null) : IWorkflowRunClient
{
    internal static WorkflowRunId Identifier<TState>(WorkflowRunIdentity run, WorkflowHandle<TState> handle, string deliveryKey)
    {
        var delivery = DurableStandaloneJobStore.DeliveryId(run.Tenant, "workflow",
            new JobKeyV1(handle.Service, handle.Workflow, handle.Version), deliveryKey);
        var lineage = $"{WorkflowRunDocument.Key(run):N}:{run.GraphDigest}:{run.ActivationId}:{handle.StateSchema}";
        var fingerprint = SHA256.HashData(Encoding.UTF8.GetBytes(lineage));
        return new($"{delivery:N}{Convert.ToHexStringLower(fingerprint)}");
    }

    // A kernel run has no Marten delivery document. Address it by its primary key and
    // retain the delivery fingerprint so the handle is bound to this exact admission.
    internal static WorkflowRunId KernelIdentifier<TState>(WorkflowRunIdentity run, WorkflowHandle<TState> handle, string deliveryKey) =>
        new($"k{WorkflowRunDocument.Key(run):N}{Identifier(run, handle, deliveryKey).Value}");

    public async ValueTask<WorkflowStartResult<TState>> StartAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default)
    {
        var audience = new StartAudience.Typed(access);
        var result = await client.StartAuthorizedAsync(workflow, initialState, deliveryKey,
            audience, serializers, cancellationToken);
        if (result is WorkflowStartResult.Rejected rejected)
        {
            return new WorkflowStartResult<TState>.Rejected(rejected.Reason);
        }

        var accepted = (WorkflowStartResult.Accepted)result;
        var receipt = accepted.Receipt;
        var run = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation,
            new Services.VersionedKey(receipt.Workflow, receipt.Version), receipt.GraphDigest) { ActivationId = receipt.ActivationId };
        if (audience.Kernel && accepted.Replayed &&
            !await access.CanConnectAsync(run, workflow.Service, workflow.StateSchema, cancellationToken))
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.NotFound);
        }

        var id = audience.Kernel ? KernelIdentifier(run, workflow, deliveryKey) : Identifier(run, workflow, deliveryKey);
        return new WorkflowStartResult<TState>.Accepted(this.Bind<TState>(id, run), receipt, accepted.Replayed);
    }

    public async ValueTask<WorkflowRun<TState>?> GetRunAsync<TState>(WorkflowHandle<TState> workflow, WorkflowRunId id,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(id);
        if (await access.ResolveAsync(workflow, id, cancellationToken) is not { } run)
        {
            return null;
        }

        _ = DurableSerializerContracts.Reader<TState>(serializers);
        return this.Bind<TState>(id, run);
    }

    private WorkflowRunOperations<TState> Bind<TState>(WorkflowRunId id, WorkflowRunIdentity run) =>
        new(id, run, access, coordinator, serializers, observation, signals);
}
