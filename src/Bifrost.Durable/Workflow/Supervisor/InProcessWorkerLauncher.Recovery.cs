using System.Text.Json;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Workflow.Supervisor;

public sealed partial class InProcessWorkerLauncher
{
    internal ManagedRecoveryRuntimeGate? ManagedGate { get; init; }

    private async ValueTask<IsolatedWorkerObservation> ObserveAuthorizedAsync<TState>(IsolatedWorkerRequest request,
        RecoveryEpoch? issued, TState state,
        Func<InProcessWorkerLauncher, IsolatedWorkerRequest, TState, CancellationToken, ValueTask<IsolatedWorkerObservation>> observe,
        CancellationToken token)
    {
        if (this.ManagedGate is not { } gate)
        {
            return await observe(this, request, state, token);
        }

        token.ThrowIfCancellationRequested();
        if (issued is null || issued != gate.CurrentEpoch || !await this.CanonicalAsync(request, token))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        IsolatedWorkerObservation seen;
        await using (var permit = await gate.EnterWorkerAsync(issued, token))
        {
            seen = await observe(this, request, state, token);
            if (seen.State == IsolatedWorkerState.Unknown)
            {
                return seen;
            }

            await permit.RecordCommittedAsync(CancellationToken.None);
        }

        await this.ConfirmEpochAsync(issued, token);
        return seen with { RecoveryEpoch = issued };
    }

    private async ValueTask<bool> CanonicalAsync(IsolatedWorkerRequest request, CancellationToken token)
    {
        if (this.outputs is null || request.LaunchId == Guid.Empty)
        {
            return false;
        }

        var saved = await SqlSupervisorAndBatchStore.LoadLaunchAsync(this.outputs, request.LaunchId, token);
        return saved is not null && WorkerRunnerAuthority.EqualRequests(saved.Request, request);
    }

    private async ValueTask<IsolatedWorkerObservation> StopAuthorizedAsync(IsolatedWorkerRequest request,
        IsolatedWorkerStop stop, CancellationToken token)
    {
        if (this.ManagedGate is not null && !await this.VerifyStopAsync(request, stop, token))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        return await this.StopCoreAsync(request, token);
    }

    private async ValueTask<bool> VerifyStopAsync(IsolatedWorkerRequest request, IsolatedWorkerStop stop, CancellationToken token)
    {
        if (stop.Scope != SupervisorStore.Scope(request.Address))
        {
            return false;
        }

        await using var scope = this.scopes.CreateAsyncScope();
        var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        return stop.Authority is { } claim
            ? await supervisor.VerifyStopAuthorityAsync(claim, request.LaunchId, token)
            : await supervisor.VerifyRetirementAuthorityAsync(request.LaunchId, token);
    }

    private async ValueTask<bool> VerifyManagedAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
        JsonElement result, CancellationToken token)
    {
        if (request.RecoveryEpoch is not { } issued || issued != this.ManagedGate?.CurrentEpoch ||
            !await this.CanonicalAsync(request, token))
        {
            return false;
        }

        await this.ConfirmEpochAsync(issued, token);
        if (!await this.VerifyCoreAsync(request, artifact, result, token))
        {
            return false;
        }

        await this.ConfirmEpochAsync(issued, token);
        return true;
    }

    private async ValueTask ConfirmEpochAsync(RecoveryEpoch? issued, CancellationToken token)
    {
        if (this.ManagedGate is not { } gate)
        {
            return;
        }

        var epoch = issued ?? throw new RecoveryGateException("A managed worker needs the issuing epoch.");
        await using var permit = await gate.EnterWorkerAsync(epoch, token);
        await permit.RecordCommittedAsync(CancellationToken.None);
    }

    private ValueTask<IRecoveryMutationPermit> StageOutputAsync(NpgsqlTransaction transaction, IsolatedWorkerRequest request,
        CancellationToken token)
    {
        var gate = this.ManagedGate ?? throw new RecoveryGateException("A managed output needs its gate.");
        var epoch = request.RecoveryEpoch ?? throw new RecoveryGateException("A managed output needs its issuing epoch.");
        return gate.EnterStagedAsync(transaction, epoch, token);
    }
}
