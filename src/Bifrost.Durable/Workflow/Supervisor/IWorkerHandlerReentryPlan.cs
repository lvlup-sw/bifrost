using System.Text.Json;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>The next observation requested by a completed handler step.</summary>
public sealed record DurableHandlerYield(DateTimeOffset RecheckAt, string Reason);

/// <summary>The deployment's explicit authority for a separate resume callback against the original effect.</summary>
public interface IWorkerHandlerReentryPlan : IWorkerEffectPlan
{
    /// <summary>Checks the policy against the exact activation, executable and declared job.</summary>
    bool Supports(IsolatedWorkerRequest request);

    /// <summary>Detects an intentional yield in a verified, successfully completed typed result. Null means final output.</summary>
    DurableHandlerYield? ReadYield(IsolatedWorkerRequest request, JsonElement verifiedResult);

    /// <summary>Checks current independent authority for this effect's resume operation on the new fenced claim.</summary>
    /// <remarks>This repeatable check must only read evidence. It runs at reservation and actual runner acceptance. Return false when the previous external action is ambiguous or the resume binding can repeat an unauthorized send.</remarks>
    ValueTask<bool> CanResumeAsync(WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest previous,
        WorkerResultArtifact artifact, CancellationToken cancellationToken);
}
