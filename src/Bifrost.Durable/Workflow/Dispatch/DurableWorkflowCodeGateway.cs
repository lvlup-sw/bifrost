// -----------------------------------------------------------------------
// <copyright file="DurableWorkflowCodeGateway.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Dispatch;

/// <summary>
/// Canonical durable gateway for invoking durable-layer workflow-authored delegates such as fairness-key
/// projections, and for converting <see cref="WorkflowCodeFailure"/> values into durable decision-failure
/// evidence (U-12, BFI027).
/// </summary>
internal static class DurableWorkflowCodeGateway
{
    /// <summary>Projects a fairness key through the canonical gateway, capturing non-cancellation failures.</summary>
    /// <param name="routes">The dispatch routes holding the compiled fairness-key projection.</param>
    /// <param name="graphDigest">The pinned workflow graph digest.</param>
    /// <param name="job">The target job key.</param>
    /// <param name="input">The UTF-8 JSON job input bytes.</param>
    /// <returns>The closed outcome holding the projected fairness key or captured workflow-code failure.</returns>
    internal static WorkflowCodeOutcome<string?> ProjectFairnessKey(
        DurableDispatchRoutes routes,
        string graphDigest,
        VersionedKey job,
        ReadOnlySpan<byte> input)
    {
        ArgumentNullException.ThrowIfNull(routes);
        try
        {
            return WorkflowCodeOutcome<string?>.Succeeded(routes.ProjectFairnessKey(graphDigest, job, input));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<string?>.Failed(new WorkflowCodeFailure(error, "fairness-key", job.ToString()));
        }
    }

    /// <summary>Converts a captured workflow-code failure into durable review evidence.</summary>
    /// <param name="failure">The captured failure.</param>
    /// <param name="kind">The input kind that was being planned.</param>
    /// <param name="node">The workflow node key.</param>
    /// <param name="inputIdentity">The stable input identity.</param>
    /// <returns>The durable decision-failure evidence record.</returns>
    internal static WorkflowKernel.DecisionFailure ToDecisionFailure(
        WorkflowCodeFailure failure,
        WorkflowKernel.DecisionInputKind kind,
        string node,
        string inputIdentity)
    {
        ArgumentNullException.ThrowIfNull(failure);
        return WorkflowKernel.DecisionFailure.Of(failure.Exception, kind, node, inputIdentity);
    }
}
