// =============================================================================
// <copyright file="EmbeddedSignalAdmission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using Bifrost.Collections;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// Admits the payload of a signal for a run of a format 4 program on the embedded host (DR-5). The decision is
/// <see cref="SignalPayloadAdmission.Decide"/> on the compiled functions that the one resolver gives for the pinned
/// program. A legacy run has no compiled functions, so it keeps its own signal readers and pays one dictionary lookup.
/// </summary>
/// <remarks>
/// The embedded host serves no schema adapter yet, so a payload that does not fit the pinned schema fits no adapter
/// either. At delivery the host refuses such a payload with the one-pass input check of the compiled functions
/// (<c>DurableCoordinator.CheckIngestedInput</c>), the same check that <see cref="SignalPayloadAdmission.Decide"/> makes
/// first, and it stores nothing. A buffered signal that does not fit is discarded here with
/// <see cref="WorkflowKernel.WaitInput.DiscardSignal"/>: its row stays as the receipt, and the run keeps waiting.
/// </remarks>
internal static class EmbeddedSignalAdmission
{
    /// <summary>Returns true when <paramref name="buffered"/> satisfies the signal wait schema and can be folded inline.</summary>
    internal static bool IsFitForFold(
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity run,
        string node,
        WorkflowKernel.BufferedSignal buffered)
    {
        if (Program(activations, run) is not { } program
            || program.Activation.FindWorkflow(run.Workflow) is not { } table
            || !table.Nodes.TryGetValue(node, out var wait)
            || wait.Signal is not { } signal
            || SchemaDigest(program.Activation, signal.PayloadSchema) is not { } digest)
        {
            return true;
        }

        byte[] payload = Encoding.UTF8.GetBytes(buffered.PayloadJson);
        var verdict = SignalPayloadAdmission.Decide(program.Functions, signal.PayloadSchema, digest, payload, adapter: null, buffered: true);
        return !verdict.Match(static (_, _) => false, static _ => false, static _ => true);
    }

    /// <summary>
    /// Checks the next buffered signal of a run of a format 4 program before the host consumes it. A payload that does
    /// not fit the schema of the signal wait is discarded in one exchange, with its row kept as the receipt, and the run
    /// keeps waiting. The run-ready row of the run stays while other buffered signals remain, so the next sweep of the
    /// pool reads them.
    /// </summary>
    /// <param name="host">The services of the wait call.</param>
    /// <param name="run">The run, with its pinned activation and digest.</param>
    /// <param name="node">The signal wait of the run.</param>
    /// <param name="buffered">The buffered signal, or null.</param>
    /// <param name="cancellationToken">A token that cancels the discard.</param>
    /// <returns>The buffered signal when the host can consume it, or null when there is none or it was discarded.</returns>
    internal static async ValueTask<WorkflowKernel.BufferedSignal?> DiscardUnfitAsync(
        EmbeddedWorkflowKernelStore.KernelWaitHost host,
        WorkflowRunIdentity run,
        string node,
        WorkflowKernel.BufferedSignal? buffered,
        CancellationToken cancellationToken,
        bool waitForLock = true)
    {
        ArgumentNullException.ThrowIfNull(host);
        ArgumentNullException.ThrowIfNull(run);
        if (buffered is null || IsFitForFold(host.Activations, run, node, buffered))
        {
            return buffered;
        }

        var key = WorkflowKernel.RunKey.From(run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope);
        var discard = WorkflowKernel.WaitInput.DiscardSignal(key, buffered.Delivery);
        await host.Kernel.ApplyWaitInputsAsync([discard], host.Options(host.Pool, waitForLock), cancellationToken);
        return null;
    }

    /// <summary>Finds the pinned activation of a run and its compiled functions, when the run pins a format 4 program.</summary>
    private static (WorkflowActivation Activation, PortableFunctions Functions)? Program(WorkflowActivationCatalog activations, WorkflowRunIdentity run)
    {
        var resolver = WorkflowProgramResolver.For(activations);
        return resolver.FindPinnedActivation(run.Tenant, run.ActivationId, run.GraphDigest) is { } activation
            && resolver.FunctionsOf(activation) is { } functions
                ? (activation, functions)
                : null;
    }

    /// <summary>Gives the digest of a schema that the program of an activation pins, or null.</summary>
    private static string? SchemaDigest(WorkflowActivation activation, string schema) =>
        activation.PortableService?.Graph.Schemas is { IsDefault: false } schemas
            ? schemas.FirstOrDefault(schema, static (schema, entry) => string.Equals(entry.Id, schema, StringComparison.Ordinal))?.Digest
            : null;
}
