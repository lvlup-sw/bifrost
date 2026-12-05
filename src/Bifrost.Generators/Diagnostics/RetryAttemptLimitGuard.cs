// -----------------------------------------------------------------------
// <copyright file="RetryAttemptLimitGuard.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Microsoft.CodeAnalysis;

using Strategos.Generators.Models;
using Strategos.Generators.Polyfills;

namespace Strategos.Generators.Diagnostics;

/// <summary>
/// Reports <c>RetryMaxAttemptsAboveLimit</c> for every step reachable from a workflow model whose
/// retry count exceeds <see cref="RetryModel.MaxSupportedAttempts"/>.
/// </summary>
/// <remarks>
/// The walk covers every construct that carries a <see cref="StepModel"/>, not only the folded
/// <see cref="WorkflowModel.Steps"/> list, so a step deduplicated out of that list by name is still
/// checked. A model with a finding must not reach the emitters.
/// </remarks>
internal static class RetryAttemptLimitGuard
{
    /// <summary>
    /// Appends one diagnostic per over-limit retry and reports whether any was found.
    /// </summary>
    /// <param name="model">The workflow model to inspect.</param>
    /// <param name="location">The diagnostic location.</param>
    /// <param name="diagnostics">The accumulator to append to.</param>
    /// <returns><see langword="true"/> when at least one step exceeds the limit.</returns>
    /// <exception cref="ArgumentNullException">Thrown when a required argument is null.</exception>
    public static bool Report(WorkflowModel model, Location location, List<Diagnostic> diagnostics)
    {
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(diagnostics, nameof(diagnostics));

        var reported = new HashSet<string>(StringComparer.Ordinal);
        var found = false;
        foreach (var step in EnumerateSteps(model))
        {
            if (step.Retry is not { MaxAttempts: > RetryModel.MaxSupportedAttempts } retry)
            {
                continue;
            }

            found = true;
            if (!reported.Add(step.PhaseName + "\0" + retry.MaxAttempts.ToString(System.Globalization.CultureInfo.InvariantCulture)))
            {
                continue;
            }

            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.RetryMaxAttemptsAboveLimit,
                location,
                step.EffectiveName,
                model.WorkflowName,
                retry.MaxAttempts,
                RetryModel.MaxSupportedAttempts));
        }

        return found;
    }

    private static IEnumerable<StepModel> EnumerateSteps(WorkflowModel model)
    {
        var roots = new List<StepModel>();
        AddRange(roots, model.Steps);

        if (model.Loops is not null)
        {
            foreach (var loop in model.Loops)
            {
                AddRange(roots, loop.BodySteps);
            }
        }

        if (model.Forks is not null)
        {
            foreach (var fork in model.Forks)
            {
                foreach (var path in fork.Paths)
                {
                    AddRange(roots, path.Steps);
                }
            }
        }

        if (model.FailureHandlers is not null)
        {
            foreach (var handler in model.FailureHandlers)
            {
                AddRange(roots, handler.Steps);
            }
        }

        AddApprovalSteps(roots, model.ApprovalPoints);

        var pending = new Stack<StepModel>(roots);
        while (pending.Count > 0)
        {
            var step = pending.Pop();
            yield return step;

            if (step.Confidence is not { } confidence)
            {
                continue;
            }

            if (confidence.OnLowConfidenceHandlerStep is { } first)
            {
                pending.Push(first);
            }

            if (confidence.OnLowConfidenceHandlerChain is { } chain)
            {
                foreach (var handlerStep in chain.Steps)
                {
                    pending.Push(handlerStep);
                }
            }
        }
    }

    private static void AddApprovalSteps(List<StepModel> roots, IReadOnlyList<ApprovalModel>? approvals)
    {
        if (approvals is null)
        {
            return;
        }

        foreach (var approval in approvals)
        {
            AddRange(roots, approval.EscalationSteps);
            AddRange(roots, approval.RejectionSteps);
            AddApprovalSteps(roots, approval.NestedEscalationApprovals);
        }
    }

    private static void AddRange(List<StepModel> roots, IReadOnlyList<StepModel>? steps)
    {
        if (steps is not null)
        {
            roots.AddRange(steps);
        }
    }
}
