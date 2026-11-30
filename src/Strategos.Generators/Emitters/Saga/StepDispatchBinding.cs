// -----------------------------------------------------------------------
// <copyright file="StepDispatchBinding.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Generic;
using System.Text;

using Strategos.Generators.Models;
using Strategos.Generators.Polyfills;

namespace Strategos.Generators.Emitters.Saga;

/// <summary>
/// Binds the messages that drive a saga forward to the dispatches the saga itself made.
/// </summary>
/// <remarks>
/// <para>
/// Start commands and step-completion events travel on the same transport as any other
/// message, so a saga must not take one as authority on its own. Every start command the
/// saga cascades is recorded in <c>PendingStepStarts</c> and consumed by exactly one start
/// handler. Every worker dispatch records the execution id it minted in
/// <c>ActiveStepExecutions</c>, keyed by the step's start command, and a completed event is
/// applied only when it carries that id while the saga is still in that step's phase. The
/// claim is consumed before state is applied, so a replay of the same completion is ignored.
/// </para>
/// <para>
/// Fork-path steps run concurrently and share the saga's single <c>Phase</c>, so their
/// claims are bound by the per-step key and execution id only.
/// </para>
/// </remarks>
internal static class StepDispatchBinding
{
    /// <summary>
    /// Returns the expression that records <paramref name="commandName"/> as dispatched by
    /// this saga and evaluates to the new command.
    /// </summary>
    /// <param name="commandName">The start (or other saga-internal) command type name.</param>
    /// <param name="workflowIdExpression">The workflow id expression passed to the command.</param>
    /// <returns>The C# expression.</returns>
    public static string Dispatch(string commandName, string workflowIdExpression = "WorkflowId") =>
        $"RecordStepStart(new {commandName}({workflowIdExpression}))";

    /// <summary>
    /// Returns the key that binds a step's worker execution to its completed event: the
    /// step's start command type name.
    /// </summary>
    /// <param name="model">The workflow model.</param>
    /// <param name="phaseName">The step's phase name.</param>
    /// <param name="stepTypeName">The step's CLR type name.</param>
    /// <param name="forkPathKey">The fork-path routing key, when the step is on a fork path.</param>
    /// <returns>The start command type name.</returns>
    public static string StartCommandFor(
        WorkflowModel model,
        string phaseName,
        string stepTypeName,
        PathRoutingKey? forkPathKey)
    {
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(phaseName, nameof(phaseName));

        if (forkPathKey is { } key)
        {
            var naming = ForkPathCompletedNaming.For(model);
            return $"Start{naming.StartCommandStem(key, stepTypeName)}Command";
        }

        return $"Start{phaseName}Command";
    }

    /// <summary>
    /// Emits the guard that lets a start handler run only for a start this saga dispatched.
    /// </summary>
    /// <param name="sb">The generated saga source.</param>
    /// <param name="commandName">The start command type name.</param>
    /// <param name="exitStatement">The statement that leaves the handler without effect.</param>
    /// <param name="indent">The generated-code indentation.</param>
    public static void EmitStartGuard(
        StringBuilder sb,
        string commandName,
        string exitStatement,
        string indent = "        ")
    {
        sb.AppendLine($"{indent}// Only a start this saga dispatched may begin the step.");
        sb.AppendLine($"{indent}if (!TryAcceptStepStart(nameof({commandName})))");
        sb.AppendLine($"{indent}{{");
        sb.AppendLine($"{indent}    {exitStatement}");
        sb.AppendLine($"{indent}}}");
        sb.AppendLine();
    }

    /// <summary>
    /// Emits the statement that records the execution id a worker dispatch minted.
    /// </summary>
    /// <param name="sb">The generated saga source.</param>
    /// <param name="bindingKey">The step's start command type name.</param>
    /// <param name="executionIdExpression">The minted execution id.</param>
    /// <param name="indent">The generated-code indentation.</param>
    public static void EmitRecordExecution(
        StringBuilder sb,
        string bindingKey,
        string executionIdExpression,
        string indent = "        ")
    {
        sb.AppendLine($"{indent}ActiveStepExecutions[nameof({bindingKey})] = {executionIdExpression};");
    }

    /// <summary>
    /// Emits the guard that lets a completed handler change the saga only for the
    /// execution the saga started for that step, while it is still in that step.
    /// </summary>
    /// <param name="sb">The generated saga source.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="bindingKey">The step's start command type name.</param>
    /// <param name="phaseName">
    /// The phase the saga must be in, or <see langword="null"/> for a fork-path step.
    /// </param>
    /// <param name="exitStatement">The statement that leaves the handler without effect.</param>
    /// <param name="indent">The generated-code indentation.</param>
    public static void EmitCompletionGuard(
        StringBuilder sb,
        WorkflowModel model,
        string bindingKey,
        string? phaseName,
        string exitStatement,
        string indent = "        ")
    {
        EmitCompletionGuard(
            sb,
            model,
            [(bindingKey, phaseName)],
            exitStatement,
            indent);
    }

    /// <summary>
    /// Emits a completion guard that accepts the claim of any one of several step
    /// occurrences sharing one completed event type.
    /// </summary>
    /// <param name="sb">The generated saga source.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="claims">The start command and required phase of each occurrence.</param>
    /// <param name="exitStatement">The statement that leaves the handler without effect.</param>
    /// <param name="indent">The generated-code indentation.</param>
    public static void EmitCompletionGuard(
        StringBuilder sb,
        WorkflowModel model,
        IReadOnlyList<(string BindingKey, string? PhaseName)> claims,
        string exitStatement,
        string indent = "        ")
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(claims, nameof(claims));

        sb.AppendLine($"{indent}// Only the execution this saga started for the step it is in may change it.");
        sb.Append($"{indent}if (");
        var emitted = new HashSet<string>(StringComparer.Ordinal);
        var first = true;
        foreach (var (bindingKey, phaseName) in claims)
        {
            var phase = phaseName is null ? "null" : $"{model.PhaseEnumName}.{phaseName}";
            if (!emitted.Add(bindingKey + "|" + phase))
            {
                continue;
            }

            if (!first)
            {
                sb.AppendLine();
                sb.Append($"{indent}    && ");
            }

            sb.Append($"!TryClaimStepExecution(nameof({bindingKey}), {phase}, evt.StepExecutionId)");
            first = false;
        }

        sb.AppendLine(")");
        sb.AppendLine($"{indent}{{");
        sb.AppendLine($"{indent}    {exitStatement}");
        sb.AppendLine($"{indent}}}");
        sb.AppendLine();
    }
}
