// -----------------------------------------------------------------------
// <copyright file="SagaStepDispatchBindingEmitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Generic;
using System.Text;

using Strategos.Generators.Models;
using Strategos.Generators.Polyfills;

namespace Strategos.Generators.Emitters.Saga;

/// <summary>
/// Emits the saga members that <see cref="StepDispatchBinding"/> guards read and write:
/// the recorded start commands, the running step executions, and the helpers that
/// record and consume them.
/// </summary>
internal sealed class SagaStepDispatchBindingEmitter : ISagaComponentEmitter
{
    /// <inheritdoc />
    public void Emit(StringBuilder sb, WorkflowModel model)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));

        var phaseEnumName = model.PhaseEnumName;

        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Gets or sets the start commands this saga dispatched that no start handler has");
        sb.AppendLine("    /// consumed yet. Null only for a saga that was not created by <c>Start</c>.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    public List<string>? PendingStepStarts { get; set; }");
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Gets or sets the execution id this saga minted for each running step, keyed by");
        sb.AppendLine("    /// the step's start command.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    public Dictionary<string, Guid> ActiveStepExecutions { get; set; } = new(StringComparer.Ordinal);");
        sb.AppendLine();

        sb.AppendLine("    private TCommand RecordStepStart<TCommand>(TCommand command)");
        sb.AppendLine("        where TCommand : notnull");
        sb.AppendLine("    {");
        sb.AppendLine("        (PendingStepStarts ??= new List<string>()).Add(typeof(TCommand).Name);");
        sb.AppendLine("        return command;");
        sb.AppendLine("    }");
        sb.AppendLine();

        sb.AppendLine("    private bool TryAcceptStepStart(string startCommand)");
        sb.AppendLine("    {");
        sb.AppendLine("        if (PendingStepStarts is null)");
        sb.AppendLine("        {");
        sb.AppendLine("            // A saga persisted before dispatches were recorded has StartedAt set and");
        sb.AppendLine("            // accepts no unrecorded start. One built directly in code has no record to");
        sb.AppendLine("            // check, and still may not start a step while a decision is outstanding.");
        sb.AppendLine("            return StartedAt == default && !IsAwaitingApprovalDecision();");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        return PendingStepStarts.Remove(startCommand);");
        sb.AppendLine("    }");
        sb.AppendLine();

        sb.AppendLine("    private bool TryClaimStepExecution(");
        sb.AppendLine("        string bindingKey,");
        sb.AppendLine($"        {phaseEnumName}? requiredPhase,");
        sb.AppendLine("        Guid stepExecutionId)");
        sb.AppendLine("    {");
        sb.AppendLine("        if ((requiredPhase is { } phase && Phase != phase)");
        sb.AppendLine("            || stepExecutionId == Guid.Empty");
        sb.AppendLine("            || ActiveStepExecutions is null");
        sb.AppendLine("            || !ActiveStepExecutions.TryGetValue(bindingKey, out var active)");
        sb.AppendLine("            || active != stepExecutionId)");
        sb.AppendLine("        {");
        sb.AppendLine("            return false;");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        ActiveStepExecutions.Remove(bindingKey);");
        sb.AppendLine("        return true;");
        sb.AppendLine("    }");
        sb.AppendLine();

        sb.AppendLine("    private bool IsAwaitingApprovalDecision()");
        sb.AppendLine("    {");
        var approvalPhases = new List<string>();
        CollectApprovalPhases(model.ApprovalPoints, approvalPhases);
        if (approvalPhases.Count == 0)
        {
            sb.AppendLine("        return false;");
        }
        else
        {
            sb.Append("        return Phase is ");
            for (var i = 0; i < approvalPhases.Count; i++)
            {
                if (i > 0)
                {
                    sb.AppendLine();
                    sb.Append("            or ");
                }

                sb.Append($"{phaseEnumName}.{approvalPhases[i]}");
            }

            sb.AppendLine(";");
        }

        sb.AppendLine("    }");
        sb.AppendLine();
    }

    private static void CollectApprovalPhases(
        IReadOnlyList<ApprovalModel>? approvals,
        List<string> phases)
    {
        if (approvals is null)
        {
            return;
        }

        foreach (var approval in approvals)
        {
            if (!phases.Contains(approval.PhaseName))
            {
                phases.Add(approval.PhaseName);
            }

            CollectApprovalPhases(approval.NestedEscalationApprovals, phases);
        }
    }
}
