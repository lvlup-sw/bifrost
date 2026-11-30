// -----------------------------------------------------------------------
// <copyright file="SagaApprovalHandlersEmitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Models;
using Strategos.Generators.Polyfills;

namespace Strategos.Generators.Emitters.Saga;

/// <summary>
/// Emits handler methods for approval resume commands in a Wolverine saga.
/// </summary>
/// <remarks>
/// <para>
/// This emitter generates handlers that process approval resume commands.
/// The behavior differs based on the approval result:
/// <list type="bullet">
///   <item><description>
///     Approved: Proceeds to the next step, or dispatches a following fork, or completes
///     if the approval is last on the main flow
///   </description></item>
///   <item><description>
///     Rejected: Transitions to the rejection chain's first step, or to Failed
///   </description></item>
/// </list>
/// </para>
/// </remarks>
internal sealed class SagaApprovalHandlersEmitter
{
    /// <summary>
    /// The generated expression that mints the id of a new approval request. The saga
    /// records it as <c>PendingApprovalRequestId</c> in the same handler that enters the
    /// checkpoint, so a resume can only be accepted for a request this checkpoint issued.
    /// </summary>
    internal const string NewApprovalRequestIdExpression = "$\"approval-{WorkflowId:N}-{Guid.NewGuid():N}\"";

    /// <summary>
    /// Emits a handler method for an approval resume command.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="approval">The approval model.</param>
    /// <param name="context">The context with information about the next step.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any parameter is null.
    /// </exception>
    public void EmitResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        ApprovalResumeContext context)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(approval, nameof(approval));
        ThrowHelper.ThrowIfNull(context, nameof(context));

        var commandName = $"Resume{approval.ApprovalPointName}ApprovalCommand";
        var compensationOccurrence = ResolveCompensationOccurrence(model, approval);

        // XML documentation
        sb.AppendLine("    /// <summary>");
        sb.AppendLine($"    /// Handles the approval resume command for {approval.ApprovalPointName}.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine($"    /// <param name=\"cmd\">The approval resume command.</param>");

        // AwaitApproval is not a step. ForkExtractor / BranchExtractor walk through it, so
        // the gated step is also ForkAtStep / BranchAtStep. Resume must dispatch that
        // construct — Start{Join} or Start{Rejoin} hangs the saga (#182).
        if (context.ForkAtCheckpoint is not null)
        {
            EmitForkDispatchResumeHandler(
                sb,
                model,
                approval,
                commandName,
                context.ForkAtCheckpoint,
                compensationOccurrence);
            return;
        }

        var forkAtJoin = FindForkJoinedAt(model, context.NextStepName);
        if (forkAtJoin is not null)
        {
            EmitForkDispatchResumeHandler(
                sb,
                model,
                approval,
                commandName,
                forkAtJoin,
                compensationOccurrence);
            return;
        }

        if (context.BranchAtCheckpoint is not null)
        {
            EmitBranchDispatchResumeHandler(
                sb,
                model,
                approval,
                commandName,
                context.BranchAtCheckpoint,
                compensationOccurrence);
            return;
        }

        // Last on the main flow with no rejection chain: void handler, complete or fail.
        // Last on the main flow WITH a rejection chain cannot stay void — nothing else
        // publishes Start{FirstRejection}Command, so the chain never starts (#186).
        if (context.IsLastStep && !approval.HasRejection)
        {
            EmitFinalStepResumeHandler(
                sb,
                model,
                approval,
                commandName,
                compensationOccurrence);
        }
        else
        {
            EmitNonFinalStepResumeHandler(
                sb,
                model,
                approval,
                commandName,
                context.NextStepName,
                compensationOccurrence);
        }
    }

    private static void EmitFinalStepResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string commandName,
        CompensationOccurrence? compensationOccurrence)
    {
        if (CompensationTopology.UsesDerivedRuntime(model))
        {
            EmitDerivedFinalStepResumeHandler(
                sb,
                model,
                approval,
                commandName,
                compensationOccurrence);
            return;
        }

        // Final step - void return, sets Completed on approval or Failed on rejection
        sb.AppendLine("    public void Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedApprovalLifecycleGuard(sb, model, approval, returnStatement: "return;");
        EmitDecisionBindingGuard(sb, model, approval, "return;");
        sb.AppendLine("        switch (cmd.Decision)");
        sb.AppendLine("        {");
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Approved:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        sb.AppendLine("                if (!string.IsNullOrEmpty(cmd.Instructions))");
        sb.AppendLine("                {");
        sb.AppendLine("                    ApprovalInstructions = cmd.Instructions;");
        sb.AppendLine("                }");
        sb.AppendLine();
        sb.AppendLine($"                Phase = {model.PhaseEnumName}.Completed;");
        sb.AppendLine("                MarkCompleted();");
        sb.AppendLine("                break;");
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Rejected:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        EmitRejectionHandling(
            sb,
            model,
            approval,
            compensationOccurrence: null,
            isVoidHandler: true);
        sb.AppendLine("                break;");
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Deferred:");
        sb.AppendLine("                // Stay in approval phase with the request pending, so its timeout still fires");
        sb.AppendLine("                break;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
    }

    private static void EmitDerivedFinalStepResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string commandName,
        CompensationOccurrence? compensationOccurrence)
    {
        sb.AppendLine("    public object? Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedResumePhaseGuard(sb, model, approval);
        EmitDecisionBindingGuard(sb, model, approval, "return null;");
        sb.AppendLine("        switch (cmd.Decision)");
        sb.AppendLine("        {");
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Approved:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        sb.AppendLine("                if (!string.IsNullOrEmpty(cmd.Instructions))");
        sb.AppendLine("                {");
        sb.AppendLine("                    ApprovalInstructions = cmd.Instructions;");
        sb.AppendLine("                }");
        sb.AppendLine();
        sb.AppendLine($"                Phase = {model.PhaseEnumName}.Completed;");
        sb.AppendLine("                MarkCompleted();");
        sb.AppendLine("                return null;");
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Rejected:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        EmitRejectionHandling(
            sb,
            model,
            approval,
            compensationOccurrence,
            isVoidHandler: false);
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Deferred:");
        sb.AppendLine("                // Stay in approval phase with the request pending, so its timeout still fires");
        sb.AppendLine("                return null;");
        sb.AppendLine();
        sb.AppendLine("            default:");
        sb.AppendLine("                return null;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
    }

    private static void EmitNonFinalStepResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string commandName,
        string? nextStepName,
        CompensationOccurrence? compensationOccurrence)
    {
        // Returns nullable object to allow a next-step command, a rejection-chain
        // start command, or null when the last main-flow step is approved (or deferred).
        sb.AppendLine($"    /// <returns>The command to start the next step, or null if deferred or completed.</returns>");
        sb.AppendLine($"    public object? Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedResumePhaseGuard(sb, model, approval);
        EmitDecisionBindingGuard(sb, model, approval, "return null;");
        sb.AppendLine("        switch (cmd.Decision)");
        sb.AppendLine("        {");
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Approved:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        sb.AppendLine("                if (!string.IsNullOrEmpty(cmd.Instructions))");
        sb.AppendLine("                {");
        sb.AppendLine("                    ApprovalInstructions = cmd.Instructions;");
        sb.AppendLine("                }");
        sb.AppendLine();
        if (string.IsNullOrEmpty(nextStepName))
        {
            sb.AppendLine($"                Phase = {model.PhaseEnumName}.Completed;");
            sb.AppendLine("                MarkCompleted();");
            sb.AppendLine("                return null;");
        }
        else
        {
            sb.AppendLine($"                return {StepDispatchBinding.Dispatch($"Start{nextStepName}Command")};");
        }

        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Rejected:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        EmitRejectionHandling(
            sb,
            model,
            approval,
            compensationOccurrence,
            isVoidHandler: false);
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Deferred:");
        sb.AppendLine("                // Stay in approval phase with the request pending, so its timeout still fires");
        sb.AppendLine("                return null;");
        sb.AppendLine();
        sb.AppendLine("            default:");
        sb.AppendLine("                return null;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
    }

    /// <summary>
    /// Emits a resume handler that dispatches every path of the fork whose join is the
    /// next main-flow step, instead of publishing <c>Start{Join}</c>.
    /// </summary>
    private static void EmitForkDispatchResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string commandName,
        ForkModel fork,
        CompensationOccurrence? compensationOccurrence)
    {
        var sanitizedId = fork.ForkId.Replace("-", "_");

        sb.AppendLine("    /// <returns>The start commands for every fork path, or null if deferred.</returns>");
        sb.AppendLine("    public IEnumerable<object>? Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedResumePhaseGuard(sb, model, approval);
        EmitDecisionBindingGuard(sb, model, approval, "return null;");
        sb.AppendLine("        switch (cmd.Decision)");
        sb.AppendLine("        {");
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Approved:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        sb.AppendLine("                if (!string.IsNullOrEmpty(cmd.Instructions))");
        sb.AppendLine("                {");
        sb.AppendLine("                    ApprovalInstructions = cmd.Instructions;");
        sb.AppendLine("                }");
        sb.AppendLine();
        sb.AppendLine($"                Phase = {model.PhaseEnumName}.Forking_{sanitizedId};");
        if (fork.HasConfidenceGate)
        {
            sb.AppendLine($"                Fork_{sanitizedId}_LowConfidencePath = null;");
        }

        foreach (var path in fork.Paths)
        {
            sb.AppendLine($"                Fork_{sanitizedId}_Path{path.PathIndex}Status = Strategos.Definitions.ForkPathStatus.InProgress;");
            if (fork.HasConfidenceGate && !CompensationTopology.UsesDerivedRuntime(model))
            {
                sb.AppendLine($"                {fork.PathPropertyPrefix(path.PathIndex)}ExecutionId = Guid.Empty;");
            }
        }

        sb.AppendLine();
        sb.AppendLine("                return new object[]");
        sb.AppendLine("                {");
        foreach (var path in fork.Paths)
        {
            if (path.StepNames.Count > 0)
            {
                sb.AppendLine($"                    {StepDispatchBinding.Dispatch($"Start{path.StepNames[0]}Command")},");
            }
        }

        sb.AppendLine("                };");
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Rejected:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        EmitRejectionHandling(
            sb,
            model,
            approval,
            compensationOccurrence,
            isVoidHandler: false,
            returnAsEnumerable: true);
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Deferred:");
        sb.AppendLine("                // Stay in approval phase with the request pending, so its timeout still fires");
        sb.AppendLine("                return null;");
        sb.AppendLine();
        sb.AppendLine("            default:");
        sb.AppendLine("                return null;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
    }

    /// <summary>
    /// Emits a resume handler that routes through the branch that follows the
    /// checkpoint, instead of publishing <c>Start{Rejoin}</c>.
    /// </summary>
    private static void EmitBranchDispatchResumeHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string commandName,
        BranchModel branch,
        CompensationOccurrence? compensationOccurrence)
    {
        sb.AppendLine("    /// <returns>The start command for the selected branch path, or null if deferred.</returns>");
        sb.AppendLine("    public object? Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedResumePhaseGuard(sb, model, approval);
        EmitDecisionBindingGuard(sb, model, approval, "return null;");
        sb.AppendLine("        switch (cmd.Decision)");
        sb.AppendLine("        {");
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Approved:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        sb.AppendLine("                if (!string.IsNullOrEmpty(cmd.Instructions))");
        sb.AppendLine("                {");
        sb.AppendLine("                    ApprovalInstructions = cmd.Instructions;");
        sb.AppendLine("                }");
        sb.AppendLine();
        sb.Append("                return ");
        BranchHandlerEmitter.EmitSwitchExpression(sb, branch, "                ");
        sb.AppendLine(";");
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Rejected:");
        sb.AppendLine("                PendingApprovalRequestId = null;");
        EmitRejectionHandling(
            sb,
            model,
            approval,
            compensationOccurrence,
            isVoidHandler: false);
        sb.AppendLine();
        sb.AppendLine("            case Strategos.Models.ApprovalDecision.Deferred:");
        sb.AppendLine("                // Stay in approval phase with the request pending, so its timeout still fires");
        sb.AppendLine("                return null;");
        sb.AppendLine();
        sb.AppendLine("            default:");
        sb.AppendLine("                return null;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
    }

    /// <summary>
    /// Finds the fork that joins at <paramref name="stepName"/>, if any.
    /// </summary>
    /// <param name="model">The workflow model.</param>
    /// <param name="stepName">The candidate join step name.</param>
    /// <returns>The fork, or <see langword="null"/> when the name is not a join.</returns>
    private static ForkModel? FindForkJoinedAt(WorkflowModel model, string? stepName)
    {
        if (string.IsNullOrEmpty(stepName) || !model.HasForks)
        {
            return null;
        }

        foreach (var fork in model.Forks!)
        {
            if (string.Equals(fork.JoinStepName, stepName, StringComparison.Ordinal))
            {
                return fork;
            }
        }

        return null;
    }

    /// <summary>
    /// Emits a handler method for an approval timeout command.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="approval">The approval model.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any parameter is null.
    /// </exception>
    public void EmitTimeoutHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(approval, nameof(approval));

        var commandName = $"{approval.ApprovalPointName}ApprovalTimeoutCommand";
        var compensationOccurrence = ResolveCompensationOccurrence(model, approval);

        // XML documentation
        sb.AppendLine("    /// <summary>");
        sb.AppendLine($"    /// Handles the timeout command for {approval.ApprovalPointName} approval.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine($"    /// <param name=\"cmd\">The timeout command.</param>");
        sb.AppendLine($"    /// <returns>The command to start escalation, or null if approval already received.</returns>");
        sb.AppendLine($"    public object? Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        sb.AppendLine();
        EmitDerivedApprovalLifecycleGuard(
            sb,
            model,
            approval,
            returnStatement: "return null;");
        sb.AppendLine("        // Race condition guard: a timeout only fires for the request still pending at this checkpoint");
        EmitDecisionBindingGuard(sb, model, approval, "return null;");
        sb.AppendLine("        PendingApprovalRequestId = null;");
        sb.AppendLine();

        // Handle escalation path
        if (approval.EscalationSteps is not null && approval.EscalationSteps.Count > 0)
        {
            // Escalation steps configured - transition to first step
            var firstStep = approval.EscalationSteps[0].StepName;
            sb.AppendLine($"        Phase = {model.PhaseEnumName}.{firstStep};");
            sb.AppendLine($"        return {StepDispatchBinding.Dispatch($"Start{firstStep}Command")};");
        }
        else if (approval.NestedEscalationApprovals is not null && approval.NestedEscalationApprovals.Count > 0)
        {
            // Nested approval configured - transition to escalated approval phase
            var nestedApproval = approval.NestedEscalationApprovals[0];
            sb.AppendLine($"        Phase = {model.PhaseEnumName}.{nestedApproval.PhaseName};");
            sb.AppendLine($"        PendingApprovalRequestId = {NewApprovalRequestIdExpression};");
            sb.AppendLine($"        return new Request{nestedApproval.ApprovalPointName}ApprovalEvent(");
            sb.AppendLine("            WorkflowId,");
            sb.AppendLine($"            \"{nestedApproval.ApprovalPointName}\",");
            sb.AppendLine("            \"Escalated from timeout\",");
            sb.AppendLine("            TimeSpan.FromHours(4),");
            sb.AppendLine("            null,");
            sb.AppendLine("            PendingApprovalRequestId);");
        }
        else if (approval.IsEscalationTerminal)
        {
            // Terminal escalation - fail workflow
            EmitTerminalApprovalFailure(
                sb,
                model,
                approval,
                compensationOccurrence,
                failureKind: "ApprovalTimeout",
                failureMessage: $"Approval '{approval.ApprovalPointName}' timed out.",
                indent: "        ");
        }
        else
        {
            // No escalation configured - fail workflow
            EmitTerminalApprovalFailure(
                sb,
                model,
                approval,
                compensationOccurrence,
                failureKind: "ApprovalTimeout",
                failureMessage: $"Approval '{approval.ApprovalPointName}' timed out.",
                indent: "        ");
        }

        sb.AppendLine("    }");
    }

    /// <summary>
    /// Emits a handler method for setting the pending approval request ID.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="approval">The approval model.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any parameter is null.
    /// </exception>
    public void EmitSetPendingHandler(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(approval, nameof(approval));

        var commandName = $"Set{approval.ApprovalPointName}PendingApprovalCommand";

        // XML documentation
        sb.AppendLine("    /// <summary>");
        sb.AppendLine($"    /// Handles the set pending approval command for {approval.ApprovalPointName}.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <param name=\"cmd\">The set pending approval command.</param>");
        sb.AppendLine("    public void Handle(");
        sb.AppendLine($"        {commandName} cmd)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        EmitDerivedApprovalLifecycleGuard(
            sb,
            model,
            approval,
            returnStatement: "return;");
        sb.AppendLine();
        sb.AppendLine("        // Only a request still outstanding at this checkpoint may be rebound; a decided,");
        sb.AppendLine("        // timed-out, or escalated checkpoint must not be reopened.");
        sb.AppendLine($"        if (Phase != {model.PhaseEnumName}.{approval.PhaseName} || PendingApprovalRequestId is null)");
        sb.AppendLine("        {");
        sb.AppendLine("            return;");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        PendingApprovalRequestId = cmd.ApprovalRequestId;");
        sb.AppendLine("    }");
    }

    /// <summary>
    /// Emits the guard that binds an approval control message to the checkpoint the saga
    /// is parked at and to the request that checkpoint is waiting on. The resume command
    /// is routed by <c>WorkflowId</c> alone, so without this a decision for another
    /// checkpoint, an escalated request, or an already-answered request would act.
    /// </summary>
    private static void EmitDecisionBindingGuard(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string returnStatement)
    {
        sb.AppendLine($"        if (Phase != {model.PhaseEnumName}.{approval.PhaseName}");
        sb.AppendLine("            || PendingApprovalRequestId is null");
        sb.AppendLine("            || PendingApprovalRequestId != cmd.ApprovalRequestId)");
        sb.AppendLine("        {");
        sb.AppendLine($"            {returnStatement}");
        sb.AppendLine("        }");
        sb.AppendLine();
    }

    private static void EmitRejectionHandling(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        CompensationOccurrence? compensationOccurrence,
        bool isVoidHandler,
        bool returnAsEnumerable = false)
    {
        // Check if approval has rejection steps
        if (approval.HasRejection)
        {
            var firstRejectionStep = approval.RejectionSteps![0].StepName;
            sb.AppendLine($"                Phase = {model.PhaseEnumName}.{firstRejectionStep};");
            if (returnAsEnumerable)
            {
                sb.AppendLine($"                return new object[] {{ {StepDispatchBinding.Dispatch($"Start{firstRejectionStep}Command")} }};");
            }
            else
            {
                sb.AppendLine($"                return {StepDispatchBinding.Dispatch($"Start{firstRejectionStep}Command")};");
            }
        }
        else
        {
            // No rejection steps - fail directly for legacy programs, or enter the
            // mechanically derived rollback for typed programs.
            EmitTerminalApprovalFailure(
                sb,
                model,
                approval,
                compensationOccurrence,
                failureKind: "ApprovalRejected",
                failureMessage: $"Approval '{approval.ApprovalPointName}' was rejected.",
                indent: "                ",
                isVoidHandler: isVoidHandler,
                returnAsEnumerable: returnAsEnumerable);
        }
    }

    private static void EmitTerminalApprovalFailure(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        CompensationOccurrence? compensationOccurrence,
        string failureKind,
        string failureMessage,
        string indent,
        bool isVoidHandler = false,
        bool returnAsEnumerable = false)
    {
        if (!CompensationTopology.UsesDerivedRuntime(model))
        {
            sb.AppendLine($"{indent}Phase = {model.PhaseEnumName}.Failed;");
            sb.AppendLine($"{indent}MarkCompleted();");
            if (!isVoidHandler)
            {
                sb.AppendLine($"{indent}return null;");
            }

            return;
        }

        var occurrenceKey = Literal(compensationOccurrence?.StableKey ?? "unresolved");
        var failedStepName = Literal(compensationOccurrence?.Step.StepName ?? "unresolved");
        var scopeTemplate = Literal(compensationOccurrence?.Scope.TemplateKey ?? "unresolved");
        var scopeKind = Literal(compensationOccurrence?.Scope.Kind.ToString() ?? "Unresolved");
        var laneKey = NullableLiteral(compensationOccurrence?.Scope.LaneKey);
        var forkId = NullableLiteral(compensationOccurrence?.Scope.ForkId);
        var pathIndex = compensationOccurrence?.Scope.ForkPathIndex?.ToString(
            System.Globalization.CultureInfo.InvariantCulture) ?? "null";

        sb.AppendLine($"{indent}if (!TryMintPostCompletionFailureClaim(");
        sb.AppendLine($"{indent}        {occurrenceKey},");
        sb.AppendLine($"{indent}        ResolveCompensationScopeInstance({scopeTemplate}),");
        sb.AppendLine($"{indent}        {scopeKind},");
        sb.AppendLine($"{indent}        {laneKey},");
        sb.AppendLine($"{indent}        {forkId},");
        sb.AppendLine($"{indent}        {pathIndex},");
        sb.AppendLine($"{indent}        {failedStepName},");
        sb.AppendLine($"{indent}        {Literal(failureKind)},");
        sb.AppendLine($"{indent}        out var approvalFailureClaim))");
        sb.AppendLine($"{indent}{{");
        sb.AppendLine(isVoidHandler
            ? $"{indent}    return;"
            : $"{indent}    return null;");
        sb.AppendLine($"{indent}}}");
        sb.AppendLine();
        sb.AppendLine($"{indent}var approvalFailure = new Trigger{model.PascalName}FailureHandlerCommand(");
        sb.AppendLine($"{indent}    WorkflowId,");
        // Approval fails after its preceding forward occurrence completed. The
        // trigger therefore names that compiled occurrence (not the synthetic
        // approval phase) and opts into inclusive completed-prefix semantics.
        sb.AppendLine($"{indent}    {failedStepName},");
        sb.AppendLine($"{indent}    {Literal(failureMessage)},");
        sb.AppendLine($"{indent}    {Literal(failureKind)},");
        sb.AppendLine($"{indent}    null)");
        sb.AppendLine($"{indent}{{");
        sb.AppendLine($"{indent}    ForwardOccurrenceKey = {occurrenceKey},");
        sb.AppendLine($"{indent}    CompensationScopeKey = ResolveCompensationScopeInstance({scopeTemplate}),");
        sb.AppendLine($"{indent}    CompensationScopeKind = {scopeKind},");
        sb.AppendLine($"{indent}    CompensationLaneKey = {laneKey},");
        sb.AppendLine($"{indent}    CompensationForkId = {forkId},");
        sb.AppendLine($"{indent}    CompensationForkPathIndex = {pathIndex},");
        sb.AppendLine($"{indent}    CompensationJournalSequenceAtDispatch = approvalFailureClaim.JournalSequenceAtDispatch,");
        sb.AppendLine($"{indent}    FailedForwardExecutionId = approvalFailureClaim.ForwardExecutionId,");
        sb.AppendLine($"{indent}    FailureOccurredAfterForwardCompletion = true,");
        sb.AppendLine($"{indent}}};");
        sb.AppendLine(returnAsEnumerable
            ? $"{indent}return new object[] {{ approvalFailure }};"
            : $"{indent}return approvalFailure;");
    }

    private static void EmitDerivedResumePhaseGuard(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval)
    {
        EmitDerivedApprovalLifecycleGuard(
            sb,
            model,
            approval,
            returnStatement: "return null;");
    }

    private static void EmitDerivedApprovalLifecycleGuard(
        StringBuilder sb,
        WorkflowModel model,
        ApprovalModel approval,
        string returnStatement)
    {
        if (!CompensationTopology.UsesDerivedRuntime(model))
        {
            sb.AppendLine();
            sb.AppendLine("        // Approval control messages are valid only at their persisted checkpoint.");
            sb.AppendLine($"        if (Phase != {model.PhaseEnumName}.{approval.PhaseName})");
            sb.AppendLine("        {");
            sb.AppendLine($"            {returnStatement}");
            sb.AppendLine("        }");
            sb.AppendLine();
            return;
        }

        sb.AppendLine();
        sb.AppendLine("        // Approval control messages are valid only at their persisted checkpoint.");
        sb.AppendLine("        // A pending, active, or terminal rollback makes stale redelivery a no-op.");
        sb.AppendLine($"        if (Phase != {model.PhaseEnumName}.{approval.PhaseName}");
        sb.AppendLine("            || !HasStructurallyValidCompensationJournal()");
        sb.AppendLine("            || !HasStructurallyValidForwardDispatchClaims()");
        sb.AppendLine("            || !HasStructurallyValidFailureTriggerClaims()");
        sb.AppendLine("            || PendingPostCompletionFailureClaims.Count > 0");
        sb.AppendLine("            || PendingCompensationForkId is not null");
        sb.AppendLine("            || ActiveCompensationScopeKey is not null");
        sb.AppendLine("            || CompensationRollbackFinished");
        sb.AppendLine("            || CompensationOutcomeUnknown");
        sb.AppendLine("            || CompensationFailureMessage is not null");
        sb.AppendLine("            || CompensationJournal?.Any(entry => entry?.Status is \"Failed\" or \"OutcomeUnknown\") == true)");
        sb.AppendLine("        {");
        sb.AppendLine($"            {returnStatement}");
        sb.AppendLine("        }");
        sb.AppendLine();
    }

    private static CompensationOccurrence? ResolveCompensationOccurrence(
        WorkflowModel model,
        ApprovalModel approval)
    {
        if (!CompensationTopology.UsesDerivedRuntime(model))
        {
            return null;
        }

        var topology = CompensationTopology.Build(model);
        return topology.TryResolve(approval.PrecedingStepName, pathKey: null, out var occurrence)
            ? occurrence
            : null;
    }

    private static string NullableLiteral(string? value) => value is null ? "null" : Literal(value);

    private static string Literal(string value) => SymbolDisplay.FormatLiteral(value, quote: true);
}
