// -----------------------------------------------------------------------
// <copyright file="LoopCompletedHandlerEmitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Generic;
using System.Linq;
using System.Text;

using Bifrost.Generators.Helpers;
using Bifrost.Generators.Models;
using Bifrost.Generators.Polyfills;

namespace Bifrost.Generators.Emitters.Saga;

/// <summary>
/// Emits handler methods for loop completion events in a Wolverine saga.
/// </summary>
/// <remarks>
/// <para>
/// This emitter generates handlers that process the completed event for the last
/// step in a loop body. The handler evaluates:
/// <list type="bullet">
///   <item><description>Max iteration guard - exits if max reached</description></item>
///   <item><description>Exit condition - calls ShouldExitLoop() method</description></item>
///   <item><description>Continue loop - increments counter and returns to first step</description></item>
/// </list>
/// </para>
/// <para>
/// Nested loops are handled from innermost to outermost, with each exit potentially
/// triggering evaluation of the next outer loop.
/// </para>
/// </remarks>
internal sealed class LoopCompletedHandlerEmitter
{
    // XML documentation
    //
    // Failure-aware programs use an iterator so the completed occurrence can
    // emit its exact rollback trigger instead of a loop successor.
    // Uses method injection for ILogger to work with Wolverine's saga rehydration pattern
    //
    // Apply state change
    //
    // A reducer-driven failure is an inclusive completed boundary. Persist the
    // occurrence, then route it before confidence or loop control can overwrite
    // Phase, advance a counter, or dispatch any successor.
    //
    // Log loop iteration evaluation
    //
    // Confidence gate (DR-5 / #145 gap B): the loop body's LAST step may declare
    // .RequireConfidence(t).OnLowConfidence(alt => alt.Then<H>()). Its completed event is
    // handled here (this loop completed handler), so — mirroring the fork path-completed
    // handler's EmitForkPathConfidenceGate — compare the completed event's confidence to the
    // threshold BEFORE the loop-condition checks: when below, route to the OnLowConfidence
    // handler chain's start command (a Wolverine cascade, INV-1) and do NOT continue or exit
    // the loop. Confidence on a NON-last (intermediate) loop-body step is deferred and is
    // diagnosed separately.
    //
    // For nested loops, we need to check innermost first, then outer loops
    // Each loop has: max iteration guard, condition check, then continue/exit logic

    /// <summary>
    /// Emits a handler method for a loop completion event.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="stepName">The name of the last step in the loop body.</param>
    /// <param name="context">The handler context with loop information.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any parameter is null.
    /// </exception>
    public void EmitHandler(
        StringBuilder sb,
        WorkflowModel model,
        string stepName,
        HandlerContext context)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));
        ThrowHelper.ThrowIfNull(stepName, nameof(stepName));
        ThrowHelper.ThrowIfNull(context, nameof(context));

        var stepModel = context.StepModel;
        var baseStepName = stepModel?.StepName ?? ExtractBaseStepName(stepName);
        var eventName = PathEndTypeCollisionFinder.CompletedEventName(
            model, stepName, baseStepName, context.IsForkPathStep, context.ForkPathKey);
        var loops = context.LoopsAtStep!;
        var sagaClassName = NamingHelper.GetSagaClassName(model.PascalName, model.Version);
        var innermostLoop = loops[0];
        var needsReducedFailureRouting = model.HasFailureHandlers
            || CompensationTopology.UsesDerivedRuntime(model);
        CompensationOccurrence? compensationOccurrence = null;
        if (CompensationTopology.UsesDerivedRuntime(model))
        {
            var topology = CompensationTopology.Build(model);
            _ = topology.TryResolve(stepName, context.ForkPathKey, out compensationOccurrence!);
        }

        sb.AppendLine("    /// <summary>");
        sb.AppendLine($"    /// Handles the {eventName} event - evaluates loop condition(s).");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine($"    /// <param name=\"evt\">The {stepName} completed event.</param>");
        StateApplicationHelper.EmitSessionParameterDoc(sb, model);
        sb.AppendLine("    /// <param name=\"logger\">The logger for diagnostic output.</param>");
        sb.AppendLine("    /// <returns>The command for the next step based on loop conditions.</returns>");

        sb.AppendLine(needsReducedFailureRouting
            ? "    public IEnumerable<object> Handle("
            : "    public object Handle(");
        sb.AppendLine($"        {eventName} evt,");
        StateApplicationHelper.EmitSessionParameter(sb, model);
        sb.AppendLine($"        ILogger<{sagaClassName}> logger)");
        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(evt, nameof(evt));");
        StateApplicationHelper.EmitSessionGuard(sb, model);
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(logger, nameof(logger));");
        sb.AppendLine();

        CompensationJournalEmitter.EmitForwardCompletionGuard(
            sb,
            model,
            stepName,
            context.ForkPathKey,
            needsReducedFailureRouting ? "yield break;" : "return default!;");
        StepDispatchBinding.EmitCompletionGuard(
            sb,
            model,
            StepDispatchBinding.StartCommandFor(model, stepName, baseStepName, context.ForkPathKey),
            context.ForkPathKey is not null || context.IsForkPathStep ? null : stepName,
            needsReducedFailureRouting ? "yield break;" : "return null!;");

        if (!string.IsNullOrEmpty(model.StateTypeName))
        {
            StateApplicationHelper.EmitStateApplication(sb, model);
            sb.AppendLine();
        }

        CompensationJournalEmitter.EmitRecordCompletion(
            sb,
            model,
            stepName,
            context.ForkPathKey);

        if (needsReducedFailureRouting)
        {
            if (model.StateHasPhaseProperty && !string.IsNullOrEmpty(model.StateTypeName))
            {
                sb.AppendLine("        Phase = State.Phase;");
                sb.AppendLine();
            }

            sb.AppendLine($"        if (Phase == {model.PhaseEnumName}.Failed)");
            sb.AppendLine("        {");
            StepCompletedHandlerEmitter.EmitPostCompletionFailureRoute(
                sb,
                model,
                compensationOccurrence,
                stepName);
            sb.AppendLine("        }");
            sb.AppendLine();
        }

        sb.AppendLine("        if (logger.IsEnabled(LogLevel.Debug))");
        sb.AppendLine("        {");
        sb.AppendLine("            logger.LogDebug(");
        sb.AppendLine("                \"Loop {LoopName} evaluating iteration {Iteration} for workflow {WorkflowId}\",");
        sb.AppendLine($"                \"{innermostLoop.LoopName}\",");
        sb.AppendLine($"                {innermostLoop.IterationPropertyName},");
        sb.AppendLine("                WorkflowId);");
        sb.AppendLine("        }");
        sb.AppendLine();

        EmitLoopBodyConfidenceGate(
            sb,
            model,
            stepModel,
            baseStepName,
            needsReducedFailureRouting);

        EmitNestedLoopChecks(sb, model, loops, 0, needsReducedFailureRouting);

        sb.AppendLine("    }");
    }

    // Append the LowConfidenceRouted audit STREAM event when event-sourced. This is the
    // single site where a confidence-gated loop-body step actually routes below-threshold,
    // so it is where the named event belongs. The handler already receives IDocumentSession
    // session in EventSourced mode.

    /// <summary>
    /// Emits the confidence gate for a loop body's LAST step (DR-5 / #145 gap B), when that step
    /// declared <c>.RequireConfidence(t).OnLowConfidence(alt =&gt; ...)</c>. Emits nothing when the
    /// last body step is not confidence-gated, keeping non-confidence loop output byte-unchanged.
    /// Mirrors <c>ForkJoinHandlerEmitter.EmitForkPathConfidenceGate</c>, using the handler's
    /// object or iterator return shape: below-threshold confidence routes to the lowered
    /// OnLowConfidence handler chain's start command and, in EventSourced mode, appends the
    /// <c>{Pascal}LowConfidenceRouted</c> audit stream event.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model.</param>
    /// <param name="stepModel">The last body step's model, or null when semantic resolution failed.</param>
    /// <param name="gatedStepName">The gated step's base (unprefixed) name, for the audit event.</param>
    private static void EmitLoopBodyConfidenceGate(
        StringBuilder sb,
        WorkflowModel model,
        StepModel? stepModel,
        string gatedStepName,
        bool usesIterator)
    {
        if (stepModel?.Confidence?.OnLowConfidenceHandlerStep is not { } handlerStep)
        {
            return;
        }

        var handlerStepName = handlerStep.StepName;
        var lowConfidenceCommand = $"Start{handlerStepName}Command";
        var thresholdLiteral = stepModel.Confidence.Threshold.ToString("R", System.Globalization.CultureInfo.InvariantCulture);

        sb.AppendLine("        // Confidence gate: route to the low-confidence handler when the loop-body");
        sb.AppendLine("        // step's result confidence is present and below the configured threshold.");
        sb.AppendLine($"        if (evt.Confidence is double confidenceScore && confidenceScore < {thresholdLiteral})");
        sb.AppendLine("        {");
        sb.AppendLine($"            Phase = {model.PhaseEnumName}.{handlerStepName};");
        sb.AppendLine();
        sb.AppendLine("            logger.LogWarning(");
        sb.AppendLine("                \"Loop-body step confidence {Confidence} below threshold {Threshold} for workflow {WorkflowId}, routing to {Handler}\",");
        sb.AppendLine("                confidenceScore,");
        sb.AppendLine($"                {thresholdLiteral},");
        sb.AppendLine("                WorkflowId,");
        sb.AppendLine($"                nameof({lowConfidenceCommand}));");

        if (model.IsEventSourced)
        {
            sb.AppendLine();
            sb.AppendLine("            session.Events.Append(");
            sb.AppendLine("                WorkflowId,");
            sb.AppendLine($"                new {model.PascalName}LowConfidenceRouted(");
            sb.AppendLine("                    WorkflowId,");
            sb.AppendLine($"                    \"{gatedStepName}\",");
            sb.AppendLine("                    confidenceScore,");
            sb.AppendLine($"                    {thresholdLiteral},");
            sb.AppendLine("                    DateTimeOffset.UtcNow));");
        }

        sb.AppendLine();
        if (usesIterator)
        {
            sb.AppendLine($"            yield return {StepDispatchBinding.Dispatch(lowConfidenceCommand)};");
            sb.AppendLine("            yield break;");
        }
        else
        {
            sb.AppendLine($"            return {StepDispatchBinding.Dispatch(lowConfidenceCommand)};");
        }

        sb.AppendLine("        }");
        sb.AppendLine();
    }

    // Determine what happens when this loop exits
    //
    // Check max iterations guard
    //
    // Exit to outer loop check
    //
    // Check loop exit condition
    //
    // Exit to outer loop check
    //
    // Continue loop - increment and return first loop step
    private static void EmitNestedLoopChecks(
        StringBuilder sb,
        WorkflowModel model,
        IReadOnlyList<LoopModel> loops,
        int loopIndex,
        bool usesIterator)
    {
        var loop = loops[loopIndex];
        var conditionMethod = loop.ConditionMethodName;
        var iterationCountProp = loop.IterationPropertyName;
        var firstLoopStepCommand = $"Start{loop.FirstBodyStepName}Command";

        var isOutermostLoop = loopIndex == loops.Count - 1;
        var hasOuterLoop = loopIndex < loops.Count - 1;

        sb.AppendLine($"        // {loop.LoopName} loop - max iteration guard");
        sb.AppendLine($"        if ({iterationCountProp} >= {loop.MaxIterations})");
        sb.AppendLine("        {");

        if (hasOuterLoop)
        {
            var outerLoop = loops[loopIndex + 1];
            sb.AppendLine($"            // Exit {loop.LoopName} loop, check {outerLoop.LoopName} loop");
            EmitOuterLoopCheckInline(sb, model, loops, loopIndex + 1, usesIterator);
        }
        else
        {
            EmitLoopExitLogic(sb, model, loop, "            ", usesIterator);
        }

        sb.AppendLine("        }");
        sb.AppendLine();

        sb.AppendLine($"        // {loop.LoopName} loop - exit condition check");
        sb.AppendLine($"        if ({conditionMethod}())");
        sb.AppendLine("        {");

        if (hasOuterLoop)
        {
            var outerLoop = loops[loopIndex + 1];
            sb.AppendLine($"            // Exit {loop.LoopName} loop, check {outerLoop.LoopName} loop");
            EmitOuterLoopCheckInline(sb, model, loops, loopIndex + 1, usesIterator);
        }
        else
        {
            EmitLoopExitLogic(sb, model, loop, "            ", usesIterator);
        }

        sb.AppendLine("        }");
        sb.AppendLine();

        sb.AppendLine($"        // Continue {loop.LoopName} loop");
        sb.AppendLine($"        {iterationCountProp}++;");
        if (usesIterator)
        {
            sb.AppendLine($"        yield return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
            sb.AppendLine("        yield break;");
        }
        else
        {
            sb.AppendLine($"        return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
        }
    }

    // Use the branch model stored directly on the loop
    //
    // Default: route to continuation step or complete

    /// <summary>
    /// Emits the loop exit logic, which may route through a branch or directly to a continuation step.
    /// </summary>
    private static void EmitLoopExitLogic(
        StringBuilder sb,
        WorkflowModel model,
        LoopModel loop,
        string indent,
        bool usesIterator)
    {
        if (loop.HasBranchOnExit && loop.BranchOnExit is not null)
        {
            EmitBranchRouting(sb, model, loop.BranchOnExit, indent, usesIterator);
            return;
        }

        if (loop.ContinuationStepName is not null)
        {
            if (usesIterator)
            {
                sb.AppendLine($"{indent}yield return {StepDispatchBinding.Dispatch($"Start{loop.ContinuationStepName}Command")};");
                sb.AppendLine($"{indent}yield break;");
            }
            else
            {
                sb.AppendLine($"{indent}return {StepDispatchBinding.Dispatch($"Start{loop.ContinuationStepName}Command")};");
            }
        }
        else
        {
            sb.AppendLine($"{indent}Phase = {model.PhaseEnumName}.Completed;");
            sb.AppendLine($"{indent}MarkCompleted();");
            sb.AppendLine(usesIterator
                ? $"{indent}yield break;"
                : $"{indent}return null!;");
        }
    }

    // Method discriminators need qualified class name since they're defined in the workflow definition class
    // Property discriminators are accessed on the State property
    //
    // Emit case for each branch path
    //
    // Otherwise case (default)
    //
    // Add default if no otherwise case. A bool discriminator with both true and
    // false is already exhaustive — a leftover `_ =>` is CS8510 (#179).

    /// <summary>
    /// Emits branch routing logic as a switch expression.
    /// </summary>
    private static void EmitBranchRouting(
        StringBuilder sb,
        WorkflowModel model,
        BranchModel branch,
        string indent,
        bool usesIterator)
    {
        var hasEvaluatedDiscriminator = branch.IsMethodDiscriminator || !string.IsNullOrEmpty(branch.DiscriminatorExpression);
        var rawDiscriminator = !string.IsNullOrEmpty(branch.DiscriminatorExpression)
            ? branch.DiscriminatorExpression!
            : (branch.IsMethodDiscriminator
                ? $"{model.PascalName}WorkflowDefinition.{branch.DiscriminatorPropertyPath}(State)"
                : $"State.{branch.DiscriminatorPropertyPath}");
        var discriminatorAccess = rawDiscriminator;

        sb.AppendLine($"{indent}// Branch routing based on {branch.DiscriminatorPropertyPath}");
        if (hasEvaluatedDiscriminator)
        {
            sb.AppendLine($"{indent}var branchDiscriminator = {rawDiscriminator};");
            discriminatorAccess = "branchDiscriminator";
        }

        sb.AppendLine(usesIterator
            ? $"{indent}yield return {discriminatorAccess} switch"
            : $"{indent}return {discriminatorAccess} switch");
        sb.AppendLine($"{indent}{{");

        foreach (var branchCase in branch.Cases)
        {
            var firstStepCommand = $"Start{branchCase.FirstStepName}Command";

            if (branchCase.CaseValueLiteral == "_" || branchCase.CaseValueLiteral == "default")
            {
                sb.AppendLine($"{indent}    _ => {StepDispatchBinding.Dispatch(firstStepCommand)},");
            }
            else
            {
                sb.AppendLine($"{indent}    {branchCase.CaseValueLiteral} => {StepDispatchBinding.Dispatch(firstStepCommand)},");
            }
        }

        var hasOtherwise = branch.Cases.Any(c => c.CaseValueLiteral == "_" || c.CaseValueLiteral == "default");
        if (!hasOtherwise && !BoolDiscriminator.IsExhaustive(branch))
        {
            if (branch.HasRejoinPoint)
            {
                var rejoinCommand = $"Start{branch.RejoinStepName}Command";
                sb.AppendLine($"{indent}    _ => {StepDispatchBinding.Dispatch(rejoinCommand)},");
            }
            else
            {
                sb.AppendLine($"{indent}    _ => throw new InvalidOperationException($\"Unhandled branch value: {{{discriminatorAccess}}}\"),");
            }
        }

        sb.AppendLine($"{indent}}};");
        if (usesIterator)
        {
            sb.AppendLine($"{indent}yield break;");
        }
    }

    // Check max iterations
    //
    // Check condition
    //
    // Continue loop
    private static void EmitOuterLoopCheckInline(
        StringBuilder sb,
        WorkflowModel model,
        IReadOnlyList<LoopModel> loops,
        int loopIndex,
        bool usesIterator)
    {
        var loop = loops[loopIndex];
        var conditionMethod = loop.ConditionMethodName;
        var iterationCountProp = loop.IterationPropertyName;
        var firstLoopStepCommand = $"Start{loop.FirstBodyStepName}Command";
        var hasOuterLoop = loopIndex < loops.Count - 1;

        sb.AppendLine($"            if ({iterationCountProp} >= {loop.MaxIterations})");
        sb.AppendLine("            {");

        if (hasOuterLoop)
        {
            var outerLoop = loops[loopIndex + 1];
            sb.AppendLine($"                // Exit {loop.LoopName} loop, check {outerLoop.LoopName} loop");
            EmitOuterLoopCheckDoubleInline(sb, model, loops, loopIndex + 1, usesIterator);
        }
        else
        {
            EmitLoopExitLogic(sb, model, loop, "                ", usesIterator);
        }

        sb.AppendLine("            }");
        sb.AppendLine();

        sb.AppendLine($"            if ({conditionMethod}())");
        sb.AppendLine("            {");

        if (hasOuterLoop)
        {
            var outerLoop = loops[loopIndex + 1];
            sb.AppendLine($"                // Exit {loop.LoopName} loop, check {outerLoop.LoopName} loop");
            EmitOuterLoopCheckDoubleInline(sb, model, loops, loopIndex + 1, usesIterator);
        }
        else
        {
            EmitLoopExitLogic(sb, model, loop, "                ", usesIterator);
        }

        sb.AppendLine("            }");
        sb.AppendLine();

        sb.AppendLine($"            {iterationCountProp}++;");
        if (usesIterator)
        {
            sb.AppendLine($"            yield return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
            sb.AppendLine("            yield break;");
        }
        else
        {
            sb.AppendLine($"            return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
        }
    }

    // For deeply nested loops, we simplify and just check this loop
    // In practice, 3+ levels of nesting is rare
    private static void EmitOuterLoopCheckDoubleInline(
        StringBuilder sb,
        WorkflowModel model,
        IReadOnlyList<LoopModel> loops,
        int loopIndex,
        bool usesIterator)
    {
        var loop = loops[loopIndex];
        var conditionMethod = loop.ConditionMethodName;
        var iterationCountProp = loop.IterationPropertyName;
        var firstLoopStepCommand = $"Start{loop.FirstBodyStepName}Command";

        sb.AppendLine($"                if ({iterationCountProp} >= {loop.MaxIterations} || {conditionMethod}())");
        sb.AppendLine("                {");

        EmitLoopExitLogic(sb, model, loop, "                    ", usesIterator);

        sb.AppendLine("                }");
        sb.AppendLine();
        sb.AppendLine($"                {iterationCountProp}++;");
        if (usesIterator)
        {
            sb.AppendLine($"                yield return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
            sb.AppendLine("                yield break;");
        }
        else
        {
            sb.AppendLine($"                return {StepDispatchBinding.Dispatch(firstLoopStepCommand)};");
        }
    }

    /// <summary>
    /// Extracts the base step name from a phase name.
    /// </summary>
    /// <param name="phaseName">The phase name (e.g., "LoopName_StepName" or "StepName").</param>
    /// <returns>The base step name (the part after the last underscore, or the whole string if no underscore).</returns>
    /// <remarks>
    /// Phase names for loop steps follow the pattern "{LoopName}_{StepName}" (e.g., "SpecialistExecution_SelectSpecialistStep").
    /// For nested loops, the pattern is "{OuterLoop}_{InnerLoop}_{StepName}".
    /// This method extracts the step name by taking the part after the last underscore.
    /// </remarks>
    private static string ExtractBaseStepName(string phaseName)
    {
        var lastUnderscoreIndex = phaseName.LastIndexOf('_');
        return lastUnderscoreIndex >= 0
            ? phaseName.Substring(lastUnderscoreIndex + 1)
            : phaseName;
    }
}
