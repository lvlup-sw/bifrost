// -----------------------------------------------------------------------
// <copyright file="DiagnosticForkHandlerEmitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Helpers;
using Strategos.Generators.Models;
using Strategos.Generators.Polyfills;

namespace Strategos.Generators.Emitters.Saga;

/// <summary>
/// Lowers a workflow's declared diagnostic-fork edges (DR-9, #151) into the single
/// saga decision site — the <c>Handle(Fork{Pascal}Command)</c> occurrence chokepoint
/// where a diagnostic fork is born.
/// </summary>
/// <remarks>
/// <para>
/// The generated handler enforces, in order, the three guards the
/// <see cref="DiagnosticForkModel"/> declares:
/// <list type="number">
///   <item><description>
///     <b>Anchor guard</b> — the fork is admissible only while the saga's own
///     <c>Phase</c> is a declared anchor step moniker
///     (<see cref="DiagnosticForkModel.AnchorStepMonikers"/>) of the edge, and only when
///     the command names that same phase as its anchor. The command's anchor string is a
///     claim checked against saga state, never the authority itself: a fork that names an
///     anchor the saga is not sitting at is refused, and the phase selects the one edge
///     whose rollback the fork may seed.
///   </description></item>
///   <item><description>
///     <b>Permitted-trigger + per-trigger durable-evidence guard</b> (the DR-8 occurrence-
///     completeness chokepoint) — the fork is admitted only for a permitted trigger whose
///     occurrence evidence map carries every field that trigger declared
///     (<see cref="PermittedForkTriggerModel.RequiredEvidenceFields"/>), and only when every
///     one of those values is the id of an event already recorded in this workflow's own
///     event stream (excluding earlier <c>{Pascal}WorkflowForked</c> records). The audit
///     event's evidence map is minted from those verified event ids, so a caller-supplied
///     value (or an undeclared extra key) never reaches the stream. A saga-document
///     workflow has no stream to verify against, so its fork decision site refuses every
///     fork.
///   </description></item>
///   <item><description>
///     <b>maxForks bound</b> (<see cref="DiagnosticForkModel.MaxForks"/>, the loop
///     <c>MaxIterations</c> forced-exit precedent) — once the bound is reached an
///     overflowing fork routes to the blocked / human-escalation terminal phase
///     rather than spawning another remediation path.
///   </description></item>
/// </list>
/// </para>
/// <para>
/// On a valid fork the handler appends the <c>{Pascal}WorkflowForked</c> audit stream
/// event at this single decision site, then seeds
/// compensation by routing the fork's declared compensation seed into the merged
/// <c>Compensate</c>/<c>OnFailure</c> trigger site (#140) via the shared
/// <c>Trigger{Pascal}FailureHandlerCommand</c>.
/// </para>
/// <para>
/// The fork count is PER EDGE, keyed by the sanitized compensation-seed moniker
/// (a <c>DiagnosticForkCount_{seed}</c> saga property per declared fork edge; same
/// '-' → '_' sanitizer as <c>Fork_{id}_Path{n}State</c>). Each edge enforces its
/// declared <c>maxForks</c> bound against its OWN tally, so a high-bound edge cannot
/// exhaust a shared pool and starve a low-bound edge (L3). Two edges that share a
/// seed are rejected (duplicate-compensation-seed diagnostic) rather than sharing a counter. 2.10.0 used
/// positional <c>DiagnosticForkCount_{i}</c>; 2.11.0 is a breaking saga-property
/// rename with no dual-read shim.
/// </para>
/// </remarks>
internal sealed class DiagnosticForkHandlerEmitter
{
    private const string SchemaVersionLiteral = "fork.v1";

    /// <summary>
    /// Emits the single <c>Handle(Fork{Pascal}Command)</c> decision-site handler that
    /// lowers every diagnostic-fork edge declared on the workflow.
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="model">The workflow model carrying the diagnostic-fork edges.</param>
    /// <exception cref="ArgumentNullException">Thrown when any parameter is null.</exception>
    public void EmitDecisionSiteHandler(StringBuilder sb, WorkflowModel model)
    {
        ThrowHelper.ThrowIfNull(sb, nameof(sb));
        ThrowHelper.ThrowIfNull(model, nameof(model));

        if (!model.HasDiagnosticForks)
        {
            return;
        }

        var forks = model.DiagnosticForks!;
        var commandName = $"Fork{model.PascalName}Command";
        var sagaClassName = NamingHelper.GetSagaClassName(model.PascalName, model.Version);
        var eventName = $"{model.PascalName}WorkflowForked";
        var triggerCommandName = $"Trigger{model.PascalName}FailureHandlerCommand";

        // Only route into the merged trigger site when the workflow actually declares a
        // compensation / OnFailure path (that is what emits the Trigger command + its
        // handler). A fork edge always names a seed, but a workflow with no rollback
        // path has nowhere to route it, so the fork is still recorded/audited but seeds
        // nothing — keeping the generated handler compilable in every configuration.
        var canSeedCompensation = model.HasCompensation || model.HasFailureHandlers;

        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Handles the diagnostic-fork decision command (DR-9) - the single occurrence");
        sb.AppendLine("    /// chokepoint where a diagnostic fork is born. Enforces the anchor guard against");
        sb.AppendLine("    /// the saga's current phase, the permitted-trigger + per-trigger durable-evidence");
        sb.AppendLine("    /// guard, and the per-edge maxForks bound; on a valid fork appends the");
        sb.AppendLine("    /// WorkflowForked audit event (minted from the verified stream event ids) and");
        sb.AppendLine("    /// seeds compensation via the merged failure/compensation trigger site.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <param name=\"cmd\">The fork decision command carrying the occurrence claim (anchor + trigger + evidence map).</param>");
        StateApplicationHelper.EmitSessionParameterDoc(sb, model);
        sb.AppendLine("    /// <param name=\"logger\">The injected logger.</param>");
        if (model.IsEventSourced)
        {
            sb.AppendLine("    /// <param name=\"cancellationToken\">Cancels the evidence lookup.</param>");
            sb.AppendLine("    /// <returns>The compensation trigger command when the fork is admitted; empty otherwise.</returns>");
            sb.AppendLine("    public async global::System.Threading.Tasks.Task<OutgoingMessages> Handle(");
            sb.AppendLine($"        {commandName} cmd,");
            StateApplicationHelper.EmitSessionParameter(sb, model);
            sb.AppendLine($"        ILogger<{sagaClassName}> logger,");
            sb.AppendLine("        global::System.Threading.CancellationToken cancellationToken)");
        }
        else
        {
            sb.AppendLine("    /// <returns>Always empty: a saga-document workflow has no event stream to verify fork evidence against.</returns>");
            sb.AppendLine("    public OutgoingMessages Handle(");
            sb.AppendLine($"        {commandName} cmd,");
            sb.AppendLine($"        ILogger<{sagaClassName}> logger)");
        }

        sb.AppendLine("    {");
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(cmd, nameof(cmd));");
        StateApplicationHelper.EmitSessionGuard(sb, model);
        sb.AppendLine("        ArgumentNullException.ThrowIfNull(logger, nameof(logger));");
        sb.AppendLine();
        sb.AppendLine("        var messages = new OutgoingMessages();");
        sb.AppendLine();

        if (CompensationTopology.UsesDerivedRuntime(model))
        {
            sb.AppendLine("        // A diagnostic fork cannot race in-flight forward work or open a second");
            sb.AppendLine("        // rollback authority. Guard before bounds, counters, audit, claims, or Phase.");
            sb.AppendLine("        if (!HasStructurallyValidCompensationJournal()");
            sb.AppendLine("            || !HasStructurallyValidForwardDispatchClaims()");
            sb.AppendLine("            || !HasStructurallyValidFailureTriggerClaims()");
            sb.AppendLine("            || ForwardDispatchClaims.Count > 0");
            sb.AppendLine("            || PendingPostCompletionFailureClaims.Count > 0");
            sb.AppendLine("            || PendingCompensationForkId is not null");
            sb.AppendLine("            || ActiveCompensationScopeKey is not null");
            sb.AppendLine("            || CompensationRollbackFinished");
            sb.AppendLine("            || CompensationOutcomeUnknown");
            sb.AppendLine("            || CompensationFailureMessage is not null");
            sb.AppendLine("            || CompensationJournal?.Any(entry => entry?.Status is \"Failed\" or \"OutcomeUnknown\") == true)");
            sb.AppendLine("        {");
            sb.AppendLine("            return messages;");
            sb.AppendLine("        }");
            sb.AppendLine();
        }

        // The saga's own phase is the anchor authority; the command's anchor string is
        // only the caller's claim about it.
        sb.AppendLine("        var currentPhase = Phase.ToString();");
        sb.AppendLine();

        for (var i = 0; i < forks.Count; i++)
        {
            EmitEdgeBlock(sb, model, forks[i], i, eventName, triggerCommandName, canSeedCompensation);
        }

        // Anchor guard fall-through: no edge is anchored at the saga's current phase, or
        // the command named a different anchor than the phase the saga is at.
        sb.AppendLine("        logger.LogWarning(");
        sb.AppendLine("            \"Refusing diagnostic fork for workflow {WorkflowId}: anchor {Anchor} is not a declared fork anchor at the current phase {Phase}\",");
        sb.AppendLine("            WorkflowId,");
        sb.AppendLine("            cmd.Anchor,");
        sb.AppendLine("            currentPhase);");
        sb.AppendLine("        return messages;");
        sb.AppendLine("    }");

        if (model.IsEventSourced)
        {
            EmitDurableEvidenceResolver(sb, eventName);
        }
    }

    /// <summary>
    /// Emits the durable-evidence resolver (DR-8): every declared evidence field of the
    /// fired trigger must carry the id of an event already recorded in THIS workflow's
    /// stream. The resolver returns a NEW evidence map built from the verified event ids
    /// (canonical <c>D</c> format, declared fields only), or null when any value is
    /// missing, is not an event id, names an event outside the stream, or names an
    /// earlier <c>WorkflowForked</c> record (a fork cannot be justified by its own audit
    /// trail).
    /// </summary>
    /// <param name="sb">The <see cref="StringBuilder"/> to append generated code to.</param>
    /// <param name="eventName">The workflow's <c>{Pascal}WorkflowForked</c> event type name.</param>
    private static void EmitDurableEvidenceResolver(StringBuilder sb, string eventName)
    {
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Resolves the fork occurrence evidence against this workflow's event stream: every");
        sb.AppendLine("    /// declared field must name an event already recorded in the stream (other than a");
        sb.AppendLine("    /// prior WorkflowForked record). Returns the evidence map minted from the verified");
        sb.AppendLine("    /// event ids, or null when any field is not a durable workflow fact.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    private async global::System.Threading.Tasks.Task<System.Collections.Generic.IReadOnlyDictionary<string, string>?> ResolveDurableForkEvidenceAsync(");
        sb.AppendLine("        IDocumentSession session,");
        sb.AppendLine("        System.Collections.Generic.IReadOnlyDictionary<string, string>? evidence,");
        sb.AppendLine("        string[] requiredFields,");
        sb.AppendLine("        global::System.Threading.CancellationToken cancellationToken)");
        sb.AppendLine("    {");
        sb.AppendLine("        if (evidence is null || requiredFields.Length == 0)");
        sb.AppendLine("        {");
        sb.AppendLine("            return null;");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        var claimed = new Guid[requiredFields.Length];");
        sb.AppendLine("        for (var i = 0; i < requiredFields.Length; i++)");
        sb.AppendLine("        {");
        sb.AppendLine("            if (!evidence.TryGetValue(requiredFields[i], out var value)");
        sb.AppendLine("                || !Guid.TryParse(value, out var eventId)");
        sb.AppendLine("                || eventId == Guid.Empty)");
        sb.AppendLine("            {");
        sb.AppendLine("                return null;");
        sb.AppendLine("            }");
        sb.AppendLine();
        sb.AppendLine("            claimed[i] = eventId;");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        var streamId = WorkflowId;");
        sb.AppendLine("        var recorded = await global::System.Linq.Queryable.Where(");
        sb.AppendLine("                session.Events.QueryAllRawEvents(),");
        sb.AppendLine("                e => e.StreamId == streamId && global::System.Linq.Enumerable.Contains(claimed, e.Id))");
        sb.AppendLine("            .ToListAsync(cancellationToken);");
        sb.AppendLine();
        sb.AppendLine("        var durable = new HashSet<Guid>();");
        sb.AppendLine("        foreach (var recordedEvent in recorded)");
        sb.AppendLine("        {");
        sb.AppendLine($"            if (recordedEvent.StreamId == streamId && recordedEvent.Data is not {eventName})");
        sb.AppendLine("            {");
        sb.AppendLine("                durable.Add(recordedEvent.Id);");
        sb.AppendLine("            }");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        var minted = new Dictionary<string, string>(StringComparer.Ordinal);");
        sb.AppendLine("        for (var i = 0; i < requiredFields.Length; i++)");
        sb.AppendLine("        {");
        sb.AppendLine("            if (!durable.Contains(claimed[i]))");
        sb.AppendLine("            {");
        sb.AppendLine("                return null;");
        sb.AppendLine("            }");
        sb.AppendLine();
        sb.AppendLine("            minted[requiredFields[i]] = claimed[i].ToString(\"D\");");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        return minted;");
        sb.AppendLine("    }");
    }

    private static void EmitEdgeBlock(
        StringBuilder sb,
        WorkflowModel model,
        DiagnosticForkModel fork,
        int edgeIndex,
        string eventName,
        string triggerCommandName,
        bool canSeedCompensation)
    {
        var countVar = fork.CountPropertyName;
        var admittedVar = $"edge{edgeIndex}Admitted";

        // 2.10.0 keyed this tally positionally (DiagnosticForkCount_{i}); 2.11.0 keys it by
        // seed. A saga persisted before the rename carries only the positional value, so the
        // bound is evaluated against the MAX of the two and the seed-keyed property is the
        // only one written forward. Null when the positional name is itself a seed-keyed
        // name, in which case only the current property exists.
        var legacyCountVar = DiagnosticForkModel.LegacyPositionalCountPropertyName(
            model.DiagnosticForks!, edgeIndex);

        // Every moniker below is authored in user DSL string literals (anchors, evidence
        // field names, the compensation seed), so it may contain a double-quote or a
        // backslash. Emit each as a SymbolDisplay.FormatLiteral quote-wrapped literal so a
        // hostile value cannot break out of the generated string literal (M5) - the same
        // pattern StepStartHandlerEmitter uses for the validation message.
        var seedLiteral = SymbolDisplay.FormatLiteral(fork.CompensationSeedMoniker, quote: true);
        var usesDerivedRuntime = CompensationTopology.UsesDerivedRuntime(model);
        CompensationOccurrence? compensationSeedOccurrence = null;
        if (canSeedCompensation && usesDerivedRuntime)
        {
            var topology = CompensationTopology.Build(model);
            _ = topology.TryResolve(
                fork.CompensationSeedMoniker,
                pathKey: null,
                out compensationSeedOccurrence!);
        }

        sb.AppendLine($"        // Diagnostic fork edge {edgeIndex} - admissible only while the saga is at anchor(s): {string.Join(", ", fork.AnchorStepMonikers)}.");
        sb.Append("        if (cmd.Anchor == currentPhase && (");
        for (var a = 0; a < fork.AnchorStepMonikers.Count; a++)
        {
            if (a > 0)
            {
                sb.AppendLine();
                sb.Append("            || ");
            }

            var anchorLiteral = SymbolDisplay.FormatLiteral(fork.AnchorStepMonikers[a], quote: true);
            sb.Append($"currentPhase == {anchorLiteral}");
        }

        sb.AppendLine("))");
        sb.AppendLine("        {");

        if (!model.IsEventSourced)
        {
            // Saga-document persistence keeps no event history, so no evidence value can be
            // checked against a durable workflow fact; the occurrence cannot be justified.
            sb.AppendLine("            // Durable-evidence guard (DR-8): a saga-document workflow keeps no event");
            sb.AppendLine("            // stream, so no evidence value can be verified as a recorded workflow fact.");
            sb.AppendLine("            logger.LogWarning(");
            sb.AppendLine("                \"Refusing diagnostic fork for workflow {WorkflowId}: trigger {Trigger} evidence cannot be verified without an event-sourced workflow stream\",");
            sb.AppendLine("                WorkflowId,");
            sb.AppendLine("                cmd.Trigger);");
            sb.AppendLine("            return messages;");
            sb.AppendLine("        }");
            sb.AppendLine();
            return;
        }

        var triggerVar = $"edge{edgeIndex}Trigger";
        var fieldsVar = $"edge{edgeIndex}Fields";
        var evidenceVar = $"edge{edgeIndex}Evidence";

        // Permitted-trigger + per-trigger durable-evidence guard (DR-8 occurrence
        // chokepoint). The switch selects the fired trigger's own wire value and declared
        // RequiredEvidenceFields, so each trigger requires its own evidence; the resolver
        // then requires each of those values to be a recorded event in this stream.
        sb.AppendLine("            // Occurrence guard (DR-8): admit only a permitted trigger whose declared");
        sb.AppendLine("            // evidence fields each name an event already recorded in this workflow's");
        sb.AppendLine("            // stream. The audit record carries the verified ids, never the caller's map.");
        sb.AppendLine($"            string? {triggerVar};");
        sb.AppendLine($"            string[] {fieldsVar};");
        sb.AppendLine("            switch (cmd.Trigger)");
        sb.AppendLine("            {");
        for (var t = 0; t < fork.PermittedTriggers.Count; t++)
        {
            var trigger = fork.PermittedTriggers[t];
            var wireLiteral = SymbolDisplay.FormatLiteral(PascalToSnake(trigger.TriggerName), quote: true);
            var fieldArgs = string.Join(
                ", ",
                trigger.RequiredEvidenceFields.Select(f => SymbolDisplay.FormatLiteral(f, quote: true)));
            sb.AppendLine($"                case {wireLiteral}:");
            sb.AppendLine($"                    {triggerVar} = {wireLiteral};");
            sb.AppendLine($"                    {fieldsVar} = new[] {{ {fieldArgs} }};");
            sb.AppendLine("                    break;");
        }

        sb.AppendLine("                default:");
        sb.AppendLine($"                    {triggerVar} = null;");
        sb.AppendLine($"                    {fieldsVar} = System.Array.Empty<string>();");
        sb.AppendLine("                    break;");
        sb.AppendLine("            }");
        sb.AppendLine();
        sb.AppendLine($"            var {evidenceVar} = {triggerVar} is null");
        sb.AppendLine("                ? null");
        sb.AppendLine($"                : await ResolveDurableForkEvidenceAsync(session, cmd.Evidence, {fieldsVar}, cancellationToken);");
        sb.AppendLine($"            if ({triggerVar} is null || {evidenceVar} is null)");
        sb.AppendLine("            {");
        sb.AppendLine("                logger.LogWarning(");
        sb.AppendLine("                    \"Refusing diagnostic fork for workflow {WorkflowId}: trigger {Trigger} is not permitted or its declared evidence is not recorded in the workflow stream\",");
        sb.AppendLine("                    WorkflowId,");
        sb.AppendLine("                    cmd.Trigger);");
        sb.AppendLine("                return messages;");
        sb.AppendLine("            }");
        sb.AppendLine();

        // Per-edge maxForks bound (L3; the loop MaxIterations forced-exit precedent). Each
        // edge counts against its OWN tally so a high-bound edge cannot starve a low-bound
        // one out of a shared pool.
        sb.AppendLine("            // maxForks bound (per edge; the loop MaxIterations forced-exit precedent): once");
        sb.AppendLine("            // THIS edge's bound is reached, an overflowing fork routes to the blocked terminal.");
        if (legacyCountVar is null)
        {
            sb.AppendLine($"            var {admittedVar} = {countVar};");
        }
        else
        {
            sb.AppendLine($"            // Fold the 2.10.0 positional tally forward so an upgraded in-flight saga");
            sb.AppendLine($"            // keeps the forks it already admitted counted against this bound.");
            sb.AppendLine($"            var {admittedVar} = {countVar} > {legacyCountVar} ? {countVar} : {legacyCountVar};");
        }

        sb.AppendLine($"            if ({admittedVar} >= {fork.MaxForks})");
        sb.AppendLine("            {");
        sb.AppendLine("                logger.LogWarning(");
        sb.AppendLine("                    \"Diagnostic fork bound {Bound} reached for workflow {WorkflowId}; routing to blocked terminal for human escalation\",");
        sb.AppendLine($"                    {fork.MaxForks},");
        sb.AppendLine("                    WorkflowId);");
        sb.AppendLine($"                Phase = {model.PhaseEnumName}.ForkBlocked;");
        sb.AppendLine("                return messages;");
        sb.AppendLine("            }");
        sb.AppendLine();

        if (canSeedCompensation && usesDerivedRuntime)
        {
            if (compensationSeedOccurrence is null)
            {
                sb.AppendLine("            CompensationFailureMessage = \"Diagnostic-fork compensation seed is absent from the compiled topology; saga retained.\";");
                sb.AppendLine($"            Phase = {model.PhaseEnumName}.Failed;");
                sb.AppendLine("            return messages;");
                sb.AppendLine();
            }
            else
            {
                sb.AppendLine("            if (!TryMintPostCompletionFailureClaim(");
                sb.AppendLine($"                    {Literal(compensationSeedOccurrence.StableKey)},");
                sb.AppendLine($"                    ResolveCompensationScopeInstance({Literal(compensationSeedOccurrence.Scope.TemplateKey)}),");
                sb.AppendLine($"                    {Literal(compensationSeedOccurrence.Scope.Kind.ToString())},");
                sb.AppendLine($"                    {NullableLiteral(compensationSeedOccurrence.Scope.LaneKey)},");
                sb.AppendLine($"                    {NullableLiteral(compensationSeedOccurrence.Scope.ForkId)},");
                sb.AppendLine($"                    {NullableIntLiteral(compensationSeedOccurrence.Scope.ForkPathIndex)},");
                sb.AppendLine($"                    {Literal(compensationSeedOccurrence.Step.StepName)},");
                sb.AppendLine("                    \"DiagnosticFork\",");
                sb.AppendLine($"                    out var edge{edgeIndex}FailureClaim))");
                sb.AppendLine("            {");
                sb.AppendLine("                return messages;");
                sb.AppendLine("            }");
                sb.AppendLine();
            }
        }

        sb.AppendLine($"            {countVar} = {admittedVar} + 1;");

        sb.AppendLine();
        sb.AppendLine("            // Append the WorkflowForked audit stream event at the single decision site,");
        sb.AppendLine("            // carrying the verified trigger and the evidence minted from recorded event ids.");
        sb.AppendLine("            session.Events.Append(");
        sb.AppendLine("                WorkflowId,");
        sb.AppendLine($"                new {eventName}(");
        sb.AppendLine("                    WorkflowId,");
        sb.AppendLine($"                    \"{SchemaVersionLiteral}\",");
        sb.AppendLine($"                    {triggerVar},");
        sb.AppendLine($"                    {evidenceVar},");
        sb.AppendLine("                    DateTimeOffset.UtcNow));");

        sb.AppendLine();
        sb.AppendLine("            logger.LogInformation(");
        sb.AppendLine("                \"Diagnostic fork admitted for workflow {WorkflowId} on trigger {Trigger}; seeding compensation to {Seed}\",");
        sb.AppendLine("                WorkflowId,");
        sb.AppendLine($"                {triggerVar},");
        sb.AppendLine($"                {seedLiteral});");

        if (canSeedCompensation && (!usesDerivedRuntime || compensationSeedOccurrence is not null))
        {
            sb.AppendLine();
            sb.AppendLine("            // Seed compensation via the merged Compensate/OnFailure trigger site (#140):");
            sb.AppendLine("            // the fork routes rollback to its declared compensation seed.");
            sb.AppendLine($"            messages.Add(new {triggerCommandName}(");
            sb.AppendLine("                WorkflowId,");
            sb.AppendLine($"                {seedLiteral},");
            sb.AppendLine("                \"Diagnostic fork remediation seeded by a permitted fork trigger.\",");
            sb.AppendLine("                \"DiagnosticFork\",");
            sb.AppendLine("                null)");
            sb.AppendLine("            {");
            if (compensationSeedOccurrence is null)
            {
                sb.AppendLine($"                FailureClaimId = MintLegacyFailureClaim({seedLiteral}),");
            }
            else
            {
                sb.AppendLine($"                ForwardOccurrenceKey = {Literal(compensationSeedOccurrence.StableKey)},");
                sb.AppendLine($"                CompensationScopeKey = ResolveCompensationScopeInstance({Literal(compensationSeedOccurrence.Scope.TemplateKey)}),");
                sb.AppendLine($"                CompensationScopeKind = {Literal(compensationSeedOccurrence.Scope.Kind.ToString())},");
                sb.AppendLine($"                CompensationLaneKey = {NullableLiteral(compensationSeedOccurrence.Scope.LaneKey)},");
                sb.AppendLine($"                CompensationForkId = {NullableLiteral(compensationSeedOccurrence.Scope.ForkId)},");
                sb.AppendLine($"                CompensationForkPathIndex = {NullableIntLiteral(compensationSeedOccurrence.Scope.ForkPathIndex)},");
                sb.AppendLine($"                CompensationJournalSequenceAtDispatch = edge{edgeIndex}FailureClaim.JournalSequenceAtDispatch,");
                sb.AppendLine($"                FailedForwardExecutionId = edge{edgeIndex}FailureClaim.ForwardExecutionId,");
                sb.AppendLine("                FailureOccurredAfterForwardCompletion = true,");
            }

            sb.AppendLine("            });");
        }

        sb.AppendLine("            return messages;");
        sb.AppendLine("        }");
        sb.AppendLine();
    }

    /// <summary>
    /// Maps a closed-trigger enum member name (PascalCase, carried verbatim in the IR) to
    /// its snake_case wire value — the cross-repo identity token consumers match on. The
    /// wire-vocabulary mapping is applied here at lowering, not in the generator IR.
    /// </summary>
    /// <param name="pascalName">The enum member name (e.g. <c>RatificationFailure</c>).</param>
    /// <returns>The snake_case wire value (e.g. <c>ratification_failure</c>).</returns>
    private static string PascalToSnake(string pascalName)
    {
        var sb = new StringBuilder(pascalName.Length + 4);
        for (var i = 0; i < pascalName.Length; i++)
        {
            var c = pascalName[i];
            if (char.IsUpper(c))
            {
                if (i > 0)
                {
                    sb.Append('_');
                }

                sb.Append(char.ToLowerInvariant(c));
            }
            else
            {
                sb.Append(c);
            }
        }

        return sb.ToString();
    }

    private static string Literal(string value) => SymbolDisplay.FormatLiteral(value, quote: true);

    private static string NullableLiteral(string? value) => value is null ? "null" : Literal(value);

    private static string NullableIntLiteral(int? value) => value?.ToString(
        System.Globalization.CultureInfo.InvariantCulture) ?? "null";
}
