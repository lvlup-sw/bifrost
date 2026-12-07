// -----------------------------------------------------------------------
// <copyright file="WorkflowIncrementalGenerator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

using Bifrost.Generators.Diagnostics;
using Bifrost.Generators.Emitters;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.Import;
using Bifrost.Generators.Models;
using Bifrost.Generators.Proof;
using Bifrost.Generators.Services;

namespace Bifrost.Generators;

/// <summary>
/// Incremental source generator that produces Phase enums and other artifacts
/// from workflow definitions marked with [Workflow] attribute.
/// </summary>
[Generator]
public sealed class WorkflowIncrementalGenerator : IIncrementalGenerator
{
    private static readonly DiagnosticDescriptor InvalidStepPlan = new(
        "BIFPLAN001", "Invalid typed step declaration", "{0}", "Bifrost", DiagnosticSeverity.Error, true);

    private static readonly ConditionalWeakTable<SyntaxTree, WorkflowTreeMemo> WorkflowMemoTable = new();
    private static readonly ConditionalWeakTable<SyntaxTree, OntologyNodeMemo> OntologyNodeMemoTable = new();

    private const string WorkflowAttributeFullName = "Bifrost.Attributes.WorkflowAttribute";

    /// <summary>
    /// The file-name convention for workflow-definition JSON <c>AdditionalFiles</c> the
    /// import front-end discovers (DR-12, #100). A file participates in JSON import when its
    /// path ends with this suffix (case-insensitive).
    /// </summary>
    internal const string WorkflowDefinitionFileSuffix = ".workflow.json";

    /// <summary>The tracking name of the import file-read pipeline step (incremental-cache test hook).</summary>
    internal const string ImportReadTrackingName = "BifrostWorkflowImportRead";

    /// <summary>The tracking name of the import analysis pipeline step (incremental-cache test hook).</summary>
    internal const string ImportAnalyzeTrackingName = "BifrostWorkflowImportAnalyze";

    /// <summary>The only wire-IR schema version the import front-end binds (DR-12).</summary>
    private const string SupportedSchemaVersion = "1.0";

    /// <summary>The placeholder surfaced in a version-skew diagnostic when no schemaVersion was declared.</summary>
    private const string MissingSchemaVersionText = "(none)";

    // Find all classes/structs with [Workflow] attribute
    //
    // DR-12 (#100), task 017 — the JSON import BRIDGE half. Combine each parsed
    // workflow-definition AdditionalFile with the compilation (needed to resolve wire
    // step monikers to CLR step symbols, task 016) and lower the importable subset to a
    // WorkflowModel via WireToModelBridge. The bridged model flows into the SAME
    // EmitWorkflowSources call the C#-authoring path uses — one lowering path, zero forked
    // emitter logic (INV-1). The malformed/schemaVersion failure modes stay owned by the
    // task-015 diagnostic pipeline above; this pipeline only lowers a well-formed, supported
    // document and surfaces the moniker-resolution diagnostics the bridge encounters.
    //
    // Register source output only after both front ends are available. Generated source hints
    // are global to the driver, so every C#/JSON model whose PascalCase emission identity
    // collides must be withheld before AddSource; the aggregate proof output reports the
    // stable build diagnostic.
    //
    // #167 — bind ontology actions to the merged C#/JSON workflow catalog and
    // prove every reachable action occurrence against the bound contract. The
    // proof consumes WorkflowModel rather than either authoring syntax so both
    // front ends share one fail-closed analysis path (INV-1).
    // #204 — a project declares itself the end of the binding chain with
    // <BifrostProofRequireLocalBindings>true</BifrostProofRequireLocalBindings>.
    // A library cannot know whether some consumer will supply the workflow its
    // action binds, so by default an unresolved binding whose contract was
    // exported is DEFERRED. An application knows it is the last compilation, and
    // this is how it says so: with the property set, a deferral is an error,
    // because there is no later build to discharge it.

    // DR-12 (#100) — the JSON import front-end (ingestion half). Discover
    // workflow-definition AdditionalFiles by the *.workflow.json convention, parse each
    // through task 026's vendored WireWorkflowReader, and surface malformed input and
    // schemaVersion skew as stable build diagnostics instead of crashing the generator.
    // The wire-IR -> WorkflowModel bridge and moniker resolution are separate tasks; here
    // the parsed DTO is only validated and its failure modes reported. The read step
    // (path + content) is separated from the analysis step so the incremental driver can
    // cache the parse when a file's content is unchanged and re-run it when it is edited.
    /// <inheritdoc />
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        ServiceDeclarationPipeline.Register(context);

        var importReads = context.AdditionalTextsProvider
            .Where(static text => IsWorkflowDefinitionFile(text.Path))
            .Select(static (text, ct) => ReadImportFile(text, ct))
            .WithTrackingName(ImportReadTrackingName);

        var parsedImports = importReads
            .Select(static (file, ct) => ParseImportFile(file, ct));

        var workflowImports = parsedImports
            .Select(static (parsed, _) => new ImportAnalysis(
                System.IO.Path.GetFileName(parsed.Path),
                parsed.Failure,
                parsed.Detail))
            .WithTrackingName(ImportAnalyzeTrackingName);

        context.RegisterSourceOutput(
            workflowImports,
            static (spc, analysis) => ReportImportDiagnostics(spc, analysis));

        var workflowDeclarations = context.SyntaxProvider
            .ForAttributeWithMetadataName(
                WorkflowAttributeFullName,
                predicate: static (node, _) => IsValidTargetNode(node),
                transform: static (ctx, ct) => TransformToResult(ctx, ct));
        var authoredWorkflowModels = workflowDeclarations
            .Where(static result => result.Model is not null)
            .Select(static (result, _) => result.Model!);
        var authoredArtifacts = workflowDeclarations
            .Where(static result => result.Model is not null)
            .Select(static (result, _) => new AuthoredWorkflowArtifact(result.Model!, result.PlanSource));

        var localStepCandidates = context.SyntaxProvider
            .CreateSyntaxProvider(
                predicate: static (node, _) => EquatableStepMonikerIndex.IsCandidateSyntaxNode(node),
                transform: static (ctx, ct) => EquatableStepMonikerIndex.TryExtractLocalCandidate(ctx, ct))
            .Where(static candidate => candidate.HasValue)
            .Select(static (candidate, _) => candidate!.Value)
            .Collect();

        var hasImportFiles = importReads
            .Collect()
            .Select(static (files, _) => !files.IsEmpty);

        var referencedStepCandidates = context.CompilationProvider
            .Combine(hasImportFiles)
            .Select(static (pair, ct) => pair.Right
                ? EquatableStepMonikerIndex.GetReferencedSteps(pair.Left, ct)
                : EquatableArray<EquatableStepCandidate>.Empty);

        var stepMonikerIndex = hasImportFiles
            .Combine(localStepCandidates)
            .Combine(referencedStepCandidates)
            .Select(static (data, _) => data.Left.Left
                ? EquatableStepMonikerIndex.Create(data.Left.Right, data.Right)
                : EquatableStepMonikerIndex.Empty);

        var bridgedImports = parsedImports
            .Combine(stepMonikerIndex)
            .Select(static (pair, ct) => BridgeImportFile(pair.Left, pair.Right, ct));
        var importedWorkflowModels = bridgedImports
            .Where(static result => result.Model is not null)
            .Select(static (result, _) => result.Model!);

        var authoredCollected = authoredWorkflowModels.Collect();
        var importedCollected = importedWorkflowModels.Collect();

        var authoredEmissionInput = authoredArtifacts
            .Combine(authoredCollected)
            .Combine(importedCollected);
        context.RegisterSourceOutput(authoredEmissionInput, static (spc, input) =>
        {
            var artifact = input.Left.Left;
            if (!HasEmissionCollision(
                    artifact.Model,
                    input.Left.Right,
                    input.Right))
            {
                if (artifact.PlanSource is { } plan)
                {
                    GeneratedCodeStamper.AddStampedSource(spc, plan.Hint, plan.Source);
                }

                EmitWorkflowSources(spc, artifact.Model);
            }
        });

        var importedEmissionInput = importedWorkflowModels
            .Combine(authoredCollected)
            .Combine(importedCollected);
        context.RegisterSourceOutput(importedEmissionInput, static (spc, input) =>
        {
            var model = input.Left.Left;
            if (!HasEmissionCollision(
                    model,
                    input.Left.Right,
                    input.Right))
            {
                EmitWorkflowSources(spc, model);
            }
        });

        var authoredDiagnostics = workflowDeclarations
            .SelectMany(static (result, _) => result.Diagnostics.AsImmutableArray())
            .Collect();
        var importedDiagnostics = bridgedImports
            .SelectMany(static (bridged, _) => bridged.Diagnostics.AsImmutableArray())
            .Collect();
        var combinedDiagnostics = authoredDiagnostics
            .Combine(importedDiagnostics)
            .Select(static (pair, _) => CombineDiagnostics(pair.Left, pair.Right));
        context.RegisterSourceOutput(combinedDiagnostics, static (spc, diagnostics) =>
        {
            foreach (var diagnostic in diagnostics.AsImmutableArray())
            {
                spc.ReportDiagnostic(diagnostic.ToDiagnostic());
            }
        });

        var requireLocalBindings = context.AnalyzerConfigOptionsProvider
            .Select(static (provider, _) =>
                provider.GlobalOptions.TryGetValue(
                    "build_property.BifrostProofRequireLocalBindings",
                    out var value)
                && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase));

        var localOntologyCandidateTrees = context.SyntaxProvider
            .CreateSyntaxProvider(
                predicate: static (node, _) => IsPotentialOntologyNode(node),
                transform: static (ctx, ct) => TryGetOntologyCandidateTrees(ctx, ct))
            .SelectMany(static (trees, _) => trees.AsImmutableArray())
            .Collect();

        var ontologyProofInputs = context.CompilationProvider
            .Combine(localOntologyCandidateTrees)
            .Combine(authoredCollected)
            .Combine(importedCollected)
            .Select(static (data, ct) =>
            {
                var compilation = data.Left.Left.Left;
                var ontologyTrees = data.Left.Left.Right;
                var authored = data.Left.Right;
                var imported = data.Right;
                return EquatableOntologyProofInputs.Create(
                    compilation,
                    ontologyTrees,
                    HasWorkflowProofObligations(authored, imported),
                    ct);
            });

        var workflowProofInput = authoredCollected
            .Combine(importedCollected)
            .Combine(ontologyProofInputs)
            .Combine(requireLocalBindings);

        context.RegisterSourceOutput(workflowProofInput, static (spc, input) =>
        {
            var proofInputs = input.Left.Right;
            if (!proofInputs.IsActive)
            {
                return;
            }

            var workflows = RehydrateForkLocations(input.Left.Left.Left.AddRange(input.Left.Left.Right));
            WorkflowBindingProofAnalyzer.AnalyzeFailClosed(
                spc, proofInputs, workflows, input.Right);
        });
    }

    private static bool HasEmissionCollision(
        WorkflowModel workflow,
        ImmutableArray<WorkflowModel> authored,
        ImmutableArray<WorkflowModel> imported)
    {
        var authoredCount = authored.Count(candidate => string.Equals(
            candidate.PascalName,
            workflow.PascalName,
            StringComparison.Ordinal));
        var importedCount = imported.Count(candidate => string.Equals(
            candidate.PascalName,
            workflow.PascalName,
            StringComparison.Ordinal));
        return authoredCount + importedCount > 1;
    }

    // Emit Phase enum
    //
    // Emit Commands
    //
    // Emit Events
    //
    // Emit Transitions
    //
    // Emit Saga
    //
    // Emit Context Assemblers (DR-6). Only steps that declared
    // .WithContext(...) produce a {Step}ContextAssembler; when no step
    // has context the emitter returns empty and no file is added, so a
    // context-free workflow keeps its prior generated-file set
    // byte-identical. The worker handler below wires each assembler into
    // its step's execution path.
    //
    // Emit Worker Handlers (Brain & Muscle pattern - Muscle component)
    //
    // Emit DI Extensions
    //
    // Emit Mermaid Diagram (as C# file with diagram in raw string constant)

    /// <summary>
    /// The single lowering path (INV-1): emits the full generated-source set for a
    /// <see cref="WorkflowModel"/> — phase enum, commands, events, transitions, saga, context
    /// assemblers, worker handlers, DI extensions, and the Mermaid diagram. BOTH the C#-authoring
    /// pipeline and the JSON import pipeline (task 017) feed their model through this one method, so
    /// the fork/loop/confidence (and every other) emitter has exactly one call site — an imported
    /// JSON workflow lowers through the IDENTICAL emitters as its C#-authored twin, with no forked
    /// emitter logic.
    /// </summary>
    /// <param name="spc">The source-production context.</param>
    /// <param name="model">The workflow model to lower.</param>
    internal static void EmitWorkflowSources(SourceProductionContext spc, WorkflowModel model)
    {
        var phaseSource = PhaseEnumEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PhaseEnumName}.g.cs", phaseSource);

        var commandsSource = CommandsEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Commands.g.cs", commandsSource);

        var eventsSource = EventsEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Events.g.cs", eventsSource);

        var transitionsSource = TransitionsEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Transitions.g.cs", transitionsSource);

        var sagaClassName = SagaEmitter.GetSagaClassName(model);
        var sagaSource = SagaEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{sagaClassName}.g.cs", sagaSource);

        var assemblersSource = ContextAssemblerEmitter.Emit(model);
        if (!string.IsNullOrWhiteSpace(assemblersSource))
        {
            GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Assemblers.g.cs", assemblersSource);
        }

        var handlersSource = WorkerHandlerEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Handlers.g.cs", handlersSource);

        var extensionsSource = ExtensionsEmitter.Emit(model);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Extensions.g.cs", extensionsSource);

        var diagramContent = MermaidEmitter.Emit(model);
        var diagramSource = WrapMermaidAsCSharp(model, diagramContent);
        GeneratedCodeStamper.AddStampedSource(spc, $"{model.PascalName}Diagram.g.cs", diagramSource);
    }

    // Malformed input is reported by the task-015 diagnostic pipeline; nothing to bridge.
    //
    // Only the supported schema version is bridged; version skew is reported by task 015.

    /// <summary>
    /// Bridges one parsed workflow-definition import file to the generator IR (task 017) using
    /// the compilation-free <see cref="EquatableStepMonikerIndex"/>.
    /// </summary>
    /// <param name="parsed">The pre-parsed import snapshot.</param>
    /// <param name="stepIndex">The value-equatable step moniker index.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The bridged model (or null) plus any moniker-resolution diagnostics.</returns>
    private static BridgedImport BridgeImportFile(
        ParsedImport parsed,
        EquatableStepMonikerIndex stepIndex,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        if (parsed.Failure != ImportFailure.None || parsed.Definition is null)
        {
            return BridgedImport.Empty;
        }

        var result = WireToModelBridge.Bridge(parsed.Definition, stepIndex, parsed.Path, ct);
        return new BridgedImport(
            DehydrateForkLocations(result.Model),
            EquatableDiagnostic.FromDiagnostics(result.Diagnostics));
    }

    private static bool IsValidTargetNode(SyntaxNode node)
    {
        return node is ClassDeclarationSyntax or StructDeclarationSyntax;
    }

    /// <summary>
    /// Whether an <c>AdditionalFile</c> path is a workflow-definition JSON document, matched by
    /// the <see cref="WorkflowDefinitionFileSuffix"/> convention (case-insensitive).
    /// </summary>
    /// <param name="path">The AdditionalFile path.</param>
    /// <returns><see langword="true"/> when the file participates in JSON import.</returns>
    private static bool IsWorkflowDefinitionFile(string? path) =>
        path is not null && path.EndsWith(WorkflowDefinitionFileSuffix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Reads an import <c>AdditionalText</c> into an equatable (path + content) value so the
    /// downstream parse step caches on content. The read is kept free of Roslyn objects
    /// (<c>SourceText</c>, <c>Location</c>) so the incremental cache key is a plain string pair.
    /// </summary>
    /// <param name="text">The workflow-definition AdditionalFile.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The path and full textual content of the file.</returns>
    private static ImportFile ReadImportFile(AdditionalText text, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var content = text.GetText(ct)?.ToString() ?? string.Empty;
        return new ImportFile(text.Path, content);
    }

    /// <summary>
    /// Parses an import file once through <see cref="WireWorkflowReader"/> for both diagnostic
    /// classification and downstream moniker bridging.
    /// </summary>
    /// <param name="file">The path + content read by <see cref="ReadImportFile"/>.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The parsed import snapshot keyed on path and text.</returns>
    private static ParsedImport ParseImportFile(ImportFile file, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        WorkflowDefinitionV1 definition;
        try
        {
            definition = WireWorkflowReader.Read(file.Text);
        }
        catch (JsonParseException ex)
        {
            return new ParsedImport(file.Path, file.Text, ImportFailure.Malformed, ex.Message, null);
        }

        if (!string.Equals(definition.SchemaVersion, SupportedSchemaVersion, StringComparison.Ordinal))
        {
            return new ParsedImport(
                file.Path,
                file.Text,
                ImportFailure.UnsupportedSchemaVersion,
                definition.SchemaVersion ?? MissingSchemaVersionText,
                null);
        }

        return new ParsedImport(file.Path, file.Text, ImportFailure.None, string.Empty, definition);
    }

    /// <summary>
    /// Materializes the import diagnostic (if any) from an <see cref="ImportAnalysis"/>. The
    /// <see cref="Diagnostic"/> — and its <see cref="Location"/> — are built here, at report
    /// time, rather than in the cached analysis step, so the incremental cache value stays a
    /// plain equatable record.
    /// </summary>
    /// <param name="spc">The source-production context.</param>
    /// <param name="analysis">The classified import outcome.</param>
    private static void ReportImportDiagnostics(SourceProductionContext spc, ImportAnalysis analysis)
    {
        switch (analysis.Failure)
        {
            case ImportFailure.Malformed:
                spc.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.MalformedWorkflowJson,
                    Location.None,
                    analysis.FileName,
                    analysis.Detail));
                break;

            case ImportFailure.UnsupportedSchemaVersion:
                spc.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.UnsupportedSchemaVersion,
                    Location.None,
                    analysis.FileName,
                    analysis.Detail));
                break;

            case ImportFailure.None:
            default:
                break;
        }
    }

    // Get workflow name and version from attribute
    //
    // Extract version (defaults to 1 if not provided)
    //
    // Extract persistence mode from named argument (defaults to SagaDocument)
    //
    // Check for empty/whitespace workflow name
    //
    // Safe: IsNullOrWhiteSpace guard above ensures workflowName is non-null
    //
    // Get namespace from symbol
    //
    // Safe: IsNullOrEmpty guard above ensures ns is non-null
    //
    // Parse step names from the DSL definition
    //
    // Preserve authored role provenance before recovery/path lowering folds additional
    // step types into the shared Steps collection. A CLR type may legitimately serve both
    // a normal forward occurrence and a dedicated OnFailure recovery occurrence.
    //
    // Extract state type name from Workflow<TState>
    //
    // Whether the state type exposes a public Phase property. Gates the
    // failure-handler Phase = State.Phase sync so a realistic state type
    // (no Phase member) never produces an uncompilable State.Phase reference.
    //
    // Validate event-sourced mode requires a state type
    //
    // Extract step models with type information
    //
    // Extract per-step context models (.WithContext(...)) so they can be folded
    // onto the matching step models (DR-6 T015). The parse already builds a
    // ContextModel per WithContext call; the merge (below) is what makes the
    // ContextAssemblerEmitter (previously dead) emit a {Step}ContextAssembler
    // and lets the worker handler assemble ontology-backed context before the
    // step runs.
    //
    // F5: the extraction stays here, but the MERGE is deferred to after ALL
    // step-model lowering completes (failure-handler steps, low-confidence
    // handler steps, compensation steps are appended to stepModels later). If
    // we merged now, .WithContext(...) declared on one of those off-main-flow
    // handler steps would never attach, because the handler step model is not
    // in stepModels yet. See the deferred merge just before the WorkflowModel
    // construction.
    //
    // Extract loop models for loop handler generation
    // Use original validName (not pascalName) to match runtime condition ID format
    //
    // Extract branch models for branch handler generation
    //
    // Extract fork models for parallel execution handler generation
    //
    // Extract diagnostic-fork edges into generator IR (DR-9, #151). The saga lowering
    // that consumes these is deferred; here they are only parsed and attached to the model.
    //
    // Extract failure handler models for saga handler generation
    //
    // A repeated recovery phase within one handler would generate duplicate dedicated
    // commands, events, handlers, and saga Handle signatures. Reject it with the existing
    // EffectiveName diagnostic, then collapse the invalid IR so the diagnostic itself does
    // not cascade into CS0101/CS0111 noise in generated output.
    //
    // Extract approval models for approval handler generation
    //
    // A workflow-bound action may only be proved against a topology the generator captured
    // in full. Keep this as inert IR metadata: runtime emission retains its established
    // best-effort behavior, while WorkflowBindingProofAnalyzer consumes the signal and fails
    // closed for dynamic callbacks/case collections that an extractor would otherwise drop.
    //
    // Include failure handler step names and step models in the overall lists
    // This ensures commands and worker handlers are generated for failure handler steps
    //
    // Estimate additional capacity needed from failure handlers
    //
    // Pre-allocate with estimated capacity to avoid reallocations
    //
    // Use HashSet for O(1) Contains lookups instead of O(n) List.Contains
    //
    // Add step models from failure handler (for worker handler generation)
    //
    // Include fork path step names and join step names in the overall step list
    //
    // Estimate additional capacity needed from fork paths and join steps
    //
    // Add fork path steps
    //
    // Add join step name for command generation
    //
    // Include loop exit branch step names in the overall step list
    // These are steps from Branch constructs that follow RepeatUntil loops
    //
    // Estimate additional capacity needed from loop exit branches
    //
    // Include approval rejection/escalation step names in the overall step list
    // These are steps from OnRejection and OnTimeout handlers in AwaitApproval constructs
    //
    // Estimate additional capacity needed from approval rejection/escalation steps
    //
    // Pre-allocate with estimated capacity to avoid reallocations
    //
    // Use HashSet for O(1) Contains lookups instead of O(n) List.Contains
    //
    // Include low-confidence handler step names and step models in the overall
    // lists (DR-5). A step's .RequireConfidence(t).OnLowConfidence(alt => alt.Then<H>())
    // captures the handler step H only as a ConfidenceModel descriptor; lowering it here
    // (mirroring failure-handler / approval step lowering) gives H its own phase, worker
    // handler, start/completed commands and events, and a terminal saga completed handler.
    // The saga's confidence-gated completed handler then routes to Start{H}Command via a
    // Wolverine cascade when the result confidence is below the threshold (INV-1).
    // Lower EVERY step in each OnLowConfidence handler chain (G-4 / #139), in order. Before
    // #139 only the first Then<T> was lowered; a multi-step chain now contributes all of its
    // steps so the chain runs end to end. The chain's ordered Steps are the source of truth;
    // OnLowConfidenceHandlerStep (the first step) is retained only for the saga routing surface.
    //
    // DR-4 (#145 gap A): a fork-path step's confidence gate lowers into the fork
    // PATH-COMPLETED handler (the LAST step of each path — "the fork handler"). Lower
    // that step's OnLowConfidence handler chain exactly like a top-level gated step's,
    // so Start{H}Command, the worker handler, the phase, the events and a terminal
    // completed handler all exist and the path handler can cascade to the chain
    // (INV-1). Only the last step of each path is gated here; an intermediate
    // (non-last) fork-path step's confidence stays inert and is structurally guarded.
    //
    // Track the lowered handler step names so the saga emitter can keep them off the
    // main linear flow (they must not displace the workflow's terminal step nor be
    // chained to as a normal "next" step).
    //
    // Check for missing steps
    //
    // Context-aware duplicate step detection.
    // Use raw steps (no deduplication) with execution context:
    // - Duplicates in Linear context: ERROR
    // - Duplicates in ForkPath context: ERROR (parallel paths share one saga)
    // - Duplicates in BranchPath context only: allowed — exclusive cases route
    //   the shared completed handler by the live case (Option B).
    //
    // Use EffectiveName (= InstanceName ?? StepName). Same type with different instance
    // names is not a duplicate-name error. A BranchPath-only group is not either —
    // but ONLY under the two conditions the shared live-case handler actually relies on:
    //  1. Every occurrence resolves to the SAME step TYPE. ExtractStepModels groups by
    //     phase name and keeps the first StepModel, so `.Then<ManualReview>("Review")`
    //     and `.Then<AutoReview>("Review")` collapse to one Review artifact and the
    //     second case routes into the first case's handler.
    //  2. Every occurrence lives in the SAME branch. Exclusivity is a property of one
    //     branch's cases, not of branches: two branch points execute in sequence, so a
    //     name shared across them is not exclusive. The shared handler resolves the live
    //     case by re-reading that branch's discriminator, and the saga records no
    //     branch-path identity that could say which branch it is currently in.
    // Either condition failing is a genuine duplicate name that routing cannot
    // disambiguate, so it is reported as WorkflowDiagnostics.DuplicateStepName at the
    // analyzer tier (INV-5: the earliest tier that can catch it).
    //
    // Validate workflow starts with StartWith<T>()
    //
    // Validate that all Fork constructs are followed by Join
    //
    // Validate workflow ends with Finally<T>() (Warning only - does not block generation)
    //
    // Validate all loops have non-empty bodies
    //
    // Validate per-step resilience configuration (DR-8 / INV-5; the resilience AGWF
    // diagnostics). These are advisory signals over the parsed IR (StepModel.Retry/
    // Timeout/Compensation/Confidence): some mirror builder-runtime throws (retry < 1,
    // confidence ∉ [0,1]) so consumers get the same signal at compile time and can
    // suppress it by id; others (non-positive timeout, RequireConfidence without
    // OnLowConfidence, Compensate<T> non-step) are net-new. They do not gate code
    // generation — the builder runtime / C# generic constraint already enforce them.
    //
    // Return null model (no code generation) when there are errors
    //
    // Fold compensation (rollback) step TYPES into the step-model list so the
    // emitters that key off model.Steps (worker handler, worker command,
    // completed event, DI registration) produce the artifacts that let the
    // rollback step RUN via the proven main-flow worker dispatch (DR-3 T008).
    //
    // Crucially the compensation step is folded into the step MODELS only, NOT
    // into stepNames: stepNames is the saga's linear chain, so adding it there
    // would run the rollback on the happy path. The compensation step is reached
    // exclusively via the saga compensation handler chain
    // (SagaCompensationComponentEmitter), which dispatches its worker command
    // only when the trigger failure-handler command arrives.
    //
    // Deferred context merge (F5): fold each .WithContext(...) ContextModel onto
    // its declaring step model AFTER all step-model lowering has completed —
    // failure-handler steps, low-confidence handler steps, and compensation
    // steps are all in stepModels by now. Merging earlier left context declared
    // on those off-main-flow handler steps unattached, so the assembler was
    // never emitted (F5) and never registered (F3, ExtensionsEmitter). The
    // ContextModel is keyed by the declaring step's name, so it binds to the
    // matching step regardless of where in the flow the step lives.
    //
    // In local function AddApprovalSteps:
    // Add rejection steps
    //
    // Add escalation steps
    //
    // Recursively process nested approvals

    // Pre-allocate with estimated capacity to avoid reallocations
    // Use HashSet for O(1) Contains lookups instead of O(n) List.Contains
    // Pre-allocate with estimated capacity to avoid reallocations
    // Use HashSet for O(1) Contains lookups instead of O(n) List.Contains
    //
    //
    // Every extractor below builds StepModels, whose factory throws on a non-identifier
    // instance or loop name. Reject those names first so the extraction never runs on them.
    // Convert kebab-case to PascalCase for enum name
    // Termination reachability (#155). The model now carries both the declared terminal and
    // every construct that contributes an appended step name, so whether the main flow ends
    // where the author said it does is decidable right here — the earliest tier that can
    // answer it, and the only one most contributors can run. The classification is passed in
    // rather than read inside the guard so the counterfactual is testable.
    // The retired builder syntax remains accessible to internal regression fixtures.
    // Public workflow declarations must supply a plan before the extractor interprets
    // any expression as topology, even when user code defines its own builder types.
    private static WorkflowGeneratorResult TransformToResult(
        GeneratorAttributeSyntaxContext context,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        var authoringCompilation = context.SemanticModel.Compilation;
        var stamp = CompilationDeclarationFingerprint.GetStamp(authoringCompilation);
        var treeMemo = WorkflowMemoTable.GetOrCreateValue(context.TargetNode.SyntaxTree);
        if (WorkflowBindingProofAnalyzer.ProofFaultInjection is null
            && treeMemo.TryGet(context.TargetNode.Span, stamp, authoringCompilation, out var cachedResult))
        {
            return cachedResult;
        }

        var diagnostics = new List<Diagnostic>();

        var attribute = context.Attributes.FirstOrDefault();
        if (attribute is null || attribute.ConstructorArguments.Length < 1)
        {
            return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        var workflowName = attribute.ConstructorArguments[0].Value as string;

        var version = 1;
        if (attribute.ConstructorArguments.Length >= 2
            && attribute.ConstructorArguments[1].Value is int v)
        {
            version = v;
        }

        var persistenceMode = Models.PersistenceMode.SagaDocument;
        foreach (var namedArg in attribute.NamedArguments)
        {
            if (namedArg.Key == "Persistence" && namedArg.Value.Value is int pm)
            {
                if (!Enum.IsDefined(typeof(Models.PersistenceMode), pm))
                {
                    var location = GetAttributeLocation(context);
                    diagnostics.Add(Diagnostic.Create(
                        WorkflowDiagnostics.InvalidPersistenceMode,
                        location,
                        workflowName ?? "<unknown>",
                        pm));
                    return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
                }

                persistenceMode = (Models.PersistenceMode)pm;
            }
        }

        if (string.IsNullOrWhiteSpace(workflowName))
        {
            var location = GetAttributeLocation(context);
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.EmptyWorkflowName,
                location));
            return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        var validName = workflowName!;

        var symbol = context.TargetSymbol as INamedTypeSymbol;
        var ns = symbol?.ContainingNamespace?.ToDisplayString();
        if (string.IsNullOrEmpty(ns) || ns == "<global namespace>")
        {
            var location = GetAttributeLocation(context);
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.InvalidNamespace,
                location,
                validName));
            return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        var validNs = ns!;

        var node = context.TargetNode;
        var semanticModel = context.SemanticModel;
        StepPlanSource? planSource = null;
        var isSagaWorkflow = StepPlanLowerer.IsSagaWorkflow(symbol);
        var plans = symbol!.GetMembers().OfType<IPropertySymbol>().Where(StepPlanLowerer.IsPlan).ToArray();
        if (plans.Length == 0
            && (isSagaWorkflow
                || authoringCompilation.GetTypeByMetadataName("Bifrost.Abstractions.IWorkflowState")
                    ?.ContainingAssembly.GivesAccessTo(symbol.ContainingAssembly) != true))
        {
            diagnostics.Add(Diagnostic.Create(InvalidStepPlan, GetAttributeLocation(context),
                isSagaWorkflow
                    ? "Override Flow on the SagaWorkflow<TState> declaration."
                    : "Declare the workflow with a static StepPlan<TState> property."));
            return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        if (plans.Length > 0)
        {
            try
            {
                if (plans.Length != 1)
                {
                    throw new InvalidOperationException("Declare one StepPlan per workflow.");
                }

                planSource = StepPlanSource.Create(context, plans[0], validName, ct);
                node = planSource.Declaration;
                semanticModel = planSource.Model;
            }
            catch (Exception error) when (error is InvalidOperationException or KeyNotFoundException)
            {
                diagnostics.Add(Diagnostic.Create(InvalidStepPlan, plans[0].Locations.FirstOrDefault(), error.Message));
                return new WorkflowGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
            }
        }

        var declarationLocation = plans.Length == 1 ? plans[0].Locations[0] : GetAttributeLocation(context);
        var (rawModel, rawDiagnostics) = ReadStepWorkflow(new(node, semanticModel, declarationLocation), validName, validNs, version, persistenceMode, ct);
        WorkflowGeneratorResult finalResult;
        if (planSource is null)
        {
            finalResult = new WorkflowGeneratorResult(
                DehydrateForkLocations(rawModel),
                EquatableDiagnostic.FromDiagnostics(rawDiagnostics));
        }
        else
        {
            var mapped = rawDiagnostics.Select(d => d.Location.SourceTree == planSource.Tree
                ? Diagnostic.Create(d.Id, d.Descriptor.Category, d.GetMessage(), d.Severity, d.DefaultSeverity,
                    d.Descriptor.IsEnabledByDefault, d.WarningLevel, d.Descriptor.Title, d.Descriptor.Description,
                    d.Descriptor.HelpLinkUri, declarationLocation, null, d.Descriptor.CustomTags, d.Properties)
                : d).ToArray();
            var workflow = rawModel;
            if (workflow is not null && planSource.IsInstancePlan)
            {
                workflow = workflow with { DefinitionTypeName = symbol!.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) };
            }

            if (workflow?.Forks is { Count: > 0 } forks)
            {
                var capturedDeclaration = EquatableLocation.FromLocation(declarationLocation);
                workflow = workflow with
                {
                    Forks = forks.Select(f => f with { SourceLocation = null, AuthoredLocation = capturedDeclaration }).ToArray(),
                };
            }

            finalResult = new WorkflowGeneratorResult(
                workflow,
                EquatableDiagnostic.FromDiagnostics(mapped),
                (planSource.Hint, planSource.Source));
        }

        if (finalResult.Diagnostics.IsEmpty && WorkflowBindingProofAnalyzer.ProofFaultInjection is null)
        {
            var declaringTrees = CompilationDeclarationFingerprint.GetDeclaringTrees(
                symbol,
                context.TargetNode.SyntaxTree);
            treeMemo.Store(context.TargetNode.Span, stamp, declaringTrees, finalResult);
        }

        return finalResult;
    }

    private sealed record StepWorkflowInput(SyntaxNode TargetNode, SemanticModel SemanticModel, Location Location);

    private static (WorkflowModel? Model, List<Diagnostic> Diagnostics) ReadStepWorkflow(StepWorkflowInput context, string validName, string validNs,
        int version, Models.PersistenceMode persistenceMode, CancellationToken ct)
    {
        var diagnostics = new List<Diagnostic>();
        var baseParseContext = FluentDslParseContext.Create(context.TargetNode, context.SemanticModel, null, ct);
        var identifierDiagnostics = StepExtractor.CollectInvalidIdentifierDiagnostics(baseParseContext, validName);
        if (identifierDiagnostics.Count > 0)
        {
            diagnostics.AddRange(identifierDiagnostics);
            return (null, diagnostics);
        }

        var pascalName = ToPascalCase(validName);
        var validNameContext = baseParseContext.WithWorkflowName(validName);
        var pascalNameContext = baseParseContext.WithWorkflowName(pascalName);

        var rawSteps = StepExtractor.ExtractRawStepInfos(baseParseContext);
        var collapsedSteps = StepExtractor.CollapseStepInfos(rawSteps);

        var stepNamesList = new List<string>(collapsedSteps.Count);
        var mainFlowStepPhaseNames = new List<string>(collapsedSteps.Count);
        var mainFlowSeen = new HashSet<string>(StringComparer.Ordinal);
        var forwardStepTypeNames = new List<string>(collapsedSteps.Count);
        var forwardTypeSeen = new HashSet<string>(StringComparer.Ordinal);
        var forwardStepPhaseNames = new List<string>(collapsedSteps.Count);
        var forwardPhaseSeen = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 0; i < collapsedSteps.Count; i++)
        {
            var step = collapsedSteps[i];
            stepNamesList.Add(step.PhaseName);
            if (step.Context == StepContext.Linear && mainFlowSeen.Add(step.PhaseName))
            {
                mainFlowStepPhaseNames.Add(step.PhaseName);
            }

            if (forwardTypeSeen.Add(step.StepName))
            {
                forwardStepTypeNames.Add(step.StepName);
            }

            if (forwardPhaseSeen.Add(step.PhaseName))
            {
                forwardStepPhaseNames.Add(step.PhaseName);
            }
        }

        IReadOnlyList<string> stepNames = stepNamesList;

        var stateTypeName = StateTypeExtractor.Extract(baseParseContext);
        var stateHasPhaseProperty = StateTypeExtractor.StateHasPhaseProperty(baseParseContext);

        if (persistenceMode == Models.PersistenceMode.EventSourced
            && string.IsNullOrEmpty(stateTypeName))
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.EventSourcedRequiresState,
                location,
                validName));
            return (null, diagnostics);
        }

        var stepModels = StepExtractor.ExtractStepModels(baseParseContext);
        var contextModels = ContextModelExtractor.Extract(baseParseContext);
        var loopModels = LoopExtractor.Extract(validNameContext);
        var branchModels = BranchExtractor.Extract(pascalNameContext);
        var forkModels = ForkExtractor.Extract(pascalNameContext);
        var diagnosticForkModels = DiagnosticForkExtractor.Extract(validNameContext, diagnostics);
        var failureHandlerModels = FailureHandlerExtractor.Extract(pascalNameContext);

        var duplicateFailureStepNames = failureHandlerModels
            .SelectMany(handler => handler.StepPhaseNames
                .GroupBy(static name => name, StringComparer.Ordinal)
                .Where(static occurrences => occurrences.Count() > 1)
                .Select(static occurrences => occurrences.Key))
            .Distinct(StringComparer.Ordinal)
            .ToList();
        if (duplicateFailureStepNames.Count > 0)
        {
            failureHandlerModels = failureHandlerModels
                .Select(CollapseDuplicateFailureHandlerPhases)
                .ToList();
        }

        var approvalModels = ApprovalExtractor.Extract(validNameContext);
        var topologyClosureFailures = TopologyClosureInspector.Extract(validNameContext);

        if (failureHandlerModels.Count > 0)
        {
            var estimatedAdditionalSteps = failureHandlerModels.Sum(h => h.StepPhaseNames.Count);
            var estimatedAdditionalModels = failureHandlerModels.Sum(h => h.Steps?.Count ?? 0);

            var allStepNames = new List<string>(stepNames.Count + estimatedAdditionalSteps);
            allStepNames.AddRange(stepNames);
            var allStepModels = new List<StepModel>(stepModels.Count + estimatedAdditionalModels);
            allStepModels.AddRange(stepModels);

            var existingStepNames = new HashSet<string>(stepNames, StringComparer.Ordinal);
            var existingStepModelNames = new HashSet<string>(stepModels.Select(s => s.PhaseName), StringComparer.Ordinal);

            foreach (var handler in failureHandlerModels)
            {
                foreach (var handlerStep in handler.StepPhaseNames)
                {
                    if (!existingStepNames.Contains(handlerStep))
                    {
                        allStepNames.Add(handlerStep);
                        existingStepNames.Add(handlerStep);
                    }
                }

                if (handler.Steps is not null)
                {
                    foreach (var handlerStepModel in handler.Steps)
                    {
                        if (!existingStepModelNames.Contains(handlerStepModel.PhaseName))
                        {
                            allStepModels.Add(handlerStepModel);
                            existingStepModelNames.Add(handlerStepModel.PhaseName);
                        }
                    }
                }
            }

            stepNames = allStepNames;
            stepModels = allStepModels;
        }

        if (forkModels.Count > 0)
        {
            var estimatedAdditionalSteps = forkModels.Sum(f =>
                f.Paths.Sum(p => p.StepNames.Count) + (string.IsNullOrEmpty(f.JoinStepName) ? 0 : 1));

            var allStepNames = new List<string>(stepNames.Count + estimatedAdditionalSteps);
            allStepNames.AddRange(stepNames);

            var existingStepNames = new HashSet<string>(stepNames, StringComparer.Ordinal);

            foreach (var fork in forkModels)
            {
                foreach (var path in fork.Paths)
                {
                    foreach (var pathStep in path.StepNames)
                    {
                        if (!existingStepNames.Contains(pathStep))
                        {
                            allStepNames.Add(pathStep);
                            existingStepNames.Add(pathStep);
                        }
                    }
                }

                if (!string.IsNullOrEmpty(fork.JoinStepName) && !existingStepNames.Contains(fork.JoinStepName))
                {
                    allStepNames.Add(fork.JoinStepName);
                    existingStepNames.Add(fork.JoinStepName);
                }
            }

            stepNames = allStepNames;
        }

        if (loopModels.Count > 0)
        {
            var estimatedAdditionalSteps = loopModels
                .Where(l => l.BranchOnExit is not null)
                .Sum(l => l.BranchOnExit!.Cases.Sum(c => c.StepNames.Count));

            var allStepNames = new List<string>(stepNames.Count + estimatedAdditionalSteps);
            allStepNames.AddRange(stepNames);

            var existingStepNames = new HashSet<string>(stepNames, StringComparer.Ordinal);

            foreach (var loop in loopModels)
            {
                if (loop.BranchOnExit is not null)
                {
                    foreach (var branchCase in loop.BranchOnExit.Cases)
                    {
                        foreach (var branchStep in branchCase.StepNames)
                        {
                            if (!existingStepNames.Contains(branchStep))
                            {
                                allStepNames.Add(branchStep);
                                existingStepNames.Add(branchStep);
                            }
                        }
                    }
                }
            }

            stepNames = allStepNames;
        }

        if (approvalModels.Count > 0)
        {
            static int CountApprovalSteps(IReadOnlyList<ApprovalModel>? approvals)
            {
                if (approvals is null)
                {
                    return 0;
                }

                var count = 0;
                foreach (var approval in approvals)
                {
                    count += approval.RejectionSteps?.Count ?? 0;
                    count += approval.EscalationSteps?.Count ?? 0;
                    count += CountApprovalSteps(approval.NestedEscalationApprovals);
                }

                return count;
            }

            var estimatedAdditionalSteps = CountApprovalSteps(approvalModels);

            var allStepNames = new List<string>(stepNames.Count + estimatedAdditionalSteps);
            allStepNames.AddRange(stepNames);
            var allStepModels = new List<StepModel>(stepModels.Count + estimatedAdditionalSteps);
            allStepModels.AddRange(stepModels);

            var existingStepNamesSet = new HashSet<string>(stepNames, StringComparer.Ordinal);
            var existingStepModelNames = new HashSet<string>(stepModels.Select(s => s.StepName), StringComparer.Ordinal);

            void AddApprovalSteps(IReadOnlyList<ApprovalModel>? approvals)
            {
                if (approvals is null)
                {
                    return;
                }

                foreach (var approval in approvals)
                {
                    if (approval.RejectionSteps is not null)
                    {
                        foreach (var step in approval.RejectionSteps)
                        {
                            if (!existingStepNamesSet.Contains(step.StepName))
                            {
                                allStepNames.Add(step.StepName);
                                existingStepNamesSet.Add(step.StepName);
                            }

                            if (!existingStepModelNames.Contains(step.StepName))
                            {
                                allStepModels.Add(step);
                                existingStepModelNames.Add(step.StepName);
                            }
                        }
                    }

                    if (approval.EscalationSteps is not null)
                    {
                        foreach (var step in approval.EscalationSteps)
                        {
                            if (!existingStepNamesSet.Contains(step.StepName))
                            {
                                allStepNames.Add(step.StepName);
                                existingStepNamesSet.Add(step.StepName);
                            }

                            if (!existingStepModelNames.Contains(step.StepName))
                            {
                                allStepModels.Add(step);
                                existingStepModelNames.Add(step.StepName);
                            }
                        }
                    }

                    AddApprovalSteps(approval.NestedEscalationApprovals);
                }
            }

            AddApprovalSteps(approvalModels);
            stepNames = allStepNames;
            stepModels = allStepModels;
        }

        var confidenceHandlerSteps = stepModels
            .Where(s => s.Confidence?.OnLowConfidenceHandlerChain is not null)
            .SelectMany(s => s.Confidence!.OnLowConfidenceHandlerChain!.Steps)
            .ToList();

        foreach (var fork in forkModels)
        {
            foreach (var path in fork.Paths)
            {
                if (path.Steps.Count == 0)
                {
                    continue;
                }

                var lastStep = path.Steps[path.Steps.Count - 1];
                if (lastStep.Confidence?.OnLowConfidenceHandlerChain is not null)
                {
                    confidenceHandlerSteps.AddRange(lastStep.Confidence.OnLowConfidenceHandlerChain.Steps);
                }
            }
        }

        List<string>? confidenceHandlerStepNames = null;

        if (confidenceHandlerSteps.Count > 0)
        {
            confidenceHandlerStepNames = new List<string>(confidenceHandlerSteps.Count);
            var allStepNames = new List<string>(stepNames.Count + confidenceHandlerSteps.Count);
            allStepNames.AddRange(stepNames);
            var allStepModels = new List<StepModel>(stepModels.Count + confidenceHandlerSteps.Count);
            allStepModels.AddRange(stepModels);

            var existingStepNames = new HashSet<string>(stepNames, StringComparer.Ordinal);
            var existingStepModelNames = new HashSet<string>(stepModels.Select(s => s.StepName), StringComparer.Ordinal);

            foreach (var handlerStep in confidenceHandlerSteps)
            {
                confidenceHandlerStepNames.Add(handlerStep.StepName);

                if (!existingStepNames.Contains(handlerStep.StepName))
                {
                    allStepNames.Add(handlerStep.StepName);
                    existingStepNames.Add(handlerStep.StepName);
                }

                if (!existingStepModelNames.Contains(handlerStep.StepName))
                {
                    allStepModels.Add(handlerStep);
                    existingStepModelNames.Add(handlerStep.StepName);
                }
            }

            stepNames = allStepNames;
            stepModels = allStepModels;
        }

        if (stepNames.Count == 0)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.NoStepsFound,
                location,
                validName));
        }

        var branchIdsByStepName = BuildBranchIdsByStepName(branchModels, loopModels);
        var duplicateSteps = rawSteps
            .GroupBy(s => s.EffectiveName)
            .Where(g => g.Count() > 1
                && (g.Any(s => s.Context != StepContext.BranchPath)
                    || g.Select(s => s.StepName).Distinct(StringComparer.Ordinal).Count() > 1
                    || SpansMultipleBranches(branchIdsByStepName, g.Key)))
            .Select(g => g.Key)
            .ToList();
        duplicateSteps.AddRange(duplicateFailureStepNames.Where(name =>
            !duplicateSteps.Contains(name, StringComparer.Ordinal)));

        foreach (var duplicate in duplicateSteps)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.DuplicateStepName,
                location,
                duplicate,
                validName));
        }

        var (hasStartWith, firstMethodName) = ValidateStartsWith(baseParseContext);

        if (!hasStartWith && firstMethodName is not null)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.MissingStartWith,
                location,
                validName,
                firstMethodName));
        }

        var hasForkWithoutJoin = forkModels.Any(f => string.IsNullOrEmpty(f.JoinStepName));
        if (hasForkWithoutJoin)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.ForkWithoutJoin,
                location,
                validName));
        }

        var (hasFinally, hasSteps) = ValidateEndsWith(baseParseContext);

        if (!hasFinally && hasSteps)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.MissingFinally,
                location,
                validName));
        }

        var emptyLoops = FindEmptyLoops(baseParseContext);

        foreach (var emptyLoopName in emptyLoops)
        {
            var location = context.Location;
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.LoopWithoutBody,
                location,
                emptyLoopName,
                validName));
        }

        ReportResilienceDiagnostics(stepModels, approvalModels, validName, context.Location, diagnostics);

        var hasDuplicatePermittedForkTrigger = diagnostics.Exists(
            static d => d.Id == WorkflowDiagnostics.DuplicatePermittedForkTrigger.Id);
        var hasDuplicateCompensationSeed = diagnostics.Exists(
            static d => d.Id == WorkflowDiagnostics.DuplicateCompensationSeed.Id);
        var hasMalformedDiagnosticFork = diagnostics.Exists(
            static d => d.Id == WorkflowDiagnostics.WorkflowContractUnprovable.Id);

        var hasErrors = duplicateSteps.Count > 0
            || (!hasStartWith && firstMethodName is not null)
            || hasForkWithoutJoin
            || emptyLoops.Count > 0
            || hasDuplicatePermittedForkTrigger
            || hasDuplicateCompensationSeed
            || hasMalformedDiagnosticFork;
        if (hasErrors)
        {
            return (null, diagnostics);
        }

        if (stepModels.Any(s => s.Compensation is not null))
        {
            var allStepModels = new List<StepModel>(stepModels);
            var existingModelNames = new HashSet<string>(
                stepModels.Select(s => s.StepName),
                StringComparer.Ordinal);

            foreach (var step in stepModels)
            {
                if (step.Compensation is null)
                {
                    continue;
                }

                var compTypeName = step.Compensation.CompensationStepTypeName;
                var compStepName = NamingHelper.GetSimpleTypeName(compTypeName);

                if (existingModelNames.Add(compStepName))
                {
                    allStepModels.Add(StepModel.Create(compStepName, compTypeName));
                }
            }

            stepModels = allStepModels;
        }

        if (contextModels.Count > 0)
        {
            var contextByStep = new Dictionary<string, ContextModel>(StringComparer.Ordinal);
            foreach (var (stepName, contextModel) in contextModels)
            {
                contextByStep[stepName] = contextModel;
            }

            var mergedStepModels = new List<StepModel>(stepModels.Count);
            foreach (var step in stepModels)
            {
                if (step.Context is null && contextByStep.TryGetValue(step.StepName, out var ctxModel))
                {
                    mergedStepModels.Add(step with { Context = ctxModel });
                }
                else
                {
                    mergedStepModels.Add(step);
                }
            }

            stepModels = mergedStepModels;
        }

        var model = new WorkflowModel(
            WorkflowName: validName,
            PascalName: pascalName,
            Namespace: validNs,
            StepNames: stepNames,
            StateTypeName: stateTypeName,
            Version: version,
            PersistenceMode: persistenceMode,
            Steps: stepModels,
            Loops: loopModels,
            Branches: branchModels,
            FailureHandlers: failureHandlerModels,
            Forks: forkModels,
            ApprovalPoints: approvalModels,
            ConfidenceHandlerStepNames: confidenceHandlerStepNames,
            DiagnosticForks: diagnosticForkModels)
        {
            StateHasPhaseProperty = stateHasPhaseProperty,
            MainFlowStepPhaseNames = mainFlowStepPhaseNames,
            ForwardStepPhaseNames = forwardStepPhaseNames,
            ForwardStepTypeNames = forwardStepTypeNames,
            TopologyClosureFailures = topologyClosureFailures,
        };

        if (RetryAttemptLimitGuard.Report(model, context.Location, diagnostics))
        {
            return (null, diagnostics);
        }

        var declaredTerminalStepName = baseParseContext.FinallyInvocation is not null
            && StepExtractor.TryGetStepName(baseParseContext.FinallyInvocation, context.SemanticModel, out var termName)
                ? termName
                : null;

        TerminalReachabilityGuard.Report(
            model,
            MainFlowClassification.For(model).OffMainFlowStepNames,
            declaredTerminalStepName,
            context.Location,
            diagnostics);

        return (model, diagnostics);
    }

    // CompensateNotAStep — Compensate<T> where T is not a registered IWorkflowStep<TState>.
    //
    // ConfidenceThresholdOutOfRange — RequireConfidence(x) with x outside [0.0, 1.0].
    //
    // RequireConfidenceWithoutHandler — RequireConfidence with no OnLowConfidence handler.
    //
    // RetryMaxAttemptsBelowOne — retry maxAttempts < 1.
    //
    // NonPositiveTimeout — non-positive WithTimeout.
    //
    // A compensation deadline is an independent execution bound. Letting a zero or
    // negative value reach the rollback emitter would create a structurally invalid
    // journal entry and defer an authoring error until runtime.
    //
    // DeclaredButInert (#145) — confidence gating declared on the step an approval
    // checkpoint follows. The configure lambda reaches the IR (so an out-of-range threshold
    // still surfaces the ConfidenceThresholdOutOfRange code) and the OnLowConfidence chain is
    // even lowered into its own phase, start command and worker handler — but that step's
    // completed handler becomes the approval-request handler, which asks for the decision and
    // returns. The threshold comparison is never emitted, so the declared handler chain is
    // unreachable and the score is silently ignored.
    // Scoped deliberately: every other position where confidence can be declared now lowers.
    // Intermediate path and loop-body steps reach the generic completed handler, whose gate
    // applies no position test; a fork path's last step is gated by the fork path-completed
    // handler, a loop body's last step by the loop completed handler, and a branch case's
    // last step — either kind — by the branch path-end handler.
    // Top-level only, by construction — do NOT recurse into NestedEscalationApprovals here,
    // even though the neighbouring approval walks (CountApprovalSteps, AddApprovalSteps,
    // MainFlowClassification.ClassifyApprovalSteps) all do. Two independent reasons:
    //   1. A nested approval's PrecedingStepName is the literal placeholder "Escalation"
    //      (ApprovalExtractor.cs:352), not a step name, so the lookup below would search for
    //      a phase no construct ever creates and report nothing.
    //   2. The displacement this diagnostic reports only happens to a step whose completed
    //      handler is replaced by an approval-request handler, which is true only for
    //      approvals in model.ApprovalPoints. A nested approval is entered from the parent's
    //      timeout cascade instead.

    //
    //
    /// <summary>
    /// Reports the per-step resilience diagnostics (DR-8 / INV-5) over the parsed step
    /// models. Each reported diagnostic carries a stable, suppressible AGWF id.
    /// </summary>
    /// <param name="stepModels">The parsed step models whose resilience IR is validated.</param>
    /// <param name="approvalModels">The parsed approval points, used to detect declared-but-inert config on the step an approval checkpoint follows.</param>
    /// <param name="workflowName">The validated workflow name, threaded into messages.</param>
    /// <param name="location">The diagnostic location (the workflow attribute).</param>
    /// <param name="diagnostics">The diagnostics accumulator to append to.</param>
    internal static void ReportResilienceDiagnostics(
        IReadOnlyList<StepModel> stepModels,
        IReadOnlyList<ApprovalModel> approvalModels,
        string workflowName,
        Location location,
        List<Diagnostic> diagnostics)
    {
        foreach (var step in stepModels)
        {
            if (step.Compensation is { IsRegisteredStep: false } compensation)
            {
                diagnostics.Add(Diagnostic.Create(
                    WorkflowDiagnostics.CompensateNotAStep,
                    location,
                    step.EffectiveName,
                    workflowName,
                    compensation.CompensationStepTypeName));
            }

            if (step.Confidence is { } confidence)
            {
                if (confidence.Threshold < 0.0 || confidence.Threshold > 1.0)
                {
                    diagnostics.Add(Diagnostic.Create(
                        WorkflowDiagnostics.ConfidenceThresholdOutOfRange,
                        location,
                        step.EffectiveName,
                        workflowName,
                        confidence.Threshold));
                }

                if (confidence.OnLowConfidenceHandlerStep is null)
                {
                    diagnostics.Add(Diagnostic.Create(
                        WorkflowDiagnostics.RequireConfidenceWithoutHandler,
                        location,
                        step.EffectiveName,
                        workflowName));
                }
            }

            if (step.Retry is { } retry && retry.MaxAttempts < 1)
            {
                diagnostics.Add(Diagnostic.Create(
                    WorkflowDiagnostics.RetryMaxAttemptsBelowOne,
                    location,
                    step.EffectiveName,
                    workflowName,
                    retry.MaxAttempts));
            }

            if (step.Timeout is { } timeout && timeout.Timeout <= TimeSpan.Zero)
            {
                diagnostics.Add(Diagnostic.Create(
                    WorkflowDiagnostics.NonPositiveTimeout,
                    location,
                    step.EffectiveName,
                    workflowName));
            }

            if (step.Compensation?.Timeout is { } compensationTimeout
                && compensationTimeout <= TimeSpan.Zero)
            {
                diagnostics.Add(Diagnostic.Create(
                    WorkflowDiagnostics.NonPositiveTimeout,
                    location,
                    step.EffectiveName,
                    workflowName));
            }
        }

        foreach (var approval in approvalModels)
        {
            var precedingStep = FindStepByPhaseName(stepModels, approval.PrecedingStepName);
            if (precedingStep?.Confidence is null)
            {
                continue;
            }

            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.DeclaredButInert,
                location,
                precedingStep.EffectiveName,
                workflowName,
                $"confidence gating (RequireConfidence/OnLowConfidence) on the step preceding approval point '{approval.ApprovalPointName}'"));
        }
    }

    /// <summary>
    /// Finds the parsed step model carrying the specified phase name.
    /// </summary>
    /// <param name="stepModels">The parsed step models to search.</param>
    /// <param name="phaseName">The phase name to match.</param>
    /// <returns>The matching step model, or null when the name is not in the step IR.</returns>
    private static StepModel? FindStepByPhaseName(IReadOnlyList<StepModel> stepModels, string phaseName)
    {
        foreach (var step in stepModels)
        {
            if (string.Equals(step.PhaseName, phaseName, StringComparison.Ordinal))
            {
                return step;
            }
        }

        return null;
    }

    /// <summary>
    /// Maps each branch-case step name to the ids of the branches that declare it, across
    /// the workflow's own branches and the loop-exit branches that live on
    /// <see cref="LoopModel.BranchOnExit"/> (deliberately absent from the workflow
    /// collection, and emitted by the same shared live-case handler).
    /// </summary>
    /// <param name="branchModels">The workflow's branch models.</param>
    /// <param name="loopModels">The workflow's loop models, whose exit branches also count.</param>
    /// <returns>Step name to the set of declaring branch ids.</returns>
    private static Dictionary<string, HashSet<string>> BuildBranchIdsByStepName(
        IReadOnlyList<BranchModel>? branchModels,
        IReadOnlyList<LoopModel>? loopModels)
    {
        var map = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        void Record(BranchModel? branch)
        {
            if (branch is null)
            {
                return;
            }

            foreach (var branchCase in branch.Cases)
            {
                foreach (var stepName in branchCase.StepNames)
                {
                    if (!map.TryGetValue(stepName, out var ids))
                    {
                        ids = new HashSet<string>(StringComparer.Ordinal);
                        map[stepName] = ids;
                    }

                    ids.Add(branch.BranchId);
                }
            }

            Record(branch.NextConsecutiveBranch);
        }

        if (branchModels is not null)
        {
            foreach (var branch in branchModels)
            {
                Record(branch);
            }
        }

        if (loopModels is not null)
        {
            foreach (var loop in loopModels)
            {
                Record(loop.BranchOnExit);
            }
        }

        return map;
    }

    /// <summary>
    /// Returns whether a branch-case step name is declared by more than one branch, which
    /// the shared live-case completed handler cannot route: it resolves the live case from
    /// ONE branch's discriminator, and the saga carries no branch-path identity.
    /// </summary>
    /// <param name="branchIdsByStepName">The step-name to branch-id map.</param>
    /// <param name="stepName">The candidate shared branch-case step name.</param>
    /// <returns><see langword="true"/> when two or more branches declare the name.</returns>
    private static bool SpansMultipleBranches(
        Dictionary<string, HashSet<string>> branchIdsByStepName,
        string stepName)
        => branchIdsByStepName.TryGetValue(stepName, out var ids) && ids.Count > 1;

    // Try to get the attribute syntax location
    private static Location GetAttributeLocation(GeneratorAttributeSyntaxContext context)
    {
        var attributeList = context.TargetNode
            .DescendantNodes()
            .OfType<AttributeListSyntax>()
            .FirstOrDefault();

        return attributeList?.GetLocation() ?? context.TargetNode.GetLocation();
    }

    private static FailureHandlerModel CollapseDuplicateFailureHandlerPhases(FailureHandlerModel handler)
    {
        var phaseNames = handler.StepPhaseNames;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var keptIndices = new List<int>(phaseNames.Count);
        for (var i = 0; i < phaseNames.Count; i++)
        {
            if (seen.Add(phaseNames[i]))
            {
                keptIndices.Add(i);
            }
        }

        if (keptIndices.Count == phaseNames.Count)
        {
            return handler;
        }

        var distinctPhaseNames = keptIndices.Select(index => phaseNames[index]).ToList();
        IReadOnlyList<StepModel>? distinctSteps = handler.Steps;
        if (handler.Steps is not null && handler.Steps.Count == phaseNames.Count)
        {
            distinctSteps = keptIndices.Select(index => handler.Steps[index]).ToList();
        }

        return handler with
        {
            StepNames = distinctPhaseNames,
            Steps = distinctSteps,
        };
    }

    private static string WrapMermaidAsCSharp(WorkflowModel model, string mermaidContent)
    {
        var sb = new StringBuilder();
        sb.AppendLine("// <auto-generated/>");
        sb.AppendLine("#nullable enable");
        sb.AppendLine();
        sb.AppendLine($"namespace {model.Namespace};");
        sb.AppendLine();
        sb.AppendLine("/// <summary>");
        sb.AppendLine($"/// Mermaid state diagram for the {model.WorkflowName} workflow.");
        sb.AppendLine("/// Copy the content of the Diagram field to a Mermaid renderer to visualize.");
        sb.AppendLine("/// </summary>");
        sb.AppendLine($"internal static partial class {model.PascalName}Diagram");
        sb.AppendLine("{");
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// The Mermaid state diagram source.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    public const string Diagram = \"\"\"");
        sb.Append(mermaidContent);
        sb.AppendLine("\"\"\";");
        sb.AppendLine("}");
        return sb.ToString();
    }

    /// <summary>
    /// Converts a kebab-case workflow name to PascalCase (e.g. <c>process-order</c> →
    /// <c>ProcessOrder</c>). Shared with the JSON import bridge (task 017) so an imported
    /// workflow's <c>PascalName</c> — and therefore its <c>Start{Pascal}Command</c>, saga class,
    /// and <c>Add{Pascal}Workflow()</c> names — are derived by the IDENTICAL rule as a C#-authored
    /// workflow's.
    /// </summary>
    /// <param name="kebabCase">The kebab-case workflow name.</param>
    /// <returns>The PascalCase form.</returns>
    internal static string ToPascalCase(string kebabCase)
    {
        if (string.IsNullOrEmpty(kebabCase))
        {
            return string.Empty;
        }

        var parts = kebabCase.Split('-');
        var result = new StringBuilder();

        foreach (var part in parts)
        {
            if (part.Length > 0)
            {
                result.Append(char.ToUpperInvariant(part[0]));
                if (part.Length > 1)
                {
                    result.Append(part.Substring(1).ToLowerInvariant());
                }
            }
        }

        return result.ToString();
    }

    private static (bool HasStartWith, string? FirstMethodName) ValidateStartsWith(FluentDslParseContext context)
    {
        foreach (var node in InvocationChainWalker.WalkChain(context))
        {
            if (!node.IsStepMethod)
            {
                continue;
            }

            if (node.Invocation.Expression is MemberAccessExpressionSyntax memberAccess)
            {
                var methodName = SyntaxHelper.GetMethodName(memberAccess);
                return (methodName == "StartWith", methodName);
            }

            return (false, null);
        }

        return (false, null);
    }

    private static (bool HasFinally, bool HasSteps) ValidateEndsWith(FluentDslParseContext context)
    {
        var hasFinally = context.FinallyInvocation is not null;
        var hasSteps = false;
        var invocations = context.AllInvocations;
        for (var i = 0; i < invocations.Count; i++)
        {
            var inv = invocations[i];
            if (SyntaxHelper.IsMethodCall(inv, "StartWith")
                || SyntaxHelper.IsMethodCall(inv, "Then")
                || SyntaxHelper.IsMethodCall(inv, "Finally"))
            {
                hasSteps = true;
                break;
            }
        }

        return (hasFinally, hasSteps);
    }

    private static List<string> FindEmptyLoops(FluentDslParseContext context)
    {
        var emptyLoops = new List<string>();
        var invocations = context.AllInvocations;
        for (var i = 0; i < invocations.Count; i++)
        {
            var invocation = invocations[i];
            if (!SyntaxHelper.IsMethodCall(invocation, "RepeatUntil"))
            {
                continue;
            }

            var arguments = invocation.ArgumentList.Arguments;
            if (arguments.Count < 3 || arguments[1].Expression is not LiteralExpressionSyntax literal)
            {
                continue;
            }

            LambdaExpressionSyntax? bodyLambda = arguments[2].Expression switch
            {
                SimpleLambdaExpressionSyntax simple => simple,
                ParenthesizedLambdaExpressionSyntax parens => parens,
                _ => null,
            };
            if (bodyLambda is null)
            {
                continue;
            }

            var bodyInvocations = InvocationChainWalker.CollectInvocationsInLambda(bodyLambda);
            var hasSteps = false;
            foreach (var inv in bodyInvocations)
            {
                if (SyntaxHelper.IsMethodCall(inv, "StartWith")
                    || SyntaxHelper.IsMethodCall(inv, "Then")
                    || SyntaxHelper.IsMethodCall(inv, "Finally"))
                {
                    hasSteps = true;
                    break;
                }
            }

            if (!hasSteps)
            {
                emptyLoops.Add(literal.Token.ValueText);
            }
        }

        return emptyLoops;
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<Compilation, object> OntologyPresenceCache = new();
    private static readonly object OntologyPresentSentinel = new();
    private static readonly object OntologyAbsentSentinel = new();

    private static bool IsPotentialOntologyNode(SyntaxNode node) =>
        node switch
        {
            ClassDeclarationSyntax { BaseList.Types.Count: > 0 } => true,
            BaseObjectCreationExpressionSyntax creation =>
                HasWorkflowBindingInitializer(creation.Initializer),
            WithExpressionSyntax withExpr =>
                HasWorkflowBindingInitializer(withExpr.Initializer),
            InvocationExpressionSyntax inv => IsBoundToWorkflowInvocation(inv),
            _ => false,
        };

    private static bool IsBoundToWorkflowInvocation(InvocationExpressionSyntax invocation) =>
        SyntaxHelper.StripTransparent(invocation.Expression) switch
        {
            MemberAccessExpressionSyntax memberAccess =>
                string.Equals(memberAccess.Name.Identifier.ValueText, "BoundToWorkflow", StringComparison.Ordinal),
            MemberBindingExpressionSyntax memberBinding =>
                string.Equals(memberBinding.Name.Identifier.ValueText, "BoundToWorkflow", StringComparison.Ordinal),
            SimpleNameSyntax simpleName =>
                string.Equals(simpleName.Identifier.ValueText, "BoundToWorkflow", StringComparison.Ordinal),
            _ => false,
        };

    private static bool HasWorkflowBindingInitializer(InitializerExpressionSyntax? initializer)
    {
        if (initializer is null)
        {
            return false;
        }

        foreach (var expression in initializer.Expressions)
        {
            if (expression is AssignmentExpressionSyntax { Left: var left }
                && GetRightmostIdentifierValueText(left) is "BindingType" or "BoundWorkflow")
            {
                return true;
            }
        }

        return false;
    }

    private static string? GetRightmostIdentifierValueText(ExpressionSyntax expression) =>
        expression switch
        {
            SimpleNameSyntax simple => simple.Identifier.ValueText,
            MemberAccessExpressionSyntax member => member.Name.Identifier.ValueText,
            _ => null,
        };

    private static EquatableArray<SyntaxTree> TryGetOntologyCandidateTrees(
        GeneratorSyntaxContext context,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var compilation = context.SemanticModel.Compilation;
        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);
        var memo = OntologyNodeMemoTable.GetOrCreateValue(context.Node.SyntaxTree);
        if (memo.TryGet(context.Node.Span, stamp, compilation, out var cached))
        {
            return cached;
        }

        var presence = OntologyPresenceCache.GetValue(compilation, static c =>
            c.GetTypeByMetadataName("Bifrost.Ontology.DomainOntology") is not null
            || c.GetTypeByMetadataName("Bifrost.Ontology.Descriptors.ActionDescriptor") is not null
                ? OntologyPresentSentinel
                : OntologyAbsentSentinel);
        if (ReferenceEquals(presence, OntologyAbsentSentinel))
        {
            memo.Store(
                context.Node.Span,
                stamp,
                ImmutableArray.Create(context.Node.SyntaxTree),
                EquatableArray<SyntaxTree>.Empty);
            return EquatableArray<SyntaxTree>.Empty;
        }

        EquatableArray<SyntaxTree> extracted;
        var declaringTrees = ImmutableArray.Create(context.Node.SyntaxTree);
        switch (context.Node)
        {
            case ClassDeclarationSyntax classDecl
                when context.SemanticModel.GetDeclaredSymbol(classDecl, ct) is INamedTypeSymbol symbol:
                declaringTrees = CompilationDeclarationFingerprint.GetDeclaringTrees(symbol, context.Node.SyntaxTree);
                if (DerivesFromDomainOntology(symbol))
                {
                    extracted = new EquatableArray<SyntaxTree>(declaringTrees);
                }
                else
                {
                    extracted = EquatableArray<SyntaxTree>.Empty;
                }

                break;

            case BaseObjectCreationExpressionSyntax:
            case WithExpressionSyntax:
                extracted = IsActionDescriptorType(context.SemanticModel.GetTypeInfo(context.Node, ct).Type)
                    ? new EquatableArray<SyntaxTree>(declaringTrees)
                    : EquatableArray<SyntaxTree>.Empty;
                break;

            case InvocationExpressionSyntax:
                extracted = new EquatableArray<SyntaxTree>(declaringTrees);
                break;

            default:
                extracted = EquatableArray<SyntaxTree>.Empty;
                break;
        }

        memo.Store(context.Node.Span, stamp, declaringTrees, extracted);
        return extracted;
    }

    private static bool DerivesFromDomainOntology(INamedTypeSymbol symbol)
    {
        for (var current = symbol.BaseType; current is not null; current = current.BaseType)
        {
            if (string.Equals(current.Name, "DomainOntology", StringComparison.Ordinal)
                && current.ContainingNamespace is { Name: "Ontology", ContainingNamespace: { Name: "Bifrost", ContainingNamespace.IsGlobalNamespace: true } })
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsActionDescriptorType(ITypeSymbol? symbol) =>
        symbol is INamedTypeSymbol { Name: "ActionDescriptor" } named
        && named.ContainingNamespace is
        {
            Name: "Descriptors",
            ContainingNamespace: { Name: "Ontology", ContainingNamespace: { Name: "Bifrost", ContainingNamespace.IsGlobalNamespace: true } },
        };

    private static bool HasWorkflowProofObligations(
        ImmutableArray<WorkflowModel> authored,
        ImmutableArray<WorkflowModel> imported)
    {
        var totalCount = authored.Length + imported.Length;
        if (totalCount == 0)
        {
            return false;
        }

        if (totalCount > 1)
        {
            var seenPascalNames = new HashSet<string>(StringComparer.Ordinal);
            for (var i = 0; i < authored.Length; i++)
            {
                if (!seenPascalNames.Add(authored[i].PascalName))
                {
                    return true;
                }
            }

            for (var i = 0; i < imported.Length; i++)
            {
                if (!seenPascalNames.Add(imported[i].PascalName))
                {
                    return true;
                }
            }
        }

        for (var i = 0; i < authored.Length; i++)
        {
            if (WorkflowDeclaresProofMetadata(authored[i]))
            {
                return true;
            }
        }

        for (var i = 0; i < imported.Length; i++)
        {
            if (WorkflowDeclaresProofMetadata(imported[i]))
            {
                return true;
            }
        }

        return false;
    }

    private static bool WorkflowDeclaresProofMetadata(WorkflowModel workflow)
    {
        if (StepsDeclareProofMetadata(workflow.Steps))
        {
            return true;
        }

        if (workflow.Loops is not null)
        {
            for (var i = 0; i < workflow.Loops.Count; i++)
            {
                if (StepsDeclareProofMetadata(workflow.Loops[i].BodySteps))
                {
                    return true;
                }
            }
        }

        if (workflow.FailureHandlers is not null)
        {
            for (var i = 0; i < workflow.FailureHandlers.Count; i++)
            {
                if (StepsDeclareProofMetadata(workflow.FailureHandlers[i].Steps))
                {
                    return true;
                }
            }
        }

        if (ApprovalsDeclareProofMetadata(workflow.ApprovalPoints))
        {
            return true;
        }

        if (workflow.Forks is not null)
        {
            for (var i = 0; i < workflow.Forks.Count; i++)
            {
                var paths = workflow.Forks[i].Paths;
                for (var p = 0; p < paths.Count; p++)
                {
                    if (StepsDeclareProofMetadata(paths[p].Steps))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool ApprovalsDeclareProofMetadata(IReadOnlyList<ApprovalModel>? approvals)
    {
        if (approvals is null)
        {
            return false;
        }

        for (var i = 0; i < approvals.Count; i++)
        {
            var approval = approvals[i];
            if (StepsDeclareProofMetadata(approval.EscalationSteps)
                || StepsDeclareProofMetadata(approval.RejectionSteps)
                || ApprovalsDeclareProofMetadata(approval.NestedEscalationApprovals))
            {
                return true;
            }
        }

        return false;
    }

    private static bool StepsDeclareProofMetadata(IReadOnlyList<StepModel>? steps)
    {
        if (steps is null)
        {
            return false;
        }

        for (var i = 0; i < steps.Count; i++)
        {
            var step = steps[i];
            if (step.ActionResolution != WorkflowActionReferenceResolution.Missing
                || step.Action is not null)
            {
                return true;
            }

            if (step.Compensation is { } comp
                && (comp.HasTypedOrDynamicDeclaration
                    || comp.InverseActionResolution != WorkflowActionReferenceResolution.Missing
                    || comp.InverseAction is not null))
            {
                return true;
            }

            if (step.Confidence?.OnLowConfidenceHandlerChain is { } chain
                && StepsDeclareProofMetadata(chain.Steps))
            {
                return true;
            }
        }

        return false;
    }

    private static EquatableArray<EquatableDiagnostic> CombineDiagnostics(
        ImmutableArray<EquatableDiagnostic> left,
        ImmutableArray<EquatableDiagnostic> right)
    {
        if (left.IsDefaultOrEmpty && right.IsDefaultOrEmpty)
        {
            return EquatableArray<EquatableDiagnostic>.Empty;
        }

        if (right.IsDefaultOrEmpty)
        {
            return new EquatableArray<EquatableDiagnostic>(left);
        }

        if (left.IsDefaultOrEmpty)
        {
            return new EquatableArray<EquatableDiagnostic>(right);
        }

        return new EquatableArray<EquatableDiagnostic>(left.AddRange(right));
    }

    private static WorkflowModel? DehydrateForkLocations(WorkflowModel? workflow)
    {
        if (workflow?.Forks is not { Count: > 0 } forks)
        {
            return workflow;
        }

        var updated = new ForkModel[forks.Count];
        for (var i = 0; i < forks.Count; i++)
        {
            var fork = forks[i];
            var authored = fork.SourceLocation is not null
                ? EquatableLocation.FromLocation(fork.SourceLocation)
                : fork.AuthoredLocation;
            updated[i] = fork with { SourceLocation = null, AuthoredLocation = authored };
        }

        return workflow with { Forks = updated };
    }

    private static ImmutableArray<WorkflowModel> RehydrateForkLocations(
        ImmutableArray<WorkflowModel> workflows)
    {
        if (workflows.IsDefaultOrEmpty)
        {
            return workflows;
        }

        var anyWithForks = false;
        for (var i = 0; i < workflows.Length; i++)
        {
            if (workflows[i].Forks is { Count: > 0 })
            {
                anyWithForks = true;
                break;
            }
        }

        if (!anyWithForks)
        {
            return workflows;
        }

        var builder = ImmutableArray.CreateBuilder<WorkflowModel>(workflows.Length);
        for (var i = 0; i < workflows.Length; i++)
        {
            var wf = workflows[i];
            if (wf.Forks is { Count: > 0 } forks)
            {
                var hydrated = new ForkModel[forks.Count];
                for (var j = 0; j < forks.Count; j++)
                {
                    var fork = forks[j];
                    hydrated[j] = fork.SourceLocation is not null
                        ? fork
                        : fork with { SourceLocation = fork.AuthoredLocation.ToLocation() };
                }

                builder.Add(wf with { Forks = hydrated });
            }
            else
            {
                builder.Add(wf);
            }
        }

        return builder.MoveToImmutable();
    }

    private sealed record AuthoredWorkflowArtifact(
        WorkflowModel Model,
        (string Hint, string Source)? PlanSource);

    /// <summary>
    /// Result of transforming a workflow declaration, including model and value-equatable diagnostics.
    /// </summary>
    private sealed record WorkflowGeneratorResult(
        WorkflowModel? Model,
        EquatableArray<EquatableDiagnostic> Diagnostics,
        (string Hint, string Source)? PlanSource = null);

    /// <summary>
    /// The equatable (path + content) snapshot of a workflow-definition AdditionalFile.
    /// </summary>
    private sealed record ImportFile(string Path, string Text);

    private sealed record ParsedImport(
        string Path,
        string Text,
        ImportFailure Failure,
        string Detail,
        WorkflowDefinitionV1? Definition)
    {
        public bool Equals(ParsedImport? other)
        {
            if (ReferenceEquals(this, other))
            {
                return true;
            }

            return other is not null
                && Failure == other.Failure
                && string.Equals(Path, other.Path, StringComparison.Ordinal)
                && string.Equals(Text, other.Text, StringComparison.Ordinal)
                && string.Equals(Detail, other.Detail, StringComparison.Ordinal);
        }

        public override int GetHashCode()
        {
            unchecked
            {
                var hash = StringComparer.Ordinal.GetHashCode(Path);
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(Text);
                hash = (hash * 31) + (int)Failure;
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(Detail);
                return hash;
            }
        }
    }

    /// <summary>
    /// The bridged outcome of one import file (task 017).
    /// </summary>
    private sealed record BridgedImport(WorkflowModel? Model, EquatableArray<EquatableDiagnostic> Diagnostics)
    {
        /// <summary>Gets the empty bridged result — no model, no diagnostics.</summary>
        public static BridgedImport Empty { get; } = new(null, EquatableArray<EquatableDiagnostic>.Empty);
    }

    /// <summary>The classified outcome of parsing a workflow-definition import file.</summary>
    private enum ImportFailure
    {
        /// <summary>The file parsed and declared the supported schema version — no diagnostic.</summary>
        None,

        /// <summary>The file is not well-formed JSON (the reader threw <c>JsonParseException</c>).</summary>
        Malformed,

        /// <summary>The file parsed but declared a <c>schemaVersion</c> other than the supported one.</summary>
        UnsupportedSchemaVersion,
    }

    /// <summary>
    /// The equatable classification of a single import file, produced by the cached analysis step
    /// and consumed by the source-output step. Carries only strings + an enum so it stays a stable
    /// incremental cache value (no <see cref="Diagnostic"/> or <see cref="Location"/>).
    /// </summary>
    /// <param name="FileName">The file's leaf name, threaded into the diagnostic message.</param>
    /// <param name="Failure">The classified failure mode (or <see cref="ImportFailure.None"/>).</param>
    /// <param name="Detail">The failure detail — the parser message, or the offending schema version.</param>
    private sealed record ImportAnalysis(string FileName, ImportFailure Failure, string Detail);

    private sealed class WorkflowTreeMemo
    {
        private readonly object _sync = new();
        private Dictionary<TextSpan, (CompilationDeclarationStamp Stamp, ImmutableArray<SyntaxTree> DeclaringTrees, WorkflowGeneratorResult Result)>? _entries;

        public bool TryGet(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            Compilation compilation,
            out WorkflowGeneratorResult result)
        {
            lock (_sync)
            {
                if (_entries is not null
                    && _entries.TryGetValue(span, out var entry)
                    && entry.Stamp.Equals(stamp)
                    && CompilationDeclarationFingerprint.ContainsAllTrees(compilation, entry.DeclaringTrees))
                {
                    result = entry.Result;
                    return true;
                }
            }

            result = null!;
            return false;
        }

        public void Store(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            ImmutableArray<SyntaxTree> declaringTrees,
            WorkflowGeneratorResult result)
        {
            lock (_sync)
            {
                _entries ??= new Dictionary<TextSpan, (CompilationDeclarationStamp, ImmutableArray<SyntaxTree>, WorkflowGeneratorResult)>(2);
                _entries[span] = (stamp, declaringTrees, result);
            }
        }
    }

    private sealed class OntologyNodeMemo
    {
        private readonly object _sync = new();
        private Dictionary<TextSpan, (CompilationDeclarationStamp Stamp, ImmutableArray<SyntaxTree> DeclaringTrees, EquatableArray<SyntaxTree> Trees)>? _entries;

        public bool TryGet(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            Compilation compilation,
            out EquatableArray<SyntaxTree> trees)
        {
            lock (_sync)
            {
                if (_entries is not null
                    && _entries.TryGetValue(span, out var entry)
                    && entry.Stamp.Equals(stamp)
                    && CompilationDeclarationFingerprint.ContainsAllTrees(compilation, entry.DeclaringTrees))
                {
                    trees = entry.Trees;
                    return true;
                }
            }

            trees = EquatableArray<SyntaxTree>.Empty;
            return false;
        }

        public void Store(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            ImmutableArray<SyntaxTree> declaringTrees,
            EquatableArray<SyntaxTree> trees)
        {
            lock (_sync)
            {
                _entries ??= new Dictionary<TextSpan, (CompilationDeclarationStamp, ImmutableArray<SyntaxTree>, EquatableArray<SyntaxTree>)>(4);
                _entries[span] = (stamp, declaringTrees, trees);
            }
        }
    }
}
