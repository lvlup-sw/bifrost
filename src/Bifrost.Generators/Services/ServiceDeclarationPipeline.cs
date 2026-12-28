// =============================================================================
// <copyright file="ServiceDeclarationPipeline.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.Models;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Services;

/// <summary>Compiles marked service declarations during build and emits only the requested role contract.</summary>
internal static partial class ServiceDeclarationPipeline
{
    private const int MaxAssemblyMemoEntries = 32;
    private static readonly object OutputMemoSync = new();
    private static readonly Dictionary<string, ServiceOutputMemoEntry> s_outputMemoByAssembly = new(StringComparer.Ordinal);

    internal static IncrementalValueProvider<EquatableArray<WorkflowProofModel>> Register(IncrementalGeneratorInitializationContext context)
    {
        var declarations = context.SyntaxProvider.ForAttributeWithMetadataName(
            "Bifrost.Services.ServiceAttribute",
            static (node, _) => node is ClassDeclarationSyntax,
            static (candidate, _) => new ServiceCatalogCandidate(
                EquatableLocation.FromLocation(candidate.TargetNode.GetLocation())));

        var globalOptions = context.AnalyzerConfigOptionsProvider.Select(static (provider, _) =>
        {
            provider.GlobalOptions.TryGetValue("build_property.BifrostServiceRole", out var roleName);
            provider.GlobalOptions.TryGetValue("build_property.BifrostServiceSchemaVersion", out var schema);
            return new ServiceGlobalOptions(roleName, schema);
        });

        var serviceFiles = context.AdditionalTextsProvider
            .Combine(context.AnalyzerConfigOptionsProvider)
            .Select(static (pair, ct) => ReadServiceFile(pair.Left, pair.Right, ct))
            .Where(static file => file is not null)
            .Select(static (file, _) => file!);

        var pipelineOutputs = declarations.Collect()
            .Combine(serviceFiles.Collect())
            .Combine(globalOptions)
            .Combine(context.CompilationProvider)
            .Select(static (data, ct) => BuildOutput(
                data.Right,
                data.Left.Left.Left,
                data.Left.Left.Right,
                data.Left.Right,
                ct));

        var emittedSources = pipelineOutputs.Select(static (result, _) => result.Sources);
        context.RegisterSourceOutput(emittedSources, static (output, sources) =>
        {
            foreach (var (hintName, source) in sources.AsImmutableArray())
            {
                GeneratedCodeStamper.AddStampedSource(output, hintName, source);
            }
        });

        var serviceDiagnostics = pipelineOutputs
            .Select(static (result, _) => result.Diagnostics);

        context.RegisterSourceOutput(serviceDiagnostics, static (output, diagnostics) =>
        {
            foreach (var diagnostic in diagnostics.AsImmutableArray())
            {
                output.ReportDiagnostic(diagnostic.ToDiagnostic());
            }
        });

        return pipelineOutputs.Select(static (result, _) => result.WorkflowProofs);
    }

    private static ServiceAdditionalFile? ReadServiceFile(
        AdditionalText file,
        AnalyzerConfigOptionsProvider optionsProvider,
        CancellationToken ct)
    {
        optionsProvider.GetOptions(file).TryGetValue("build_metadata.AdditionalFiles.BifrostServiceModuleVersion", out var moduleVersion);
        var hasModuleVersion = !string.IsNullOrWhiteSpace(moduleVersion);
        var isRootService = IsRootService(file.Path);
        if (!hasModuleVersion && !isRootService)
        {
            return null;
        }

        var content = file.GetText(ct)?.ToString();
        return new ServiceAdditionalFile(file.Path, content, hasModuleVersion ? moduleVersion : null);
    }

    private static ServicePipelineOutput BuildOutput(
        Compilation compilation,
        ImmutableArray<ServiceCatalogCandidate> declarations,
        ImmutableArray<ServiceAdditionalFile> additionalFiles,
        ServiceGlobalOptions options,
        CancellationToken ct)
    {
        var role = RequestedRole(options.RoleOption);
        if (role is null && !string.IsNullOrWhiteSpace(options.RoleOption))
        {
            return new ServicePipelineOutput(
                EquatableArray<(string HintName, string Source)>.Empty,
                EquatableDiagnostic.FromDiagnostics(
                    [CreateDiagnostic(Location.None, new("BF102", "role", "Use Coordinator, Dispatcher, or Worker as BifrostServiceRole."))]),
                EquatableArray<WorkflowProofModel>.Empty);
        }

        var schema = options.SchemaOption;
        if (!string.IsNullOrWhiteSpace(schema) && schema is not ("1" or "2"))
        {
            return new ServicePipelineOutput(
                EquatableArray<(string HintName, string Source)>.Empty,
                EquatableDiagnostic.FromDiagnostics(
                    [CreateDiagnostic(Location.None, new("BF102", "role", "Unsupported BifrostServiceSchemaVersion."))]),
                EquatableArray<WorkflowProofModel>.Empty);
        }

        if (declarations.IsEmpty && additionalFiles.IsEmpty)
        {
            return ServicePipelineOutput.Empty;
        }

        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);
        var assemblyKey = stamp.AssemblyName;
        lock (OutputMemoSync)
        {
            if (s_outputMemoByAssembly.TryGetValue(assemblyKey, out var memo)
                && memo.Stamp.Equals(stamp)
                && memo.Options.Equals(options)
                && CandidatesEqual(memo.Declarations, declarations)
                && ServiceFilesEqual(memo.AdditionalFiles, additionalFiles)
                && CompilationDeclarationFingerprint.ContainsAllTrees(compilation, memo.DeclaringTrees))
            {
                return memo.Output;
            }
        }

        var diagnostics = new List<Diagnostic>();
        var sources = new List<(string HintName, string Source)>();
        var workflowProofs = new List<WorkflowProofModel>();
        var modules = ReadModules(diagnostics, additionalFiles, ct);
        var declaredKeys = new HashSet<string>(StringComparer.Ordinal);
        var emitted = new SortedDictionary<string, string>(StringComparer.Ordinal);
        List<SyntaxTree>? declaringTreeList = null;

        if (!declarations.IsEmpty)
        {
            ProcessSourceDeclarations(
                compilation,
                declarations,
                modules,
                role,
                schema,
                diagnostics,
                sources,
                workflowProofs,
                emitted,
                declaredKeys,
                ref declaringTreeList,
                ct);
        }

        foreach (var file in additionalFiles.Where(static f => f.ModuleVersion is null && IsRootService(f.Path)).OrderBy(static file => file.Path, StringComparer.Ordinal))
        {
            ct.ThrowIfCancellationRequested();
            var content = file.Text is null ? null : SourceText.From(file.Text, Encoding.UTF8);
            var location = FileLocation(file.Path, content, null);
            if (file.Text is null || content is null)
            {
                Report(diagnostics, location, new("BF001", "$", "The service declaration is unreadable."));
                continue;
            }

            var result = ServiceCompiler.CompileJson(file.Text, modules);
            foreach (var diagnostic in result.Diagnostics)
            {
                Report(diagnostics, FileLocation(file.Path, content, diagnostic.Source), diagnostic);
            }

            if (result.Service is not { } service)
            {
                continue;
            }

            RecordImportedWorkflowProofs(workflowProofs, service, location);
            EmitCompiled(sources, diagnostics, emitted, declaredKeys, service, role, schema, location);
        }

        if (emitted.Count > 0)
        {
            sources.Add(("BifrostServiceCatalog.g.cs", EmitCatalog(emitted, role)));
        }

        var output = sources.Count == 0 && diagnostics.Count == 0 && workflowProofs.Count == 0
            ? ServicePipelineOutput.Empty
            : new ServicePipelineOutput(
                EquatableArray<(string HintName, string Source)>.FromList(sources),
                EquatableDiagnostic.FromDiagnostics(diagnostics),
                EquatableArray<WorkflowProofModel>.FromList(workflowProofs));

        if (output.Diagnostics.IsEmpty)
        {
            MemoizePipelineOutput(assemblyKey, stamp, declarations, additionalFiles, options, declaringTreeList, output);
        }

        return output;
    }

    private static void ProcessSourceDeclarations(
        Compilation compilation,
        ImmutableArray<ServiceCatalogCandidate> declarations,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules,
        ServiceRole? role,
        string? schema,
        List<Diagnostic> diagnostics,
        List<(string HintName, string Source)> sources,
        List<WorkflowProofModel> workflowProofs,
        SortedDictionary<string, string> emitted,
        HashSet<string> declaredKeys,
        ref List<SyntaxTree>? declaringTreeList,
        CancellationToken ct)
    {
        var includesAttribute = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.Routes.IncludesWorkflowAttribute");
        var genericIncludesAttribute = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.IncludesWorkflowAttribute`1");
        var bindingsFromAttribute = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.Routes.BindingsFromAttribute");
        var hasJobHandleType = compilation.GetTypeByMetadataName("Bifrost.Contracts.JobHandle`2") is not null;
        var hasLocalScheduleBindingType = compilation.GetTypeByMetadataName("Bifrost.Execution.Scheduling.LocalScheduleBinding") is not null;
        Dictionary<SyntaxTree, SemanticModel>? semanticModels = null;

        foreach (var candidate in declarations)
        {
            ct.ThrowIfCancellationRequested();
            if (!TryResolveCandidateCatalog(compilation, candidate, ref semanticModels, ct, out var catalog) || catalog is null)
            {
                continue;
            }

            AddDeclaringTrees(catalog, ref declaringTreeList);
            var location = RoslynSymbols.SourceLocationOrNone(catalog);
            var includes = FindCatalogIncludes(catalog, includesAttribute, genericIncludesAttribute);
            AddIncludedDeclaringTrees(includes, ref declaringTreeList);

            var bindingSources = BindingSources(catalog, bindingsFromAttribute);
            var service = CompileRoutes(
                diagnostics,
                workflowProofs,
                compilation,
                catalog,
                includes,
                bindingSources,
                modules,
                ct,
                out var handleTypes,
                out var contractTypes,
                out var offsets,
                out var reviews,
                out var bindings,
                out var routeGuards,
                out var outcomeCases,
                out var scheduleTargets,
                out var portable,
                out var portableDocument);

            if (service is null ||
                !ValidateUnionContracts(compilation, contractTypes, diagnostics, location) ||
                !EmitCompiled(sources, diagnostics, emitted, declaredKeys, service, role, schema, location, offsets.Count > 0))
            {
                continue;
            }

            EmitCompiledCatalogBindings(
                sources,
                diagnostics,
                compilation,
                catalog,
                service,
                bindingSources,
                handleTypes,
                offsets,
                reviews,
                bindings,
                routeGuards,
                outcomeCases,
                scheduleTargets,
                portable,
                portableDocument,
                hasJobHandleType,
                hasLocalScheduleBindingType);
        }
    }

    private static bool TryResolveCandidateCatalog(
        Compilation compilation,
        ServiceCatalogCandidate candidate,
        ref Dictionary<SyntaxTree, SemanticModel>? semanticModels,
        CancellationToken ct,
        out INamedTypeSymbol? catalog)
    {
        catalog = null;
        var resolvedLocation = candidate.Location.ToLocation();
        if (resolvedLocation.SourceTree is not { } candidateTree)
        {
            return false;
        }

        semanticModels ??= new Dictionary<SyntaxTree, SemanticModel>();
        if (!semanticModels.TryGetValue(candidateTree, out var semanticModel))
        {
            semanticModel = compilation.GetSemanticModel(candidateTree);
            semanticModels.Add(candidateTree, semanticModel);
        }

        var node = candidateTree.GetRoot(ct).FindNode(candidate.Location.SourceSpan, getInnermostNodeForTie: true);
        if (semanticModel.GetDeclaredSymbol(node, ct) is not INamedTypeSymbol resolved)
        {
            return false;
        }

        catalog = resolved;
        return true;
    }

    private static void AddDeclaringTrees(ISymbol symbol, ref List<SyntaxTree>? declaringTreeList)
    {
        foreach (var syntaxRef in symbol.DeclaringSyntaxReferences)
        {
            declaringTreeList ??= new List<SyntaxTree>();
            if (!declaringTreeList.Contains(syntaxRef.SyntaxTree))
            {
                declaringTreeList.Add(syntaxRef.SyntaxTree);
            }
        }
    }

    private static AttributeData[] FindCatalogIncludes(
        INamedTypeSymbol catalog,
        INamedTypeSymbol? includesAttribute,
        INamedTypeSymbol? genericIncludesAttribute) =>
        catalog.GetAttributes().Where(attribute =>
            AuthoringSymbols.Is(attribute.AttributeClass, includesAttribute)
            || (attribute.AttributeClass is { IsGenericType: true } genericAttr
                && AuthoringSymbols.Is(genericAttr.OriginalDefinition, genericIncludesAttribute))).ToArray();

    private static void AddIncludedDeclaringTrees(
        AttributeData[] includes,
        ref List<SyntaxTree>? declaringTreeList)
    {
        foreach (var include in includes)
        {
            var includedType = include.AttributeClass is { IsGenericType: true, TypeArguments.Length: 1 } genericInclude
                ? genericInclude.TypeArguments[0] as INamedTypeSymbol
                : include.ConstructorArguments.FirstOrDefault().Value as INamedTypeSymbol;
            if (includedType is not null)
            {
                AddDeclaringTrees(includedType, ref declaringTreeList);
            }
        }
    }

    private static void EmitCompiledCatalogBindings(
        List<(string HintName, string Source)> sources,
        List<Diagnostic> diagnostics,
        Compilation compilation,
        INamedTypeSymbol catalog,
        CompiledService service,
        IReadOnlyList<INamedTypeSymbol> bindingSources,
        Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> handleTypes,
        Dictionary<(string Key, long Generation), TimeSpan> offsets,
        IReadOnlyList<ApprovalReviewContract> reviews,
        IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> bindings,
        IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        IReadOnlyDictionary<string, INamedTypeSymbol> outcomeCases,
        IReadOnlyList<ScheduleTargetEmission> scheduleTargets,
        ImmutableArray<(string Id, string Expression)> portable,
        string? portableDocument,
        bool hasJobHandleType,
        bool hasLocalScheduleBindingType)
    {
        if (hasJobHandleType)
        {
            EmitTypedHandles(sources, catalog, service, handleTypes, offsets, reviews);
        }

        EmitContinuationBindings(sources, diagnostics, compilation, catalog, service,
            WithBindingSources(compilation, bindings, bindingSources), routeGuards, outcomeCases);
        if (hasLocalScheduleBindingType)
        {
            EmitScheduleBindings(sources, catalog, service, scheduleTargets);
        }

        if (!portable.IsDefault && portableDocument is not null)
        {
            EmitPortableExpressions(sources, catalog, portable, portableDocument);
        }
    }

    private static void RecordImportedWorkflowProofs(
        List<WorkflowProofModel> workflowProofs,
        CompiledService service,
        Location location)
    {
        var eqLoc = EquatableLocation.FromLocation(location);
        foreach (var wf in service.Graph.Workflows)
        {
            workflowProofs.Add(WorkflowProofModel.FromDefinition(
                service.Graph.ServiceKey,
                wf,
                eqLoc,
                isImportedPortableJson: true));
        }
    }

    private static void MemoizePipelineOutput(
        string assemblyKey,
        CompilationDeclarationStamp stamp,
        ImmutableArray<ServiceCatalogCandidate> declarations,
        ImmutableArray<ServiceAdditionalFile> additionalFiles,
        ServiceGlobalOptions options,
        List<SyntaxTree>? declaringTreeList,
        ServicePipelineOutput output)
    {
        var declaringTrees = declaringTreeList is null
            ? ImmutableArray<SyntaxTree>.Empty
            : declaringTreeList.ToImmutableArray();
        lock (OutputMemoSync)
        {
            if (s_outputMemoByAssembly.Count >= MaxAssemblyMemoEntries
                && !s_outputMemoByAssembly.ContainsKey(assemblyKey))
            {
                s_outputMemoByAssembly.Clear();
            }

            s_outputMemoByAssembly[assemblyKey] = new ServiceOutputMemoEntry(
                stamp,
                declarations,
                additionalFiles,
                options,
                declaringTrees,
                output);
        }
    }

    private static bool CandidatesEqual(
        ImmutableArray<ServiceCatalogCandidate> left,
        ImmutableArray<ServiceCatalogCandidate> right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            if (!left[i].Equals(right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static bool ServiceFilesEqual(
        ImmutableArray<ServiceAdditionalFile> left,
        ImmutableArray<ServiceAdditionalFile> right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            if (!left[i].Equals(right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static CompiledService? CompileRoutes(
        List<Diagnostic> diagnostics,
        List<WorkflowProofModel> workflowProofs,
        Compilation compilation,
        INamedTypeSymbol catalog,
        AttributeData[] includes,
        IReadOnlyList<INamedTypeSymbol> bindingSources,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules,
        CancellationToken ct,
        out Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> handleTypes,
        out Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> contractTypes,
        out Dictionary<(string Key, long Generation), TimeSpan> offsets,
        out IReadOnlyList<ApprovalReviewContract> reviews,
        out IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> bindings,
        out IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        out IReadOnlyDictionary<string, INamedTypeSymbol> outcomeCases,
        out IReadOnlyList<ScheduleTargetEmission> scheduleTargets,
        out ImmutableArray<(string Id, string Expression)> portable,
        out string? portableDocument)
    {
        portable = default;
        portableDocument = null;
        var binder = new DeclarationInterpreter(compilation, bindingSources.Select(source => source.ContainingAssembly), ct);
        bindings = binder.Bindings;
        routeGuards = binder.RouteGuards;
        outcomeCases = binder.OutcomeCases;
        scheduleTargets = binder.ScheduleTargets;
        handleTypes = binder.HandleTypes;
        contractTypes = binder.ContractTypes;
        reviews = binder.ApprovalReviews;
        offsets = binder.InstallationOffsets;
        var location = RoslynSymbols.SourceLocationOrNone(catalog);
        string? failureReason = null;
        try
        {
            var result = binder.CompileRoutes(catalog, includes, modules);

            foreach (var entry in handleTypes)
            {
                contractTypes.Add(entry.Key, entry.Value);
            }

            foreach (var diagnostic in result.Diagnostics)
            {
                Report(diagnostics, binder.Locate(diagnostic.Path) ?? location, diagnostic);
                failureReason ??= diagnostic.Message;
            }

            if (result.Service is { } compiled)
            {
                TryLowerPortableCatalog(binder, catalog, compiled, result.Diagnostics.IsEmpty, modules, diagnostics, location, out portable, out portableDocument);
                RecordCompiledWorkflowProofs(binder, compiled, workflowProofs, diagnostics, location);
                return compiled;
            }
        }
        catch (DeclarationException error)
        {
            Report(diagnostics, error.Location ?? location, error.Diagnostic);
            if (error.RelatedLocation is { } related && !related.Equals(error.Location))
            {
                Report(diagnostics, related, new("BF117", "fragment", "Related workflow declaration. " + error.Diagnostic.Message));
            }

            failureReason = error.Diagnostic.Message;
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            Report(diagnostics, binder.LastInvocation ?? location, new("BF103", catalog.Name, error.Message));
            failureReason = error.Message;
        }

        if (failureReason is not null)
        {
            RecordUnclosedIncludedWorkflows(workflowProofs, compilation, catalog, includes, failureReason);
        }

        return null;
    }

    private static void TryLowerPortableCatalog(
        DeclarationInterpreter binder,
        INamedTypeSymbol catalog,
        CompiledService compiled,
        bool hasNoRouteDiagnostics,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules,
        List<Diagnostic> diagnostics,
        Location location,
        out ImmutableArray<(string Id, string Expression)> portable,
        out string? portableDocument)
    {
        portable = default;
        portableDocument = null;
        if (!hasNoRouteDiagnostics)
        {
            return;
        }

        var portablePref = binder.GetPortablePreference(catalog);
        if (portablePref == false)
        {
            return;
        }

        var targetDiagnostics = portablePref == true ? diagnostics : new List<Diagnostic>();
        var refused = targetDiagnostics.Count;
        var lowered = binder.LowerPortable(compiled, targetDiagnostics, location);
        if (targetDiagnostics.Count != refused)
        {
            return;
        }

        var document = binder.WritePortableDocument(compiled, lowered, targetDiagnostics, location);
        if (document is not null && targetDiagnostics.Count == refused)
        {
            var validation = ServiceCompiler.CompileJson(document, modules);
            foreach (var diagnostic in validation.Diagnostics)
            {
                Report(targetDiagnostics, binder.Locate(diagnostic.Path) ?? location, diagnostic);
            }
        }

        if (document is null || targetDiagnostics.Count != refused)
        {
            return;
        }

        portable = lowered;
        portableDocument = document;
    }

    private static void RecordCompiledWorkflowProofs(
        DeclarationInterpreter binder,
        CompiledService compiled,
        List<WorkflowProofModel> workflowProofs,
        List<Diagnostic> diagnostics,
        Location location)
    {
        foreach (var wf in compiled.Graph.Workflows)
        {
            binder.WorkflowLocations.TryGetValue(wf.Key, out var wfLoc);
            binder.WorkflowNodeActions.TryGetValue(wf.Key, out var nodeActions);
            binder.WorkflowNodeLocations.TryGetValue(wf.Key, out var nodeLocs);
            workflowProofs.Add(WorkflowProofModel.FromDefinition(
                compiled.Graph.ServiceKey,
                wf,
                wfLoc,
                nodeActions,
                nodeLocs));
            if (binder.WorkflowLocations.ContainsKey(wf.Key))
            {
                ReportSilentReviews(diagnostics, wf, wfLoc, nodeLocs, location);
            }
        }
    }

    // BF113: a review-required outcome with no target suspends the run, and without a reducer the run state does not change, so the
    // application cannot tell that the step waits for review. Only workflows declared in C# in this compilation are checked.
    private static void ReportSilentReviews(
        List<Diagnostic> diagnostics,
        WorkflowDefinition workflow,
        EquatableLocation workflowLocation,
        IReadOnlyDictionary<string, EquatableLocation>? nodeLocations,
        Location catalogLocation)
    {
        foreach (var node in workflow.Nodes)
        {
            if (node.Kind != NodeKind.Dispatch ||
                !node.Edges.Any(static edge => edge.Kind == EdgeKind.ReviewRequired && edge.Target is null && edge.Function is null))
            {
                continue;
            }

            var at = ResolveSilentReviewLocation(node.Key, workflowLocation, nodeLocations, catalogLocation);
            Report(diagnostics, at, new("BF113", $"workflows/{workflow.Key.Name}/{workflow.Key.Version}/nodes/{node.Key}",
                $"Dispatch '{node.Key}' suspends its run for review without an onReviewRequired reducer, so the run state does not show that the step waits for review. " +
                "Add an onReviewRequired reducer, or route review to an approval."), DiagnosticSeverity.Warning);
        }
    }

    private static Location ResolveSilentReviewLocation(
        string nodeKey,
        EquatableLocation workflowLocation,
        IReadOnlyDictionary<string, EquatableLocation>? nodeLocations,
        Location catalogLocation)
    {
        if (nodeLocations is not null
            && nodeLocations.TryGetValue(nodeKey, out var nodeLocation)
            && nodeLocation.ToLocation() is { } resolvedNodeLoc
            && resolvedNodeLoc != Location.None)
        {
            return resolvedNodeLoc;
        }

        return workflowLocation.ToLocation() is { } declared && declared != Location.None
            ? declared
            : catalogLocation;
    }

    private static void RecordUnclosedIncludedWorkflows(
        List<WorkflowProofModel> workflowProofs,
        Compilation compilation,
        INamedTypeSymbol catalog,
        AttributeData[] includes,
        string failureReason)
    {
        var serviceAttr = catalog.GetAttributes().FirstOrDefault(static a =>
            a.AttributeClass?.Name == "ServiceAttribute" && a.ConstructorArguments.Length == 1);
        var serviceKey = (RoslynSymbols.TryGetConstructorArg(serviceAttr, 0, out var serviceKeyArg)
            ? serviceKeyArg.Value as string
            : null) ?? catalog.Name;
        var wfAttrType = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.WorkflowAttribute");
        var durableBodyAttrType = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.DurableBodyAttribute");
        foreach (var include in includes)
        {
            var includedSymbol = include.AttributeClass is { IsGenericType: true, TypeArguments.Length: 1 } genericInclude
                ? genericInclude.TypeArguments[0] as INamedTypeSymbol
                : include.ConstructorArguments.FirstOrDefault().Value as INamedTypeSymbol;
            if (includedSymbol is null)
            {
                continue;
            }

            var wfAttr = FindIncludedWorkflowAttribute(includedSymbol, durableBodyAttrType, wfAttrType);
            if (!RoslynSymbols.TryGetConstructorArg(wfAttr, 0, out var wfNameArg)
                || wfNameArg.Value is not string wfName
                || string.IsNullOrWhiteSpace(wfName))
            {
                continue;
            }

            var version = RoslynSymbols.TryGetConstructorArg(wfAttr, 1, out var versionArg) && versionArg.Value is int v
                ? v
                : 1;
            var loc = EquatableLocation.FromLocation(RoslynSymbols.SourceLocationOrNone(includedSymbol));
            workflowProofs.Add(WorkflowProofModel.Unclosed(serviceKey, wfName, version, loc, failureReason));
        }
    }

    private static AttributeData? FindIncludedWorkflowAttribute(
        INamedTypeSymbol includedSymbol,
        INamedTypeSymbol? durableBodyAttrType,
        INamedTypeSymbol? wfAttrType)
    {
        if (durableBodyAttrType is not null)
        {
            var durableAttr = includedSymbol.GetMembers()
                .OfType<IMethodSymbol>()
                .SelectMany(static m => m.GetAttributes())
                .FirstOrDefault(a => AuthoringSymbols.Is(a.AttributeClass, durableBodyAttrType) && a.ConstructorArguments.Length == 3);
            if (durableAttr is not null)
            {
                return durableAttr;
            }
        }

        return includedSymbol.GetAttributes().FirstOrDefault(a =>
            AuthoringSymbols.Is(a.AttributeClass, wfAttrType) && a.ConstructorArguments.Length == 3);
    }

    private static bool IsRootService(string path) =>
        path.EndsWith(".service.json", StringComparison.OrdinalIgnoreCase);

    private static bool EmitCompiled(
        List<(string HintName, string Source)> sources,
        List<Diagnostic> diagnostics,
        SortedDictionary<string, string> emitted,
        HashSet<string> declaredKeys,
        CompiledService service,
        ServiceRole? role,
        string? schema,
        Location location,
        bool needsAnchor = false)
    {
        int required = role == ServiceRole.Coordinator ? service.Coordinator.Header.RoleSchemaVersion : 1;
        if (role.HasValue && !string.IsNullOrWhiteSpace(schema) && schema != required.ToString(CultureInfo.InvariantCulture))
        {
            Report(diagnostics, location, new("BF102", "role", $"This role requires BifrostServiceSchemaVersion {required}."));
            return false;
        }

        var serviceKey = service.Graph.ServiceKey;
        if (!declaredKeys.Add(serviceKey))
        {
            Report(diagnostics, location, new("BF101", serviceKey, "Declare the service key only once in this assembly."));
            return false;
        }

        if (needsAnchor)
        {
            return true;
        }

        var identifier = PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(serviceKey));
        emitted.Add(serviceKey, identifier);
        sources.Add(($"BifrostService_{identifier}.g.cs", Emit(identifier, service, role)));
        return true;
    }

    private static Location FileLocation(string path, SourceText? text, DeclarationSourceLocation? source)
    {
        var line = Math.Max((source?.Line ?? 1) - 1, 0);
        var column = Math.Max((source?.Column ?? 1) - 1, 0);
        if (text is null || line >= text.Lines.Count || column > text.Lines[line].Span.Length)
        {
            line = 0;
            column = 0;
        }

        var position = new LinePosition(line, column);
        var offset = text?.Lines[line].Start + column ?? 0;
        return Location.Create(path, new TextSpan(offset, 0), new LinePositionSpan(position, position));
    }

    private static Dictionary<VersionedKey, ServiceDefinition> ReadModules(
        List<Diagnostic> diagnostics,
        ImmutableArray<ServiceAdditionalFile> files,
        CancellationToken ct)
    {
        var modules = new Dictionary<VersionedKey, ServiceDefinition>();
        foreach (var file in files.Where(static f => f.ModuleVersion is not null).OrderBy(static file => file.Path, StringComparer.Ordinal))
        {
            ct.ThrowIfCancellationRequested();
            if (!int.TryParse(file.ModuleVersion, NumberStyles.None, CultureInfo.InvariantCulture, out var moduleVersion) || moduleVersion < 1 ||
                file.Text is not { } content)
            {
                Report(diagnostics, Location.None, new("BF110", Path.GetFileName(file.Path), "A readable portable module and positive version are required."));
                continue;
            }

            if (ServiceCompiler.ReadPortableJson(content, out var diagnostic) is not { ServiceKey: { } name } graph)
            {
                Report(diagnostics, Location.None, new("BF110", Path.GetFileName(file.Path), diagnostic?.Message ?? "The module requires a service key."));
                continue;
            }

            RegisterLoadedModule(modules, diagnostics, file.Path, name, moduleVersion, graph);
        }

        return modules;
    }

    private static void RegisterLoadedModule(
        Dictionary<VersionedKey, ServiceDefinition> modules,
        List<Diagnostic> diagnostics,
        string filePath,
        string name,
        int moduleVersion,
        ServiceDefinition graph)
    {
        try
        {
            var key = new VersionedKey(name, moduleVersion);
            if (modules.ContainsKey(key))
            {
                Report(diagnostics, Location.None, new("BF101", Path.GetFileName(filePath), "The supplied module key and version are duplicated."));
                return;
            }

            modules.Add(key, graph);
        }
        catch (ArgumentException)
        {
            Report(diagnostics, Location.None, new("BF110", Path.GetFileName(filePath), "The module has an invalid portable key."));
        }
    }

    private static ServiceRole? RequestedRole(string? role) =>
        role is not null &&
        Enum.TryParse<ServiceRole>(role, ignoreCase: true, out var parsed) &&
        string.Equals(parsed.ToString(), role, StringComparison.OrdinalIgnoreCase) ? parsed : null;

    private static string Emit(string className, CompiledService service, ServiceRole? role)
    {
        var (manifest, requirements) = role switch
        {
            ServiceRole.Coordinator => (RoleArtifacts.Write(service.Coordinator), RoleArtifacts.Requirements(service.Coordinator)),
            ServiceRole.Dispatcher => (RoleArtifacts.Write(service.Dispatcher), RoleArtifacts.Requirements(service.Dispatcher)),
            ServiceRole.Worker => (RoleArtifacts.Write(service.Worker), RoleArtifacts.Requirements(service.Worker)),
            _ => (string.Empty, null),
        };
        var source = new StringBuilder("// <auto-generated/>\nnamespace Bifrost.Generated;\n");
        source.Append("internal static class Service_").Append(className).Append("\n{\n");
        Constant(source, "ServiceKey", service.Graph.ServiceKey);
        Constant(source, "GraphDigest", service.Digest);
        if (requirements is not null)
        {
            Constant(source, "Role", requirements.Header.Role.ToString());
            Constant(source, "RoleManifestJson", manifest);
            Constant(source, "RequirementsJson", RoleArtifacts.Write(requirements));
            Constant(source, "JobCatalogJson", RoleArtifacts.Write(service.JobsFor(requirements.Header.Role)));
            source.Append("    internal static readonly global::System.Collections.Immutable.ImmutableArray<string> BindingIds = [");
            source.Append(string.Join(", ", requirements.Bindings.Select(binding => Quoted(binding.Id)))).Append("];\n");
        }

        return source.Append("}\n").ToString();
    }

    private static string EmitCatalog(SortedDictionary<string, string> emitted, ServiceRole? role)
    {
        var source = new StringBuilder(
            """
            // <auto-generated/>
            #nullable enable
            namespace Bifrost.Generated;

            internal readonly record struct ServiceArtifact(string GraphDigest, string? Role, string? ManifestJson, string? RequirementsJson, string? JobCatalogJson);

            internal static class ServiceCatalog
            {
                internal static ServiceArtifact For(string serviceKey) => serviceKey switch
                {

            """);
        foreach (var service in emitted)
        {
            string type = "Service_" + service.Value;
            source.Append("        ").Append(Quoted(service.Key)).Append(" => new(")
                .Append(type).Append(".GraphDigest, ");
            if (role.HasValue)
            {
                source.Append(type).Append(".Role, ").Append(type).Append(".RoleManifestJson, ").Append(type).Append(".RequirementsJson, ").Append(type).Append(".JobCatalogJson");
            }
            else
            {
                source.Append("null, null, null, null");
            }

            source.AppendLine("),");
        }

        source.AppendLine("        _ => throw new global::System.ArgumentException(\"Unknown Bifrost service.\", nameof(serviceKey)),");
        return source.AppendLine("    };").AppendLine("}").ToString();
    }

    private static void Constant(StringBuilder source, string name, string value) =>
        source.Append("    internal const string ").Append(name).Append(" = ").Append(Quoted(value)).Append(";\n");

    private static string Quoted(string value) => SymbolDisplay.FormatLiteral(value, quote: true);

    private static Diagnostic CreateDiagnostic(
        Location location, CompilerDiagnostic diagnostic, DiagnosticSeverity severity = DiagnosticSeverity.Error)
    {
        var descriptor = new DiagnosticDescriptor(diagnostic.Code, "Bifrost service declaration", "{0} ({1})", "Bifrost", severity, true);
        return Diagnostic.Create(descriptor, location, diagnostic.Message, diagnostic.Path);
    }

    private static void Report(
        List<Diagnostic> diagnostics, Location location, CompilerDiagnostic diagnostic, DiagnosticSeverity severity = DiagnosticSeverity.Error) =>
        diagnostics.Add(CreateDiagnostic(location, diagnostic, severity));

    private readonly record struct ServiceCatalogCandidate(EquatableLocation Location);

    private readonly record struct ServiceGlobalOptions(string? RoleOption, string? SchemaOption);

    private sealed record ServiceAdditionalFile(string Path, string? Text, string? ModuleVersion);

    private sealed record ServicePipelineOutput(
        EquatableArray<(string HintName, string Source)> Sources,
        EquatableArray<EquatableDiagnostic> Diagnostics,
        EquatableArray<WorkflowProofModel> WorkflowProofs)
    {
        public static ServicePipelineOutput Empty { get; } = new(
            EquatableArray<(string HintName, string Source)>.Empty,
            EquatableArray<EquatableDiagnostic>.Empty,
            EquatableArray<WorkflowProofModel>.Empty);
    }

    private sealed record ServiceOutputMemoEntry(
        CompilationDeclarationStamp Stamp,
        ImmutableArray<ServiceCatalogCandidate> Declarations,
        ImmutableArray<ServiceAdditionalFile> AdditionalFiles,
        ServiceGlobalOptions Options,
        ImmutableArray<SyntaxTree> DeclaringTrees,
        ServicePipelineOutput Output);
}
