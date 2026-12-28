// =============================================================================
// <copyright file="WorkflowBindingProofAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Analyzers.Proof;
using Bifrost.Generators.Diagnostics;
using Bifrost.Generators.Models;
using Bifrost.Generators.ServiceModel;
using Bifrost.Ontology.ActionLogic;
using Bifrost.Ontology.Generators.Analyzers;

namespace Bifrost.Generators.Proof;

/// <summary>Proves compilation-local workflow action refinements over compiled portable workflow definitions.</summary>
internal static class WorkflowBindingProofAnalyzer
{
    private const string BindingMethodName = "BoundToWorkflow";
    private const string CompletedTarget = "__completed__";

    /// <summary>
    /// Test-only fault seam executed before proof evaluation when non-null.
    /// </summary>
    internal static Action<Compilation>? ProofFaultInjection { get; set; }

    internal static void AnalyzeFailClosed(
        SourceProductionContext context,
        EquatableOntologyProofInputs proofInputs,
        ImmutableArray<WorkflowProofModel> workflows,
        bool requireLocalBindings = false)
    {
        if (proofInputs.FaultInjectionCompilation is { } faultCompilation)
        {
            AnalyzeFailClosed(context, faultCompilation, workflows, requireLocalBindings);
            return;
        }

        try
        {
            AnalyzeCore(
                context,
                proofInputs.AssemblyName,
                proofInputs.LocalCatalog,
                proofInputs.ReferencedCatalogs,
                workflows,
                requireLocalBindings);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception exception)
        {
            if (!HasSomethingToProveFromSnapshot(proofInputs, workflows))
            {
                return;
            }

            context.ReportDiagnostic(Diagnostic.Create(
                WorkflowDiagnostics.WorkflowContractUnprovable,
                Location.None,
                "(every workflow with a proof obligation)",
                "(every action covered by that obligation)",
                $"the workflow binding proof failed internally with {exception.GetType().Name}: {exception.Message}"));
        }
    }

    internal static void AnalyzeFailClosed(
        SourceProductionContext context,
        Compilation compilation,
        ImmutableArray<WorkflowProofModel> workflows,
        bool requireLocalBindings = false)
    {
        try
        {
            ProofFaultInjection?.Invoke(compilation);
            Analyze(context, compilation, workflows, requireLocalBindings);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception exception)
        {
            if (!HasSomethingToProve(compilation, workflows, context.CancellationToken))
            {
                return;
            }

            context.ReportDiagnostic(Diagnostic.Create(
                WorkflowDiagnostics.WorkflowContractUnprovable,
                Location.None,
                "(every workflow with a proof obligation)",
                "(every action covered by that obligation)",
                $"the workflow binding proof failed internally with {exception.GetType().Name}: {exception.Message}"));
        }
    }

    internal static void Analyze(
        SourceProductionContext context,
        Compilation compilation,
        ImmutableArray<WorkflowProofModel> workflows,
        bool requireLocalBindings = false)
    {
        var localCatalog = HasAnyLocalOntologyCatalogSyntax(compilation, context.CancellationToken)
            ? OntologyActionCatalog.Build(compilation, context.CancellationToken)
            : OntologyActionCatalog.Build(compilation.RemoveAllSyntaxTrees(), context.CancellationToken);
        var referencedEntries = ProofCatalogExport.ReadReferencedEntries(compilation, context.CancellationToken);
        AnalyzeCore(
            context,
            compilation.AssemblyName,
            localCatalog,
            referencedEntries,
            workflows,
            requireLocalBindings);
    }

    private static bool HasSomethingToProveFromSnapshot(
        EquatableOntologyProofInputs proofInputs,
        ImmutableArray<WorkflowProofModel> workflows)
    {
        if (proofInputs.HasOntologySyntax
            || proofInputs.LocalCatalog.Actions.Any(static action => action.HasWorkflowBinding))
        {
            return true;
        }

        try
        {
            return workflows.Any(WorkflowRequiresProof);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            return true;
        }
    }

    private static bool HasSomethingToProve(
        Compilation compilation,
        ImmutableArray<WorkflowProofModel> workflows,
        CancellationToken cancellationToken)
    {
        if (MentionsWorkflowBinding(compilation, cancellationToken))
        {
            return true;
        }

        try
        {
            return workflows.Any(WorkflowRequiresProof);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            return true;
        }
    }

    private static bool WorkflowRequiresProof(WorkflowProofModel workflow) =>
        workflow.Nodes.AsImmutableArray().Any(DeclaresTypedOrDynamicCompensation)
        || (!workflow.Forks.IsEmpty
            && workflow.Nodes.AsImmutableArray().Any(static n => n.ActionResolution == WorkflowActionReferenceResolution.Resolved));

    private static bool DeclaresTypedOrDynamicCompensation(WorkflowProofNode node) =>
        node.Compensation is { } compensation
        && compensation.InverseActionResolution
            is WorkflowActionReferenceResolution.Resolved
            or WorkflowActionReferenceResolution.DynamicOrInvalid;

    private static bool MentionsWorkflowBinding(Compilation compilation, CancellationToken cancellationToken)
    {
        try
        {
            return compilation.SyntaxTrees.Any(tree =>
                tree.GetText(cancellationToken).ToString().IndexOf(BindingMethodName, StringComparison.Ordinal) >= 0);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            return true;
        }
    }

    private static void AnalyzeCore(
        SourceProductionContext context,
        string? assemblyName,
        OntologyActionCatalog localCatalog,
        ImmutableArray<ReferencedProofCatalogEntry> referencedCatalogs,
        ImmutableArray<WorkflowProofModel> workflows,
        bool requireLocalBindings)
    {
        var localWorkflowNames = workflows.IsDefaultOrEmpty
            ? ImmutableHashSet<string>.Empty
            : workflows.Select(static model => model.WorkflowName).ToImmutableHashSet(StringComparer.Ordinal);
        var exportedIdentities = ProofCatalogExport.Emit(
            context, assemblyName, localCatalog, localWorkflowNames);
        var imported = ImportReferencedCatalogs(context, assemblyName, referencedCatalogs, localCatalog);
        var catalog = localCatalog.WithImported(imported.Actions, imported.Lattices);
        if (catalog.Actions.IsEmpty && workflows.IsDefaultOrEmpty)
        {
            return;
        }

        var proofCache = new Dictionary<OntologyActionContract, (bool Success, ProvenContract? Proof, string? Failure)>();
        var safeWorkflows = workflows.IsDefault ? ImmutableArray<WorkflowProofModel>.Empty : workflows;

        ReportForkFrameConflicts(context, catalog, safeWorkflows);

        var workflowGroups = safeWorkflows
            .OrderBy(static model => model.WorkflowName, StringComparer.Ordinal)
            .GroupBy(static model => model.WorkflowName, StringComparer.Ordinal)
            .ToDictionary(
                static group => group.Key,
                static group => group.ToImmutableArray(),
                StringComparer.Ordinal);

        var typedCompensationBoundaryFailures = ReportTypedCompensationBindingBoundaries(
            context,
            catalog,
            workflowGroups,
            proofCache);

        var boundRollbackClaims = catalog.Actions
            .Where(static action => action.HasWorkflowBinding
                && action.BoundWorkflowName is not null
                && action.CompensatingActionName is not null)
            .Select(static action => action.BoundWorkflowName!)
            .ToImmutableHashSet(StringComparer.Ordinal);

        var compensationProofResults = new Dictionary<string, bool>(StringComparer.Ordinal);
        var cycleReasons = FindRecursiveBindings(catalog, workflowGroups, context.CancellationToken);

        foreach (var boundAction in catalog.Actions
            .Where(static action => action.HasWorkflowBinding)
            .OrderBy(static action => action.Identity.DomainName, StringComparer.Ordinal)
            .ThenBy(static action => action.Identity.ObjectTypeName, StringComparer.Ordinal)
            .ThenBy(static action => action.Identity.ActionName, StringComparer.Ordinal))
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            if (boundAction.BoundWorkflowName is null)
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.WorkflowContractUnprovable,
                    boundAction.Location,
                    "<dynamic>",
                    boundAction.Identity.ToString(),
                    boundAction.InvalidReason ?? "the workflow binding name is not statically closed"));
                continue;
            }

            var workflowName = boundAction.BoundWorkflowName;
            if (typedCompensationBoundaryFailures.Contains(workflowName))
            {
                continue;
            }

            if (cycleReasons.TryGetValue(boundAction, out var cycleReason))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.WorkflowContractUnprovable,
                    boundAction.Location,
                    workflowName,
                    boundAction.Identity.ToString(),
                    cycleReason));
                continue;
            }

            var matches = workflowGroups.TryGetValue(workflowName, out var named)
                ? named
                : ImmutableArray<WorkflowProofModel>.Empty;
            if (matches.Length != 1)
            {
                if (imported.Identities.Contains(boundAction.Identity))
                {
                    continue;
                }

                if (matches.Length == 0
                    && !requireLocalBindings
                    && exportedIdentities.Contains(boundAction.Identity))
                {
                    continue;
                }

                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.BoundWorkflowNotFound,
                    boundAction.Location,
                    boundAction.Identity.ToString(),
                    workflowName,
                    matches.Length.ToString(CultureInfo.InvariantCulture)));
                continue;
            }

            AnalyzeBinding(
                context,
                catalog,
                boundAction,
                matches[0],
                boundRollbackClaims.Contains(workflowName),
                compensationProofResults,
                proofCache);
        }
    }

    private static bool HasAnyLocalOntologyCatalogSyntax(
        Compilation compilation,
        CancellationToken cancellationToken)
    {
        foreach (var tree in compilation.SyntaxTrees)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (NodeContainsCatalogSyntax(tree.GetRoot(cancellationToken)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool NodeContainsCatalogSyntax(SyntaxNode node)
    {
        switch (node)
        {
            case MethodDeclarationSyntax method
                when string.Equals(method.Identifier.ValueText, "Define", StringComparison.Ordinal):
            case WithExpressionSyntax:
                return true;

            case InvocationExpressionSyntax invocation
                when string.Equals(
                    ActionCompositionAnalyzer.GetInvokedIdentifierName(invocation.Expression),
                    BindingMethodName,
                    StringComparison.Ordinal):
                return true;

            case BaseObjectCreationExpressionSyntax { Initializer: { } initializer }:
                foreach (var expression in initializer.Expressions)
                {
                    if (expression is AssignmentExpressionSyntax { Left: IdentifierNameSyntax id }
                        && id.Identifier.ValueText is "BindingType" or "BoundWorkflow")
                    {
                        return true;
                    }
                }

                break;
        }

        foreach (var child in node.ChildNodes())
        {
            if (NodeContainsCatalogSyntax(child))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryProveContractMemoized(
        OntologyActionContract action,
        Dictionary<OntologyActionContract, (bool Success, ProvenContract? Proof, string? Failure)> cache,
        CancellationToken cancellationToken,
        out ProvenContract proof,
        out string? failureReason)
    {
        if (cache.TryGetValue(action, out var cached))
        {
            proof = cached.Proof!;
            failureReason = cached.Failure;
            return cached.Success;
        }

        var success = TryProveContract(action, cancellationToken, out proof, out failureReason);
        cache[action] = (success, success ? proof : null, failureReason);
        return success;
    }

    private static ImportedCatalogs ImportReferencedCatalogs(
        SourceProductionContext context,
        string? localAssemblyName,
        ImmutableArray<ReferencedProofCatalogEntry> catalogs,
        OntologyActionCatalog localCatalog)
    {
        if (catalogs.IsDefaultOrEmpty)
        {
            return ImportedCatalogs.Empty;
        }

        var localAssembly = string.IsNullOrEmpty(localAssemblyName)
            ? "(unnamed assembly)"
            : localAssemblyName!;
        var owners = new Dictionary<ActionIdentity, string>();
        foreach (var local in localCatalog.Actions)
        {
            owners[local.Identity] = localAssembly;
        }

        var actions = ImmutableArray.CreateBuilder<OntologyActionContract>();
        var lattices = ImmutableArray.CreateBuilder<OntologyAuthorityLattice>();
        var identities = ImmutableHashSet.CreateBuilder<ActionIdentity>();

        foreach (var entry in catalogs)
        {
            var assemblyName = entry.AssemblyName;
            var result = entry.Result;
            context.CancellationToken.ThrowIfCancellationRequested();
            if (!result.Succeeded)
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.ProofCatalogUnreadable,
                    Location.None,
                    assemblyName,
                    result.FailureReason));
                continue;
            }

            var document = result.Document!;
            lattices.AddRange(document.AuthorityLattices);
            ImportDocumentActions(context, document, owners, identities, actions);
        }

        return new ImportedCatalogs(
            actions.ToImmutable(),
            lattices.ToImmutable(),
            identities.ToImmutable());
    }

    private static void ImportDocumentActions(
        SourceProductionContext context,
        ProofCatalogDocument document,
        Dictionary<ActionIdentity, string> owners,
        ImmutableHashSet<ActionIdentity>.Builder identities,
        ImmutableArray<OntologyActionContract>.Builder actions)
    {
        foreach (var action in document.Actions)
        {
            if (owners.TryGetValue(action.Identity, out var owner))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.ProofCatalogDuplicateIdentity,
                    Location.None,
                    action.Identity.ToString(),
                    owner,
                    document.CatalogId));
                continue;
            }

            owners[action.Identity] = document.CatalogId;
            identities.Add(action.Identity);
            actions.Add(OntologyActionContract.FromImported(
                action.Identity,
                action.BoundWorkflowName,
                action.Requirement,
                action.Guarantee,
                action.Frame,
                action.RequiredAuthority,
                action.CompensatingActionName));
        }
    }

    private static ImmutableHashSet<string> ReportTypedCompensationBindingBoundaries(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        IReadOnlyDictionary<string, ImmutableArray<WorkflowProofModel>> workflowGroups,
        Dictionary<OntologyActionContract, (bool Success, ProvenContract? Proof, string? Failure)> proofCache)
    {
        var failures = ImmutableHashSet.CreateBuilder<string>(StringComparer.Ordinal);
        foreach (var workflowGroup in workflowGroups.OrderBy(static item => item.Key, StringComparer.Ordinal))
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            if (catalog.Actions.IsEmpty && workflowGroup.Value.All(static wf => wf.IsImportedPortableJson))
            {
                continue;
            }

            var typedOccurrences = workflowGroup.Value
                .SelectMany(static workflow => workflow.Nodes.AsImmutableArray())
                .Where(DeclaresTypedOrDynamicCompensation)
                .OrderBy(static node => node.Key, StringComparer.Ordinal)
                .ToImmutableArray();
            if (typedOccurrences.IsEmpty)
            {
                continue;
            }

            var boundMatches = catalog.Actions
                .Where(action => action.HasWorkflowBinding
                    && string.Equals(action.BoundWorkflowName, workflowGroup.Key, StringComparison.Ordinal))
                .OrderBy(static action => action.Identity.DomainName, StringComparer.Ordinal)
                .ThenBy(static action => action.Identity.ObjectTypeName, StringComparer.Ordinal)
                .ThenBy(static action => action.Identity.ActionName, StringComparer.Ordinal)
                .ThenBy(static action => action.Location.SourceSpan.Start)
                .ToImmutableArray();

            var closureFailures = workflowGroup.Value
                .SelectMany(static workflow => workflow.ClosureFailures.AsImmutableArray())
                .Distinct(StringComparer.Ordinal)
                .OrderBy(static failure => failure, StringComparer.Ordinal)
                .ToImmutableArray();

            var reason = ResolveTypedCompensationBoundaryReason(
                closureFailures,
                boundMatches,
                proofCache,
                context.CancellationToken);
            if (reason is null)
            {
                continue;
            }

            failures.Add(workflowGroup.Key);
            var workflow = workflowGroup.Value[0];
            ReportNonCompensableScope(
                context,
                workflow,
                boundMatches.IsEmpty ? workflow.Location.ToLocation() : boundMatches[0].Location,
                "workflow:" + workflow.WorkflowName,
                typedOccurrences[0].Key,
                reason);
        }

        return failures.ToImmutable();
    }

    private static string? ResolveTypedCompensationBoundaryReason(
        ImmutableArray<string> closureFailures,
        ImmutableArray<OntologyActionContract> boundMatches,
        Dictionary<OntologyActionContract, (bool Success, ProvenContract? Proof, string? Failure)> proofCache,
        CancellationToken cancellationToken)
    {
        if (!closureFailures.IsEmpty)
        {
            return "the authored workflow topology is not statically closed: " + string.Join("; ", closureFailures);
        }

        if (boundMatches.IsEmpty)
        {
            return "typed compensation requires at least one closed BoundToWorkflow action, but no declaration binds this workflow";
        }

        foreach (var boundMatch in boundMatches)
        {
            if (!TryProveContractMemoized(boundMatch, proofCache, cancellationToken, out _, out var proofFailure))
            {
                return $"BoundToWorkflow action '{boundMatch.Identity}' is not a closed, provable contract: "
                    + (proofFailure ?? "unknown proof failure");
            }
        }

        var subjects = boundMatches
            .Select(static match => Subject(match.Identity))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static subject => subject, StringComparer.Ordinal)
            .ToImmutableArray();
        if (subjects.Length != 1)
        {
            return "BoundToWorkflow actions do not share one ontology subject: "
                + string.Join(", ", subjects.Select(static subject => $"'{subject}'"));
        }

        return null;
    }

    private static Dictionary<OntologyActionContract, string> FindRecursiveBindings(
        OntologyActionCatalog catalog,
        IReadOnlyDictionary<string, ImmutableArray<WorkflowProofModel>> workflowGroups,
        CancellationToken cancellationToken)
    {
        var boundActions = catalog.Actions
            .Where(static action => action.HasWorkflowBinding && action.BoundWorkflowName is not null)
            .ToImmutableArray();
        var dependencies = new Dictionary<OntologyActionContract, ImmutableArray<OntologyActionContract>>();
        foreach (var action in boundActions)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!workflowGroups.TryGetValue(action.BoundWorkflowName!, out var workflows) || workflows.Length != 1)
            {
                dependencies.Add(action, ImmutableArray<OntologyActionContract>.Empty);
                continue;
            }

            var targets = workflows[0].Nodes.AsImmutableArray()
                .Where(static node => node.ActionResolution == WorkflowActionReferenceResolution.Resolved && node.Action is not null)
                .Select(static node => new ActionIdentity(node.Action!.DomainName, node.Action.ObjectTypeName, node.Action.ActionName))
                .Select(catalog.Resolve)
                .Where(static matches => matches.Length == 1)
                .Select(static matches => matches[0])
                .Where(static candidate => candidate.HasWorkflowBinding)
                .Distinct()
                .OrderBy(static candidate => candidate.Identity.DomainName, StringComparer.Ordinal)
                .ThenBy(static candidate => candidate.Identity.ObjectTypeName, StringComparer.Ordinal)
                .ThenBy(static candidate => candidate.Identity.ActionName, StringComparer.Ordinal)
                .ThenBy(static candidate => candidate.Location.SourceSpan.Start)
                .ToImmutableArray();
            dependencies.Add(action, targets);
        }

        var result = new Dictionary<OntologyActionContract, string>();
        foreach (var start in boundActions)
        {
            var path = new List<OntologyActionContract> { start };
            if (TryFindBindingCycle(start, start, dependencies, path, cancellationToken, out var cycle))
            {
                result.Add(start, FormatBindingCycle(cycle));
            }
        }

        return result;
    }

    private static string FormatBindingCycle(ImmutableArray<OntologyActionContract> cycle) =>
        "recursive workflow binding cycle: "
        + string.Join(" -> ", cycle.Select(static action => action.Identity.ToString()));

    private static bool TryFindBindingCycle(
        OntologyActionContract start,
        OntologyActionContract current,
        IReadOnlyDictionary<OntologyActionContract, ImmutableArray<OntologyActionContract>> dependencies,
        List<OntologyActionContract> path,
        CancellationToken cancellationToken,
        out ImmutableArray<OntologyActionContract> cycle)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!dependencies.TryGetValue(current, out var nextActions))
        {
            cycle = default;
            return false;
        }

        foreach (var next in nextActions)
        {
            if (ReferenceEquals(next, start))
            {
                cycle = path.Append(start).ToImmutableArray();
                return true;
            }

            if (path.Contains(next))
            {
                continue;
            }

            path.Add(next);
            if (TryFindBindingCycle(start, next, dependencies, path, cancellationToken, out cycle))
            {
                return true;
            }

            path.RemoveAt(path.Count - 1);
        }

        cycle = default;
        return false;
    }

    private static void AnalyzeBinding(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        OntologyActionContract boundAction,
        WorkflowProofModel workflow,
        bool hasBoundRollbackClaim,
        IDictionary<string, bool> compensationProofResults,
        Dictionary<OntologyActionContract, (bool Success, ProvenContract? Proof, string? Failure)> proofCache)
    {
        var cancellationToken = context.CancellationToken;
        if (!workflow.ClosureFailures.IsEmpty)
        {
            ReportUnprovable(
                context,
                workflow,
                boundAction,
                "the authored workflow topology is not statically closed: "
                    + string.Join("; ", workflow.ClosureFailures.AsImmutableArray()));
            return;
        }

        if (!TryProveContractMemoized(boundAction, proofCache, cancellationToken, out var boundProof, out var failure))
        {
            ReportUnprovable(context, workflow, boundAction, failure!);
            return;
        }

        var nodes = workflow.Nodes.AsImmutableArray();
        var nodesByKey = nodes.ToDictionary(static n => n.Key, StringComparer.Ordinal);
        var resolved = new Dictionary<string, ProvenOccurrence>(StringComparer.Ordinal);
        var hasReferenceFailure = false;

        foreach (var node in nodes.Where(static n => n.IsActionOccurrence).OrderBy(static n => n.Key, StringComparer.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (node.ActionResolution == WorkflowActionReferenceResolution.Missing)
            {
                ReportInvalidReference(context, workflow, boundAction, node.Key, "no action reference");
                hasReferenceFailure = true;
                continue;
            }

            if (node.ActionResolution == WorkflowActionReferenceResolution.DynamicOrInvalid || node.Action is null)
            {
                ReportInvalidReference(context, workflow, boundAction, node.Key, "a dynamic or invalid action reference");
                hasReferenceFailure = true;
                continue;
            }

            var identity = new ActionIdentity(node.Action.DomainName, node.Action.ObjectTypeName, node.Action.ActionName);
            var actionMatches = catalog.Resolve(identity);
            if (actionMatches.Length != 1)
            {
                ReportInvalidReference(
                    context,
                    workflow,
                    boundAction,
                    node.Key,
                    $"action reference '{identity}' resolving to {actionMatches.Length.ToString(CultureInfo.InvariantCulture)} declarations");
                hasReferenceFailure = true;
                continue;
            }

            if (!TryProveContractMemoized(actionMatches[0], proofCache, cancellationToken, out var actionProof, out failure))
            {
                ReportUnprovable(context, workflow, boundAction, $"step '{node.Key}' action '{identity}' {failure}");
                hasReferenceFailure = true;
                continue;
            }

            resolved.Add(node.Key, new ProvenOccurrence(node, actionMatches[0], actionProof));
        }

        if (hasReferenceFailure)
        {
            return;
        }

        var subjectMismatch = resolved.OrderBy(static pair => pair.Key, StringComparer.Ordinal)
            .FirstOrDefault(pair => !SameSubject(pair.Value.Action.Identity, boundAction.Identity));
        if (!string.IsNullOrEmpty(subjectMismatch.Key))
        {
            ReportRefinementFailure(
                context,
                workflow,
                boundAction,
                $"step '{subjectMismatch.Key}' has subject '{Subject(subjectMismatch.Value.Action.Identity)}', expected the single bound subject '{Subject(boundAction.Identity)}'");
            return;
        }

        if (!compensationProofResults.TryGetValue(workflow.WorkflowName, out var compensationProved))
        {
            compensationProved = ProveCompensationContracts(
                context,
                catalog,
                workflow,
                boundAction,
                resolved,
                hasBoundRollbackClaim,
                cancellationToken);
            compensationProofResults.Add(workflow.WorkflowName, compensationProved);
        }

        if (!compensationProved)
        {
            return;
        }

        if (!ProveEntry(context, workflow, boundAction, boundProof, nodesByKey, resolved)
            || !ProveGraphSeams(context, workflow, boundAction, nodesByKey, resolved)
            || !ProveFrame(context, workflow, boundAction, resolved.Values)
            || !ProveAuthority(context, catalog, workflow, boundAction, resolved.Values)
            || !ProveForkNoninterference(context, workflow, boundAction, nodesByKey, resolved))
        {
            return;
        }
    }

    private static bool ProveEntry(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        ProvenContract boundProof,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        if (string.IsNullOrEmpty(workflow.EntryNodeKey))
        {
            return CheckImplication(
                context,
                workflow,
                boundAction,
                boundProof.Requirement,
                boundAction.Guarantee.Formula,
                "empty workflow entry does not establish the bound guarantee");
        }

        foreach (var (target, _) in ExpandNormalTargets(workflow.EntryNodeKey!, nodesByKey, resolved))
        {
            var consequent = ResolveTargetConsequent(target, boundAction, resolved);
            if (consequent is null)
            {
                ReportUnprovable(context, workflow, boundAction, $"entry topology target '{target}' has no action contract");
                return false;
            }

            var obligation = target == CompletedTarget
                ? "empty workflow entry does not establish the bound guarantee"
                : $"bound requirement does not imply entry step '{target}' requirement";
            if (!CheckImplication(context, workflow, boundAction, boundProof.Requirement, consequent, obligation))
            {
                return false;
            }
        }

        return true;
    }

    private static LogicFormula? ResolveTargetConsequent(
        string target,
        OntologyActionContract boundAction,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        if (target == CompletedTarget)
        {
            return boundAction.Guarantee.Formula;
        }

        return resolved.TryGetValue(target, out var downstream)
            ? downstream.Proof.Requirement
            : null;
    }

    private static bool ProveGraphSeams(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var forkTailEdges = ForkTailEdges(workflow);
        foreach (var source in resolved.OrderBy(static pair => pair.Key, StringComparer.Ordinal))
        {
            var node = source.Value.Node;
            foreach (var edge in node.Edges.AsImmutableArray())
            {
                if (!ProveSourceEdgeSeam(
                    context,
                    workflow,
                    boundAction,
                    source.Key,
                    source.Value,
                    edge,
                    forkTailEdges,
                    nodesByKey,
                    resolved))
                {
                    return false;
                }
            }
        }

        return ProveForkJoins(context, workflow, boundAction, boundAction.Requirement.Formula, nodesByKey, resolved);
    }

    private static bool ProveSourceEdgeSeam(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string sourceKey,
        ProvenOccurrence sourceOccurrence,
        WorkflowProofEdge edge,
        HashSet<string> forkTailEdges,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        if (edge.Kind is EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded)
        {
            return ProveFailureEdgeSeam(context, workflow, boundAction, sourceKey, sourceOccurrence, edge, nodesByKey, resolved);
        }

        if (edge.Kind == EdgeKind.ReviewRequired)
        {
            return true;
        }

        if (edge.Target is { } immediateTarget
            && forkTailEdges.Contains(sourceKey + "\u001f" + immediateTarget))
        {
            return true;
        }

        return ProveNormalEdgeSeam(context, workflow, boundAction, sourceKey, sourceOccurrence, edge, nodesByKey, resolved);
    }

    private static bool ProveFailureEdgeSeam(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string sourceKey,
        ProvenOccurrence sourceOccurrence,
        WorkflowProofEdge edge,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        if (edge.Target is null)
        {
            return true;
        }

        foreach (var recoveryTarget in ExpandFailureTargets(edge.Target, nodesByKey, resolved))
        {
            if (!resolved.TryGetValue(recoveryTarget, out var recovery))
            {
                continue;
            }

            if (!CheckImplication(
                context,
                workflow,
                boundAction,
                sourceOccurrence.Proof.FailureGuarantee,
                recovery.Proof.Requirement,
                $"failure ingress from '{sourceKey}' to '{recoveryTarget}' is not composable"))
            {
                return false;
            }
        }

        return true;
    }

    private static bool ProveNormalEdgeSeam(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string sourceKey,
        ProvenOccurrence sourceOccurrence,
        WorkflowProofEdge edge,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var targets = edge.Target is null
            ? [(Target: CompletedTarget, ViaApprovalRejection: (string?)null)]
            : ExpandNormalTargets(edge.Target, nodesByKey, resolved).ToArray();

        foreach (var (target, viaApprovalRejection) in targets)
        {
            var consequent = ResolveTargetConsequent(target, boundAction, resolved);
            if (consequent is null)
            {
                ReportUnprovable(
                    context,
                    workflow,
                    boundAction,
                    $"transition from '{sourceKey}' to '{target}' has no downstream action contract");
                return false;
            }

            var obligation = FormatNormalSeamObligation(sourceKey, target, viaApprovalRejection);
            if (!CheckImplication(
                context,
                workflow,
                boundAction,
                sourceOccurrence.Proof.EffectiveGuarantee,
                consequent,
                obligation))
            {
                return false;
            }
        }

        return true;
    }

    private static string FormatNormalSeamObligation(string sourceKey, string target, string? viaApprovalRejection)
    {
        if (target == CompletedTarget)
        {
            return $"successful completion after '{sourceKey}' does not establish the bound guarantee";
        }

        return viaApprovalRejection is not null
            ? $"approval '{viaApprovalRejection}' rejection ingress to '{target}' is not composable"
            : $"internal seam '{sourceKey}' -> '{target}' is not composable";
    }

    private static IEnumerable<(string Target, string? ViaApprovalRejection)> ExpandNormalTargets(
        string startTarget,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var pending = new Queue<(string Key, string? RejectionApproval)>();
        var visited = new HashSet<(string Key, string? RejectionApproval)>();
        var results = new List<(string Target, string? ViaApprovalRejection)>();
        pending.Enqueue((startTarget, null));

        while (pending.Count > 0)
        {
            var (current, rejectionApproval) = pending.Dequeue();
            if (!visited.Add((current, rejectionApproval)))
            {
                continue;
            }

            if (resolved.ContainsKey(current))
            {
                results.Add((current, rejectionApproval));
                continue;
            }

            if (!nodesByKey.TryGetValue(current, out var node))
            {
                continue;
            }

            EnqueueExpandedNormalNode(pending, results, node, rejectionApproval);
        }

        return results
            .Distinct()
            .OrderBy(static item => item.Target, StringComparer.Ordinal)
            .ThenBy(static item => item.ViaApprovalRejection, StringComparer.Ordinal);
    }

    private static void EnqueueExpandedNormalNode(
        Queue<(string Key, string? RejectionApproval)> pending,
        List<(string Target, string? ViaApprovalRejection)> results,
        WorkflowProofNode node,
        string? rejectionApproval)
    {
        if (node.Kind == NodeKind.End)
        {
            if (rejectionApproval is null)
            {
                results.Add((CompletedTarget, null));
            }

            return;
        }

        foreach (var edge in node.Edges.AsImmutableArray())
        {
            EnqueueExpandedNormalEdge(pending, results, node, edge, rejectionApproval);
        }
    }

    private static void EnqueueExpandedNormalEdge(
        Queue<(string Key, string? RejectionApproval)> pending,
        List<(string Target, string? ViaApprovalRejection)> results,
        WorkflowProofNode node,
        WorkflowProofEdge edge,
        string? rejectionApproval)
    {
        if (edge.Kind is EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.ReviewRequired)
        {
            return;
        }

        if (node.Kind == NodeKind.Signal && edge.Kind == EdgeKind.TimedOut)
        {
            if (edge.Target is not null)
            {
                pending.Enqueue((edge.Target, rejectionApproval));
            }

            return;
        }

        if (node.Kind == NodeKind.Approval && edge.Kind == EdgeKind.Rejected)
        {
            if (edge.Target is not null)
            {
                pending.Enqueue((edge.Target, node.Key));
            }

            return;
        }

        if (edge.Target is null)
        {
            if (rejectionApproval is null)
            {
                results.Add((CompletedTarget, null));
            }

            return;
        }

        pending.Enqueue((edge.Target, rejectionApproval));
    }

    private static IEnumerable<string> ExpandFailureTargets(
        string startTarget,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var pending = new Queue<string>();
        var visited = new HashSet<string>(StringComparer.Ordinal);
        var results = new SortedSet<string>(StringComparer.Ordinal);
        pending.Enqueue(startTarget);

        while (pending.Count > 0)
        {
            var current = pending.Dequeue();
            if (!visited.Add(current))
            {
                continue;
            }

            if (resolved.ContainsKey(current))
            {
                results.Add(current);
                continue;
            }

            if (!nodesByKey.TryGetValue(current, out var node) || node.Kind == NodeKind.End)
            {
                continue;
            }

            EnqueueExpandedFailureEdges(pending, node);
        }

        return results;
    }

    private static void EnqueueExpandedFailureEdges(Queue<string> pending, WorkflowProofNode node)
    {
        foreach (var edge in node.Edges.AsImmutableArray())
        {
            if (edge.Target is not null
                && edge.Kind is not (EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.ReviewRequired))
            {
                pending.Enqueue(edge.Target);
            }
        }
    }

    private static HashSet<string> ForkTailEdges(WorkflowProofModel workflow)
    {
        var result = new HashSet<string>(StringComparer.Ordinal);
        foreach (var fork in workflow.Forks.AsImmutableArray())
        {
            foreach (var arm in fork.Arms.AsImmutableArray())
            {
                if (arm.TailActionKey is not { } tail)
                {
                    continue;
                }

                result.Add(tail + "\u001f" + fork.JoinKey);
            }
        }

        return result;
    }

    private static bool ProveForkJoins(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        LogicFormula entryFormula,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        foreach (var fork in workflow.Forks.AsImmutableArray().OrderBy(static item => item.ForkKey, StringComparer.Ordinal))
        {
            var jointGuarantee = LogicFormula.All(CollectForkTailGuarantees(fork.Arms.AsImmutableArray(), entryFormula, resolved));
            if (resolved.TryGetValue(fork.JoinKey, out var joinAction))
            {
                if (!CheckImplication(
                    context,
                    workflow,
                    boundAction,
                    jointGuarantee,
                    joinAction.Proof.Requirement,
                    $"parallel join for fork '{fork.ForkKey}' does not establish '{fork.JoinKey}' requirement"))
                {
                    return false;
                }

                continue;
            }

            if (!ProveForkJoinDownstreamTargets(context, workflow, boundAction, fork, jointGuarantee, nodesByKey, resolved))
            {
                return false;
            }
        }

        return true;
    }

    private static List<LogicFormula> CollectForkTailGuarantees(
        ImmutableArray<WorkflowProofForkArm> arms,
        LogicFormula entryFormula,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var tailGuarantees = new List<LogicFormula>(arms.Length);
        foreach (var arm in arms)
        {
            var guarantee = arm.TailActionKey is not null && resolved.TryGetValue(arm.TailActionKey, out var tail)
                ? tail.Proof.EffectiveGuarantee
                : entryFormula;
            tailGuarantees.Add(guarantee);
        }

        return tailGuarantees;
    }

    private static bool ProveForkJoinDownstreamTargets(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        WorkflowProofFork fork,
        LogicFormula jointGuarantee,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        foreach (var (target, _) in ExpandNormalTargets(fork.JoinKey, nodesByKey, resolved))
        {
            var consequent = ResolveTargetConsequent(target, boundAction, resolved);
            if (consequent is null)
            {
                ReportUnprovable(
                    context,
                    workflow,
                    boundAction,
                    $"fork '{fork.ForkKey}' join '{fork.JoinKey}' transition to '{target}' has no downstream action contract");
                return false;
            }

            var obligation = target == CompletedTarget
                ? $"parallel join for fork '{fork.ForkKey}' does not establish the bound guarantee"
                : $"parallel join for fork '{fork.ForkKey}' does not establish '{target}' requirement";
            if (!CheckImplication(context, workflow, boundAction, jointGuarantee, consequent, obligation))
            {
                return false;
            }
        }

        return true;
    }

    private static bool ProveCompensationContracts(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        IReadOnlyDictionary<string, ProvenOccurrence> occurrences,
        bool hasBoundRollbackClaim,
        CancellationToken cancellationToken)
    {
        var orderedOccurrences = occurrences
            .OrderBy(static item => item.Key, StringComparer.Ordinal)
            .ToImmutableArray();

        foreach (var pair in orderedOccurrences.Where(static item => item.Value.Node.Compensation is not null))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var occurrence = pair.Value;
            var compensation = occurrence.Node.Compensation!;

            if (compensation.InverseActionResolution != WorkflowActionReferenceResolution.Resolved
                || compensation.InverseAction is null)
            {
                var reason = compensation.InverseActionResolution == WorkflowActionReferenceResolution.Missing
                    ? "the compensation declaration has no typed inverse action identity"
                    : "the inverse action identity is dynamic or invalid";
                ReportInverseDisagreement(
                    context,
                    workflow,
                    occurrence.Action,
                    pair.Key,
                    compensation.InverseIdentity ?? "<unresolved>",
                    reason);
                return false;
            }

            var inverseIdentity = new ActionIdentity(
                compensation.InverseAction.DomainName,
                compensation.InverseAction.ObjectTypeName,
                compensation.InverseAction.ActionName);
            var inverseMatches = catalog.Resolve(inverseIdentity);
            if (inverseMatches.Length != 1)
            {
                ReportInverseDisagreement(
                    context,
                    workflow,
                    occurrence.Action,
                    pair.Key,
                    inverseIdentity.ToString(),
                    $"the inverse identity resolves to {inverseMatches.Length.ToString(CultureInfo.InvariantCulture)} action declarations");
                return false;
            }

            var inverse = inverseMatches[0];
            if (!TryProveContract(inverse, cancellationToken, out var inverseProof, out var proofFailure))
            {
                ReportInverseDisagreement(
                    context,
                    workflow,
                    occurrence.Action,
                    pair.Key,
                    inverseIdentity.ToString(),
                    proofFailure ?? "the inverse contract is not statically provable");
                return false;
            }

            var disagreement = FindInverseDisagreement(
                catalog,
                occurrence.Action,
                occurrence.Proof,
                inverse,
                inverseProof,
                cancellationToken);
            if (disagreement is not null)
            {
                ReportInverseDisagreement(
                    context,
                    workflow,
                    occurrence.Action,
                    pair.Key,
                    inverseIdentity.ToString(),
                    disagreement);
                return false;
            }
        }

        var hasRollbackClaim = hasBoundRollbackClaim
            || orderedOccurrences.Any(static item => item.Value.Node.Compensation is not null);
        if (!hasRollbackClaim)
        {
            return true;
        }

        foreach (var pair in orderedOccurrences)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var occurrence = pair.Value;
            if (occurrence.Action.Frame.Length == 0 || occurrence.Node.Compensation is not null)
            {
                continue;
            }

            ReportNonCompensableScope(
                context,
                workflow,
                boundAction.Location,
                "workflow:" + workflow.WorkflowName,
                pair.Key,
                "no compensation step or inverse action is declared");
            return false;
        }

        return true;
    }

    private static bool TryProveContract(
        OntologyActionContract action,
        CancellationToken cancellationToken,
        out ProvenContract proof,
        out string? failureReason)
    {
        cancellationToken.ThrowIfCancellationRequested();
        failureReason = action.InvalidReason
            ?? action.Requirement.InvalidReason
            ?? action.Guarantee.InvalidReason;
        if (failureReason is not null)
        {
            proof = null!;
            return false;
        }

        if (!FiniteDomainSolver.TryValidateResourceDomains(
                [action.Requirement.Formula, action.Guarantee.Formula],
                out failureReason,
                cancellationToken))
        {
            proof = null!;
            failureReason ??= "uses inconsistent predicate resource domains";
            return false;
        }

        var opaqueKeys = action.Requirement.OpaqueKeys
            .Concat(action.Guarantee.OpaqueKeys)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static key => key, StringComparer.Ordinal)
            .ToImmutableArray();
        if (!opaqueKeys.IsEmpty)
        {
            proof = null!;
            failureReason = "contains opaque custom predicate(s): " + string.Join(", ", opaqueKeys);
            return false;
        }

        var requirementDecision = ActionCompositionAnalyzer.FastIsSatisfiableValidated(
            action.Requirement.Formula,
            cancellationToken);
        if (requirementDecision.Kind != LogicDecisionKind.Satisfiable)
        {
            proof = null!;
            failureReason = requirementDecision.Kind == LogicDecisionKind.Unsatisfiable
                ? "has contradictory hard requirements"
                : requirementDecision.Reason ?? "has invalid hard requirements";
            return false;
        }

        var guaranteeDecision = ActionCompositionAnalyzer.FastIsSatisfiableValidated(
            action.Guarantee.Formula,
            cancellationToken);
        if (guaranteeDecision.Kind != LogicDecisionKind.Satisfiable)
        {
            proof = null!;
            failureReason = guaranteeDecision.Kind == LogicDecisionKind.Unsatisfiable
                ? "has contradictory guarantees"
                : guaranteeDecision.Reason ?? "has invalid guarantees";
            return false;
        }

        var frame = action.Frame.ToImmutableHashSet(StringComparer.Ordinal);
        var writtenProofResources = action.Requirement.AtomReads
            .Concat(action.Guarantee.AtomReads)
            .Where(pair => pair.Value.Any(frame.Contains))
            .Select(static pair => pair.Key)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static key => key, StringComparer.Ordinal)
            .ToImmutableArray();

        if (!ActionCompositionAnalyzer.FastTryForgetValidated(
                action.Guarantee.Formula,
                writtenProofResources,
                knownSatisfiable: true,
                out var realizableGuarantee,
                out failureReason,
                cancellationToken))
        {
            proof = null!;
            failureReason ??= "could not project its guarantee through the declared frame";
            return false;
        }

        var frameDecision = ActionCompositionAnalyzer.FastImpliesValidated(
            action.Requirement.Formula,
            realizableGuarantee,
            validateDomains: false,
            cancellationToken);
        if (frameDecision.Kind != LogicDecisionKind.Unsatisfiable)
        {
            proof = null!;
            failureReason = frameDecision.Kind == LogicDecisionKind.Satisfiable
                ? "has an unrealizable frame: its guarantee constrains untouched state; counterexample: "
                    + FormatWitness(frameDecision)
                : frameDecision.Reason ?? "has a frame that could not be classified";
            return false;
        }

        if (!ActionCompositionAnalyzer.FastTryForgetValidated(
                action.Requirement.Formula,
                writtenProofResources,
                knownSatisfiable: true,
                out var preservedRequirement,
                out failureReason,
                cancellationToken))
        {
            proof = null!;
            failureReason ??= "could not project its requirements through the declared frame";
            return false;
        }

        var reads = EnumerateStateReads(action)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static resource => resource, StringComparer.Ordinal)
            .ToImmutableArray();
        proof = new ProvenContract(
            action.Requirement.Formula,
            LogicFormula.All(action.Guarantee.Formula, preservedRequirement),
            preservedRequirement,
            action.Frame,
            reads);
        failureReason = null;
        return true;
    }

    private static string? FindInverseDisagreement(
        OntologyActionCatalog catalog,
        OntologyActionContract forward,
        ProvenContract forwardProof,
        OntologyActionContract inverse,
        ProvenContract inverseProof,
        CancellationToken cancellationToken)
    {
        if (!SameSubject(forward.Identity, inverse.Identity))
        {
            return $"subject '{Subject(inverse.Identity)}' does not match forward subject '{Subject(forward.Identity)}'";
        }

        if (forward.CompensatingActionName is not null
            && !string.Equals(forward.CompensatingActionName, inverse.Identity.ActionName, StringComparison.Ordinal))
        {
            return $"the forward contract names '{forward.CompensatingActionName}' as its compensating action";
        }

        if (!forward.Frame.ToImmutableHashSet(StringComparer.Ordinal).SetEquals(inverse.Frame))
        {
            return "the inverse frame differs from the forward frame";
        }

        var authorityDisagreement = FindAuthorityDisagreement(catalog, forward, inverse);
        if (authorityDisagreement is not null)
        {
            return authorityDisagreement;
        }

        var requirementDisagreement = FindFormulaInequivalence(
            inverseProof.Requirement,
            forwardProof.EffectiveGuarantee,
            "inverse requirement",
            "forward effective guarantee",
            cancellationToken);
        if (requirementDisagreement is not null)
        {
            return requirementDisagreement;
        }

        return FindFormulaInequivalence(
            inverseProof.EffectiveGuarantee,
            forwardProof.Requirement,
            "inverse effective guarantee",
            "forward requirement",
            cancellationToken);
    }

    private static string? FindAuthorityDisagreement(
        OntologyActionCatalog catalog,
        OntologyActionContract forward,
        OntologyActionContract inverse)
    {
        if (forward.RequiredAuthority is null && inverse.RequiredAuthority is null)
        {
            return null;
        }

        var lattices = catalog.ResolveLattice(forward.Identity.DomainName);
        if (lattices.Length != 1)
        {
            return $"subject domain '{forward.Identity.DomainName}' resolves to {lattices.Length.ToString(CultureInfo.InvariantCulture)} authority lattices";
        }

        var lattice = lattices[0];
        if (!lattice.TryJoinAtMost([forward.RequiredAuthority], inverse.RequiredAuthority, out var forwardAtMostInverse, out var failureReason))
        {
            return failureReason ?? "forward-to-inverse authority equivalence could not be resolved";
        }

        if (!lattice.TryJoinAtMost([inverse.RequiredAuthority], forward.RequiredAuthority, out var inverseAtMostForward, out failureReason))
        {
            return failureReason ?? "inverse-to-forward authority equivalence could not be resolved";
        }

        return forwardAtMostInverse && inverseAtMostForward
            ? null
            : $"required authority differs semantically (forward={forward.RequiredAuthority ?? "<none>"}, inverse={inverse.RequiredAuthority ?? "<none>"})";
    }

    private static string? FindFormulaInequivalence(
        LogicFormula left,
        LogicFormula right,
        string leftName,
        string rightName,
        CancellationToken cancellationToken)
    {
        var leftToRight = ActionCompositionAnalyzer.FastImpliesValidated(left, right, validateDomains: true, cancellationToken);
        if (leftToRight.Kind != LogicDecisionKind.Unsatisfiable)
        {
            return leftToRight.Kind == LogicDecisionKind.Satisfiable
                ? $"{leftName} does not imply {rightName}; counterexample: {FormatWitness(leftToRight)}"
                : $"{leftName} -> {rightName} could not be proved: {leftToRight.Reason ?? "unknown solver result"}";
        }

        var rightToLeft = ActionCompositionAnalyzer.FastImpliesValidated(right, left, validateDomains: false, cancellationToken);
        if (rightToLeft.Kind != LogicDecisionKind.Unsatisfiable)
        {
            return rightToLeft.Kind == LogicDecisionKind.Satisfiable
                ? $"{rightName} does not imply {leftName}; counterexample: {FormatWitness(rightToLeft)}"
                : $"{rightName} -> {leftName} could not be proved: {rightToLeft.Reason ?? "unknown solver result"}";
        }

        return null;
    }

    private static bool ProveFrame(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        IEnumerable<ProvenOccurrence> occurrences)
    {
        var allowed = boundAction.Frame.ToImmutableHashSet(StringComparer.Ordinal);
        var escaped = occurrences
            .SelectMany(static occurrence => occurrence.Proof.Frame)
            .Where(resource => !allowed.Contains(resource))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static resource => resource, StringComparer.Ordinal)
            .ToImmutableArray();
        if (escaped.IsEmpty)
        {
            return true;
        }

        ReportRefinementFailure(
            context,
            workflow,
            boundAction,
            "workflow frame escapes the bound action frame: " + string.Join(", ", escaped));
        return false;
    }

    private static bool ProveAuthority(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        IEnumerable<ProvenOccurrence> occurrences)
    {
        var candidates = occurrences
            .Select(static occurrence => occurrence.Action.RequiredAuthority)
            .ToImmutableArray();
        if (boundAction.RequiredAuthority is null && candidates.All(static candidate => candidate is null))
        {
            return true;
        }

        var lattices = catalog.ResolveLattice(boundAction.Identity.DomainName);
        if (lattices.Length != 1)
        {
            ReportUnprovable(
                context,
                workflow,
                boundAction,
                $"subject domain '{boundAction.Identity.DomainName}' resolves to {lattices.Length.ToString(CultureInfo.InvariantCulture)} authority lattices");
            return false;
        }

        if (!lattices[0].TryJoinAtMost(candidates, boundAction.RequiredAuthority, out var isAtMost, out var failureReason))
        {
            ReportUnprovable(context, workflow, boundAction, failureReason ?? "the authority join could not be resolved");
            return false;
        }

        if (isAtMost)
        {
            return true;
        }

        var joinedNames = candidates
            .Where(static candidate => candidate is not null)
            .Cast<string>()
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static candidate => candidate, StringComparer.Ordinal);
        ReportRefinementFailure(
            context,
            workflow,
            boundAction,
            "workflow authority join ["
                + string.Join(", ", joinedNames)
                + "] exceeds bound authority '"
                + (boundAction.RequiredAuthority ?? "<none>")
                + "'");
        return false;
    }

    private static void ReportForkFrameConflicts(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        ImmutableArray<WorkflowProofModel> workflows)
    {
        foreach (var workflow in workflows)
        {
            if (workflow.Forks.IsEmpty)
            {
                continue;
            }

            var nodesByKey = workflow.Nodes.AsImmutableArray().ToDictionary(static n => n.Key, StringComparer.Ordinal);
            foreach (var fork in workflow.Forks.AsImmutableArray())
            {
                context.CancellationToken.ThrowIfCancellationRequested();
                ReportSingleForkFrameConflicts(context, catalog, workflow, fork, nodesByKey);
            }
        }
    }

    private static void ReportSingleForkFrameConflicts(
        SourceProductionContext context,
        OntologyActionCatalog catalog,
        WorkflowProofModel workflow,
        WorkflowProofFork fork,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey)
    {
        var paths = fork.Arms.AsImmutableArray()
            .OrderBy(static arm => arm.ArmIndex)
            .Select(arm => BuildDeclaredForkFootprint(catalog, arm, nodesByKey))
            .ToImmutableArray();
        foreach (var (left, right, conflicts) in FindForkConflicts(paths))
        {
            context.ReportDiagnostic(Diagnostic.Create(
                WorkflowDiagnostics.ForkFrameConflict,
                fork.Location.ToLocation(),
                workflow.WorkflowName,
                fork.ForkKey,
                left.PathIndex,
                right.PathIndex,
                FormatForkConflicts(left, right, conflicts)));
        }
    }

    private static ForkFootprint BuildDeclaredForkFootprint(
        OntologyActionCatalog catalog,
        WorkflowProofForkArm arm,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey)
    {
        var writes = ImmutableHashSet.CreateBuilder<ForkResource>();
        var reads = ImmutableHashSet.CreateBuilder<ForkResource>();
        foreach (var nodeKey in arm.NodeKeys.AsImmutableArray())
        {
            if (!nodesByKey.TryGetValue(nodeKey, out var node)
                || node.ActionResolution != WorkflowActionReferenceResolution.Resolved
                || node.Action is not { } reference)
            {
                continue;
            }

            var matches = catalog.Resolve(new ActionIdentity(reference.DomainName, reference.ObjectTypeName, reference.ActionName));
            if (matches.Length != 1)
            {
                continue;
            }

            var action = matches[0];
            writes.UnionWith(action.Frame.Select(resource => ScopeForkResource(action.Identity, resource)));
            reads.UnionWith(EnumerateStateReads(action).Select(resource => ScopeForkResource(action.Identity, resource)));
        }

        return new ForkFootprint(arm.ArmIndex, writes.ToImmutable(), reads.ToImmutable());
    }

    private static bool ProveForkNoninterference(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        if (workflow.Forks.IsEmpty)
        {
            return true;
        }

        foreach (var fork in workflow.Forks.AsImmutableArray().OrderBy(static item => item.ForkKey, StringComparer.Ordinal))
        {
            var paths = fork.Arms.AsImmutableArray()
                .OrderBy(static arm => arm.ArmIndex)
                .Select(arm => BuildProvenForkFootprint(arm, nodesByKey, resolved))
                .ToImmutableArray();

            foreach (var (left, right, conflicts) in FindForkConflicts(paths))
            {
                ReportRefinementFailure(
                    context,
                    workflow,
                    boundAction,
                    $"fork '{fork.ForkKey}' paths {left.PathIndex} and {right.PathIndex} interfere: "
                        + FormatForkConflicts(left, right, conflicts));
                return false;
            }
        }

        return true;
    }

    private static ForkFootprint BuildProvenForkFootprint(
        WorkflowProofForkArm arm,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        var occurrences = new List<ProvenOccurrence>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var nodeKey in arm.NodeKeys.AsImmutableArray())
        {
            if (!resolved.TryGetValue(nodeKey, out var occ) || !seen.Add(nodeKey))
            {
                continue;
            }

            occurrences.Add(occ);
            AppendFailureRecoveryOccurrences(occurrences, seen, occ, nodesByKey, resolved);
        }

        return new ForkFootprint(
            arm.ArmIndex,
            occurrences.SelectMany(static o => o.Proof.Frame).Select(static r => new ForkResource(r)).ToImmutableHashSet(),
            occurrences.SelectMany(static o => o.Proof.Reads).Select(static r => new ForkResource(r)).ToImmutableHashSet());
    }

    private static void AppendFailureRecoveryOccurrences(
        List<ProvenOccurrence> occurrences,
        HashSet<string> seen,
        ProvenOccurrence occ,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        foreach (var edge in occ.Node.Edges.AsImmutableArray())
        {
            if (edge.Target is null
                || edge.Kind is not (EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded))
            {
                continue;
            }

            AppendExpandedRecoveryTargets(occurrences, seen, edge.Target, nodesByKey, resolved);
        }
    }

    private static void AppendExpandedRecoveryTargets(
        List<ProvenOccurrence> occurrences,
        HashSet<string> seen,
        string startTarget,
        IReadOnlyDictionary<string, WorkflowProofNode> nodesByKey,
        IReadOnlyDictionary<string, ProvenOccurrence> resolved)
    {
        foreach (var recoveryKey in ExpandFailureTargets(startTarget, nodesByKey, resolved))
        {
            if (resolved.TryGetValue(recoveryKey, out var rec) && seen.Add(recoveryKey))
            {
                occurrences.Add(rec);
            }
        }
    }

    private static ForkResource ScopeForkResource(ActionIdentity action, string resource) =>
        IsStateResource(resource)
            ? new ForkResource(resource, action.DomainName, action.ObjectTypeName)
            : new ForkResource(resource);

    private static IEnumerable<string> EnumerateStateReads(OntologyActionContract action) =>
        action.Requirement.AtomReads.Values.Concat(action.Guarantee.AtomReads.Values)
            .SelectMany(static resources => resources)
            .Where(IsStateResource);

    private static IEnumerable<(
        ForkFootprint Left,
        ForkFootprint Right,
        ImmutableArray<(ForkResource Resource, bool IsWriteWrite, bool LeftIsWriter)> Conflicts)> FindForkConflicts(
        ImmutableArray<ForkFootprint> paths)
    {
        for (var leftIndex = 0; leftIndex < paths.Length; leftIndex++)
        {
            var left = paths[leftIndex];
            for (var rightIndex = leftIndex + 1; rightIndex < paths.Length; rightIndex++)
            {
                var right = paths[rightIndex];
                var conflicts = FindOrderedPairConflicts(left, right);
                if (conflicts.IsEmpty)
                {
                    continue;
                }

                yield return (left, right, conflicts);
            }
        }
    }

    private static ImmutableArray<(ForkResource Resource, bool IsWriteWrite, bool LeftIsWriter)> FindOrderedPairConflicts(
        ForkFootprint left,
        ForkFootprint right) =>
        ActionFrameConflicts.Find(left.Writes, left.Reads, right.Writes, right.Reads)
            .OrderBy(static conflict => conflict.Resource.Name, StringComparer.Ordinal)
            .ThenBy(static conflict => conflict.Resource.Domain, StringComparer.Ordinal)
            .ThenBy(static conflict => conflict.Resource.ObjectType, StringComparer.Ordinal)
            .ToImmutableArray();

    private static string FormatForkConflicts(
        ForkFootprint left,
        ForkFootprint right,
        ImmutableArray<(ForkResource Resource, bool IsWriteWrite, bool LeftIsWriter)> conflicts)
    {
        var writeWrite = conflicts.Where(static conflict => conflict.IsWriteWrite).Select(static conflict => conflict.Resource);
        var leftWritesRightReads = conflicts.Where(static conflict => !conflict.IsWriteWrite && conflict.LeftIsWriter)
            .Select(static conflict => conflict.Resource);
        var rightWritesLeftReads = conflicts.Where(static conflict => !conflict.IsWriteWrite && !conflict.LeftIsWriter)
            .Select(static conflict => conflict.Resource);
        var messages = new List<string>();
        Add("write/write", writeWrite);
        Add($"path {left.PathIndex} write/path {right.PathIndex} read", leftWritesRightReads);
        Add($"path {right.PathIndex} write/path {left.PathIndex} read", rightWritesLeftReads);
        return string.Join("; ", messages);

        void Add(string label, IEnumerable<ForkResource> resources)
        {
            var joined = string.Join(",", resources.Select(static resource => resource.Domain is null
                ? resource.Name
                : $"{resource.Name} ({resource.Domain}/{resource.ObjectType})"));
            if (joined.Length > 0)
            {
                messages.Add(label + "=" + joined);
            }
        }
    }

    private static bool CheckImplication(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        LogicFormula antecedent,
        LogicFormula consequent,
        string obligation)
    {
        var decision = ActionCompositionAnalyzer.FastImpliesValidated(
            antecedent,
            consequent,
            validateDomains: true,
            context.CancellationToken);
        if (decision.Kind == LogicDecisionKind.Unsatisfiable)
        {
            return true;
        }

        if (decision.Kind == LogicDecisionKind.Satisfiable)
        {
            ReportRefinementFailure(
                context,
                workflow,
                boundAction,
                obligation + "; counterexample: " + FormatWitness(decision));
            return false;
        }

        ReportUnprovable(
            context,
            workflow,
            boundAction,
            obligation + "; " + (decision.Reason ?? "proof returned no closed decision"));
        return false;
    }

    private static string FormatWitness(LogicDecision decision) => decision.Witness.IsEmpty
        ? "<empty state>"
        : string.Join(", ", decision.Witness.Select(static pair => pair.Key + "=" + pair.Value));

    private static bool SameSubject(ActionIdentity left, ActionIdentity right) =>
        string.Equals(left.DomainName, right.DomainName, StringComparison.Ordinal)
        && string.Equals(left.ObjectTypeName, right.ObjectTypeName, StringComparison.Ordinal);

    private static string Subject(ActionIdentity identity) =>
        identity.DomainName + "/" + identity.ObjectTypeName;

    private static bool IsStateResource(string resource) =>
        resource.StartsWith("property|", StringComparison.Ordinal)
        || resource.StartsWith("link|", StringComparison.Ordinal);

    private static void ReportInvalidReference(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string phaseName,
        string description) => context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.WorkflowActionReferenceInvalid,
            boundAction.Location,
            phaseName,
            workflow.WorkflowName,
            description));

    private static void ReportRefinementFailure(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string reason) => context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.WorkflowBindingRefinementFailed,
            boundAction.Location,
            workflow.WorkflowName,
            boundAction.Identity.ToString(),
            reason));

    private static void ReportUnprovable(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract boundAction,
        string reason) => context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.WorkflowContractUnprovable,
            boundAction.Location,
            workflow.WorkflowName,
            boundAction.Identity.ToString(),
            reason));

    private static void ReportInverseDisagreement(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        OntologyActionContract forward,
        string phaseName,
        string inverseIdentity,
        string reason) => context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.AuthoredInverseDisagrees,
            forward.Location,
            phaseName,
            workflow.WorkflowName,
            inverseIdentity,
            forward.Identity.ToString(),
            reason));

    private static void ReportNonCompensableScope(
        SourceProductionContext context,
        WorkflowProofModel workflow,
        Location location,
        string scopeName,
        string phaseName,
        string reason) => context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.CompensationScopeNotDerivable,
            location,
            workflow.WorkflowName,
            scopeName,
            phaseName,
            reason));

    private readonly struct ImportedCatalogs
    {
        internal ImportedCatalogs(
            ImmutableArray<OntologyActionContract> actions,
            ImmutableArray<OntologyAuthorityLattice> lattices,
            ImmutableHashSet<ActionIdentity> identities)
        {
            Actions = actions;
            Lattices = lattices;
            Identities = identities;
        }

        internal ImmutableArray<OntologyActionContract> Actions { get; }

        internal ImmutableArray<OntologyAuthorityLattice> Lattices { get; }

        internal ImmutableHashSet<ActionIdentity> Identities { get; }

        internal static ImportedCatalogs Empty { get; } = new(
            ImmutableArray<OntologyActionContract>.Empty,
            ImmutableArray<OntologyAuthorityLattice>.Empty,
            ImmutableHashSet<ActionIdentity>.Empty);
    }

    private sealed record ProvenContract(
        LogicFormula Requirement,
        LogicFormula EffectiveGuarantee,
        LogicFormula FailureGuarantee,
        ImmutableArray<string> Frame,
        ImmutableArray<string> Reads);

    private sealed record ProvenOccurrence(
        WorkflowProofNode Node,
        OntologyActionContract Action,
        ProvenContract Proof);

    private sealed record ForkFootprint(
        int PathIndex,
        ImmutableHashSet<ForkResource> Writes,
        ImmutableHashSet<ForkResource> Reads);

    private readonly record struct ForkResource(string Name, string? Domain = null, string? ObjectType = null);
}
