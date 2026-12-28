// -----------------------------------------------------------------------
// <copyright file="OntologyActionCatalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using System.Threading;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

using Bifrost.Analyzers.Shared;
using Bifrost.Ontology.ActionLogic;
using Bifrost.Ontology.Generators.Analyzers;

namespace Bifrost.Analyzers.Proof;

/// <summary>
/// Builds the compilation-wide, ordinal ontology-action catalog consumed by
/// ontology inverse validation and workflow binding refinement proof.
/// </summary>
internal sealed class OntologyActionCatalog
{
    private const string DomainOntologyTypeName = "Bifrost.Ontology.DomainOntology";
    private const string ActionDescriptorTypeName = "Bifrost.Ontology.Descriptors.ActionDescriptor";
    private const string ObjectTypeDescriptorTypeName =
        "Bifrost.Ontology.Descriptors.ObjectTypeDescriptor";
    private const string ActionBindingTypeName = "Bifrost.Ontology.Descriptors.ActionBindingType";
    private const string WorkflowBindingReferenceTypeName =
        "Bifrost.Ontology.Descriptors.WorkflowBindingReference";
    private const string OntologyBuilderTypeName = "Bifrost.Ontology.Builder.IOntologyBuilder";
    private const string ObjectBuilderTypeName = "Bifrost.Ontology.Builder.IObjectTypeBuilder<T>";

    private OntologyActionCatalog(
        ImmutableArray<OntologyActionContract> actions,
        ImmutableDictionary<string, ImmutableArray<OntologyAuthorityLattice>> authorityLattices)
    {
        Actions = actions;
        AuthorityLattices = authorityLattices;
    }

    internal ImmutableArray<OntologyActionContract> Actions { get; }

    internal ImmutableDictionary<string, ImmutableArray<OntologyAuthorityLattice>> AuthorityLattices { get; }

    /// <summary>
    /// Returns this catalog widened with contracts and lattices read from referenced
    /// assemblies (#204).
    /// </summary>
    /// <param name="importedActions">Contracts from referenced proof catalogs.</param>
    /// <param name="importedLattices">Authority lattices from those catalogs.</param>
    /// <returns>The merged catalog.</returns>
    /// <remarks>
    /// <para>
    /// Merging HERE, rather than teaching the proof about two sources, is deliberate:
    /// every obligation the #167 proof discharges reads this one catalog, so an
    /// imported contract is proved by exactly the same code as a local one. A second
    /// source threaded through the proof would be a second place for the two to
    /// diverge.
    /// </para>
    /// <para>
    /// Local declarations win no precedence here and imported ACTIONS are not deduped
    /// against them. A duplicate identity across the seam is a real ambiguity — two
    /// assemblies claiming the same action — and the caller refuses it before
    /// merging rather than picking a winner.
    /// </para>
    /// <para>
    /// Imported LATTICES are different, and are deduped structurally. One domain may
    /// legitimately be split across the seam — two assemblies declaring different
    /// actions of the same domain — and each side then contributes that domain's
    /// lattice. Every authority-bearing obligation requires the domain to resolve to
    /// exactly one lattice, so two identical declarations must merge to one or no
    /// authority in a shared domain could ever be proved. Declarations that actually
    /// differ are left as the ambiguity they are: the proof refuses the domain rather
    /// than picking one, because picking would make the proved contract depend on
    /// reference order.
    /// </para>
    /// </remarks>
    internal OntologyActionCatalog WithImported(
        ImmutableArray<OntologyActionContract> importedActions,
        ImmutableArray<OntologyAuthorityLattice> importedLattices)
    {
        if (importedActions.IsDefaultOrEmpty && importedLattices.IsDefaultOrEmpty)
        {
            return this;
        }

        var actions = Actions.AddRange(
            importedActions.IsDefault ? ImmutableArray<OntologyActionContract>.Empty : importedActions);

        var lattices = AuthorityLattices;
        foreach (var lattice in importedLattices.IsDefault
            ? ImmutableArray<OntologyAuthorityLattice>.Empty
            : importedLattices)
        {
            var existing = lattices.TryGetValue(lattice.DomainName, out var declared)
                ? declared
                : ImmutableArray<OntologyAuthorityLattice>.Empty;

            var key = lattice.StructuralKey();
            if (existing.Any(candidate => string.Equals(
                    candidate.StructuralKey(),
                    key,
                    StringComparison.Ordinal)))
            {
                continue;
            }

            lattices = lattices.SetItem(lattice.DomainName, existing.Add(lattice));
        }

        return new OntologyActionCatalog(actions, lattices);
    }

    // A constructor merely appearing in source is not an ontology-catalog
    // declaration. Only descriptors rooted through DomainOntology.Define ->
    // ObjectTypeFromDescriptor can represent executable graph actions. Keep
    // an unrooted workflow binding visible as an invalid declaration so it
    // fails closed, but never let an unrelated descriptor satisfy a leaf.
    //
    // A workflow binding is a semantic declaration even when authoring has been factored
    // through a helper. The closed parser above deliberately accepts only Action(...) chains
    // nested directly inside Define -> Object's configure lambda. Inventory the whole
    // compilation after that parse and reject every remaining BoundToWorkflow call. Without
    // this backstop, Define(builder) => Register(builder) and
    // Object(..., obj => ConfigureActions(obj)) silently disappear from the action catalog.
    internal static OntologyActionCatalog Build(
        Compilation compilation,
        CancellationToken cancellationToken) =>
        Build(compilation, compilation.SyntaxTrees, cancellationToken);

    internal static OntologyActionCatalog Build(
        Compilation compilation,
        IEnumerable<SyntaxTree> syntaxTrees,
        CancellationToken cancellationToken)
    {
        var actions = new List<OntologyActionContract>();
        var lattices = new Dictionary<string, List<OntologyAuthorityLattice>>(StringComparer.Ordinal);
        var parsedDirectActions = new HashSet<SyntaxNode>();
        var inventoriedBindings = new HashSet<InvocationExpressionSyntax>();
        var orderedTrees = syntaxTrees
            .OrderBy(item => item.FilePath, StringComparer.Ordinal)
            .ToArray();

        foreach (var tree in orderedTrees)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ProcessSyntaxTreeDeclarations(
                tree,
                compilation,
                actions,
                lattices,
                parsedDirectActions,
                inventoriedBindings,
                cancellationToken);
        }

        foreach (var tree in orderedTrees)
        {
            cancellationToken.ThrowIfCancellationRequested();
            CollectFallbackStandaloneBindings(
                tree,
                compilation,
                actions,
                inventoriedBindings,
                cancellationToken);
        }

        return new OntologyActionCatalog(
            actions.OrderBy(item => item.Identity.DomainName, StringComparer.Ordinal)
                .ThenBy(item => item.Identity.ObjectTypeName, StringComparer.Ordinal)
                .ThenBy(item => item.Identity.ActionName, StringComparer.Ordinal)
                .ThenBy(item => item.Location.SourceSpan.Start)
                .ToImmutableArray(),
            lattices.ToImmutableDictionary(
                pair => pair.Key,
                pair => pair.Value.ToImmutableArray(),
                StringComparer.Ordinal));
    }

    private static void ProcessSyntaxTreeDeclarations(
        SyntaxTree tree,
        Compilation compilation,
        List<OntologyActionContract> actions,
        Dictionary<string, List<OntologyAuthorityLattice>> lattices,
        HashSet<SyntaxNode> parsedDirectActions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        var root = tree.GetRoot(cancellationToken);
        var semanticModel = compilation.GetSemanticModel(tree);

        foreach (var declaration in root.DescendantNodes().OfType<ClassDeclarationSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            ProcessDomainOntologyDeclaration(
                declaration,
                semanticModel,
                compilation,
                actions,
                lattices,
                parsedDirectActions,
                inventoriedBindings,
                cancellationToken);
        }

        CollectUnrootedActionDescriptors(root, semanticModel, actions, parsedDirectActions, cancellationToken);
        CollectDescriptorWithBindings(root, semanticModel, actions, cancellationToken);
    }

    private static void ProcessDomainOntologyDeclaration(
        ClassDeclarationSyntax declaration,
        SemanticModel semanticModel,
        Compilation compilation,
        List<OntologyActionContract> actions,
        Dictionary<string, List<OntologyAuthorityLattice>> lattices,
        HashSet<SyntaxNode> parsedDirectActions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        var type = semanticModel.GetDeclaredSymbol(declaration, cancellationToken) as INamedTypeSymbol;
        if (type is null || !DerivesFrom(type, DomainOntologyTypeName))
        {
            return;
        }

        var define = FindDefineMethod(declaration, semanticModel, cancellationToken);
        if (define is null)
        {
            return;
        }

        var defineParameterSyntax = define.ParameterList.Parameters.SingleOrDefault();
        var defineBuilderParameter = defineParameterSyntax is null
            ? null
            : semanticModel.GetDeclaredSymbol(defineParameterSyntax, cancellationToken) as IParameterSymbol;
        var domainClosureFailure = GetDefineClosureFailure(define, semanticModel, cancellationToken);

        var hasDomainName = TryGetDomainName(type, compilation, cancellationToken, out var domainName);
        domainName = hasDomainName ? domainName : "<dynamic-domain>";
        var defineInvocations = define.DescendantNodes()
            .OfType<InvocationExpressionSyntax>()
            .ToImmutableArray();
        if (hasDomainName)
        {
            RecordDomainAuthorityLattice(
                domainName,
                defineInvocations,
                semanticModel,
                defineBuilderParameter,
                domainClosureFailure,
                lattices,
                cancellationToken);
        }

        CollectObjectDeclarationActions(
            defineInvocations,
            domainName,
            hasDomainName,
            domainClosureFailure,
            defineBuilderParameter,
            semanticModel,
            compilation,
            actions,
            inventoriedBindings,
            cancellationToken);
        CollectUnchainedDefineBindings(
            defineInvocations,
            domainName,
            hasDomainName,
            semanticModel,
            actions,
            inventoriedBindings,
            cancellationToken);
        InventoryDirectDescriptorActions(
            define,
            semanticModel,
            domainClosureFailure,
            cancellationToken,
            actions,
            parsedDirectActions);
    }

    private static MethodDeclarationSyntax? FindDefineMethod(
        ClassDeclarationSyntax declaration,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        foreach (var method in declaration.Members.OfType<MethodDeclarationSyntax>())
        {
            if (semanticModel.GetDeclaredSymbol(method, cancellationToken) is IMethodSymbol methodSymbol
                && IsDomainOntologyDefineOverride(methodSymbol))
            {
                return method;
            }
        }

        return null;
    }

    private static void RecordDomainAuthorityLattice(
        string domainName,
        ImmutableArray<InvocationExpressionSyntax> defineInvocations,
        SemanticModel semanticModel,
        IParameterSymbol? defineBuilderParameter,
        string? domainClosureFailure,
        Dictionary<string, List<OntologyAuthorityLattice>> lattices,
        CancellationToken cancellationToken)
    {
        var lattice = ParseAuthorityLattice(
            domainName,
            defineInvocations,
            semanticModel,
            defineBuilderParameter,
            domainClosureFailure,
            cancellationToken);
        if (!lattices.TryGetValue(domainName, out var domainLattices))
        {
            domainLattices = new List<OntologyAuthorityLattice>();
            lattices.Add(domainName, domainLattices);
        }

        domainLattices.Add(lattice);
    }

    private static void CollectObjectDeclarationActions(
        ImmutableArray<InvocationExpressionSyntax> defineInvocations,
        string domainName,
        bool hasDomainName,
        string? domainClosureFailure,
        IParameterSymbol? defineBuilderParameter,
        SemanticModel semanticModel,
        Compilation compilation,
        List<OntologyActionContract> actions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        foreach (var objectInvocation in defineInvocations)
        {
            if (!TryGetObjectDeclaration(
                objectInvocation,
                semanticModel,
                defineBuilderParameter,
                cancellationToken,
                out var objectTypeName,
                out var configureLambda,
                out var objectParameter,
                out var objectIdentityFailure))
            {
                continue;
            }

            var objectModel = configureLambda.SyntaxTree == semanticModel.SyntaxTree
                ? semanticModel
                : compilation.GetSemanticModel(configureLambda.SyntaxTree);
            var objectClosureFailure = GetLambdaBuilderClosureFailure(
                configureLambda,
                objectParameter,
                objectModel,
                "object configuration",
                cancellationToken);
            var baseFailure = domainClosureFailure ?? objectIdentityFailure ?? objectClosureFailure;
            CollectConfiguredLambdaActions(
                configureLambda,
                objectParameter,
                domainName,
                objectTypeName,
                hasDomainName,
                baseFailure,
                objectModel,
                actions,
                inventoriedBindings,
                cancellationToken);
        }
    }

    private static void CollectConfiguredLambdaActions(
        LambdaExpressionSyntax configureLambda,
        IParameterSymbol objectParameter,
        string domainName,
        string objectTypeName,
        bool hasDomainName,
        string? baseFailure,
        SemanticModel objectModel,
        List<OntologyActionContract> actions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        foreach (var actionInvocation in configureLambda.DescendantNodes()
            .OfType<InvocationExpressionSyntax>())
        {
            if (!IsActionRoot(actionInvocation, objectParameter, objectModel, cancellationToken)
                || !ActionCompositionAnalyzer.TryParseWorkflowFluentAction(
                    actionInvocation,
                    domainName,
                    objectTypeName,
                    objectModel,
                    cancellationToken,
                    out var parsed))
            {
                continue;
            }

            var dynamicDomainFailure = !hasDomainName && parsed.HasWorkflowBinding
                ? "the ontology domain name is not statically closed"
                : null;
            actions.Add(OntologyActionContract.FromParsed(parsed, baseFailure ?? dynamicDomainFailure));
            InventoryFluentBindings(actionInvocation, objectModel, cancellationToken, inventoriedBindings);
        }
    }

    private static void CollectUnchainedDefineBindings(
        ImmutableArray<InvocationExpressionSyntax> defineInvocations,
        string domainName,
        bool hasDomainName,
        SemanticModel semanticModel,
        List<OntologyActionContract> actions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        foreach (var invocation in defineInvocations)
        {
            if (inventoriedBindings.Contains(invocation)
                || !ActionCompositionAnalyzer.TryParseStandaloneWorkflowBinding(
                    invocation,
                    semanticModel,
                    cancellationToken,
                    out var workflowName,
                    out var bindingFailure))
            {
                continue;
            }

            var fallbackReason = hasDomainName
                ? "the workflow binding is not part of one direct Action(...) fluent chain"
                : "the ontology domain name is not statically closed";
            actions.Add(OntologyActionContract.InvalidWorkflowBinding(
                domainName,
                workflowName,
                bindingFailure ?? fallbackReason,
                invocation.GetLocation()));
            inventoriedBindings.Add(invocation);
        }
    }

    private static void CollectUnrootedActionDescriptors(
        SyntaxNode root,
        SemanticModel semanticModel,
        List<OntologyActionContract> actions,
        HashSet<SyntaxNode> parsedDirectActions,
        CancellationToken cancellationToken)
    {
        foreach (var creation in root.DescendantNodes().OfType<BaseObjectCreationExpressionSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (parsedDirectActions.Contains(creation)
                || semanticModel.GetTypeInfo(creation, cancellationToken).Type?.ToDisplayString()
                    != ActionDescriptorTypeName
                || !ActionCompositionAnalyzer.TryParseWorkflowActionDescriptor(
                    creation,
                    semanticModel,
                    cancellationToken,
                    out var parsed,
                    out _))
            {
                continue;
            }

            parsedDirectActions.Add(creation);
            if (parsed.HasWorkflowBinding)
            {
                actions.Add(OntologyActionContract.FromParsed(
                    parsed,
                    "a direct ActionDescriptor workflow binding is not rooted in "
                    + "DomainOntology.Define through ObjectTypeFromDescriptor"));
            }
        }
    }

    private static void CollectDescriptorWithBindings(
        SyntaxNode root,
        SemanticModel semanticModel,
        List<OntologyActionContract> actions,
        CancellationToken cancellationToken)
    {
        foreach (var withExpression in root.DescendantNodes().OfType<WithExpressionSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (semanticModel.GetTypeInfo(withExpression, cancellationToken).Type?.ToDisplayString()
                    != ActionDescriptorTypeName
                || !TryParseDescriptorWithWorkflowBinding(
                    withExpression,
                    semanticModel,
                    cancellationToken,
                    out var workflowName,
                    out var bindingFailure))
            {
                continue;
            }

            actions.Add(OntologyActionContract.InvalidWorkflowBinding(
                "<dynamic-domain>",
                workflowName,
                bindingFailure
                    ?? "an ActionDescriptor with-expression cannot be associated with one statically closed action contract",
                withExpression.GetLocation()));
        }
    }

    private static void CollectFallbackStandaloneBindings(
        SyntaxTree tree,
        Compilation compilation,
        List<OntologyActionContract> actions,
        HashSet<InvocationExpressionSyntax> inventoriedBindings,
        CancellationToken cancellationToken)
    {
        var root = tree.GetRoot(cancellationToken);
        var semanticModel = compilation.GetSemanticModel(tree);
        foreach (var invocation in root.DescendantNodes().OfType<InvocationExpressionSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (inventoriedBindings.Contains(invocation)
                || !ActionCompositionAnalyzer.TryParseStandaloneWorkflowBinding(
                    invocation,
                    semanticModel,
                    cancellationToken,
                    out var workflowName,
                    out var bindingFailure))
            {
                continue;
            }

            var resolvedDomain = TryGetContainingDomainName(
                invocation,
                semanticModel,
                compilation,
                cancellationToken,
                out var domainName)
                    ? domainName
                    : "<dynamic-domain>";
            actions.Add(OntologyActionContract.InvalidWorkflowBinding(
                resolvedDomain,
                workflowName,
                bindingFailure
                    ?? "the workflow binding is not part of one direct Action(...) fluent chain",
                invocation.GetLocation()));
            inventoriedBindings.Add(invocation);
        }
    }

    internal ImmutableArray<OntologyActionContract> Resolve(ActionIdentity identity) =>
        Actions.Where(action => action.Identity.Equals(identity)).ToImmutableArray();

    internal ImmutableArray<OntologyAuthorityLattice> ResolveLattice(string domainName) =>
        AuthorityLattices.TryGetValue(domainName, out var lattices)
            ? lattices
            : ImmutableArray<OntologyAuthorityLattice>.Empty;

    private static void InventoryDirectDescriptorActions(
        MethodDeclarationSyntax define,
        SemanticModel semanticModel,
        string? domainClosureFailure,
        CancellationToken cancellationToken,
        List<OntologyActionContract> actions,
        HashSet<SyntaxNode> parsedDirectActions)
    {
        var parameterSyntax = define.ParameterList.Parameters.SingleOrDefault();
        var builderParameter = parameterSyntax is null
            ? null
            : semanticModel.GetDeclaredSymbol(parameterSyntax, cancellationToken) as IParameterSymbol;
        if (builderParameter is null)
        {
            return;
        }

        foreach (var invocation in define.DescendantNodes().OfType<InvocationExpressionSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (semanticModel.GetOperation(invocation, cancellationToken)
                    is not IInvocationOperation operation
                || operation.TargetMethod.ContainingType.ToDisplayString() != OntologyBuilderTypeName
                || operation.TargetMethod.Name != "ObjectTypeFromDescriptor"
                || !ReferencesParameter(operation.Instance, builderParameter)
                || operation.Arguments.FirstOrDefault(argument =>
                        argument.Parameter?.Name == "descriptor")?.Syntax
                    is not ArgumentSyntax descriptorArgument)
            {
                continue;
            }

            if (!TryResolveObjectTypeDescriptorCreation(
                    descriptorArgument.Expression,
                    define,
                    semanticModel,
                    builderParameter,
                    cancellationToken,
                    out var descriptorCreation))
            {
                continue;
            }

            CollectDescriptorCreationActions(
                descriptorCreation,
                semanticModel,
                domainClosureFailure,
                cancellationToken,
                actions,
                parsedDirectActions);
        }
    }

    private static void CollectDescriptorCreationActions(
        BaseObjectCreationExpressionSyntax descriptorCreation,
        SemanticModel semanticModel,
        string? domainClosureFailure,
        CancellationToken cancellationToken,
        List<OntologyActionContract> actions,
        HashSet<SyntaxNode> parsedDirectActions)
    {
        var descriptorIdentityFailure = TryGetObjectTypeDescriptorIdentity(
            descriptorCreation,
            semanticModel,
            cancellationToken,
            out var descriptorDomainName,
            out var descriptorObjectTypeName)
                ? null
                : "the containing ObjectTypeDescriptor identity is dynamic or empty";
        var actionsInitializerFailure = HasClosedActionsInitializer(
            descriptorCreation,
            semanticModel,
            cancellationToken)
                ? null
                : "the ObjectTypeDescriptor Actions collection is dynamic or conditionally populated";

        foreach (var actionCreation in descriptorCreation.DescendantNodes()
            .OfType<BaseObjectCreationExpressionSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (semanticModel.GetTypeInfo(actionCreation, cancellationToken).Type?.ToDisplayString()
                    != ActionDescriptorTypeName
                || !IsInActionsInitializer(
                    actionCreation,
                    descriptorCreation,
                    semanticModel,
                    cancellationToken)
                || !parsedDirectActions.Add(actionCreation)
                || !ActionCompositionAnalyzer.TryParseWorkflowActionDescriptor(
                    actionCreation,
                    semanticModel,
                    cancellationToken,
                    out var parsed,
                    out _))
            {
                continue;
            }

            var subjectFailure = descriptorIdentityFailure;
            if (subjectFailure is null
                && (!string.Equals(parsed.DomainName, descriptorDomainName, StringComparison.Ordinal)
                    || !string.Equals(parsed.ObjectTypeName, descriptorObjectTypeName, StringComparison.Ordinal)))
            {
                subjectFailure = $"action subject '{parsed.DomainName}/{parsed.ObjectTypeName}' "
                    + $"does not match containing ObjectTypeDescriptor subject "
                    + $"'{descriptorDomainName}/{descriptorObjectTypeName}'";
            }

            actions.Add(OntologyActionContract.FromParsed(
                parsed,
                domainClosureFailure ?? actionsInitializerFailure ?? subjectFailure));
        }
    }

    private static bool HasClosedActionsInitializer(
        BaseObjectCreationExpressionSyntax descriptorCreation,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        var assignment = descriptorCreation.Initializer?.Expressions
            .OfType<AssignmentExpressionSyntax>()
            .FirstOrDefault(candidate =>
                semanticModel.GetSymbolInfo(candidate.Left, cancellationToken).Symbol
                    is IPropertySymbol property
                && property.Name == "Actions"
                && property.ContainingType.ToDisplayString() == ObjectTypeDescriptorTypeName);
        if (assignment is null)
        {
            return true;
        }

        var value = Unwrap(assignment.Right);
        IEnumerable<ExpressionSyntax>? elements = value switch
        {
            CollectionExpressionSyntax collection
                when collection.Elements.All(element => element is ExpressionElementSyntax) =>
                collection.Elements.Cast<ExpressionElementSyntax>().Select(element => element.Expression),
            ArrayCreationExpressionSyntax { Initializer: { } initializer } => initializer.Expressions,
            ImplicitArrayCreationExpressionSyntax { Initializer: { } initializer } =>
                initializer.Expressions,
            _ => null,
        };
        return elements is not null && elements.All(element =>
        {
            var candidate = Unwrap(element) as BaseObjectCreationExpressionSyntax;
            return candidate is not null
                && semanticModel.GetTypeInfo(candidate, cancellationToken).Type?.ToDisplayString()
                    == ActionDescriptorTypeName;
        });
    }

    private static bool TryGetObjectTypeDescriptorIdentity(
        BaseObjectCreationExpressionSyntax creation,
        SemanticModel semanticModel,
        CancellationToken cancellationToken,
        out string domainName,
        out string objectTypeName)
    {
        domainName = null!;
        objectTypeName = null!;
        var operation = semanticModel.GetOperation(creation, cancellationToken)
            as IObjectCreationOperation;
        if (operation is null)
        {
            return false;
        }

        foreach (var argument in operation.Arguments)
        {
            if (argument.Parameter?.Name == "domainName"
                && TryGetConstantString(argument.Value, out var parsedDomainName))
            {
                domainName = parsedDomainName;
            }
            else if (argument.Parameter?.Name == "name"
                && TryGetConstantString(argument.Value, out var parsedObjectTypeName))
            {
                objectTypeName = parsedObjectTypeName;
            }
        }

        if (creation.Initializer is not null)
        {
            ApplyObjectTypeDescriptorInitializer(
                creation.Initializer,
                semanticModel,
                cancellationToken,
                ref domainName,
                ref objectTypeName);
        }

        return !string.IsNullOrWhiteSpace(domainName)
            && !string.IsNullOrWhiteSpace(objectTypeName);
    }

    private static void ApplyObjectTypeDescriptorInitializer(
        InitializerExpressionSyntax initializer,
        SemanticModel semanticModel,
        CancellationToken cancellationToken,
        ref string domainName,
        ref string objectTypeName)
    {
        foreach (var assignment in initializer.Expressions.OfType<AssignmentExpressionSyntax>())
        {
            if (semanticModel.GetSymbolInfo(assignment.Left, cancellationToken).Symbol
                    is not IPropertySymbol property
                || property.ContainingType.ToDisplayString() != ObjectTypeDescriptorTypeName)
            {
                continue;
            }

            var constant = semanticModel.GetConstantValue(assignment.Right, cancellationToken);
            if (property.Name == "DomainName")
            {
                domainName = constant is { HasValue: true, Value: string domainValue }
                    && !string.IsNullOrWhiteSpace(domainValue)
                        ? domainValue
                        : null!;
            }
            else if (property.Name == "Name")
            {
                objectTypeName = constant is { HasValue: true, Value: string objectValue }
                    && !string.IsNullOrWhiteSpace(objectValue)
                        ? objectValue
                        : null!;
            }
        }
    }

    private static bool ReferencesParameter(
        IOperation? operation,
        IParameterSymbol parameter) =>
        RoslynUnwrap.AllConversions(operation) is IParameterReferenceOperation reference
        && SymbolEqualityComparer.Default.Equals(reference.Parameter, parameter);

    private static bool IsInActionsInitializer(
        BaseObjectCreationExpressionSyntax actionCreation,
        BaseObjectCreationExpressionSyntax descriptorCreation,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        foreach (var assignment in actionCreation.Ancestors()
            .TakeWhile(ancestor => ancestor != descriptorCreation)
            .OfType<AssignmentExpressionSyntax>())
        {
            if (semanticModel.GetSymbolInfo(assignment.Left, cancellationToken).Symbol
                    is IPropertySymbol property
                && property.Name == "Actions"
                && property.ContainingType.ToDisplayString() == ObjectTypeDescriptorTypeName)
            {
                return true;
            }
        }

        return false;
    }

    private static string? GetDefineClosureFailure(
        MethodDeclarationSyntax define,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        var parameterSyntax = define.ParameterList.Parameters.SingleOrDefault();
        var parameter = parameterSyntax is null
            ? null
            : semanticModel.GetDeclaredSymbol(parameterSyntax, cancellationToken) as IParameterSymbol;
        if (parameter is null)
        {
            return "the ontology Define method does not expose one statically resolvable builder parameter";
        }

        if (define.ExpressionBody is null
            && (define.Body is null
                || define.Body.Statements.Any(statement =>
                    statement is not ExpressionStatementSyntax
                    && !IsClosedObjectDescriptorLocal(
                        statement,
                        define,
                        semanticModel,
                        parameter,
                        cancellationToken))))
        {
            return "the ontology Define method contains conditional or non-linear control flow";
        }

        return HasClosedOntologyBuilderUses(define, parameter, semanticModel, cancellationToken)
            ? null
            : "the ontology Define builder escapes the statically closed ontology grammar";
    }

    private static string? GetLambdaBuilderClosureFailure(
        LambdaExpressionSyntax lambda,
        IParameterSymbol parameter,
        SemanticModel semanticModel,
        string scope,
        CancellationToken cancellationToken)
    {
        if (lambda.Body is BlockSyntax block
            && block.Statements.Any(statement => statement is not ExpressionStatementSyntax))
        {
            return $"the ontology {scope} contains conditional or non-linear control flow";
        }

        return HasClosedOntologyBuilderUses(lambda, parameter, semanticModel, cancellationToken)
            ? null
            : $"the ontology {scope} builder escapes the statically closed ontology grammar";
    }

    private static bool HasClosedOntologyBuilderUses(
        SyntaxNode scope,
        IParameterSymbol parameter,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        foreach (var identifier in scope.DescendantNodes().OfType<IdentifierNameSyntax>())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (semanticModel.GetSymbolInfo(identifier, cancellationToken).Symbol
                    is not IParameterSymbol referenced
                || !SymbolEqualityComparer.Default.Equals(referenced, parameter))
            {
                continue;
            }

            if (identifier.Ancestors()
                    .TakeWhile(ancestor => ancestor != scope)
                    .Any(ancestor => ancestor is AnonymousFunctionExpressionSyntax
                        or LocalFunctionStatementSyntax)
                || !IsClosedOntologyBuilderUse(
                    identifier,
                    scope,
                    semanticModel,
                    cancellationToken))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsClosedOntologyBuilderUse(
        IdentifierNameSyntax identifier,
        SyntaxNode scope,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        ExpressionSyntax current = identifier;
        while (true)
        {
            current = (ExpressionSyntax)RoslynUnwrap.OutwardTransparentRoot(current);

            if (current.Parent is MemberAccessExpressionSyntax member
                && member.Expression == current
                && member.Parent is InvocationExpressionSyntax invocation
                && semanticModel.GetOperation(invocation, cancellationToken)
                    is IInvocationOperation operation
                && string.Equals(
                    operation.TargetMethod.ContainingNamespace.ToDisplayString(),
                    "Bifrost.Ontology.Builder",
                    StringComparison.Ordinal)
                && string.Equals(
                    operation.TargetMethod.ContainingAssembly.Name,
                    "Bifrost.Ontology",
                    StringComparison.Ordinal))
            {
                current = invocation;
                continue;
            }

            return current.Parent is ExpressionStatementSyntax
                || (scope is LambdaExpressionSyntax lambda
                    && ReferenceEquals(current, lambda.Body))
                || (scope is MethodDeclarationSyntax method
                    && ReferenceEquals(current, method.ExpressionBody?.Expression));
        }
    }

    private static bool DerivesFrom(INamedTypeSymbol? type, string baseTypeName)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (current.ToDisplayString() == baseTypeName)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsClosedObjectDescriptorLocal(
        StatementSyntax statement,
        MethodDeclarationSyntax define,
        SemanticModel semanticModel,
        IParameterSymbol builderParameter,
        CancellationToken cancellationToken)
    {
        if (statement is not LocalDeclarationStatementSyntax localDeclaration
            || localDeclaration.UsingKeyword != default
            || localDeclaration.AwaitKeyword != default
            || localDeclaration.Declaration.Variables.Count != 1)
        {
            return false;
        }

        var declarator = localDeclaration.Declaration.Variables[0];
        if (declarator.Initializer is null
            || semanticModel.GetDeclaredSymbol(declarator, cancellationToken)
                is not ILocalSymbol local
            || local.RefKind != RefKind.None
            || Unwrap(declarator.Initializer.Value)
                is not BaseObjectCreationExpressionSyntax descriptorCreation
            || semanticModel.GetTypeInfo(descriptorCreation, cancellationToken).Type?.ToDisplayString()
                != ObjectTypeDescriptorTypeName)
        {
            return false;
        }

        var references = define.DescendantNodes().OfType<IdentifierNameSyntax>()
            .Where(identifier =>
                SymbolEqualityComparer.Default.Equals(
                    semanticModel.GetSymbolInfo(identifier, cancellationToken).Symbol,
                    local))
            .ToImmutableArray();
        if (references.Length != 1)
        {
            return false;
        }

        var argument = references[0].AncestorsAndSelf().OfType<ArgumentSyntax>().FirstOrDefault();
        if (argument?.Parent?.Parent is not InvocationExpressionSyntax invocation
            || semanticModel.GetOperation(invocation, cancellationToken)
                is not IInvocationOperation operation
            || operation.TargetMethod.ContainingType.ToDisplayString() != OntologyBuilderTypeName
            || operation.TargetMethod.Name != "ObjectTypeFromDescriptor"
            || !ReferencesParameter(operation.Instance, builderParameter))
        {
            return false;
        }

        var descriptorArgument = operation.Arguments.FirstOrDefault(candidate =>
            candidate.Parameter?.Name == "descriptor");
        return descriptorArgument is not null
            && ReferencesLocal(descriptorArgument.Value, local);
    }

    private static bool TryResolveObjectTypeDescriptorCreation(
        ExpressionSyntax expression,
        MethodDeclarationSyntax define,
        SemanticModel semanticModel,
        IParameterSymbol builderParameter,
        CancellationToken cancellationToken,
        out BaseObjectCreationExpressionSyntax descriptorCreation)
    {
        var unwrapped = Unwrap(expression);
        if (unwrapped is BaseObjectCreationExpressionSyntax inlineCreation
            && semanticModel.GetTypeInfo(inlineCreation, cancellationToken).Type?.ToDisplayString()
                == ObjectTypeDescriptorTypeName)
        {
            descriptorCreation = inlineCreation;
            return true;
        }

        var operation = unwrapped is null
            ? null
            : RoslynUnwrap.AllConversions(semanticModel.GetOperation(unwrapped, cancellationToken));

        if (operation is not ILocalReferenceOperation reference
            || reference.Local.DeclaringSyntaxReferences.Length != 1
            || reference.Local.DeclaringSyntaxReferences[0].GetSyntax(cancellationToken)
                is not VariableDeclaratorSyntax declarator
            || declarator.Parent?.Parent is not LocalDeclarationStatementSyntax declaration
            || !ReferenceEquals(declaration.Parent, define.Body)
            || !IsClosedObjectDescriptorLocal(
                declaration,
                define,
                semanticModel,
                builderParameter,
                cancellationToken)
            || declarator.Initializer is null
            || Unwrap(declarator.Initializer.Value)
                is not BaseObjectCreationExpressionSyntax localCreation)
        {
            descriptorCreation = null!;
            return false;
        }

        descriptorCreation = localCreation;
        return true;
    }

    private static bool ReferencesLocal(IOperation? operation, ILocalSymbol local) =>
        RoslynUnwrap.AllConversions(operation) is ILocalReferenceOperation reference
        && SymbolEqualityComparer.Default.Equals(reference.Local, local);

    private static bool IsDomainOntologyDefineOverride(IMethodSymbol method)
    {
        if (!method.IsOverride
            || method.Name != "Define"
            || method.Parameters.Length != 1)
        {
            return false;
        }

        for (var overridden = method.OverriddenMethod;
             overridden is not null;
             overridden = overridden.OverriddenMethod)
        {
            if (overridden.Name == "Define"
                && overridden.ReturnsVoid
                && overridden.Parameters.Length == 1
                && overridden.Parameters[0].Type.ToDisplayString() == OntologyBuilderTypeName
                && overridden.ContainingType.ToDisplayString() == DomainOntologyTypeName)
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryGetDomainName(
        INamedTypeSymbol type,
        Compilation compilation,
        CancellationToken cancellationToken,
        out string domainName)
    {
        foreach (var propertySymbol in type.GetMembers("DomainName")
            .OfType<IPropertySymbol>()
            .OrderBy(item => item.Locations.FirstOrDefault()?.SourceTree?.FilePath, StringComparer.Ordinal)
            .ThenBy(item => item.Locations.FirstOrDefault()?.SourceSpan.Start ?? int.MaxValue))
        {
            var property = propertySymbol.DeclaringSyntaxReferences
                .Select(reference => reference.GetSyntax(cancellationToken))
                .OfType<PropertyDeclarationSyntax>()
                .FirstOrDefault();
            if (property is null)
            {
                continue;
            }

            var expression = TryResolveSinglePropertyExpression(property);
            if (expression is null)
            {
                continue;
            }

            var semanticModel = compilation.GetSemanticModel(property.SyntaxTree);
            var value = semanticModel.GetConstantValue(expression, cancellationToken);
            if (value is { HasValue: true, Value: string text }
                && !string.IsNullOrWhiteSpace(text))
            {
                domainName = text;
                return true;
            }
        }

        domainName = null!;
        return false;
    }

    private static ExpressionSyntax? TryResolveSinglePropertyExpression(PropertyDeclarationSyntax property)
    {
        if (property.ExpressionBody?.Expression is { } arrowExpression)
        {
            return arrowExpression;
        }

        if (property.AccessorList is null)
        {
            return null;
        }

        var returnExpressions = property.AccessorList.Accessors
            .Where(accessor => accessor.IsKind(SyntaxKind.GetAccessorDeclaration))
            .SelectMany(accessor => accessor.DescendantNodes().OfType<ReturnStatementSyntax>())
            .Select(statement => statement.Expression)
            .Where(item => item is not null)
            .Cast<ExpressionSyntax>()
            .ToImmutableArray();
        return returnExpressions.Length == 1 ? returnExpressions[0] : null;
    }

    private static bool TryGetContainingDomainName(
        SyntaxNode node,
        SemanticModel semanticModel,
        Compilation compilation,
        CancellationToken cancellationToken,
        out string domainName)
    {
        foreach (var declaration in node.Ancestors().OfType<TypeDeclarationSyntax>())
        {
            var type = semanticModel.GetDeclaredSymbol(declaration, cancellationToken) as INamedTypeSymbol;
            if (type is not null
                && DerivesFrom(type, DomainOntologyTypeName)
                && TryGetDomainName(type, compilation, cancellationToken, out domainName))
            {
                return true;
            }
        }

        domainName = null!;
        return false;
    }

    // A dynamic binding kind might evaluate to Workflow. Treat it as a binding so
    // the closed proof cannot silently assume the descriptor is unbound.
    private static bool TryParseDescriptorWithWorkflowBinding(
        WithExpressionSyntax withExpression,
        SemanticModel semanticModel,
        CancellationToken cancellationToken,
        out string? workflowName,
        out string? failureReason)
    {
        workflowName = null;
        failureReason = null;
        var bindingTypeMayBeWorkflow = false;
        var hasBoundWorkflowAssignment = false;
        foreach (var assignment in withExpression.Initializer.Expressions
            .OfType<AssignmentExpressionSyntax>())
        {
            var property = semanticModel.GetSymbolInfo(assignment.Left, cancellationToken).Symbol
                as IPropertySymbol;
            if (property?.ContainingType.ToDisplayString() != ActionDescriptorTypeName)
            {
                continue;
            }

            if (property.Name == "BindingType")
            {
                ApplyDescriptorBindingType(
                    assignment.Right,
                    semanticModel,
                    cancellationToken,
                    ref bindingTypeMayBeWorkflow,
                    ref failureReason);
                continue;
            }

            if (property.Name != "BoundWorkflow")
            {
                continue;
            }

            hasBoundWorkflowAssignment = true;
            var workflowOperation = RoslynUnwrap.AllConversions(
                semanticModel.GetOperation(assignment.Right, cancellationToken));
            if (workflowOperation is not IObjectCreationOperation creation
                || creation.Type?.ToDisplayString() != WorkflowBindingReferenceTypeName)
            {
                failureReason ??= "the ActionDescriptor with-expression workflow identity is dynamic";
                continue;
            }

            var workflowArgument = creation.Arguments
                .FirstOrDefault(argument => argument.Parameter?.Name == "workflowId");
            if (workflowArgument is null
                || !TryGetConstantString(workflowArgument.Value, out var parsedWorkflowName))
            {
                failureReason ??= "the ActionDescriptor with-expression workflow identity is dynamic or empty";
                continue;
            }

            workflowName = parsedWorkflowName;
        }

        var hasWorkflowBinding = bindingTypeMayBeWorkflow || hasBoundWorkflowAssignment;
        if (hasWorkflowBinding && workflowName is null)
        {
            failureReason ??= "the ActionDescriptor with-expression does not name a statically closed workflow";
        }

        return hasWorkflowBinding;
    }

    private static void ApplyDescriptorBindingType(
        ExpressionSyntax right,
        SemanticModel semanticModel,
        CancellationToken cancellationToken,
        ref bool bindingTypeMayBeWorkflow,
        ref string? failureReason)
    {
        var operation = RoslynUnwrap.AllConversions(semanticModel.GetOperation(right, cancellationToken));
        if (operation is IFieldReferenceOperation field
            && field.Field.ContainingType.ToDisplayString() == ActionBindingTypeName)
        {
            bindingTypeMayBeWorkflow = string.Equals(
                field.Field.Name,
                "Workflow",
                StringComparison.Ordinal);
            return;
        }

        bindingTypeMayBeWorkflow = true;
        failureReason ??= "the ActionDescriptor with-expression binding type is dynamic";
    }

    private static void InventoryFluentBindings(
        InvocationExpressionSyntax actionInvocation,
        SemanticModel semanticModel,
        CancellationToken cancellationToken,
        ISet<InvocationExpressionSyntax> inventoriedBindings)
    {
        foreach (var chained in ActionCompositionAnalyzer.EnumerateWorkflowFluentChain(
            actionInvocation).Skip(1))
        {
            if (ActionCompositionAnalyzer.TryParseStandaloneWorkflowBinding(
                chained,
                semanticModel,
                cancellationToken,
                out _,
                out _))
            {
                inventoriedBindings.Add(chained);
            }
        }
    }

    private static bool TryGetObjectDeclaration(
        InvocationExpressionSyntax invocation,
        SemanticModel semanticModel,
        IParameterSymbol? defineBuilderParameter,
        CancellationToken cancellationToken,
        out string objectTypeName,
        out LambdaExpressionSyntax configureLambda,
        out IParameterSymbol objectParameter,
        out string? identityFailure)
    {
        identityFailure = null;
        var method = semanticModel.GetSymbolInfo(invocation, cancellationToken).Symbol as IMethodSymbol;
        var operation = semanticModel.GetOperation(invocation, cancellationToken) as IInvocationOperation;
        if (method?.Name != "Object"
            || method.TypeArguments.Length != 1
            || method.ContainingType.ToDisplayString() != OntologyBuilderTypeName
            || defineBuilderParameter is null
            || operation is null
            || !ReferencesParameter(operation.Instance, defineBuilderParameter))
        {
            objectTypeName = null!;
            configureLambda = null!;
            objectParameter = null!;
            return false;
        }

        objectTypeName = method.TypeArguments[0] is INamedTypeSymbol namedObjectType
            ? namedObjectType.MetadataName
            : method.TypeArguments[0].Name;
        var nameExpression = operation?.Arguments
            .FirstOrDefault(argument => argument.Parameter?.Name == "name")
            ?.Syntax is ArgumentSyntax nameArgument
                ? nameArgument.Expression
                : null;
        if (nameExpression is not null)
        {
            var explicitName = semanticModel.GetConstantValue(nameExpression, cancellationToken);
            if (!explicitName.HasValue
                || explicitName.Value is not string descriptorName
                || string.IsNullOrWhiteSpace(descriptorName))
            {
                objectTypeName = "<dynamic-object>";
                identityFailure = "the ontology object name is not a compile-time non-empty string";
            }
            else
            {
                objectTypeName = descriptorName;
            }
        }

        var lambdaExpression = operation?.Arguments
            .FirstOrDefault(argument => argument.Parameter?.Name == "configure")
            ?.Syntax is ArgumentSyntax configureArgument
                ? configureArgument.Expression
                : null;
        configureLambda = (Unwrap(lambdaExpression) as LambdaExpressionSyntax
            ?? ResolveObjectProperty(lambdaExpression, semanticModel, cancellationToken))!;
        if (configureLambda is not null && configureLambda.SyntaxTree != semanticModel.SyntaxTree)
        {
            semanticModel = semanticModel.Compilation.GetSemanticModel(configureLambda.SyntaxTree);
        }
        var parameterSyntax = configureLambda switch
        {
            SimpleLambdaExpressionSyntax simple => simple.Parameter,
            ParenthesizedLambdaExpressionSyntax parenthesized
                when parenthesized.ParameterList.Parameters.Count == 1 =>
                parenthesized.ParameterList.Parameters[0],
            _ => null,
        };
        objectParameter = parameterSyntax is null
            ? null!
            : (semanticModel.GetDeclaredSymbol(parameterSyntax, cancellationToken) as IParameterSymbol)!;
        return configureLambda is not null && objectParameter is not null;
    }

    // Only a get-only property initialized once with the native builder lambda is
    // evidence of a statically known contract. Runtime-composed declarations can
    // still build the graph but cannot establish a compile-time action proof.
    internal static LambdaExpressionSyntax? ResolveObjectProperty(
        ExpressionSyntax? expression, SemanticModel model, CancellationToken cancellationToken)
    {
        if (expression is not MemberAccessExpressionSyntax member
            || model.GetSymbolInfo(member, cancellationToken).Symbol is not IPropertySymbol { Name: "Configure" } configure
            || configure.ContainingType.OriginalDefinition.ToDisplayString() != "Bifrost.Ontology.Builder.ObjectType<T>"
            || configure.ContainingAssembly.Name != "Bifrost.Ontology"
            || model.GetSymbolInfo(member.Expression, cancellationToken).Symbol is not IPropertySymbol
                { IsStatic: true, SetMethod: null } declaration
            || declaration.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared)
            || declaration.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(cancellationToken)
                is not PropertyDeclarationSyntax property)
        {
            return null;
        }

        var value = property.Initializer?.Value ?? property.ExpressionBody?.Expression;
        if (value is not BaseObjectCreationExpressionSyntax { ArgumentList.Arguments.Count: 1 } creation)
        {
            return null;
        }

#pragma warning disable RS1030
        var propertyModel = creation.SyntaxTree == model.SyntaxTree
            ? model
            : model.Compilation.GetSemanticModel(creation.SyntaxTree);
#pragma warning restore RS1030
        if (propertyModel.GetSymbolInfo(creation, cancellationToken).Symbol is not IMethodSymbol ctor
            || ctor.ContainingType.OriginalDefinition.ToDisplayString() != "Bifrost.Ontology.Builder.ObjectType<T>"
            || ctor.ContainingAssembly.Name != "Bifrost.Ontology")
        {
            return null;
        }

        return creation.ArgumentList.Arguments[0].Expression as LambdaExpressionSyntax;
    }

    private static bool IsActionRoot(
        InvocationExpressionSyntax invocation,
        IParameterSymbol objectParameter,
        SemanticModel semanticModel,
        CancellationToken cancellationToken)
    {
        var method = semanticModel.GetSymbolInfo(invocation, cancellationToken).Symbol as IMethodSymbol;
        if (method?.Name != "Action"
            || method.ContainingType.OriginalDefinition.ToDisplayString() != ObjectBuilderTypeName
            || invocation.Expression is not MemberAccessExpressionSyntax member)
        {
            return false;
        }

        return SymbolEqualityComparer.Default.Equals(
            semanticModel.GetSymbolInfo(member.Expression, cancellationToken).Symbol,
            objectParameter);
    }

    private static OntologyAuthorityLattice ParseAuthorityLattice(
        string domainName,
        ImmutableArray<InvocationExpressionSyntax> invocations,
        SemanticModel semanticModel,
        IParameterSymbol? defineBuilderParameter,
        string? closureFailure,
        CancellationToken cancellationToken)
    {
        var axes = new Dictionary<string, ImmutableArray<string>>(StringComparer.Ordinal);
        var authorities = new Dictionary<string, Dictionary<string, string>>(StringComparer.Ordinal);
        string? invalidReason = closureFailure;

        foreach (var invocation in invocations)
        {
            var method = semanticModel.GetSymbolInfo(invocation, cancellationToken).Symbol as IMethodSymbol;
            if (method?.ContainingType.ToDisplayString() != OntologyBuilderTypeName)
            {
                continue;
            }

            if (method.Name == "AuthorityAxis")
            {
                ProcessAuthorityAxisInvocation(
                    invocation,
                    semanticModel,
                    defineBuilderParameter,
                    axes,
                    ref invalidReason,
                    cancellationToken);
                continue;
            }

            if (method.Name == "Authority")
            {
                ProcessAuthorityInvocation(
                    invocation,
                    semanticModel,
                    defineBuilderParameter,
                    authorities,
                    ref invalidReason,
                    cancellationToken);
            }
        }

        foreach (var authority in authorities)
        {
            ValidateAuthorityCoordinates(authority.Key, authority.Value, axes, ref invalidReason);
        }

        return new OntologyAuthorityLattice(domainName, axes, authorities, invalidReason);
    }

    private static void ProcessAuthorityAxisInvocation(
        InvocationExpressionSyntax invocation,
        SemanticModel semanticModel,
        IParameterSymbol? defineBuilderParameter,
        Dictionary<string, ImmutableArray<string>> axes,
        ref string? invalidReason,
        CancellationToken cancellationToken)
    {
        var operation = semanticModel.GetOperation(invocation, cancellationToken) as IInvocationOperation;
        if (defineBuilderParameter is null
            || operation is null
            || !ReferencesParameter(operation.Instance, defineBuilderParameter))
        {
            return;
        }

        if (!TryGetConstantStringArgument(operation, "name", out var axisName)
            || !TryGetConstantStringArguments(operation, "levels", out var levels)
            || levels.IsEmpty)
        {
            invalidReason ??= "an authority axis is dynamic or empty";
            return;
        }

        if (levels.Distinct(StringComparer.Ordinal).Count() != levels.Length)
        {
            invalidReason ??= $"authority axis '{axisName}' contains duplicate levels";
        }

        if (axes.ContainsKey(axisName))
        {
            invalidReason ??= $"authority axis '{axisName}' is duplicated";
            return;
        }

        axes.Add(axisName, levels);
    }

    private static void ProcessAuthorityInvocation(
        InvocationExpressionSyntax invocation,
        SemanticModel semanticModel,
        IParameterSymbol? defineBuilderParameter,
        Dictionary<string, Dictionary<string, string>> authorities,
        ref string? invalidReason,
        CancellationToken cancellationToken)
    {
        var authorityOperation = semanticModel.GetOperation(invocation, cancellationToken) as IInvocationOperation;
        if (defineBuilderParameter is null
            || authorityOperation is null
            || !ReferencesParameter(authorityOperation.Instance, defineBuilderParameter))
        {
            return;
        }

        if (!TryGetConstantStringArgument(authorityOperation, "name", out var authorityName))
        {
            invalidReason ??= "an authority name is dynamic or empty";
            return;
        }

        var coordinates = CollectAuthorityCoordinates(
            invocation,
            authorityName,
            semanticModel,
            ref invalidReason,
            cancellationToken);

        if (authorities.ContainsKey(authorityName))
        {
            invalidReason ??= $"authority '{authorityName}' is duplicated";
            return;
        }

        authorities.Add(authorityName, coordinates);
    }

    private static Dictionary<string, string> CollectAuthorityCoordinates(
        InvocationExpressionSyntax invocation,
        string authorityName,
        SemanticModel semanticModel,
        ref string? invalidReason,
        CancellationToken cancellationToken)
    {
        var coordinates = new Dictionary<string, string>(StringComparer.Ordinal);
        ExpressionSyntax current = invocation;
        while (current.Parent is MemberAccessExpressionSyntax member
            && member.Expression == current
            && member.Parent is InvocationExpressionSyntax chained)
        {
            var chainedMethod = semanticModel.GetSymbolInfo(chained, cancellationToken).Symbol as IMethodSymbol;
            if (chainedMethod?.Name == "At")
            {
                RecordAuthorityCoordinate(
                    chained,
                    authorityName,
                    semanticModel,
                    coordinates,
                    ref invalidReason,
                    cancellationToken);
            }

            current = chained;
        }

        return coordinates;
    }

    private static void RecordAuthorityCoordinate(
        InvocationExpressionSyntax chained,
        string authorityName,
        SemanticModel semanticModel,
        Dictionary<string, string> coordinates,
        ref string? invalidReason,
        CancellationToken cancellationToken)
    {
        var chainedOperation = semanticModel.GetOperation(chained, cancellationToken) as IInvocationOperation;
        if (chainedOperation is null
            || !TryGetConstantStringArgument(chainedOperation, "axisName", out var coordinateAxis)
            || !TryGetConstantStringArgument(chainedOperation, "levelName", out var coordinateLevel))
        {
            invalidReason ??= $"authority '{authorityName}' has a dynamic axis or level";
            return;
        }

        if (coordinates.ContainsKey(coordinateAxis))
        {
            invalidReason ??= $"authority '{authorityName}' repeats axis '{coordinateAxis}'";
            return;
        }

        coordinates.Add(coordinateAxis, coordinateLevel);
    }

    private static void ValidateAuthorityCoordinates(
        string authorityName,
        Dictionary<string, string> coordinates,
        Dictionary<string, ImmutableArray<string>> axes,
        ref string? invalidReason)
    {
        if (!new HashSet<string>(coordinates.Keys, StringComparer.Ordinal).SetEquals(axes.Keys))
        {
            invalidReason ??= $"authority '{authorityName}' does not name every axis";
            return;
        }

        foreach (var coordinate in coordinates)
        {
            if (!axes.TryGetValue(coordinate.Key, out var levels)
                || !levels.Contains(coordinate.Value, StringComparer.Ordinal))
            {
                invalidReason ??= $"authority '{authorityName}' names unknown level '{coordinate.Value}'";
            }
        }
    }

    private static bool TryGetConstantStringArgument(
        IInvocationOperation operation,
        string parameterName,
        out string value)
    {
        var argument = operation.Arguments.FirstOrDefault(item => item.Parameter?.Name == parameterName);
        if (argument is null
            || !TryGetConstantString(argument.Value, out value))
        {
            value = null!;
            return false;
        }

        return true;
    }

    private static bool TryGetConstantStringArguments(
        IInvocationOperation operation,
        string parameterName,
        out ImmutableArray<string> values)
    {
        var builder = ImmutableArray.CreateBuilder<string>();
        foreach (var argument in operation.Arguments.Where(item => item.Parameter?.Name == parameterName))
        {
            if (!TryAppendConstantStrings(argument.Value, builder))
            {
                values = default;
                return false;
            }
        }

        values = builder.ToImmutable();
        return true;
    }

    private static bool TryAppendConstantStrings(
        IOperation operation,
        ImmutableArray<string>.Builder builder)
    {
        var unwrapped = RoslynUnwrap.AllConversions(operation);
        if (unwrapped is null)
        {
            return false;
        }

        if (unwrapped is IArrayCreationOperation { Initializer: { } initializer })
        {
            foreach (var element in initializer.ElementValues)
            {
                if (!TryAppendConstantStrings(element, builder))
                {
                    return false;
                }
            }

            return true;
        }

        if (!TryGetConstantString(unwrapped, out var value))
        {
            return false;
        }

        builder.Add(value);
        return true;
    }

    private static bool TryGetConstantString(IOperation operation, out string value)
    {
        var unwrapped = RoslynUnwrap.AllConversions(operation);
        if (unwrapped is not null
            && unwrapped.ConstantValue is { HasValue: true, Value: string text }
            && !string.IsNullOrWhiteSpace(text))
        {
            value = text;
            return true;
        }

        value = null!;
        return false;
    }

    private static ExpressionSyntax? Unwrap(ExpressionSyntax? expression) =>
        RoslynUnwrap.Parens(expression);
}

internal sealed class OntologyActionContract
{
    private OntologyActionContract(
        ActionIdentity identity,
        bool hasWorkflowBinding,
        string? boundWorkflowName,
        OntologyPredicateContract requirement,
        OntologyPredicateContract guarantee,
        ImmutableArray<string> frame,
        string? requiredAuthority,
        string? compensatingActionName,
        string? invalidReason,
        Location location)
    {
        Identity = identity;
        HasWorkflowBinding = hasWorkflowBinding;
        BoundWorkflowName = boundWorkflowName;
        Requirement = requirement;
        Guarantee = guarantee;
        Frame = frame;
        RequiredAuthority = requiredAuthority;
        CompensatingActionName = compensatingActionName;
        InvalidReason = invalidReason;
        Location = location;
    }

    internal ActionIdentity Identity { get; }

    internal bool HasWorkflowBinding { get; }

    internal string? BoundWorkflowName { get; }

    internal OntologyPredicateContract Requirement { get; }

    internal OntologyPredicateContract Guarantee { get; }

    internal ImmutableArray<string> Frame { get; }

    internal string? RequiredAuthority { get; }

    internal string? CompensatingActionName { get; }

    internal string? InvalidReason { get; }

    internal Location Location { get; }

    internal static OntologyActionContract FromParsed(
        ActionCompositionAnalyzer.WorkflowActionContractSyntax parsed,
        string? additionalInvalidReason = null) => new(
            new ActionIdentity(parsed.DomainName, parsed.ObjectTypeName, parsed.ActionName),
            parsed.HasWorkflowBinding,
            parsed.BoundWorkflowName,
            OntologyPredicateContract.FromParsed(parsed.Requirement),
            OntologyPredicateContract.FromParsed(parsed.Guarantee),
            parsed.Frame,
            parsed.RequiredAuthority,
            parsed.CompensatingActionName,
            parsed.InvalidReason ?? additionalInvalidReason,
            parsed.Location);

    /// <summary>
    /// Rebuilds a contract that arrived from a referenced assembly's proof catalog
    /// (#204).
    /// </summary>
    /// <param name="identity">The ordinal three-part action identity.</param>
    /// <param name="boundWorkflowName">The workflow it claims to implement, if any.</param>
    /// <param name="requirement">The precondition.</param>
    /// <param name="guarantee">The post-state guarantee.</param>
    /// <param name="frame">Every resource the action may change.</param>
    /// <param name="requiredAuthority">The authority literal it demands, if any.</param>
    /// <param name="compensatingActionName">The action that undoes it, if declared.</param>
    /// <returns>The rebuilt contract.</returns>
    /// <remarks>
    /// <see cref="Location"/> is <see cref="Location.None"/>, because the declaration
    /// is genuinely not in this compilation. A diagnostic about an imported action
    /// therefore names the identity and the catalog rather than pointing at a line —
    /// which is the truth, and better than pointing at whichever local line happened
    /// to mention it.
    /// </remarks>
    internal static OntologyActionContract FromImported(
        ActionIdentity identity,
        string? boundWorkflowName,
        OntologyPredicateContract requirement,
        OntologyPredicateContract guarantee,
        ImmutableArray<string> frame,
        string? requiredAuthority,
        string? compensatingActionName) => new(
            identity,
            hasWorkflowBinding: !string.IsNullOrEmpty(boundWorkflowName),
            boundWorkflowName,
            requirement,
            guarantee,
            frame,
            requiredAuthority,
            compensatingActionName,
            invalidReason: null,
            Location.None);

    internal static OntologyActionContract InvalidWorkflowBinding(
        string domainName,
        string? workflowName,
        string invalidReason,
        Location location) => new(
            new ActionIdentity(domainName, "<unresolved-object>", "<unresolved-action>"),
            hasWorkflowBinding: true,
            workflowName,
            OntologyPredicateContract.True,
            OntologyPredicateContract.True,
            ImmutableArray<string>.Empty,
            requiredAuthority: null,
            compensatingActionName: null,
            invalidReason,
            location);
}

internal sealed class OntologyPredicateContract
{
    private OntologyPredicateContract(
        LogicFormula formula,
        ImmutableDictionary<string, ImmutableArray<string>> atomReads,
        ImmutableArray<string> opaqueKeys,
        string? invalidReason)
    {
        Formula = formula;
        AtomReads = atomReads;
        OpaqueKeys = opaqueKeys;
        InvalidReason = invalidReason;
    }

    internal LogicFormula Formula { get; }

    internal ImmutableDictionary<string, ImmutableArray<string>> AtomReads { get; }

    internal ImmutableArray<string> OpaqueKeys { get; }

    internal string? InvalidReason { get; }

    internal static OntologyPredicateContract True { get; } = new(
        LogicFormula.True,
        ImmutableDictionary<string, ImmutableArray<string>>.Empty,
        ImmutableArray<string>.Empty,
        invalidReason: null);

    internal static OntologyPredicateContract FromParsed(
        ActionCompositionAnalyzer.WorkflowPredicateSyntax parsed) => new(
            parsed.Formula,
            parsed.AtomReads,
            parsed.OpaqueKeys,
            parsed.InvalidReason);

    /// <summary>
    /// Rebuilds a predicate contract read from a referenced assembly's proof
    /// catalog (#204).
    /// </summary>
    /// <param name="formula">The formula the catalog carried.</param>
    /// <param name="atomReads">The read set declared for each opaque atom.</param>
    /// <param name="opaqueKeys">The opaque atom keys, distinct and ordered.</param>
    /// <returns>The rebuilt contract.</returns>
    /// <remarks>
    /// There is deliberately no <c>invalidReason</c> parameter. An invalid contract
    /// is never exported, so a contract that arrives through this path arrived
    /// intact; anything the reader could not read became a refusal at the boundary
    /// instead of an invalid contract carried inward.
    /// </remarks>
    internal static OntologyPredicateContract FromImported(
        LogicFormula formula,
        ImmutableDictionary<string, ImmutableArray<string>> atomReads,
        ImmutableArray<string> opaqueKeys) => new(
            formula,
            atomReads,
            opaqueKeys,
            invalidReason: null);
}

internal sealed class ActionIdentity : IEquatable<ActionIdentity>
{
    internal ActionIdentity(string domainName, string objectTypeName, string actionName)
    {
        DomainName = domainName;
        ObjectTypeName = objectTypeName;
        ActionName = actionName;
    }

    internal string DomainName { get; }

    internal string ObjectTypeName { get; }

    internal string ActionName { get; }

    public bool Equals(ActionIdentity? other) =>
        other is not null
        && string.Equals(DomainName, other.DomainName, StringComparison.Ordinal)
        && string.Equals(ObjectTypeName, other.ObjectTypeName, StringComparison.Ordinal)
        && string.Equals(ActionName, other.ActionName, StringComparison.Ordinal);

    public override bool Equals(object? obj) => Equals(obj as ActionIdentity);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(DomainName);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(ObjectTypeName);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(ActionName);
            return hash;
        }
    }

    public override string ToString() => $"{DomainName}/{ObjectTypeName}/{ActionName}";
}

internal sealed class OntologyAuthorityLattice
{
    private readonly Dictionary<string, ImmutableArray<string>> axes;
    private readonly Dictionary<string, Dictionary<string, string>> authorities;

    internal OntologyAuthorityLattice(
        string domainName,
        Dictionary<string, ImmutableArray<string>> axes,
        Dictionary<string, Dictionary<string, string>> authorities,
        string? invalidReason)
    {
        DomainName = domainName;
        this.axes = axes;
        this.authorities = authorities;
        InvalidReason = invalidReason;
    }

    internal string DomainName { get; }

    internal string? InvalidReason { get; }

    /// <summary>
    /// Gets the axes, each mapped to its levels ordered WEAKEST to STRONGEST.
    /// </summary>
    /// <remarks>
    /// Exposed so a lattice can be EXPORTED (#204). An authority literal that
    /// crosses an assembly boundary without the lattice that orders it is an
    /// authority nobody downstream can compare, and comparing authorities is one
    /// of the refinement obligations.
    /// </remarks>
    internal IEnumerable<KeyValuePair<string, ImmutableArray<string>>> Axes => this.axes;

    /// <summary>Gets each authority literal mapped to its axis-to-level coordinate.</summary>
    internal IEnumerable<KeyValuePair<string, Dictionary<string, string>>> Authorities =>
        this.authorities;

    /// <summary>
    /// Builds a canonical rendering of everything this lattice orders, for deciding
    /// whether two declarations of one domain are the same lattice.
    /// </summary>
    /// <remarks>
    /// Axis and authority order is not part of a lattice's meaning, but LEVEL order
    /// is — levels run weakest to strongest and rank is what <see cref="TryJoinAtMost"/>
    /// compares — so the key sorts the first two and preserves the third.
    /// </remarks>
    /// <returns>A rendering equal for exactly the lattices that order identically.</returns>
    internal string StructuralKey()
    {
        var builder = new StringBuilder();
        builder.Append(DomainName).Append('\u001f');

        foreach (var axis in this.axes.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            builder.Append(axis.Key).Append('=')
                .Append(string.Join(">", axis.Value))
                .Append('\u001e');
        }

        builder.Append('\u001f');

        foreach (var authority in this.authorities.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            builder.Append(authority.Key).Append('=');
            foreach (var coordinate in authority.Value.OrderBy(item => item.Key, StringComparer.Ordinal))
            {
                builder.Append(coordinate.Key).Append(':').Append(coordinate.Value).Append(',');
            }

            builder.Append('\u001e');
        }

        return builder.Append('\u001f').Append(InvalidReason ?? string.Empty).ToString();
    }

    internal bool TryJoinAtMost(
        IEnumerable<string?> candidateAuthorities,
        string? boundAuthority,
        out bool isAtMost,
        out string? failureReason)
    {
        var candidates = candidateAuthorities.Where(item => item is not null)
            .Cast<string>()
            .Distinct(StringComparer.Ordinal)
            .OrderBy(item => item, StringComparer.Ordinal)
            .ToImmutableArray();
        if (InvalidReason is not null)
        {
            isAtMost = false;
            failureReason = InvalidReason;
            return false;
        }

        Dictionary<string, string>? bound = null;
        if (boundAuthority is not null && !authorities.TryGetValue(boundAuthority, out bound))
        {
            isAtMost = false;
            failureReason = $"bound action requires unknown authority '{boundAuthority}'";
            return false;
        }

        if (candidates.IsEmpty)
        {
            isAtMost = true;
            failureReason = null;
            return true;
        }

        if (bound is null)
        {
            isAtMost = false;
            failureReason = null;
            return true;
        }

        var candidatesResolved = new List<Dictionary<string, string>>();
        foreach (var candidate in candidates)
        {
            if (!authorities.TryGetValue(candidate, out var resolved))
            {
                isAtMost = false;
                failureReason = $"workflow step requires unknown authority '{candidate}'";
                return false;
            }

            candidatesResolved.Add(resolved);
        }

        foreach (var axis in axes.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            var candidateRank = candidatesResolved.Max(item => axis.Value.IndexOf(item[axis.Key]));
            var boundRank = axis.Value.IndexOf(bound[axis.Key]);
            if (candidateRank > boundRank)
            {
                isAtMost = false;
                failureReason = null;
                return true;
            }
        }

        isAtMost = true;
        failureReason = null;
        return true;
    }
}
