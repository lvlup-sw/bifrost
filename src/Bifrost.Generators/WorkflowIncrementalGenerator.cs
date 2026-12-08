// =============================================================================
// <copyright file="WorkflowIncrementalGenerator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.Models;
using Bifrost.Generators.Proof;
using Bifrost.Generators.Services;

namespace Bifrost.Generators;

/// <summary>
/// Incremental source generator that compiles Bifrost service and workflow declarations,
/// emits role manifests and typed handles, exports ontology proof catalogs, and proves
/// compile-time ontology action refinements across compiled workflows.
/// </summary>
[Generator]
public sealed class WorkflowIncrementalGenerator : IIncrementalGenerator
{
    private static readonly ConditionalWeakTable<SyntaxTree, OntologyNodeMemo> OntologyNodeMemoTable = new();
    private static readonly ConditionalWeakTable<Compilation, object> OntologyPresenceCache = new();
    private static readonly object OntologyPresentSentinel = new();
    private static readonly object OntologyAbsentSentinel = new();

    /// <inheritdoc />
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var compiledWorkflows = ServiceDeclarationPipeline.Register(context);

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
            .Combine(compiledWorkflows)
            .Select(static (data, ct) =>
            {
                var compilation = data.Left.Left;
                var ontologyTrees = data.Left.Right;
                var workflows = data.Right.AsImmutableArray();
                return EquatableOntologyProofInputs.Create(
                    compilation,
                    ontologyTrees,
                    HasWorkflowProofObligations(workflows),
                    ct);
            });

        var workflowProofInput = compiledWorkflows
            .Combine(ontologyProofInputs)
            .Combine(requireLocalBindings);

        context.RegisterSourceOutput(workflowProofInput, static (spc, input) =>
        {
            var proofInputs = input.Left.Right;
            if (!proofInputs.IsActive)
            {
                return;
            }

            WorkflowBindingProofAnalyzer.AnalyzeFailClosed(
                spc,
                proofInputs,
                input.Left.Left.AsImmutableArray(),
                input.Right);
        });
    }

    private static bool HasWorkflowProofObligations(ImmutableArray<WorkflowProofModel> workflows)
    {
        if (workflows.IsDefaultOrEmpty)
        {
            return false;
        }

        for (var i = 0; i < workflows.Length; i++)
        {
            var wf = workflows[i];
            if (!wf.ClosureFailures.IsEmpty)
            {
                return true;
            }

            var nodes = wf.Nodes.AsImmutableArray();
            for (var j = 0; j < nodes.Length; j++)
            {
                var node = nodes[j];
                if (node.ActionResolution != WorkflowActionReferenceResolution.Missing
                    || node.Action is not null
                    || (node.Compensation is { } comp
                        && (comp.InverseActionResolution != WorkflowActionReferenceResolution.Missing
                            || comp.InverseAction is not null)))
                {
                    return true;
                }
            }
        }

        return false;
    }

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
                extracted = DerivesFromDomainOntology(symbol)
                    ? new EquatableArray<SyntaxTree>(declaringTrees)
                    : EquatableArray<SyntaxTree>.Empty;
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
