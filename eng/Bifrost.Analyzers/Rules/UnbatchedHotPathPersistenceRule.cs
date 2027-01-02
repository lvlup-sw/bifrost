// =============================================================================
// <copyright file="UnbatchedHotPathPersistenceRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI028 (U-21): rejects unbatched single-row persistence calls inside <c>[HotExecutionPath]</c>
/// callables outside enrolled <c>GroupCommitLane</c> owners. Any call to a method marked
/// <c>[SingleRowStoreCommand]</c> or raw <c>NpgsqlCommand</c>/<c>NpgsqlBatch</c> execution from a
/// hot execution path must route through <c>GroupCommitLane&lt;TIn, TOut&gt;</c>.
/// </summary>
internal static class UnbatchedHotPathPersistenceRule
{
    private const string HotExecutionPathAttribute = "Bifrost.Conventions.HotExecutionPathAttribute";
    private const string SingleRowStoreCommandAttribute = "Bifrost.Conventions.SingleRowStoreCommandAttribute";

    private static readonly HashSet<string> RawExecuteMethods = new(StringComparer.Ordinal)
    {
        "ExecuteNonQuery",
        "ExecuteNonQueryAsync",
        "ExecuteReader",
        "ExecuteReaderAsync",
        "ExecuteScalar",
        "ExecuteScalarAsync",
    };

    private static readonly HashSet<string> RawNpgsqlCommandTypes = new(StringComparer.Ordinal)
    {
        "Npgsql.NpgsqlCommand",
        "Npgsql.NpgsqlBatch",
    };

    /// <summary>The list of root methods from which transitive single-row persistence is forbidden.</summary>
    internal const string HotRoots = "hotRoots";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(HotRoots);

    /// <summary>Gets the setting names read from the rule scope (none for BFI028).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI028 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var hotRoots = new HashSet<string>(scope.List(HotRoots), StringComparer.Ordinal);
        var state = new CallGraphState(start.Compilation.Assembly, owners, hotRoots, scope.EntryPoint, reporter);
        start.RegisterOperationAction(state.ObserveInvocation, OperationKind.Invocation);
        start.RegisterCompilationEndAction(state.AnalyzeReachability);
    }

    private sealed class CallGraphState
    {
        private readonly IAssemblySymbol assembly;
        private readonly HashSet<string> owners;
        private readonly HashSet<string> hotRoots;
        private readonly string entryPoint;
        private readonly RuleReporter reporter;
        private readonly System.Collections.Concurrent.ConcurrentBag<CallEdge> edges = new();
        private readonly System.Collections.Concurrent.ConcurrentBag<SingleRowSite> singleRowSites = new();

        public CallGraphState(
            IAssemblySymbol assembly,
            HashSet<string> owners,
            HashSet<string> hotRoots,
            string entryPoint,
            RuleReporter reporter)
        {
            this.assembly = assembly;
            this.owners = owners;
            this.hotRoots = hotRoots;
            this.entryPoint = entryPoint;
            this.reporter = reporter;
        }

        public void ObserveInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            if (context.ContainingSymbol is not IMethodSymbol caller
                || IsOwner(caller.ContainingType, this.owners))
            {
                return;
            }

            var target = invocation.TargetMethod;
            if (IsUnscopedBatchFenceCall(caller, target))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.UnbatchedHotPathPersistence,
                    invocation.Syntax.GetLocation(),
                    FormatMember(target),
                    FormatMember(caller),
                    "EnterFenceAsync(cancellationToken, tenants, scopes)");
                return;
            }

            bool isDirectSingleRow = IsForbiddenSingleRowPersistence(caller, target, invocation, includeReads: true, checkSingleElementBatch: true);
            if (isDirectSingleRow && IsHotExecutionPath(caller, invocation))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.UnbatchedHotPathPersistence,
                    invocation.Syntax.GetLocation(),
                    FormatMember(target),
                    FormatMember(caller),
                    this.entryPoint);
                return;
            }

            var normalizedCaller = caller.OriginalDefinition;
            if (IsForbiddenSingleRowPersistence(caller, target, invocation, includeReads: false, checkSingleElementBatch: false))
            {
                this.singleRowSites.Add(new SingleRowSite(normalizedCaller, target, invocation.Syntax.GetLocation()));
                return;
            }

            if (SymbolEqualityComparer.Default.Equals(target.ContainingAssembly, this.assembly)
                && !IsOwner(target.ContainingType, this.owners)
                && !IsInsideCatchClause(invocation)
                && !IsColdRecoveryHelper(target))
            {
                this.edges.Add(new CallEdge(normalizedCaller, target.OriginalDefinition));
            }
        }

        public void AnalyzeReachability(CompilationAnalysisContext context)
        {
            if (this.singleRowSites.IsEmpty)
            {
                return;
            }

            var adjacency = BuildAdjacency(this.edges);
            var reachable = CollectReachable(adjacency, this.singleRowSites, this.hotRoots);
            foreach (var site in this.singleRowSites)
            {
                if (!reachable.Contains(site.Caller))
                {
                    continue;
                }

                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.UnbatchedHotPathPersistence,
                    site.Location,
                    FormatMember(site.Target),
                    FormatMember(site.Caller),
                    this.entryPoint);
            }
        }
    }

    private readonly struct CallEdge(IMethodSymbol caller, IMethodSymbol callee)
    {
        public IMethodSymbol Caller { get; } = caller;

        public IMethodSymbol Callee { get; } = callee;
    }

    private readonly struct SingleRowSite(IMethodSymbol caller, IMethodSymbol target, Location location)
    {
        public IMethodSymbol Caller { get; } = caller;

        public IMethodSymbol Target { get; } = target;

        public Location Location { get; } = location;
    }

    private static Dictionary<IMethodSymbol, List<IMethodSymbol>> BuildAdjacency(
        System.Collections.Concurrent.ConcurrentBag<CallEdge> edges)
    {
        var map = new Dictionary<IMethodSymbol, List<IMethodSymbol>>(SymbolEqualityComparer.Default);
        foreach (var edge in edges)
        {
            if (!map.TryGetValue(edge.Caller, out var list))
            {
                list = new List<IMethodSymbol>();
                map[edge.Caller] = list;
            }

            list.Add(edge.Callee);
        }

        return map;
    }

    private static HashSet<IMethodSymbol> CollectReachable(
        Dictionary<IMethodSymbol, List<IMethodSymbol>> adjacency,
        System.Collections.Concurrent.ConcurrentBag<SingleRowSite> sites,
        HashSet<string> hotRoots)
    {
        var visited = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
        var queue = new Queue<IMethodSymbol>();
        EnqueueRoots(adjacency.Keys, hotRoots, visited, queue);
        EnqueueSiteRoots(sites, hotRoots, visited, queue);

        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            if (!adjacency.TryGetValue(current, out var next))
            {
                continue;
            }

            EnqueueNeighbors(next, visited, queue);
        }

        return visited;
    }

    private static void EnqueueRoots(
        IEnumerable<IMethodSymbol> candidates,
        HashSet<string> hotRoots,
        HashSet<IMethodSymbol> visited,
        Queue<IMethodSymbol> queue)
    {
        foreach (var candidate in candidates)
        {
            if (MatchesHotRoot(candidate, hotRoots) && visited.Add(candidate))
            {
                queue.Enqueue(candidate);
            }
        }
    }

    private static void EnqueueSiteRoots(
        System.Collections.Concurrent.ConcurrentBag<SingleRowSite> sites,
        HashSet<string> hotRoots,
        HashSet<IMethodSymbol> visited,
        Queue<IMethodSymbol> queue)
    {
        foreach (var site in sites)
        {
            if (MatchesHotRoot(site.Caller, hotRoots) && visited.Add(site.Caller))
            {
                queue.Enqueue(site.Caller);
            }
        }
    }

    private static void EnqueueNeighbors(
        List<IMethodSymbol> neighbors,
        HashSet<IMethodSymbol> visited,
        Queue<IMethodSymbol> queue)
    {
        foreach (var neighbor in neighbors)
        {
            if (visited.Add(neighbor))
            {
                queue.Enqueue(neighbor);
            }
        }
    }

    private static bool MatchesHotRoot(IMethodSymbol method, HashSet<string> hotRoots)
    {
        if (hotRoots.Contains(method.Name)
            || hotRoots.Contains(FormatMember(method))
            || TypeNames.Attribute(method, HotExecutionPathAttribute) is not null)
        {
            return true;
        }

        for (var current = method.ContainingType; current is not null; current = current.ContainingType)
        {
            if (TypeNames.Attribute(current, HotExecutionPathAttribute) is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsUnscopedBatchFenceCall(IMethodSymbol caller, IMethodSymbol target) =>
        target.Name == "EnterFenceAsync"
        && target.Parameters.Length == 1
        && HasReadOnlyMemoryParameter(caller);

    private static bool HasReadOnlyMemoryParameter(IMethodSymbol caller)
    {
        foreach (var parameter in caller.Parameters)
        {
            if (parameter.Type is INamedTypeSymbol named
                && named.IsGenericType
                && TypeNames.FullName(named.OriginalDefinition) == "System.ReadOnlyMemory`1")
            {
                return true;
            }
        }

        return false;
    }

    private static string FormatMember(IMethodSymbol method) =>
        method.ContainingType is { } containing
            ? TypeNames.FullName(containing) + "." + method.Name
            : method.Name;

    private static bool IsOwner(INamedTypeSymbol? type, HashSet<string> owners)
    {
        for (var current = type; current is not null; current = current.ContainingType)
        {
            if (owners.Contains(TypeNames.FullName(current)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsHotExecutionPath(IMethodSymbol caller, IOperation invocation)
    {
        if (TypeNames.Attribute(caller, HotExecutionPathAttribute) is not null)
        {
            return true;
        }

        for (var ancestor = invocation.Parent; ancestor is not null; ancestor = ancestor.Parent)
        {
            if (ancestor is ILocalFunctionOperation localFunction
                && TypeNames.Attribute(localFunction.Symbol, HotExecutionPathAttribute) is not null)
            {
                return true;
            }
        }

        for (var current = caller.ContainingType; current is not null; current = current.ContainingType)
        {
            if (TypeNames.Attribute(current, HotExecutionPathAttribute) is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsForbiddenSingleRowPersistence(
        IMethodSymbol caller,
        IMethodSymbol target,
        IInvocationOperation invocation,
        bool includeReads,
        bool checkSingleElementBatch)
    {
        if (TypeNames.Attribute(target, SingleRowStoreCommandAttribute) is not null)
        {
            return true;
        }

        if (checkSingleElementBatch && IsSingleElementBatchPersistenceCall(caller, target, invocation))
        {
            return true;
        }

        if (target.ContainingType is not { } declaring
            || !RawNpgsqlCommandTypes.Contains(TypeNames.FullName(declaring))
            || !RawExecuteMethods.Contains(target.Name))
        {
            return false;
        }

        if (!includeReads && target.Name is not ("ExecuteNonQuery" or "ExecuteNonQueryAsync"))
        {
            return false;
        }

        return !BodyUsesArrayBatchParameter(invocation);
    }

    private static bool IsSingleElementBatchPersistenceCall(
        IMethodSymbol caller,
        IMethodSymbol target,
        IInvocationOperation invocation)
    {
        if (caller.Name.StartsWith("ExecuteSingle", StringComparison.Ordinal)
            || caller.Name.StartsWith("Isolate", StringComparison.Ordinal)
            || (!IsBatchPersistenceName(target.Name)))
        {
            return false;
        }

        foreach (var argument in invocation.Arguments)
        {
            if (IsSingleElementCollectionLiteral(RoslynUnwrap.AllConversions(argument.Value)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBatchPersistenceName(string methodName) =>
        methodName == "ApplyWaitInputsAsync"
        || (methodName.EndsWith("Async", StringComparison.Ordinal)
            && methodName.IndexOf("Batch", StringComparison.Ordinal) >= 0);

    private static bool IsSingleElementCollectionLiteral(IOperation? value) =>
        value switch
        {
            ICollectionExpressionOperation { Elements.Length: 1 } col =>
                col.Elements[0].Syntax is not Microsoft.CodeAnalysis.CSharp.Syntax.SpreadElementSyntax,
            IArrayCreationOperation { Initializer.ElementValues.Length: 1 } => true,
            _ => false,
        };

    private static bool BodyUsesArrayBatchParameter(IInvocationOperation invocation)
    {
        for (IOperation? current = invocation; current is not null; current = current.Parent)
        {
            if (current is IAnonymousFunctionOperation or ILocalFunctionOperation)
            {
                break;
            }

            if (current.Parent is IBlockOperation block && HasBatchBinding(block, current, invocation.Instance))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasBatchBinding(IBlockOperation block, IOperation child, IOperation? command)
    {
        for (int i = block.Operations.IndexOf(child) - 1; i >= 0; i--)
        {
            var statement = block.Operations[i];
            if (statement is IExpressionStatementOperation { Operation: IAssignmentOperation assignment }
                && ReachingLocalValues.SameReceiver(assignment.Target, command))
            {
                return false;
            }

            if (statement is IExpressionStatementOperation or IVariableDeclarationGroupOperation
                && BindsArray(statement, command))
            {
                return true;
            }
        }

        return false;
    }

    private static bool BindsArray(IOperation statement, IOperation? command)
    {
        foreach (var operation in statement.Descendants())
        {
            if (operation is IInvocationOperation call && IsArrayBinding(call)
                && UsesParametersOf(call.Instance, command, 3))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsArrayBinding(IInvocationOperation call)
    {
        if (call.TargetMethod.ContainingType.Name == "PgParamBuilder")
        {
            return call.TargetMethod.Name.IndexOf("Array", StringComparison.Ordinal) >= 0;
        }

        if (!call.TargetMethod.Name.StartsWith("Add", StringComparison.Ordinal))
        {
            return false;
        }

        foreach (var node in call.Descendants())
        {
            if (node is IFieldReferenceOperation { Field: { Name: "Array", ContainingType.Name: "NpgsqlDbType" } })
            {
                return true;
            }
        }

        return false;
    }

    private static bool UsesParametersOf(IOperation? expression, IOperation? command, int hops)
    {
        var value = RoslynUnwrap.AllConversions(expression);
        while (value is IInvocationOperation { TargetMethod.ContainingType.Name: "PgParamBuilder" } builder)
        {
            value = builder.Instance ?? (builder.Arguments.Length > 0 ? builder.Arguments[0].Value : null);
        }

        if (value is IPropertyReferenceOperation { Property.Name: "Parameters" } parameters)
        {
            return ReachingLocalValues.SameReceiver(parameters.Instance, command);
        }

        if (hops == 0 || value is not ILocalReferenceOperation local)
        {
            return false;
        }

        var sources = ReachingLocalValues.At(local);
        return sources.Count == 1 && UsesParametersOf(sources[0], command, hops - 1);
    }

    private static bool IsInsideCatchClause(IOperation operation)
    {
        for (var current = operation.Parent; current is not null; current = current.Parent)
        {
            if (current is ICatchClauseOperation)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsColdRecoveryHelper(IMethodSymbol target) =>
        target.Name.StartsWith("Reclaim", StringComparison.Ordinal)
        || target.Name.StartsWith("TryReclaim", StringComparison.Ordinal)
        || target.Name.StartsWith("Undo", StringComparison.Ordinal);
}
