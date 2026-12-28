// =============================================================================
// <copyright file="DeclarationInterpreter.Fragments.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Collections;
using Bifrost.Generators.Conventions;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    // A shallow acyclic list of spreads can still double the preceding fragment at every level.
    // Charge each visited body (including nested spreads) before allocating its flattened items.
    private const int MaxFragmentEntries = 4096;
    private readonly Dictionary<INamedTypeSymbol, int> expandedEntries = new(SymbolEqualityComparer.Default);

    private sealed record FragmentTrace(IPropertySymbol Property, Location Use, FragmentTrace? Parent);

    private sealed record FlowElement(IOperation Operation, FragmentTrace? Trace, string? Scope);

    private static DeclarationException FragmentError(Location at, string message, Location? related) =>
        new(new("BF116", "fragment", message) { Source = Source(at) }, at) { RelatedLocation = related };

    private static Location? SourceLocationOrNull(ISymbol? symbol) =>
        RoslynSymbols.SourceLocationOrNone(symbol) is { } location && location != Location.None
            ? location
            : null;

    /// <summary>A dispatch may route failures to an item declared after the normal terminal.</summary>
    private static void CheckTerminalTails(ServiceFlowContext ctx, string entry)
    {
        if (ctx.Tails.Count == 0)
        {
            return;
        }

        var nodes = ctx.Nodes.ToDictionary(node => node.Key, StringComparer.Ordinal);
        using var pending = BoundedGraphWalk<string>.Create(StringComparer.Ordinal);
        pending.TryEnqueue(entry);
        while (pending.TryPopDfs(out var key))
        {
            if (!nodes.TryGetValue(key, out var node))
            {
                continue;
            }

            foreach (var edge in node.Edges)
            {
                if (edge.Target is not { } target)
                {
                    continue;
                }

                pending.TryEnqueue(target);
            }
        }

        foreach (var tail in ctx.Tails)
        {
            if (!pending.HasVisited(tail.Key))
            {
                throw FragmentError(tail.Use, "Unreachable item after Finish or Emit. Move the terminal or declare an explicit route.", tail.Terminal);
            }
        }
    }

    private void RecordOccurrence(ServiceFlowContext ctx, string key, Location location)
    {
        if (ctx.Occurrences.TryGetValue(key, out var previous))
        {
            throw FragmentError(ctx.Fragment?.Use ?? location,
                $"Duplicate workflow key '{key}'. Specify a distinct key or expand repeated items with Scope.", previous);
        }

        ctx.Occurrences.Add(key, location);
    }

    private string LowerServiceSequence(ImmutableArray<IOperation> items, string? continuation, ServiceFlowContext ctx)
    {
        var parent = ctx.Fragment;
        var elements = new List<FlowElement>();
        this.ExpandFragments(items, ctx, parent, null, elements);
        var keys = new string[elements.Count];
        for (var i = 0; i < elements.Count; i++)
        {
            var element = elements[i];
            var value = UnwrapServiceConversion(element.Operation);
            var key = this.ResolveServiceItemEntryKey(value, ctx);
            if (element.Scope is { } scope)
            {
                key = ApplyElementScope(element, value, scope, key);
            }

            keys[i] = key;
            if (i > 0 && UnwrapServiceConversion(elements[i - 1].Operation) is { Type: { } type } previous &&
                this.HasServiceType(type, "WorkflowTerminalTarget`1"))
            {
                ctx.Tails.Add((key, element.Trace?.Use ?? element.Operation.Syntax.GetLocation(), previous.Syntax.GetLocation()));
            }
        }

        using var restore = new FragmentScope(ctx, parent);
        try
        {
            for (var i = 0; i < elements.Count; i++)
            {
                var element = elements[i];
                ctx.Fragment = element.Trace;
                var next = i + 1 < keys.Length ? keys[i + 1] : continuation;
                this.LowerServiceItem(element.Operation, next, ctx, element.Scope is null ? null : keys[i]);
            }
        }
        catch (DeclarationException error) when (ctx.Fragment is not null)
        {
            error.RelatedLocation ??= ctx.Fragment.Use;
            throw;
        }

        return keys[0];
    }

    [ResourcePrimitive]
    private readonly struct FragmentScope(ServiceFlowContext context, FragmentTrace? parent) : IDisposable
    {
        public void Dispose() => context.Fragment = parent;
    }

    private static string ApplyElementScope(FlowElement element, IOperation value, string scope, string key)
    {
        if (value is not IInvocationOperation { TargetMethod.Name: "Step" or "Delay" or "Call" or "Dispatch" } call ||
            call.Arguments.Any(static a => a.Parameter?.Name is "ifFailed" or "ifCancelled" or "ifSuperseded" or "ifReviewRequired" &&
                a.ArgumentKind != ArgumentKind.DefaultValue && !IsServiceArgAbsent(a.Value)))
        {
            throw FragmentError(element.Trace?.Use ?? element.Operation.Syntax.GetLocation(), "Scope requires linear Step, Delay, Call or Dispatch items without redirects.", value.Syntax.GetLocation());
        }

        var scopedKey = scope + ":" + key;
        if (scopedKey.Length > 128)
        {
            throw FragmentError(element.Trace?.Use ?? element.Operation.Syntax.GetLocation(), "Shorten the scope or item key to fit 128 characters.", value.Syntax.GetLocation());
        }

        return scopedKey;
    }

    private void ExpandFragments(ImmutableArray<IOperation> items, ServiceFlowContext ctx, FragmentTrace? trace,
        string? scope, List<FlowElement> output)
    {
        foreach (var item in items)
        {
            if (item is not ISpreadOperation spread)
            {
                output.Add(new(item, trace, scope));
                continue;
            }

            var value = UnwrapServiceConversion(spread.Operand);
            var use = spread.Syntax.GetLocation();
            var prefix = scope;
            if (value is IInvocationOperation { TargetMethod.Name: "Scope" } call &&
                AuthoringSymbols.Is(call.TargetMethod.ContainingType, ctx.WorkflowType.BaseType))
            {
                var name = this.Value<string>(this.RequiredServiceArg(call, "scope"));
                PortableScope(name, use);
                prefix = scope is null ? name : scope + ":" + name;
                value = UnwrapServiceConversion(this.RequiredServiceArg(call, "fragment"));
            }

            if (!TryGetWorkflowProperty(value, ctx.WorkflowType, out var property) ||
                !this.HasServiceType(property.Type, "WorkflowPlan`1"))
            {
                throw FragmentError(use, "Spread a get-only WorkflowPlan property declared on this workflow. Runtime enumeration is not portable.",
                    SourceLocationOrNull(trace?.Property));
            }

            var propertyLocation = SourceLocationOrNull(property);
            var depth = 0;
            for (var ancestor = trace; ancestor is not null; ancestor = ancestor.Parent)
            {
                if (AuthoringSymbols.Is(ancestor.Property, property) || ++depth > 128)
                {
                    throw FragmentError(use, "Remove the recursive or excessively nested fragment spread.", propertyLocation);
                }
            }

            try
            {
                var nested = this.ServicePlanElements(this.ServicePropertyOperation(property, allowStatic: true));
                if (nested.Length == 0)
                {
                    throw FragmentError(use, "Remove the empty fragment spread.", propertyLocation);
                }

                this.ChargeFragment(ctx.WorkflowType, nested.Length, use, propertyLocation);
                this.ExpandFragments(nested, ctx, new(property, use, trace), prefix, output);
            }
            catch (DeclarationException error)
            {
                error.RelatedLocation ??= use;
                throw;
            }
        }
    }

    private void ChargeFragment(INamedTypeSymbol workflow, int length, Location use, Location? propertyLocation)
    {
        this.expandedEntries.TryGetValue(workflow, out var count);
        if (length > MaxFragmentEntries - count)
        {
            throw FragmentError(use,
                $"Fragment expansion exceeds {MaxFragmentEntries} entries per workflow, including nested spreads. Reduce repeated spreads.",
                propertyLocation);
        }

        this.expandedEntries[workflow] = count + length;
    }

    private static void PortableScope(string name, Location use)
    {
        try
        {
            ServiceModel.PortableIdentity.RequireIdentifier(name);
        }
        catch (ArgumentException error)
        {
            throw FragmentError(use, error.Message, null);
        }
    }
}
