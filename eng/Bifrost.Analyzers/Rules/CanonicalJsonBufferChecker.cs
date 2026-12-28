// =============================================================================
// <copyright file="CanonicalJsonBufferChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The checks of BFI022 for one compilation. An instance holds only immutable state, so the analyzer may call it from
/// several threads. This part holds the writer clause and the helpers that the three clauses share; the sort clause
/// and the detach clause are in their own parts.
/// </summary>
internal sealed partial class CanonicalJsonBufferChecker
{
    /// <summary>
    /// The number of locals that one check follows from a sorted or cloned expression back to its source. Each step
    /// walks the method body once, and the bound also ends a cycle of locals that assign each other.
    /// </summary>
    private const int MaxHops = 3;

    private readonly CanonicalJsonBufferTypes types;
    private readonly IAssemblySymbol assembly;
    private readonly RuleReporter reporter;
    private readonly HashSet<string> writerOwners;
    private readonly HashSet<string> sortOwners;
    private readonly HashSet<string> detachOwners;
    private readonly string writerEntryPoint;
    private readonly string sortEntryPoint;
    private readonly string detachEntryPoint;

    /// <summary>Initializes a new instance of the <see cref="CanonicalJsonBufferChecker"/> class.</summary>
    /// <param name="scope">The rule scope, which carries the owners and the replacement text of each clause.</param>
    /// <param name="types">The well-known types of the compilation.</param>
    /// <param name="assembly">The assembly under analysis, whose own types a thread-static field may hide a writer in.</param>
    /// <param name="reporter">The reporter.</param>
    public CanonicalJsonBufferChecker(RuleScope scope, CanonicalJsonBufferTypes types, IAssemblySymbol assembly, RuleReporter reporter)
    {
        this.types = types;
        this.assembly = assembly;
        this.reporter = reporter;
        this.writerOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.WriterOwners), StringComparer.Ordinal);
        this.sortOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.SortOwners), StringComparer.Ordinal);
        this.detachOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.DetachOwners), StringComparer.Ordinal);
        this.writerEntryPoint = scope.Setting(CanonicalJsonBufferRule.WriterEntryPoint) ?? scope.EntryPoint;
        this.sortEntryPoint = scope.Setting(CanonicalJsonBufferRule.SortEntryPoint) ?? scope.EntryPoint;
        this.detachEntryPoint = scope.Setting(CanonicalJsonBufferRule.DetachEntryPoint) ?? scope.EntryPoint;
    }

    /// <summary>Checks a declared field for a thread-affine writer cache.</summary>
    /// <param name="context">The symbol context of a field.</param>
    public void CheckField(SymbolAnalysisContext context) =>
        this.CheckThreadAffine(context, (IFieldSymbol)context.Symbol, context.Symbol);

    /// <summary>
    /// Checks the backing field of an auto-property. The compiler declares that field, so the analyzer never passes
    /// it to <see cref="CheckField"/>, and <c>[field: ThreadStatic]</c> would hide a writer cache from the rule.
    /// </summary>
    /// <param name="context">The symbol context of a property.</param>
    public void CheckProperty(SymbolAnalysisContext context)
    {
        var property = (IPropertySymbol)context.Symbol;
        if (!property.IsStatic && !this.types.IsThreadLocal(property.Type))
        {
            return;
        }

        foreach (var member in property.ContainingType.GetMembers())
        {
            if (member is not IFieldSymbol backing || !SymbolEqualityComparer.Default.Equals(backing.AssociatedSymbol, property))
            {
                continue;
            }

            this.CheckThreadAffine(context, backing, property);
            return;
        }
    }

    /// <summary>Checks an object creation for a direct writer and for a sorted collection built from object properties.</summary>
    /// <param name="context">The operation context of an object creation.</param>
    public void CheckCreation(OperationAnalysisContext context)
    {
        var creation = (IObjectCreationOperation)context.Operation;
        if (this.types.IsWriter(creation.Type))
        {
            this.Report(context, this.writerOwners, "new Utf8JsonWriter(...)", this.writerEntryPoint);
            return;
        }

        if (creation.Type is INamedTypeSymbol created
            && IsSortedCollection(created)
            && this.IsDerived(FirstArgument(creation.Arguments), creation, MaxHops))
        {
            this.Report(context, this.sortOwners, SortText("new " + created.Name), this.sortEntryPoint);
        }
    }

    /// <summary>Checks an invocation for a cloned document root, a sort and an insert into a sorted collection.</summary>
    /// <param name="context">The operation context of an invocation.</param>
    public void CheckInvocation(OperationAnalysisContext context)
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        if (method.Name == "Clone")
        {
            this.CheckClone(context, invocation);
            return;
        }

        if (IsSortName(method.Name))
        {
            this.CheckSort(context, invocation);
            return;
        }

        if (IsSortedCollection(method.ContainingType))
        {
            this.CheckSortedInsert(context, invocation);
        }
    }

    private static string Place(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return "this code";
        }

        return symbol.ContainingType is { } type ? TypeNames.FullName(type) + "." + symbol.Name : symbol.Name;
    }

    private static IOperation Root(IOperation operation)
    {
        var root = operation;
        while (root.Parent is { } parent)
        {
            root = parent;
        }

        return root;
    }

    private static IOperation? FirstArgument(System.Collections.Immutable.ImmutableArray<IArgumentOperation> arguments)
    {
        foreach (var argument in arguments)
        {
            if (argument.Parameter is { Ordinal: 0 })
            {
                return argument.Value;
            }
        }

        return null;
    }

    private static bool Refers(IOperation? operation, ISymbol target) =>
        RoslynUnwrap.AllConversions(operation) switch
        {
            ILocalReferenceOperation local => SymbolEqualityComparer.Default.Equals(local.Local, target),
            IParameterReferenceOperation parameter => SymbolEqualityComparer.Default.Equals(parameter.Parameter, target),
            IFieldReferenceOperation field => SymbolEqualityComparer.Default.Equals(field.Field, target),
            IDeclarationExpressionOperation declaration => Refers(declaration.Expression, target),
            _ => false,
        };

    /// <summary>
    /// Yields each value that the method body of <paramref name="site"/> assigns to <paramref name="target"/>: the
    /// initializer of its declaration, the right side of an assignment, and the call that fills it through an
    /// <c>out</c> argument.
    /// </summary>
    private static IEnumerable<IOperation> AssignedValues(ISymbol target, IOperation site)
    {
        foreach (var operation in Root(site).Descendants())
        {
            var value = AssignedValue(operation, target);
            if (value is null)
            {
                continue;
            }

            yield return value;
        }
    }

    private static IOperation? AssignedValue(IOperation operation, ISymbol target) =>
        operation switch
        {
            IVariableDeclaratorOperation declarator when SymbolEqualityComparer.Default.Equals(declarator.Symbol, target) => declarator.Initializer?.Value,
            ISimpleAssignmentOperation assignment when Refers(assignment.Target, target) => assignment.Value,
            IArgumentOperation { Parameter.RefKind: RefKind.Out } argument when Refers(argument.Value, target) => argument.Parent,
            _ => null,
        };

    private void CheckThreadAffine(SymbolAnalysisContext context, IFieldSymbol field, ISymbol declared)
    {
        var affinity = this.ThreadAffinity(field);
        if (affinity is null)
        {
            return;
        }

        var carried = this.types.CarriedWriter(field.Type, this.assembly);
        if (carried is null || TypeNames.EnclosingIn(declared, this.writerOwners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CanonicalJsonBuffer,
            RoslynSymbols.SourceLocationOrNone(declared),
            affinity + carried.WithNullableAnnotation(NullableAnnotation.None).ToDisplayString(),
            Place(declared),
            this.writerEntryPoint);
    }

    private string? ThreadAffinity(IFieldSymbol field)
    {
        if (field.IsStatic && this.types.HasThreadStatic(field))
        {
            return "[ThreadStatic] ";
        }

        return this.types.IsThreadLocal(field.Type) ? "ThreadLocal<T> of " : null;
    }

    private void Report(OperationAnalysisContext context, HashSet<string> owners, string symbol, string entryPoint)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CanonicalJsonBuffer,
            context.Operation.Syntax.GetLocation(),
            symbol,
            Place(context.ContainingSymbol),
            entryPoint);
    }
}
