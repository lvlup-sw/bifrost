// =============================================================================
// <copyright file="StorageIdentity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>Two member reads name the same storage only when their full receiver paths agree.</summary>
internal static class StorageIdentity
{
    /// <summary>Reads a local initializer in the semantic model of its use.</summary>
    /// <param name="local">The local whose original value is needed.</param>
    /// <param name="model">The semantic model for the use.</param>
    /// <param name="cancellationToken">Cancellation of the analysis.</param>
    /// <returns>The initializer without conversions, if available in this tree.</returns>
    internal static IOperation? InitializerOf(ILocalSymbol local, SemanticModel? model, CancellationToken cancellationToken)
    {
        if (model is null || !RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(local, cancellationToken, out var declarator))
        {
            return null;
        }

        if (declarator.Initializer is not { Value: var value } || declarator.SyntaxTree != model.SyntaxTree)
        {
            return null;
        }

        return RoslynUnwrap.AllConversions(model.GetOperation(value, cancellationToken));
    }

    /// <summary>Compares locals, parameters and member chains rooted in a stable receiver.</summary>
    /// <param name="left">The first access.</param>
    /// <param name="right">The second access.</param>
    /// <returns>Whether the paths match, including implicit and explicit references to this.</returns>
    internal static bool Matches(IOperation? left, IOperation? right) =>
        (RoslynUnwrap.AllConversions(left), RoslynUnwrap.AllConversions(right)) switch
        {
            (null, null) => true,
            (IInstanceReferenceOperation a, IInstanceReferenceOperation b) =>
                a.ReferenceKind == InstanceReferenceKind.ContainingTypeInstance && b.ReferenceKind == a.ReferenceKind,
            (ILocalReferenceOperation a, ILocalReferenceOperation b) => SymbolEqualityComparer.Default.Equals(a.Local, b.Local),
            (IParameterReferenceOperation a, IParameterReferenceOperation b) => SymbolEqualityComparer.Default.Equals(a.Parameter, b.Parameter),
            (IFieldReferenceOperation a, IFieldReferenceOperation b) =>
                SymbolEqualityComparer.Default.Equals(a.Field, b.Field) && Matches(a.Instance, b.Instance),
            (IPropertyReferenceOperation { Property.IsIndexer: false } a, IPropertyReferenceOperation { Property.IsIndexer: false } b) =>
                SymbolEqualityComparer.Default.Equals(a.Property, b.Property) && Matches(a.Instance, b.Instance),
            _ => false,
        };
}
