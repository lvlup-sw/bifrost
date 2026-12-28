// =============================================================================
// <copyright file="CanonicalJsonBufferChecker.Detach.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The detach clause of BFI022: <c>JsonElement.Clone()</c> on the root of a document that the same method parsed,
/// which allocates the pooled document and then a second copy of it.
/// </summary>
internal sealed partial class CanonicalJsonBufferChecker
{
    private void CheckClone(OperationAnalysisContext context, IInvocationOperation invocation)
    {
        if (!this.types.IsElement(invocation.TargetMethod.ContainingType) || !this.ClonesParsedRoot(invocation))
        {
            return;
        }

        this.Report(context, this.detachOwners, "JsonDocument.Parse(...).RootElement.Clone()", this.detachEntryPoint);
    }

    /// <summary>
    /// Tells whether the receiver of a clone is the root of a parsed document: <c>document.RootElement</c> itself, or
    /// a <c>JsonElement</c> local that the method assigns from one.
    /// </summary>
    private bool ClonesParsedRoot(IInvocationOperation invocation)
    {
        var receiver = RoslynUnwrap.AllConversions(invocation.Instance);
        if (receiver is not ILocalReferenceOperation element)
        {
            return this.IsParsedRoot(receiver, invocation);
        }

        foreach (var value in AssignedValues(element.Local, invocation))
        {
            if (this.IsParsedRoot(value, invocation))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsParsedRoot(IOperation? operation, IOperation site) =>
        RoslynUnwrap.AllConversions(operation) is IPropertyReferenceOperation { Property.Name: "RootElement" } root
        && this.types.IsDocument(root.Property.ContainingType)
        && this.IsParsed(root.Instance, site, MaxHops);

    /// <summary>
    /// Tells whether a document expression comes from a static factory of <c>JsonDocument</c> in this method: the
    /// call itself, awaited or not, either branch of a conditional, or a local that the method assigns from one. A
    /// parameter, a field and the result of any other call are documents that this method did not parse.
    /// </summary>
    private bool IsParsed(IOperation? operation, IOperation site, int hops) =>
        RoslynUnwrap.AllConversions(operation) switch
        {
            IInvocationOperation call => this.IsFactoryCall(call, site, hops),
            IAwaitOperation awaited => this.IsParsed(awaited.Operation, site, hops),
            IConditionalOperation choice => this.IsParsed(choice.WhenTrue, site, hops) || this.IsParsed(choice.WhenFalse, site, hops),
            ICoalesceOperation coalesce => this.IsParsed(coalesce.Value, site, hops) || this.IsParsed(coalesce.WhenNull, site, hops),
            ILocalReferenceOperation local => this.IsParsedLocal(local.Local, site, hops),
            _ => false,
        };

    private bool IsFactoryCall(IInvocationOperation call, IOperation site, int hops)
    {
        var method = call.TargetMethod;
        if (method.IsStatic)
        {
            return this.types.IsDocument(method.ContainingType);
        }

        return method.Name == "ConfigureAwait" && this.IsParsed(call.Instance, site, hops);
    }

    private bool IsParsedLocal(ILocalSymbol local, IOperation site, int hops)
    {
        if (hops == 0)
        {
            return false;
        }

        foreach (var value in AssignedValues(local, site))
        {
            if (this.IsParsed(value, site, hops - 1))
            {
                return true;
            }
        }

        return false;
    }
}
