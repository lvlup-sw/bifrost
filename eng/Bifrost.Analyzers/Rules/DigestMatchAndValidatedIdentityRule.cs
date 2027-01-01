// =============================================================================
// <copyright file="DigestMatchAndValidatedIdentityRule.cs" company="Levelup Software">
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
/// BFI031 (U-22): enforces zero-allocation digest matching and validated identity preservation:
/// (1) bans equality comparisons over <c>CanonicalJsonDigest.ComputeHex</c> or
/// <c>CanonicalGraphJson.ComputeDigest</c> (require <c>CanonicalJsonDigest.MatchesHex</c> or
/// <c>Manifest.HasContractScopedDigest</c>); and
/// (2) bans re-validating members of already-validated identity types (<c>WorkflowRunIdentity</c>,
/// <c>VersionedKey</c>, <c>OperationKey</c>) through <c>PortableIdentity.RequireIdentifier</c>
/// or <c>new OperationKey(string)</c>.
/// </summary>
internal static class DigestMatchAndValidatedIdentityRule
{
    private static readonly HashSet<string> ValidatedIdentityTypes = new(StringComparer.Ordinal)
    {
        "Bifrost.Services.WorkflowRunIdentity",
        "Bifrost.Execution.WorkflowRunIdentity",
        "Bifrost.Services.VersionedKey",
        "Bifrost.Services.OperationKey",
        "Bifrost.Services.Schema",
    };

    /// <summary>Gets the string list names read from the rule scope (none for BFI031).</summary>
    public static ImmutableArray<string> ListNames => ImmutableArray<string>.Empty;

    /// <summary>Gets the setting names read from the rule scope (none for BFI031).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI031 for one compilation.</summary>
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
        var checks = new Checks(owners, reporter);
        start.RegisterOperationAction(checks.CheckBinary, OperationKind.Binary);
        start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checks.CheckObjectCreation, OperationKind.ObjectCreation);
    }

    private sealed class Checks(HashSet<string> owners, RuleReporter reporter)
    {
        private readonly HashSet<string> owners = owners;
        private readonly RuleReporter reporter = reporter;

        public void CheckBinary(OperationAnalysisContext context)
        {
            var binary = (IBinaryOperation)context.Operation;
            if (binary.OperatorKind is not (BinaryOperatorKind.Equals or BinaryOperatorKind.NotEquals)
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var computed = FindDigestComputation(binary.LeftOperand, binary) ?? FindDigestComputation(binary.RightOperand, binary);
            if (computed is null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DigestMatchAndValidatedIdentity,
                binary.Syntax.GetLocation(),
                "equality comparison over " + computed,
                Place(context.ContainingSymbol),
                "CanonicalJsonDigest.MatchesHex or Manifest.HasContractScopedDigest");
        }

        public void CheckInvocation(OperationAnalysisContext context)
        {
            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var invocation = (IInvocationOperation)context.Operation;
            var method = invocation.TargetMethod;
            if (method.Name == "Equals" && IsDigestEqualityInvocation(invocation, out var computed))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.DigestMatchAndValidatedIdentity,
                    invocation.Syntax.GetLocation(),
                    "string equality over " + computed,
                    Place(context.ContainingSymbol),
                    "CanonicalJsonDigest.MatchesHex or Manifest.HasContractScopedDigest");
                return;
            }

            if (method.Name == "RequireIdentifier"
                && method.ContainingType is { Name: "PortableIdentity" }
                && invocation.Arguments.Length == 1
                && IsValidatedIdentityMember(invocation.Arguments[0].Value, out var memberLabel))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.DigestMatchAndValidatedIdentity,
                    invocation.Syntax.GetLocation(),
                    "PortableIdentity.RequireIdentifier(" + memberLabel + ")",
                    Place(context.ContainingSymbol),
                    "the already-validated identity member directly");
            }
        }

        public void CheckObjectCreation(OperationAnalysisContext context)
        {
            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var creation = (IObjectCreationOperation)context.Operation;
            if (creation.Type is not INamedTypeSymbol created
                || TypeNames.FullName(created) != "Bifrost.Services.OperationKey"
                || creation.Arguments.Length != 1
                || !IsValidatedIdentityMember(creation.Arguments[0].Value, out var memberLabel))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DigestMatchAndValidatedIdentity,
                creation.Syntax.GetLocation(),
                "new OperationKey(" + memberLabel + ")",
                Place(context.ContainingSymbol),
                "the already-validated identity member or OperationKey.FromValidated directly");
        }
    }

    private static bool IsDigestEqualityInvocation(IInvocationOperation invocation, out string? computed)
    {
        computed = null;
        if (invocation.Instance is not null)
        {
            computed = FindDigestComputation(invocation.Instance, invocation);
        }

        foreach (var arg in invocation.Arguments)
        {
            computed ??= FindDigestComputation(arg.Value, invocation);
        }

        return computed is not null;
    }

    private static string? FindDigestComputation(IOperation? operation, IOperation anchor)
    {
        var unwrapped = RoslynUnwrap.AllConversions(operation);
        if (unwrapped is IInvocationOperation call)
        {
            return FormatDigestCall(call.TargetMethod);
        }

        if (unwrapped is not ILocalReferenceOperation localRef)
        {
            return null;
        }

        return FindLocalDigestComputation(FindRoot(anchor), localRef.Local);
    }

    private static string? FindLocalDigestComputation(IOperation root, ILocalSymbol local)
    {
        foreach (var node in root.Descendants())
        {
            if (node is IVariableDeclaratorOperation declarator
                && SymbolEqualityComparer.Default.Equals(declarator.Symbol, local)
                && RoslynUnwrap.AllConversions(declarator.Initializer?.Value) is IInvocationOperation initCall
                && FormatDigestCall(initCall.TargetMethod) is { } initLabel)
            {
                return initLabel;
            }

            if (node is ISimpleAssignmentOperation assignment
                && assignment.Target is ILocalReferenceOperation target
                && SymbolEqualityComparer.Default.Equals(target.Local, local)
                && RoslynUnwrap.AllConversions(assignment.Value) is IInvocationOperation assignCall
                && FormatDigestCall(assignCall.TargetMethod) is { } assignLabel)
            {
                return assignLabel;
            }
        }

        return null;
    }

    private static string? FormatDigestCall(IMethodSymbol method)
    {
        if (method.Name == "ComputeHex" && method.ContainingType is { Name: "CanonicalJsonDigest" })
        {
            return "CanonicalJsonDigest.ComputeHex";
        }

        if (method.Name == "ComputeDigest" && method.ContainingType is { Name: "CanonicalGraphJson" })
        {
            return "CanonicalGraphJson.ComputeDigest";
        }

        return null;
    }

    private static bool IsValidatedIdentityMember(IOperation? operation, out string memberLabel)
    {
        memberLabel = string.Empty;
        var unwrapped = RoslynUnwrap.AllConversions(operation);
        if (unwrapped is IPropertyReferenceOperation prop
            && prop.Property.ContainingType is { } propOwner
            && ValidatedIdentityTypes.Contains(TypeNames.FullName(propOwner)))
        {
            memberLabel = propOwner.Name + "." + prop.Property.Name;
            return true;
        }

        if (unwrapped is not IFieldReferenceOperation field
            || field.Field.ContainingType is not { } fieldOwner
            || !ValidatedIdentityTypes.Contains(TypeNames.FullName(fieldOwner)))
        {
            return false;
        }

        memberLabel = fieldOwner.Name + "." + field.Field.Name;
        return true;
    }

    private static IOperation FindRoot(IOperation operation)
    {
        var current = operation;
        while (current.Parent is { } parent)
        {
            current = parent;
        }

        return current;
    }

    private static string Place(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return "this code";
        }

        return symbol.ContainingType is { } type ? TypeNames.FullName(type) + "." + symbol.Name : symbol.Name;
    }
}
