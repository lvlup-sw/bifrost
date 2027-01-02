// =============================================================================
// <copyright file="VerificationCostRule.cs" company="Levelup Software">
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
/// BFI035 (U-24): enforces bounded verification cost across Rings 2 and 3:
/// (1) bans raw <c>CSharpCompilation.Create</c> and <c>CSharpCompilation.CreateScriptCompilation</c>
/// outside <c>Bifrost.Tests.Shared.InMemoryCompilationHost</c> and declared owners; and
/// (2) bans spawning nested <c>dotnet build</c>, <c>dotnet msbuild</c>, <c>dotnet pack</c>,
/// <c>dotnet publish</c>, <c>dotnet run</c>, or <c>dotnet test</c> subprocesses outside declared owners.
/// </summary>
internal static class VerificationCostRule
{
    private const string CompilationHostOwner = "Bifrost.Tests.Shared.InMemoryCompilationHost";

    private static readonly string[] ForbiddenDotnetSubcommands =
    [
        "build",
        "msbuild",
        "pack",
        "publish",
        "run",
        "test",
    ];

    /// <summary>Gets the string list names read from the rule scope (none for BFI035).</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Gets the setting names read from the rule scope (none for BFI035).</summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI035 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="repositoryRoot">Optional repository root for template payload filtering.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        RuleReporter reporter,
        string? repositoryRoot,
        List<string> problems)
    {
        _ = problems;
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var templatesPrefix = BuildTemplatesPrefix(repositoryRoot);

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, scope.EntryPoint, templatesPrefix, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckObjectCreation(context, (IObjectCreationOperation)context.Operation, owners, scope.EntryPoint, templatesPrefix, reporter),
            OperationKind.ObjectCreation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        string entryPoint,
        string? templatesPrefix,
        RuleReporter reporter)
    {
        if (IsTemplatePayload(invocation.Syntax.SyntaxTree, templatesPrefix)
            || IsAllowedOwner(context.ContainingSymbol, owners))
        {
            return;
        }

        var target = invocation.TargetMethod;
        var place = context.ContainingSymbol?.Name ?? "test";
        if (IsRawCompilationCreate(target))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.VerificationCost,
                invocation.Syntax.GetLocation(),
                target.ContainingType.Name + "." + target.Name,
                place,
                "InMemoryCompilationHost (" + entryPoint + ")");
            return;
        }

        if (FindNestedDotnetSubcommandInInvocation(invocation) is { } subcommand)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.VerificationCost,
                invocation.Syntax.GetLocation(),
                "dotnet " + subcommand,
                place,
                entryPoint);
        }
    }

    private static void CheckObjectCreation(
        OperationAnalysisContext context,
        IObjectCreationOperation creation,
        HashSet<string> owners,
        string entryPoint,
        string? templatesPrefix,
        RuleReporter reporter)
    {
        if (IsTemplatePayload(creation.Syntax.SyntaxTree, templatesPrefix)
            || IsAllowedOwner(context.ContainingSymbol, owners)
            || !IsProcessStartInfo(creation.Type))
        {
            return;
        }

        if (FindNestedDotnetSubcommandInStartInfo(creation) is { } subcommand)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.VerificationCost,
                creation.Syntax.GetLocation(),
                "dotnet " + subcommand,
                context.ContainingSymbol?.Name ?? "test",
                entryPoint);
        }
    }

    private static bool IsRawCompilationCreate(IMethodSymbol target) =>
        (target.Name == "Create" || target.Name == "CreateScriptCompilation")
        && target.ContainingType.Name == "CSharpCompilation"
        && target.ContainingType.ContainingNamespace?.ToDisplayString() == "Microsoft.CodeAnalysis.CSharp";

    private static bool IsProcessStartInfo(ITypeSymbol? type) =>
        type is INamedTypeSymbol named
        && named.Name == "ProcessStartInfo"
        && named.ContainingNamespace?.ToDisplayString() == "System.Diagnostics";

    private static bool IsAllowedOwner(ISymbol? symbol, HashSet<string> owners) =>
        TypeNames.EnclosingIn(symbol, owners) is not null
        || IsInsideCompilationHost(symbol);

    private static bool IsInsideCompilationHost(ISymbol? symbol)
    {
        for (var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType; type is not null; type = type.ContainingType)
        {
            if (TypeNames.FullName(type) == CompilationHostOwner)
            {
                return true;
            }
        }

        return false;
    }

    private static string? FindNestedDotnetSubcommandInInvocation(IInvocationOperation invocation)
    {
        var dotnetIndex = FindDotnetArgumentIndex(invocation.Arguments);
        if (dotnetIndex < 0)
        {
            return null;
        }

        for (var i = dotnetIndex + 1; i < invocation.Arguments.Length; i++)
        {
            if (ExtractForbiddenSubcommand(invocation.Arguments[i].Value) is { } subcommand)
            {
                return subcommand;
            }
        }

        return null;
    }

    private static int FindDotnetArgumentIndex(ImmutableArray<IArgumentOperation> arguments)
    {
        for (var i = 0; i < arguments.Length; i++)
        {
            if (IsDotnetExecutableOperation(arguments[i].Value))
            {
                return i;
            }
        }

        return -1;
    }

    private static string? FindNestedDotnetSubcommandInStartInfo(IObjectCreationOperation creation)
    {
        var hasDotnetFileName = creation.Arguments.Length > 0 && IsDotnetExecutableOperation(creation.Arguments[0].Value);
        if (!hasDotnetFileName && creation.Initializer is not null)
        {
            hasDotnetFileName = InitializerSetsDotnetFileName(creation.Initializer);
        }

        if (!hasDotnetFileName)
        {
            return null;
        }

        if (creation.Arguments.Length > 1 && ExtractForbiddenSubcommand(creation.Arguments[1].Value) is { } fromCtor)
        {
            return fromCtor;
        }

        return creation.Initializer is null ? null : FindForbiddenSubcommandInInitializer(creation.Initializer);
    }

    private static bool InitializerSetsDotnetFileName(IObjectOrCollectionInitializerOperation initializer)
    {
        foreach (var child in initializer.Initializers)
        {
            if (child is ISimpleAssignmentOperation assignment
                && assignment.Target is IPropertyReferenceOperation { Property.Name: "FileName" }
                && IsDotnetExecutableOperation(assignment.Value))
            {
                return true;
            }
        }

        return false;
    }

    private static string? FindForbiddenSubcommandInInitializer(IObjectOrCollectionInitializerOperation initializer)
    {
        foreach (var child in initializer.Initializers)
        {
            if (child is ISimpleAssignmentOperation assignment
                && assignment.Target is IPropertyReferenceOperation { Property.Name: "Arguments" }
                && ExtractForbiddenSubcommand(assignment.Value) is { } fromArgs)
            {
                return fromArgs;
            }

            if (child is ISimpleAssignmentOperation { Target: IPropertyReferenceOperation { Property.Name: "ArgumentList" }, Value: IObjectOrCollectionInitializerOperation listInit }
                && ExtractSubcommandFromCollection(listInit) is { } fromList)
            {
                return fromList;
            }

            if (child is IMemberInitializerOperation { InitializedMember: IPropertyReferenceOperation { Property.Name: "ArgumentList" }, Initializer: IObjectOrCollectionInitializerOperation memberListInit }
                && ExtractSubcommandFromCollection(memberListInit) is { } fromMemberList)
            {
                return fromMemberList;
            }
        }

        return null;
    }

    private static string? ExtractSubcommandFromCollection(IObjectOrCollectionInitializerOperation initializer)
    {
        foreach (var item in initializer.Initializers)
        {
            if (item is IInvocationOperation { Arguments.Length: > 0 } addCall)
            {
                return ExtractForbiddenSubcommand(addCall.Arguments[0].Value);
            }
        }

        return null;
    }

    private static bool IsDotnetExecutableOperation(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.BuiltInConversions(operation);
        if (unwrapped.ConstantValue is { HasValue: true, Value: string text })
        {
            return string.Equals(text, "dotnet", StringComparison.OrdinalIgnoreCase);
        }

        if (unwrapped is IInvocationOperation { TargetMethod.Name: "GetEnvironmentVariable", Arguments.Length: > 0 } envCall
            && envCall.Arguments[0].Value.ConstantValue is { HasValue: true, Value: string envName })
        {
            return string.Equals(envName, "DOTNET_HOST_PATH", StringComparison.OrdinalIgnoreCase);
        }

        return false;
    }

    private static string? ExtractForbiddenSubcommand(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.BuiltInConversions(operation);
        if (TryGetLeadingText(unwrapped) is { } leading)
        {
            return MatchForbiddenSubcommand(leading);
        }

        if (unwrapped is IArrayCreationOperation { Initializer.ElementValues.Length: > 0 } array)
        {
            return ExtractForbiddenSubcommand(array.Initializer.ElementValues[0]);
        }

        if (unwrapped is ICollectionExpressionOperation { Elements.Length: > 0 } collection)
        {
            return ExtractForbiddenSubcommand(collection.Elements[0]);
        }

        return null;
    }

    private static string? TryGetLeadingText(IOperation operation)
    {
        if (operation.ConstantValue is { HasValue: true, Value: string text })
        {
            return text;
        }

        if (operation is IInterpolatedStringOperation { Parts.Length: > 0 } interpolated
            && interpolated.Parts[0] is IInterpolatedStringTextOperation { Text.ConstantValue: { HasValue: true, Value: string prefix } })
        {
            return prefix;
        }

        if (operation is IBinaryOperation { OperatorKind: BinaryOperatorKind.Add } concat)
        {
            return TryGetLeadingText(RoslynUnwrap.BuiltInConversions(concat.LeftOperand));
        }

        return null;
    }

    private static string? MatchForbiddenSubcommand(string text)
    {
        var trimmed = text.TrimStart();
        if (trimmed.Length == 0)
        {
            return null;
        }

        var separator = trimmed.IndexOfAny([' ', '\t', '\r', '\n']);
        var token = separator < 0 ? trimmed : trimmed.Substring(0, separator);
        foreach (var forbidden in ForbiddenDotnetSubcommands)
        {
            if (string.Equals(token, forbidden, StringComparison.OrdinalIgnoreCase))
            {
                return forbidden;
            }
        }

        return null;
    }

    private static string? BuildTemplatesPrefix(string? repositoryRoot)
    {
        if (string.IsNullOrEmpty(repositoryRoot))
        {
            return null;
        }

        var normalized = ConventionConfiguration.Normalize(repositoryRoot!).TrimEnd('/');
        return normalized + "/templates/";
    }

    private static bool IsTemplatePayload(SyntaxTree tree, string? templatesPrefix)
    {
        var path = tree.FilePath;
        if (string.IsNullOrEmpty(path) || string.IsNullOrEmpty(templatesPrefix))
        {
            return false;
        }

        var normalized = ConventionConfiguration.Normalize(path);
        return normalized.StartsWith(templatesPrefix, StringComparison.OrdinalIgnoreCase);
    }
}
