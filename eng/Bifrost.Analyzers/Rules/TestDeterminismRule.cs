// =============================================================================
// <copyright file="TestDeterminismRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI013 (U-16): Ring 2 test determinism, teardown, and assertion hygiene.
/// Bans (1) <c>Task.Delay</c>/<c>Thread.Sleep</c> without injected <c>TimeProvider</c> or
/// <c>[LockWaitTimingControl]</c>; (2) sync-over-async blocking via
/// <see cref="SyncOverAsyncChecker"/>; (3) raw <c>Enumerable.Zip</c>; and
/// (4) raw <c>CREATE DATABASE</c>/<c>CREATE ROLE</c>/<c>Process.Start</c>/<c>WebApplication.StartAsync</c>
/// outside <c>AsyncResourceStack</c>.
/// </summary>
internal static class TestDeterminismRule
{
    private const string LockWaitTimingControlAttribute = "Bifrost.Conventions.LockWaitTimingControlAttribute";

    /// <summary>Registers BFI013 for one test compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        string? repositoryRoot,
        List<string> problems)
    {
        _ = problems;
        var templatesPrefix = BuildTemplatesPrefix(repositoryRoot);
        var benchmarkOwners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        SyncOverAsyncChecker.Register(start, symbols, BfiCatalog.TestDeterminism, reporter);

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, symbols, scope.EntryPoint, templatesPrefix, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckLiteral(context, (ILiteralOperation)context.Operation, scope.EntryPoint, templatesPrefix, benchmarkOwners, reporter),
            OperationKind.Literal);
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

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        BfiSymbolCache symbols,
        string entryPoint,
        string? templatesPrefix,
        RuleReporter reporter)
    {
        if (IsTemplatePayload(invocation.Syntax.SyntaxTree, templatesPrefix))
        {
            return;
        }

        var target = invocation.TargetMethod;
        var place = context.ContainingSymbol?.Name ?? "test";

        if (target.Name == "Delay" && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Task))
        {
            if (IsTimingControlled(context.ContainingSymbol) || HasTimeProviderParameter(target, symbols))
            {
                return;
            }

            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "Task.Delay",
                place,
                "DeterministicLatch / ObserveUntilAsync or FakeTimeProvider (" + entryPoint + ")");
            return;
        }

        if (target.Name == "Sleep" && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Thread))
        {
            if (IsTimingControlled(context.ContainingSymbol))
            {
                return;
            }

            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "Thread.Sleep",
                place,
                "DeterministicLatch / FakeTimeProvider (" + entryPoint + ")");
            return;
        }

        if (target.Name == "Zip" && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Enumerable))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "Enumerable.Zip",
                place,
                "StrictSequenceAssert.Equal (" + entryPoint + ")");
            return;
        }

        if (target.Name == "Start"
            && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Process)
            && !IsInsideAsyncResourceStack(context.ContainingSymbol))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "Process.Start",
                place,
                "AsyncResourceStack.StartProcess (" + entryPoint + ")");
            return;
        }

        if (target.Name == "StartAsync"
            && target.ContainingType.Name == "WebApplication"
            && !IsInsideAsyncResourceStack(context.ContainingSymbol))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "WebApplication.StartAsync",
                place,
                "AsyncResourceStack (" + entryPoint + ")");
            return;
        }

        if (target.Name == "StopAsync"
            && IsWebApplicationStop(invocation)
            && !IsInsideAsyncResourceStack(context.ContainingSymbol))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                invocation.Syntax.GetLocation(),
                "WebApplication.StopAsync",
                place,
                "AsyncResourceStack.StopWebApplicationAsync (" + entryPoint + ")");
        }
    }

    private static bool IsWebApplicationStop(IInvocationOperation invocation)
    {
        var target = invocation.TargetMethod;
        if (target.ContainingType.Name == "WebApplication")
        {
            return true;
        }

        var receiver = invocation.Instance;
        if (receiver is null && target.IsExtensionMethod && invocation.Arguments.Length > 0)
        {
            receiver = invocation.Arguments[0].Value;
        }

        return receiver is not null && IsWebApplicationReceiver(receiver);
    }

    private static bool IsWebApplicationReceiver(IOperation receiver)
    {
        var unwrapped = Bifrost.Analyzers.Shared.RoslynUnwrap.AllConversions(receiver);
        return unwrapped?.Type?.Name == "WebApplication";
    }

    private static void CheckLiteral(
        OperationAnalysisContext context,
        ILiteralOperation literal,
        string entryPoint,
        string? templatesPrefix,
        HashSet<string> benchmarkOwners,
        RuleReporter reporter)
    {
        if (literal.ConstantValue is not { HasValue: true, Value: string text }
            || IsInsideAsyncResourceStack(context.ContainingSymbol)
            || IsTemplatePayload(literal.Syntax.SyntaxTree, templatesPrefix))
        {
            return;
        }

        if (text.IndexOf("CREATE DATABASE", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                literal.Syntax.GetLocation(),
                "CREATE DATABASE",
                context.ContainingSymbol?.Name ?? "test",
                "AsyncResourceStack (" + entryPoint + ")");
            return;
        }

        if (text.IndexOf("CREATE ROLE", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                literal.Syntax.GetLocation(),
                "CREATE ROLE",
                context.ContainingSymbol?.Name ?? "test",
                "AsyncResourceStack (" + entryPoint + ")");
            return;
        }

        if (TypeNames.EnclosingIn(context.ContainingSymbol, benchmarkOwners) is null
            && text.IndexOf("pg_stat_database", StringComparison.OrdinalIgnoreCase) >= 0
            && text.IndexOf("xact_commit", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                literal.Syntax.GetLocation(),
                "pg_stat_database.xact_commit",
                context.ContainingSymbol?.Name ?? "test",
                "ExchangeCounter / RunScopedExchangeCounter (" + entryPoint + ")");
            return;
        }

        if (text.IndexOf("pg_wal_lsn_diff", StringComparison.OrdinalIgnoreCase) >= 0
            && IsTestMethodWithoutNotInParallel(context.ContainingSymbol))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.TestDeterminism,
                literal.Syntax.GetLocation(),
                "pg_wal_lsn_diff without [NotInParallel]",
                context.ContainingSymbol?.Name ?? "test",
                "[NotInParallel] to isolate cluster-wide WAL measurement (" + entryPoint + ")");
        }
    }

    private static bool IsTestMethodWithoutNotInParallel(ISymbol? symbol)
    {
        if (symbol is not IMethodSymbol method || !HasAttributeShortName(method, "TestAttribute"))
        {
            return false;
        }

        if (HasAttributeShortName(method, "NotInParallelAttribute"))
        {
            return false;
        }

        for (var type = method.ContainingType; type is not null; type = type.ContainingType)
        {
            if (HasAttributeShortName(type, "NotInParallelAttribute"))
            {
                return false;
            }
        }

        return true;
    }

    private static bool HasAttributeShortName(ISymbol symbol, string attributeName)
    {
        foreach (var attribute in symbol.GetAttributes())
        {
            if (attribute.AttributeClass?.Name == attributeName)
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasTimeProviderParameter(IMethodSymbol method, BfiSymbolCache symbols) =>
        method.Parameters.Any(p => BfiSymbolCache.IsOriginal(p.Type, symbols.TimeProvider) || p.Type.Name == "TimeProvider");

    private static bool IsTimingControlled(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return false;
        }

        if (TypeNames.Attribute(symbol, LockWaitTimingControlAttribute) is not null)
        {
            return true;
        }

        for (var type = symbol as INamedTypeSymbol ?? symbol.ContainingType; type is not null; type = type.ContainingType)
        {
            if (TypeNames.Attribute(type, LockWaitTimingControlAttribute) is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsInsideAsyncResourceStack(ISymbol? symbol)
    {
        for (var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType; type is not null; type = type.ContainingType)
        {
            if (type.Name == "AsyncResourceStack")
            {
                return true;
            }
        }

        return false;
    }
}
