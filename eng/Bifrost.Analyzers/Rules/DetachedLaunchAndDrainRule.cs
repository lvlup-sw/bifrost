// =============================================================================
// <copyright file="DetachedLaunchAndDrainRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI008 (U-18): bans (1) detached <c>Task.Run</c>, fire-and-forget task discards, <c>Timer</c>,
/// and <c>PeriodicTimer</c> outside registered lifecycle owners; (2) discard-only <c>_ = ex;</c>
/// catch blocks without structured logging or <c>[ExpectedTransientException]</c>; and
/// (3) sync-over-async blocking via <see cref="SyncOverAsyncChecker"/> across Rings 1 and 3.
/// </summary>
internal static class DetachedLaunchAndDrainRule
{
    private const string ExpectedTransientAttribute = "Bifrost.Conventions.ExpectedTransientExceptionAttribute";
    private const string WakePaddingOwnersList = "wakePaddingOwners";

    /// <summary>The named scope lists that BFI008 reads from <c>scopes.json</c>.</summary>
    public static readonly ImmutableArray<string> ListNames = ImmutableArray.Create(WakePaddingOwnersList);

    /// <summary>Registers BFI008 for one compilation.</summary>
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
        List<string> problems)
    {
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        ValidateOwners(start.Compilation, scope, scope.Owners, "lifecycle owner", problems);
        var wakePaddingOwners = new HashSet<string>(scope.List(WakePaddingOwnersList), StringComparer.Ordinal);
        ValidateOwners(start.Compilation, scope, scope.List(WakePaddingOwnersList), "wake-padding owner", problems);

        SyncOverAsyncChecker.Register(start, symbols, BfiCatalog.DetachedLaunch, reporter);
        start.RegisterOperationAction(
            context => CheckWakePadding(context, (IBinaryOperation)context.Operation, wakePaddingOwners, symbols, reporter),
            OperationKind.Binary);

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, wakePaddingOwners, symbols, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckCreation(context, (IObjectCreationOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.ObjectCreation);
        start.RegisterOperationAction(
            context => CheckDiscardAssignment(context, (ISimpleAssignmentOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.SimpleAssignment);
        start.RegisterSyntaxNodeAction(
            context => CheckCatchClause(context, (CatchClauseSyntax)context.Node, owners, scope.EntryPoint, reporter),
            SyntaxKind.CatchClause);
    }

    private static void ValidateOwners(
        Compilation compilation,
        RuleScope scope,
        IReadOnlyList<string> ownerNames,
        string label,
        List<string> problems)
    {
        foreach (var owner in ownerNames)
        {
            if (compilation.GetTypesByMetadataName(owner).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(compilation, scope, owner))
            {
                problems.Add("rule '" + scope.Id + "' names " + label + " '" + owner + "', which does not resolve in this project");
            }
        }
    }

    /// <summary>
    /// Timer ownership permits scheduling, but a durable deadline must pass through unchanged.
    /// Distinguish moving a timestamp from computing a relative timeout from a clock.
    /// </summary>
    private static void CheckWakePadding(
        OperationAnalysisContext context,
        IBinaryOperation binary,
        HashSet<string> wakePaddingOwners,
        BfiSymbolCache symbols,
        RuleReporter reporter)
    {
        if (binary.OperatorKind == BinaryOperatorKind.Add &&
            IsHorizon(binary.LeftOperand, symbols) && PositiveOffset(binary.RightOperand, symbols))
        {
            ReportWakePadding(context, wakePaddingOwners, reporter);
        }
    }

    private static bool IsHorizon(IOperation value, BfiSymbolCache symbols)
    {
        value = RoslynUnwrap.AllConversions(value) ?? value;
        if (value.Type?.SpecialType != SpecialType.System_DateTime && !BfiSymbolCache.IsOriginal(value.Type, symbols.DateTimeOffset))
        {
            return false;
        }

        string name = value switch
        {
            ILocalReferenceOperation local => local.Local.Name,
            IParameterReferenceOperation parameter => parameter.Parameter.Name,
            IMemberReferenceOperation member => member.Member.Name,
            IInvocationOperation invocation => invocation.TargetMethod.Name,
            _ => string.Empty,
        };
        return name.IndexOf("wake", StringComparison.OrdinalIgnoreCase) >= 0 ||
            name.IndexOf("deadline", StringComparison.OrdinalIgnoreCase) >= 0 ||
            name.IndexOf("dueAt", StringComparison.OrdinalIgnoreCase) >= 0 ||
            name.Equals("due", StringComparison.OrdinalIgnoreCase);
    }

    private static bool PositiveOffset(IOperation value, BfiSymbolCache symbols)
    {
        if (RoslynUnwrap.AllConversions(value) is not IInvocationOperation factory
            || !factory.TargetMethod.Name.StartsWith("From", StringComparison.Ordinal)
            || !BfiSymbolCache.IsOriginal(factory.TargetMethod.ContainingType, symbols.TimeSpan)
            || factory.Arguments.Length == 0)
        {
            return false;
        }

        if (factory.Arguments.Length == 1)
        {
            return PositiveConstant(factory.Arguments[0].Value);
        }

        decimal totalTicks = 0m;
        foreach (var argument in factory.Arguments)
        {
            if (!TryReadConstantDecimal(argument.Value, out decimal component)
                || !TryScaleTimeSpanComponent(argument.Parameter?.Name, component, out decimal ticks))
            {
                return false;
            }

            totalTicks += ticks;
        }

        return totalTicks > 0m;
    }

    private static bool TryReadConstantDecimal(IOperation value, out decimal result)
    {
        var constant = (RoslynUnwrap.AllConversions(value) ?? value).ConstantValue;
        if (!constant.HasValue)
        {
            result = 0m;
            return false;
        }

        switch (constant.Value)
        {
            case int i:
                result = i;
                return true;
            case long l:
                result = l;
                return true;
            case double d when !double.IsNaN(d) && !double.IsInfinity(d) && Math.Abs(d) <= 1e27d:
                result = (decimal)d;
                return true;
            case float f when !float.IsNaN(f) && !float.IsInfinity(f) && Math.Abs(f) <= 1e27f:
                result = (decimal)f;
                return true;
            default:
                result = 0m;
                return false;
        }
    }

    private static bool TryScaleTimeSpanComponent(string? parameterName, decimal value, out decimal ticks)
    {
        switch (parameterName)
        {
            case "days":
                ticks = value * 864_000_000_000m;
                return true;
            case "hours":
                ticks = value * 36_000_000_000m;
                return true;
            case "minutes":
                ticks = value * 600_000_000m;
                return true;
            case "seconds":
                ticks = value * 10_000_000m;
                return true;
            case "milliseconds":
                ticks = value * 10_000m;
                return true;
            case "microseconds":
                ticks = value * 10m;
                return true;
            default:
                ticks = 0m;
                return false;
        }
    }

    private static bool PositiveConstant(IOperation value) =>
        (RoslynUnwrap.AllConversions(value) ?? value).ConstantValue is { HasValue: true, Value: > 0 or > 0L or > 0d or > 0f };

    private static void ReportWakePadding(
        OperationAnalysisContext context,
        HashSet<string> wakePaddingOwners,
        RuleReporter reporter)
    {
        var owner = context.ContainingSymbol.ContainingType;
        if (owner is null || wakePaddingOwners.Contains(TypeNames.FullName(owner)))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.DetachedLaunch,
            context.Operation.Syntax.GetLocation(),
            "positive wake padding",
            owner.Name,
            "WakeHorizonPolicy.AfterSweep");
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        HashSet<string> wakePaddingOwners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (invocation.Instance is { } timestamp && invocation.Arguments.Length == 1 &&
            invocation.TargetMethod.Name.StartsWith("Add", StringComparison.Ordinal) &&
            IsHorizon(timestamp, symbols) &&
            (PositiveOffset(invocation.Arguments[0].Value, symbols) || PositiveConstant(invocation.Arguments[0].Value)))
        {
            ReportWakePadding(context, wakePaddingOwners, reporter);
        }

        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        var target = invocation.TargetMethod;
        if (target.Name == "Run" && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Task))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DetachedLaunch,
                invocation.Syntax.GetLocation(),
                "Task.Run",
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
        }
    }

    private static void CheckCreation(
        OperationAnalysisContext context,
        IObjectCreationOperation creation,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        if (BfiSymbolCache.IsOriginal(creation.Type, symbols.Timer)
            || BfiSymbolCache.IsOriginal(creation.Type, symbols.PeriodicTimer))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DetachedLaunch,
                creation.Syntax.GetLocation(),
                "new " + creation.Type!.Name,
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
        }
    }

    private static void CheckDiscardAssignment(
        OperationAnalysisContext context,
        ISimpleAssignmentOperation assignment,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (assignment.Target is not IDiscardOperation || TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        if (symbols.IsTask(assignment.Value.Type))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DetachedLaunch,
                assignment.Syntax.GetLocation(),
                "_ = <Task>",
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
        }
    }

    private static void CheckCatchClause(
        SyntaxNodeAnalysisContext context,
        CatchClauseSyntax catchClause,
        HashSet<string> owners,
        string entryPoint,
        RuleReporter reporter)
    {
        if (catchClause.Block is null || catchClause.Declaration is null)
        {
            return;
        }

        if (context.ContainingSymbol is { } enclosing
            && (TypeNames.Attribute(enclosing, ExpectedTransientAttribute) is not null
                || (enclosing.ContainingType is { } t && TypeNames.Attribute(t, ExpectedTransientAttribute) is not null)))
        {
            return;
        }

        var statements = catchClause.Block.Statements;
        if (statements.Count != 1)
        {
            return;
        }

        if (statements[0] is ExpressionStatementSyntax
            {
                Expression: AssignmentExpressionSyntax
                {
                    Left: IdentifierNameSyntax { Identifier.ValueText: "_" },
                    Right: IdentifierNameSyntax rhs,
                },
            }
            && string.Equals(rhs.Identifier.ValueText, catchClause.Declaration.Identifier.ValueText, StringComparison.Ordinal))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.DetachedLaunch,
                statements[0].GetLocation(),
                "_ = " + rhs.Identifier.ValueText + ";",
                context.ContainingSymbol?.ContainingType?.Name ?? "catch block",
                "structured ILogger warning with operation id or [ExpectedTransientException] (" + entryPoint + ")");
        }
    }
}
