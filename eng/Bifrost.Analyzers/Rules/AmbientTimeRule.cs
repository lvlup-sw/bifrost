// =============================================================================
// <copyright file="AmbientTimeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI005 (U-16): designated deterministic code reads ambient time or entropy. The
/// deterministic types and the forbidden symbols (for example <c>System.DateTime.UtcNow</c>,
/// <c>System.Guid.NewGuid</c>, <c>System.Random</c>, <c>System.Diagnostics.Stopwatch</c>,
/// <c>System.TimeProvider.System</c> and <c>System.Environment.TickCount</c>) both come from
/// the scope file. A lambda, local function or nested type inside a designated type is
/// part of it, and a method group such as <c>Guid.NewGuid</c> passed as a delegate counts.
/// </summary>
internal static class AmbientTimeRule
{
    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var deterministic = new HashSet<string>(scope.Deterministic, StringComparer.Ordinal);
        if (deterministic.Count == 0)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no deterministic types");
            return;
        }

        bool anyLocalDeterministic = false;
        foreach (var name in scope.Deterministic)
        {
            if (!start.Compilation.GetTypesByMetadataName(name).IsEmpty)
            {
                anyLocalDeterministic = true;
            }
            else if (!TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names deterministic type '" + name + "', which does not resolve in this project");
            }
        }

        if (scope.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no ambient symbols");
            return;
        }

        var patternBuilder = ImmutableArray.CreateBuilder<SymbolPattern>(scope.Symbols.Length);
        foreach (var symbolText in scope.Symbols)
        {
            var resolved = SymbolPattern.Resolve(start.Compilation, symbolText);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names ambient symbol '" + symbolText + "', which does not resolve in this project");
            }
            else
            {
                patternBuilder.Add(resolved);
            }
        }

        var patterns = patternBuilder.ToImmutable();
        start.RegisterOperationAction(
            context => CheckWakeDeadlinePadding(context, (IInvocationOperation)context.Operation, reporter),
            OperationKind.Invocation);
        if (patterns.IsEmpty)
        {
            return;
        }

        _ = anyLocalDeterministic;
        start.RegisterOperationAction(
            context => Check(context, ((IInvocationOperation)context.Operation).TargetMethod, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => Check(context, ((IMethodReferenceOperation)context.Operation).Method, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.MethodReference);
        start.RegisterOperationAction(
            context => Check(context, ((IObjectCreationOperation)context.Operation).Constructor, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.ObjectCreation);
        start.RegisterOperationAction(
            context => Check(context, ((IPropertyReferenceOperation)context.Operation).Property, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.PropertyReference);
        start.RegisterOperationAction(
            context => Check(context, ((IFieldReferenceOperation)context.Operation).Field, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.FieldReference);
    }

    private static void CheckWakeDeadlinePadding(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        RuleReporter reporter)
    {
        if (!IsWakeTimerCall(invocation.TargetMethod.Name) || IsInsideWakeHorizonPolicy(context.ContainingSymbol))
        {
            return;
        }

        foreach (var argument in invocation.Arguments)
        {
            if (!HasWakeDeadlinePadding(argument.Value, invocation))
            {
                continue;
            }

            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.AmbientTime,
                argument.Syntax.GetLocation(),
                "positive TimeSpan wake padding",
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                "Bifrost.Concurrency.WakeHorizonPolicy.ExactTarget");
            return;
        }
    }

    private static bool HasWakeDeadlinePadding(IOperation? value, IInvocationOperation invocation)
    {
        if (value is null)
        {
            return false;
        }

        if (ContainsPositiveTimeSpanPadding(value))
        {
            return true;
        }

        if (Shared.RoslynUnwrap.BuiltInConversions(value) is not ILocalReferenceOperation localRef)
        {
            return false;
        }

        var root = FindRootOperation(invocation);
        var writes = new List<(int SpanStart, bool HasPadding, bool Unconditional)>();
        CollectReachingLocalWrites(root, localRef.Local, invocation, writes);
        writes.Sort(static (left, right) => left.SpanStart.CompareTo(right.SpanStart));
        bool paddedReaches = false;
        foreach (var write in writes)
        {
            paddedReaches = write.Unconditional
                ? write.HasPadding
                : paddedReaches || write.HasPadding;
        }

        return paddedReaches;
    }

    private static IOperation FindRootOperation(IOperation operation)
    {
        var current = operation;
        while (current.Parent is not null)
        {
            current = current.Parent;
        }

        return current;
    }

    private static void CollectReachingLocalWrites(
        IOperation operation,
        ILocalSymbol targetLocal,
        IOperation invocation,
        List<(int SpanStart, bool HasPadding, bool Unconditional)> writes)
    {
        int callSpanStart = invocation.Syntax.SpanStart;
        int spanStart = operation.Syntax.SpanStart;
        if (operation is IVariableDeclaratorOperation declarator
            && spanStart < callSpanStart
            && SymbolEqualityComparer.Default.Equals(declarator.Symbol, targetLocal))
        {
            writes.Add((
                spanStart,
                ContainsPositiveTimeSpanPadding(declarator.Initializer?.Value),
                IsUnconditionalRelativeToCall(declarator, invocation)));
        }
        else if (operation is ISimpleAssignmentOperation assignment
            && spanStart < callSpanStart
            && assignment.Target is ILocalReferenceOperation targetRef
            && SymbolEqualityComparer.Default.Equals(targetRef.Local, targetLocal))
        {
            writes.Add((
                spanStart,
                ContainsPositiveTimeSpanPadding(assignment.Value),
                IsUnconditionalRelativeToCall(assignment, invocation)));
        }

        foreach (var child in operation.ChildOperations)
        {
            CollectReachingLocalWrites(child, targetLocal, invocation, writes);
        }
    }

    private static bool IsUnconditionalRelativeToCall(IOperation write, IOperation invocation)
    {
        var callAncestors = new HashSet<IOperation>();
        for (var current = invocation; current is not null; current = current.Parent)
        {
            callAncestors.Add(current);
        }

        for (var current = write.Parent; current is not null && !callAncestors.Contains(current); current = current.Parent)
        {
            if (IsConditionalOrBranchOperation(current))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsConditionalOrBranchOperation(IOperation operation) =>
        operation is IConditionalOperation
            or ISwitchOperation
            or ISwitchCaseOperation
            or ILoopOperation
            or ICatchClauseOperation
            or IAnonymousFunctionOperation
            or ILocalFunctionOperation;

    private static bool IsWakeTimerCall(string methodName) =>
        methodName.IndexOf("ArmLocalWakeTimer", StringComparison.Ordinal) >= 0
        || methodName.IndexOf("ArmWakeTimer", StringComparison.Ordinal) >= 0;

    private static bool IsInsideWakeHorizonPolicy(ISymbol? symbol)
    {
        for (var current = symbol; current is not null; current = current.ContainingSymbol)
        {
            if (current is INamedTypeSymbol type && type.Name == "WakeHorizonPolicy")
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsPositiveTimeSpanPadding(IOperation? operation)
    {
        if (operation is null)
        {
            return false;
        }

        if (operation is IBinaryOperation { OperatorKind: BinaryOperatorKind.Add } add
            && (IsPositiveTimeSpanFactory(add.RightOperand) || IsPositiveTimeSpanFactory(add.LeftOperand)))
        {
            return true;
        }

        if (operation is IInvocationOperation { TargetMethod: { Name: "Add" or "AddMilliseconds" or "AddSeconds" or "AddMinutes" or "AddHours" or "AddDays" or "AddTicks" } method } call
            && method.ContainingType.Name == "DateTimeOffset"
            && call.Arguments.Length == 1
            && (IsPositiveTimeSpanFactory(call.Arguments[0].Value) || IsPositiveNumericLiteral(call.Arguments[0].Value)))
        {
            return true;
        }

        foreach (var child in operation.ChildOperations)
        {
            if (ContainsPositiveTimeSpanPadding(child))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsPositiveTimeSpanFactory(IOperation operation)
    {
        var unwrapped = Shared.RoslynUnwrap.BuiltInConversions(operation);
        if (unwrapped is not IInvocationOperation call
            || call.TargetMethod.ContainingType.Name != "TimeSpan"
            || call.TargetMethod.Name is not ("FromMilliseconds" or "FromSeconds" or "FromMinutes" or "FromHours" or "FromDays" or "FromTicks" or "FromMicroseconds")
            || call.Arguments.Length != 1)
        {
            return false;
        }

        return IsPositiveNumericLiteral(call.Arguments[0].Value);
    }

    private static bool IsPositiveNumericLiteral(IOperation operation)
    {
        var unwrapped = Shared.RoslynUnwrap.BuiltInConversions(operation);
        return unwrapped.ConstantValue is { HasValue: true, Value: not null } constant
            && constant.Value switch
            {
                int i => i > 0,
                long l => l > 0,
                double d => d > 0,
                float f => f > 0,
                _ => false,
            };
    }

    private static void Check(
        OperationAnalysisContext context,
        ISymbol? used,
        HashSet<string> deterministic,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint,
        RuleReporter reporter)
    {
        if (used is null)
        {
            return;
        }

        var pattern = patterns.FirstOrDefault(candidate => candidate.Matches(used));
        var owner = pattern is null ? null : FindDeterministicOwner(context.ContainingSymbol, deterministic);
        if (pattern is null || owner is null)
        {
            return;
        }

        reporter.Report(context.ReportDiagnostic, BfiCatalog.AmbientTime, context.Operation.Syntax.GetLocation(), pattern.Text, TypeNames.FullName(owner), entryPoint);
    }

    private static INamedTypeSymbol? FindDeterministicOwner(ISymbol? symbol, HashSet<string> deterministic)
    {
        var configured = TypeNames.EnclosingIn(symbol, deterministic);
        if (configured is not null)
        {
            return configured;
        }

        for (var current = symbol is INamedTypeSymbol named ? named : symbol?.ContainingType; current is not null; current = current.ContainingType)
        {
            if (IsAutoDeterministicType(current))
            {
                return current;
            }
        }

        return null;
    }

    private static bool IsAutoDeterministicType(INamedTypeSymbol type)
    {
        if (TypeNames.Attribute(type, "Bifrost.Conventions.CanonicalTransitionAttribute") is not null)
        {
            return true;
        }

        foreach (var iface in type.AllInterfaces)
        {
            var fullName = TypeNames.FullName(iface);
            if (fullName is "Bifrost.Abstractions.IWorkflowBudget" or "Bifrost.Abstractions.IResourceBudget")
            {
                return true;
            }
        }

        return false;
    }
}
