// =============================================================================
// <copyright file="DuplicateAttemptStepKeyAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Generators.Diagnostics;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Generators.Analyzers;

/// <summary>
/// Reports <see cref="WorkflowDiagnostics.DuplicateAttemptStepKey"/> when a handler invokes
/// <c>JobAttemptContext.RunAsync</c> or <c>HandlerAttemptContext.RunAsync</c> more than once
/// with the same compile-time constant <c>stepKey</c> on the same attempt context.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class DuplicateAttemptStepKeyAnalyzer : DiagnosticAnalyzer
{
    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(WorkflowDiagnostics.DuplicateAttemptStepKey);

    /// <inheritdoc/>
    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(
            AnalyzeExecutableRoot,
            SyntaxKind.MethodDeclaration,
            SyntaxKind.ConstructorDeclaration,
            SyntaxKind.GlobalStatement);
    }

    private static void AnalyzeExecutableRoot(SyntaxNodeAnalysisContext context)
    {
        if (context.Node is GlobalStatementSyntax &&
            context.Node.Parent is CompilationUnitSyntax unit)
        {
            SyntaxNode? firstGlobal = null;
            foreach (var member in unit.Members)
            {
                if (member is GlobalStatementSyntax)
                {
                    firstGlobal = member;
                    break;
                }
            }

            if (!ReferenceEquals(firstGlobal, context.Node))
            {
                return;
            }

            InspectNode(unit, context);
            return;
        }

        InspectNode(context.Node, context);
    }

    private static void InspectNode(SyntaxNode root, SyntaxNodeAnalysisContext context)
    {
        Dictionary<ISymbol, HashSet<string>>? seenByOwner = null;

        foreach (var node in root.DescendantNodes())
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            if (node is not InvocationExpressionSyntax invocation ||
                invocation.ArgumentList.Arguments.Count == 0)
            {
                continue;
            }

            if (!IsRunAsyncSyntax(invocation.Expression, out var receiverExpression))
            {
                continue;
            }

            var symbolInfo = context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken);
            if (symbolInfo.Symbol is not IMethodSymbol method ||
                !string.Equals(method.Name, "RunAsync", StringComparison.Ordinal))
            {
                continue;
            }

            var containingType = method.ReducedFrom is not null
                ? (method.ReducedFrom.Parameters.Length > 0 ? method.ReducedFrom.Parameters[0].Type : method.ContainingType)
                : method.ContainingType;
            if (!IsAttemptContextType(containingType))
            {
                continue;
            }

            var stepKeyArg = FindStepKeyArgument(invocation, method);
            if (stepKeyArg is null)
            {
                continue;
            }

            var constant = context.SemanticModel.GetConstantValue(stepKeyArg.Expression, context.CancellationToken);
            if (!constant.HasValue || constant.Value is not string stepKey || stepKey.Length == 0)
            {
                continue;
            }

            ISymbol? ownerSymbol = ResolveContextOwnerSymbol(receiverExpression, context.SemanticModel, context.ContainingSymbol, context.CancellationToken);
            if (ownerSymbol is null)
            {
                continue;
            }

            seenByOwner ??= new Dictionary<ISymbol, HashSet<string>>(SymbolEqualityComparer.Default);
            if (!seenByOwner.TryGetValue(ownerSymbol, out var keys))
            {
                keys = new HashSet<string>(StringComparer.Ordinal);
                seenByOwner[ownerSymbol] = keys;
            }

            if (!keys.Add(stepKey))
            {
                string containerDisplay = ResolveDisplayContainerName(stepKeyArg, context.ContainingSymbol);
                context.ReportDiagnostic(Diagnostic.Create(
                    WorkflowDiagnostics.DuplicateAttemptStepKey,
                    stepKeyArg.Expression.GetLocation(),
                    containerDisplay,
                    stepKey));
            }
        }
    }

    private static bool IsRunAsyncSyntax(ExpressionSyntax expression, out ExpressionSyntax? receiver)
    {
        if (expression is MemberAccessExpressionSyntax memberAccess &&
            string.Equals(memberAccess.Name.Identifier.ValueText, "RunAsync", StringComparison.Ordinal))
        {
            receiver = memberAccess.Expression;
            return true;
        }

        if (expression is SimpleNameSyntax simpleName &&
            string.Equals(simpleName.Identifier.ValueText, "RunAsync", StringComparison.Ordinal))
        {
            receiver = null;
            return true;
        }

        receiver = null;
        return false;
    }

    private static bool IsAttemptContextType(ITypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        if (string.Equals(type.Name, "JobAttemptContext", StringComparison.Ordinal) ||
            string.Equals(type.Name, "HandlerAttemptContext", StringComparison.Ordinal))
        {
            return true;
        }

        return false;
    }

    private static ArgumentSyntax? FindStepKeyArgument(InvocationExpressionSyntax invocation, IMethodSymbol method)
    {
        var args = invocation.ArgumentList.Arguments;
        for (int i = 0; i < args.Count; i++)
        {
            var arg = args[i];
            if (arg.NameColon is not null)
            {
                if (string.Equals(arg.NameColon.Name.Identifier.ValueText, "stepKey", StringComparison.Ordinal))
                {
                    return arg;
                }

                continue;
            }

            if (i < method.Parameters.Length &&
                string.Equals(method.Parameters[i].Name, "stepKey", StringComparison.Ordinal))
            {
                return arg;
            }
        }

        return args[0].NameColon is null ? args[0] : null;
    }

    private static ISymbol? ResolveContextOwnerSymbol(
        ExpressionSyntax? receiver,
        SemanticModel semanticModel,
        ISymbol? fallbackSymbol,
        System.Threading.CancellationToken cancellationToken)
    {
        if (receiver is not null)
        {
            var unwrapped = UnwrapReceiver(receiver);
            var receiverSymbol = semanticModel.GetSymbolInfo(unwrapped, cancellationToken).Symbol;
            if (receiverSymbol is IParameterSymbol or ILocalSymbol or IFieldSymbol or IPropertySymbol)
            {
                return receiverSymbol;
            }
        }

        return fallbackSymbol;
    }

    private static ExpressionSyntax UnwrapReceiver(ExpressionSyntax expression)
    {
        while (true)
        {
            if (expression is ParenthesizedExpressionSyntax paren)
            {
                expression = paren.Expression;
            }
            else if (expression is PostfixUnaryExpressionSyntax postfix &&
                     postfix.IsKind(SyntaxKind.SuppressNullableWarningExpression))
            {
                expression = postfix.Operand;
            }
            else
            {
                return expression;
            }
        }
    }

    private static string ResolveDisplayContainerName(SyntaxNode node, ISymbol? containingSymbol)
    {
        for (SyntaxNode? cur = node.Parent; cur is not null; cur = cur.Parent)
        {
            switch (cur)
            {
                case LocalFunctionStatementSyntax localFn:
                    return localFn.Identifier.ValueText;
                case MethodDeclarationSyntax methodDecl:
                    return methodDecl.Identifier.ValueText;
                case AnonymousFunctionExpressionSyntax:
                    return containingSymbol is not null ? containingSymbol.Name + " (handler lambda)" : "handler lambda";
            }
        }

        return containingSymbol?.Name ?? "handler";
    }
}
