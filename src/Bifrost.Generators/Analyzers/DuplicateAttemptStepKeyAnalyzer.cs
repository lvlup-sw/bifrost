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
            SyntaxKind.GlobalStatement,
            SyntaxKind.VariableDeclarator,
            SyntaxKind.PropertyDeclaration);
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

            var globals = new List<SyntaxNode>();
            foreach (var member in unit.Members)
            {
                if (member is GlobalStatementSyntax)
                {
                    globals.Add(member);
                }
            }

            InspectNodes(globals, context);
            return;
        }

        if (context.Node is VariableDeclaratorSyntax declarator)
        {
            if (declarator.Initializer is null || declarator.Parent?.Parent is not FieldDeclarationSyntax)
            {
                return;
            }

            InspectNodes(new[] { (SyntaxNode)declarator.Initializer }, context);
            return;
        }

        if (context.Node is PropertyDeclarationSyntax property)
        {
            var roots = new List<SyntaxNode>();
            if (property.Initializer is not null)
            {
                roots.Add(property.Initializer);
            }

            if (property.ExpressionBody is not null)
            {
                roots.Add(property.ExpressionBody);
            }

            InspectNodes(roots, context);
            return;
        }

        InspectNodes(new[] { context.Node }, context);
    }

    private static void InspectNodes(IEnumerable<SyntaxNode> roots, SyntaxNodeAnalysisContext context)
    {
        Dictionary<string, HashSet<string>>? seenByOwner = null;

        foreach (var root in roots)
        {
            foreach (var node in root.DescendantNodes())
            {
                InspectInvocation(node, context, ref seenByOwner);
            }
        }
    }

    private static void InspectInvocation(
        SyntaxNode node,
        SyntaxNodeAnalysisContext context,
        ref Dictionary<string, HashSet<string>>? seenByOwner)
    {
        context.CancellationToken.ThrowIfCancellationRequested();
        if (node is not InvocationExpressionSyntax invocation ||
            invocation.ArgumentList.Arguments.Count == 0)
        {
            return;
        }

        if (!IsRunAsyncSyntax(invocation.Expression, out var receiverExpression))
        {
            return;
        }

        var symbolInfo = context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken);
        if (symbolInfo.Symbol is not IMethodSymbol method ||
            !string.Equals(method.Name, "RunAsync", StringComparison.Ordinal))
        {
            return;
        }

        var containingType = method.ReducedFrom is not null
            ? (method.ReducedFrom.Parameters.Length > 0 ? method.ReducedFrom.Parameters[0].Type : method.ContainingType)
            : method.ContainingType;
        if (!IsAttemptContextType(containingType))
        {
            return;
        }

        var stepKeyArg = FindStepKeyArgument(invocation, method);
        if (stepKeyArg is null)
        {
            return;
        }

        var constant = context.SemanticModel.GetConstantValue(stepKeyArg.Expression, context.CancellationToken);
        if (!constant.HasValue || constant.Value is not string stepKey || stepKey.Length == 0)
        {
            return;
        }

        string? ownerSymbol = ResolveContextOwnerKey(receiverExpression, context.SemanticModel, context.ContainingSymbol, context.CancellationToken);
        if (ownerSymbol is null)
        {
            return;
        }

        seenByOwner ??= new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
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

        var name = type.OriginalDefinition.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        return string.Equals(name, "global::Bifrost.Execution.JobAttemptContext", StringComparison.Ordinal) ||
            string.Equals(name, "global::Bifrost.Server.Sdk.HandlerAttemptContext", StringComparison.Ordinal);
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

    private static string? ResolveContextOwnerKey(
        ExpressionSyntax? receiver,
        SemanticModel semanticModel,
        ISymbol? fallbackSymbol,
        System.Threading.CancellationToken cancellationToken)
    {
        if (receiver is null)
        {
            return fallbackSymbol is null ? null : "this:" + fallbackSymbol.ToDisplayString();
        }

        var unwrapped = UnwrapReceiver(receiver);
        if (unwrapped is ThisExpressionSyntax)
        {
            return fallbackSymbol is null ? null : "this:" + fallbackSymbol.ToDisplayString();
        }

        var receiverSymbol = semanticModel.GetSymbolInfo(unwrapped, cancellationToken).Symbol;
        if (receiverSymbol is not (IParameterSymbol or ILocalSymbol or IFieldSymbol or IPropertySymbol))
        {
            return null;
        }

        var key = SymbolKeyOf(receiverSymbol);
        if (unwrapped is MemberAccessExpressionSyntax memberAccess &&
            receiverSymbol is IFieldSymbol { IsStatic: false } or IPropertySymbol { IsStatic: false })
        {
            var instanceKey = ResolveContextOwnerKey(memberAccess.Expression, semanticModel, fallbackSymbol, cancellationToken);
            return instanceKey is null ? null : instanceKey + "." + key;
        }

        return key;
    }

    private static string SymbolKeyOf(ISymbol symbol) =>
        symbol.Kind + ":" + symbol.ToDisplayString() + "@" +
        (symbol.Locations.Length > 0 ? symbol.Locations[0].SourceSpan.Start.ToString(System.Globalization.CultureInfo.InvariantCulture) : string.Empty);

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
