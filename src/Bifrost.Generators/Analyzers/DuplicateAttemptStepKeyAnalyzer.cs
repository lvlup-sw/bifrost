// =============================================================================
// <copyright file="DuplicateAttemptStepKeyAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Threading;
using Bifrost.Analyzers.Shared;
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
        context.RegisterCompilationStartAction(static compilationContext =>
        {
            var jobAttemptContextType = ResolveAssemblyType(
                compilationContext.Compilation,
                "Bifrost.Execution.JobAttemptContext",
                "Bifrost");
            var handlerAttemptContextType = ResolveAssemblyType(
                compilationContext.Compilation,
                "Bifrost.Server.Sdk.HandlerAttemptContext",
                "Bifrost.Server.Sdk");
            if (jobAttemptContextType is null && handlerAttemptContextType is null)
            {
                return;
            }

            compilationContext.RegisterSyntaxNodeAction(
                syntaxContext => AnalyzeExecutableRoot(syntaxContext, jobAttemptContextType, handlerAttemptContextType),
                SyntaxKind.MethodDeclaration,
                SyntaxKind.ConstructorDeclaration,
                SyntaxKind.OperatorDeclaration,
                SyntaxKind.ConversionOperatorDeclaration,
                SyntaxKind.GetAccessorDeclaration,
                SyntaxKind.SetAccessorDeclaration,
                SyntaxKind.InitAccessorDeclaration,
                SyntaxKind.AddAccessorDeclaration,
                SyntaxKind.RemoveAccessorDeclaration,
                SyntaxKind.GlobalStatement,
                SyntaxKind.VariableDeclarator,
                SyntaxKind.PropertyDeclaration,
                SyntaxKind.IndexerDeclaration);
        });
    }

    private static void AnalyzeExecutableRoot(
        SyntaxNodeAnalysisContext context,
        INamedTypeSymbol? jobAttemptContextType,
        INamedTypeSymbol? handlerAttemptContextType)
    {
        if (context.Node is GlobalStatementSyntax &&
            context.Node.Parent is CompilationUnitSyntax unit)
        {
            AnalyzeGlobalStatements(unit, context, jobAttemptContextType, handlerAttemptContextType);
            return;
        }

        if (context.Node is VariableDeclaratorSyntax declarator)
        {
            if (declarator.Initializer is null || declarator.Parent?.Parent is not FieldDeclarationSyntax)
            {
                return;
            }

            InspectNodes(new[] { (SyntaxNode)declarator.Initializer }, context, jobAttemptContextType, handlerAttemptContextType);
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

            if (roots.Count > 0)
            {
                InspectNodes(roots, context, jobAttemptContextType, handlerAttemptContextType);
            }

            return;
        }

        if (context.Node is IndexerDeclarationSyntax indexer)
        {
            if (indexer.ExpressionBody is not null)
            {
                InspectNodes(new[] { (SyntaxNode)indexer.ExpressionBody }, context, jobAttemptContextType, handlerAttemptContextType);
            }

            return;
        }

        InspectNodes(new[] { context.Node }, context, jobAttemptContextType, handlerAttemptContextType);
    }

    private static void AnalyzeGlobalStatements(
        CompilationUnitSyntax unit,
        SyntaxNodeAnalysisContext context,
        INamedTypeSymbol? jobAttemptContextType,
        INamedTypeSymbol? handlerAttemptContextType)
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

        InspectNodes(globals, context, jobAttemptContextType, handlerAttemptContextType);
    }

    private static void InspectNodes(
        IEnumerable<SyntaxNode> roots,
        SyntaxNodeAnalysisContext context,
        INamedTypeSymbol? jobAttemptContextType,
        INamedTypeSymbol? handlerAttemptContextType)
    {
        Dictionary<string, HashSet<string>>? seenByOwner = null;

        foreach (var root in roots)
        {
            foreach (var node in root.DescendantNodes())
            {
                InspectInvocation(node, context, jobAttemptContextType, handlerAttemptContextType, ref seenByOwner);
            }
        }
    }

    private static void InspectInvocation(
        SyntaxNode node,
        SyntaxNodeAnalysisContext context,
        INamedTypeSymbol? jobAttemptContextType,
        INamedTypeSymbol? handlerAttemptContextType,
        ref Dictionary<string, HashSet<string>>? seenByOwner)
    {
        context.CancellationToken.ThrowIfCancellationRequested();
        if (node is not InvocationExpressionSyntax invocation ||
            invocation.ArgumentList.Arguments.Count == 0)
        {
            return;
        }

        if (!IsRunAsyncSyntax(invocation, out var receiverExpression))
        {
            return;
        }

        var symbolInfo = context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken);
        if (symbolInfo.Symbol is not IMethodSymbol method ||
            !string.Equals(method.Name, "RunAsync", StringComparison.Ordinal))
        {
            return;
        }

        var containingType = ResolveInvocationContainingType(method);
        if (!IsAttemptContextType(containingType, jobAttemptContextType, handlerAttemptContextType))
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

        if (keys.Add(stepKey))
        {
            return;
        }

        string containerDisplay = ResolveDisplayContainerName(stepKeyArg, context.ContainingSymbol);
        context.ReportDiagnostic(Diagnostic.Create(
            WorkflowDiagnostics.DuplicateAttemptStepKey,
            stepKeyArg.Expression.GetLocation(),
            containerDisplay,
            stepKey));
    }

    private static ITypeSymbol? ResolveInvocationContainingType(IMethodSymbol method)
    {
        if (method.ReducedFrom is not { } reduced)
        {
            return method.ContainingType;
        }

        return reduced.Parameters.Length > 0 ? reduced.Parameters[0].Type : method.ContainingType;
    }

    private static bool IsRunAsyncSyntax(InvocationExpressionSyntax invocation, out ExpressionSyntax? receiver)
    {
        var expression = invocation.Expression;
        if (expression is MemberAccessExpressionSyntax memberAccess &&
            string.Equals(memberAccess.Name.Identifier.ValueText, "RunAsync", StringComparison.Ordinal))
        {
            receiver = memberAccess.Expression;
            return true;
        }

        if (expression is MemberBindingExpressionSyntax memberBinding &&
            string.Equals(memberBinding.Name.Identifier.ValueText, "RunAsync", StringComparison.Ordinal) &&
            invocation.Parent is ConditionalAccessExpressionSyntax conditionalAccess)
        {
            receiver = conditionalAccess.Expression;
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

    private static INamedTypeSymbol? ResolveAssemblyType(
        Compilation compilation,
        string metadataName,
        string expectedAssemblyName)
    {
        foreach (var candidate in compilation.GetTypesByMetadataName(metadataName))
        {
            if (string.Equals(candidate.ContainingAssembly?.Name, expectedAssemblyName, StringComparison.Ordinal))
            {
                return candidate;
            }
        }

        return null;
    }

    private static bool IsAttemptContextType(
        ITypeSymbol? type,
        INamedTypeSymbol? jobAttemptContextType,
        INamedTypeSymbol? handlerAttemptContextType)
    {
        if (type is null)
        {
            return false;
        }

        var definition = type.OriginalDefinition;
        return (jobAttemptContextType is not null && SymbolEqualityComparer.Default.Equals(definition, jobAttemptContextType)) ||
            (handlerAttemptContextType is not null && SymbolEqualityComparer.Default.Equals(definition, handlerAttemptContextType));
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
        CancellationToken cancellationToken)
    {
        if (receiver is null)
        {
            return fallbackSymbol is null ? null : "this:" + SymbolKeyOf(fallbackSymbol.ContainingType ?? fallbackSymbol);
        }

        var unwrapped = UnwrapReceiver(receiver);
        if (unwrapped is ThisExpressionSyntax)
        {
            return fallbackSymbol is null ? null : "this:" + SymbolKeyOf(fallbackSymbol.ContainingType ?? fallbackSymbol);
        }

        var receiverSymbol = semanticModel.GetSymbolInfo(unwrapped, cancellationToken).Symbol;
        if (receiverSymbol is not (IParameterSymbol or ILocalSymbol or IFieldSymbol or IPropertySymbol))
        {
            return null;
        }

        if (receiverSymbol is IPropertySymbol { IsIndexer: true })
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

    private static string SymbolKeyOf(ISymbol symbol)
    {
        var location = RoslynSymbols.SourceLocationOrNone(symbol);
        var offset = location != Location.None
            ? location.SourceSpan.Start.ToString(CultureInfo.InvariantCulture)
            : string.Empty;
        return symbol.Kind + ":" + symbol.ToDisplayString() + "@" + offset;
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
