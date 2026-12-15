// =============================================================================
// <copyright file="DurableBodyInvocationAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Analyzers;

/// <summary>
/// Reports <c>BF120</c> when user code directly invokes or creates a delegate to a
/// <c>[DurableBody]</c> workflow declaration method.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class DurableBodyInvocationAnalyzer : DiagnosticAnalyzer
{
    internal static readonly DiagnosticDescriptor DirectInvocationRule = new(
        "BF120",
        "Do not invoke a durable workflow body directly",
        "Do not call or reference durable workflow method '{0}' directly. Start the compiled workflow through a Bifrost client.",
        "Bifrost",
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(DirectInvocationRule);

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
            var marker = compilationContext.Compilation.GetTypeByMetadataName("Bifrost.Services.DurableBodyAttribute");
            if (marker is null)
            {
                return;
            }

            compilationContext.RegisterOperationAction(
                operationContext =>
                {
                    var invocation = (IInvocationOperation)operationContext.Operation;
                    if (HasDurableBodyAttribute(invocation.TargetMethod, marker))
                    {
                        operationContext.ReportDiagnostic(Diagnostic.Create(
                            DirectInvocationRule,
                            invocation.Syntax.GetLocation(),
                            invocation.TargetMethod.Name));
                    }
                },
                OperationKind.Invocation);

            compilationContext.RegisterOperationAction(
                operationContext =>
                {
                    var reference = (IMethodReferenceOperation)operationContext.Operation;
                    if (HasDurableBodyAttribute(reference.Method, marker))
                    {
                        operationContext.ReportDiagnostic(Diagnostic.Create(
                            DirectInvocationRule,
                            reference.Syntax.GetLocation(),
                            reference.Method.Name));
                    }
                },
                OperationKind.MethodReference);
        });
    }

    private static bool HasDurableBodyAttribute(IMethodSymbol method, INamedTypeSymbol marker)
    {
        foreach (var attribute in method.GetAttributes())
        {
            if (SymbolEqualityComparer.Default.Equals(attribute.AttributeClass, marker))
            {
                return true;
            }
        }

        return false;
    }
}
