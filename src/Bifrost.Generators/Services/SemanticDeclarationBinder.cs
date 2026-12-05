// =============================================================================
// <copyright file="SemanticDeclarationBinder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Strategos.Generators.Polyfills;
using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Strategos.Generators.Services;

/// <summary>Converts marked C# declarations into the shared portable service model.</summary>
internal static class SemanticDeclarationBinder
{
    /// <summary>Binds a marked static declaration without invoking any user code or loading its assembly.</summary>
    public static ServiceCompilation Compile(
        Compilation compilation,
        IMethodSymbol declaration,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules = null,
        IEnumerable<IAssemblySymbol>? allowedBindingAssemblies = null,
        CancellationToken cancellationToken = default,
        Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>>? handleTypes = null)
    {
        ThrowHelper.ThrowIfNull(compilation, nameof(compilation));
        ThrowHelper.ThrowIfNull(declaration, nameof(declaration));
        var attribute = GetAuthoringType(compilation, "Strategos.Services.ServiceAttribute");
        var builder = GetAuthoringType(compilation, "Strategos.Services.ServiceBuilder");
        var attributes = declaration.GetAttributes().Concat(declaration.ContainingType.GetAttributes())
            .Where(candidate => Is(candidate.AttributeClass, attribute)).ToArray();
        if (attributes.Length != 1 || attributes[0].ConstructorArguments.Length != 1 ||
            attributes[0].ConstructorArguments[0].Value is not string key ||
            !declaration.IsStatic || !declaration.ReturnsVoid || declaration.IsGenericMethod ||
            declaration.Parameters.Length != 1 || !Is(declaration.Parameters[0].Type, builder) ||
            declaration.DeclaringSyntaxReferences.Length != 1 ||
            declaration.DeclaringSyntaxReferences[0].GetSyntax(cancellationToken) is not MethodDeclarationSyntax method)
        {
            return new(null, [new("BF002", declaration.Name, "Declare one marked static void method with one ServiceBuilder parameter.")]);
        }

        var semantic = compilation.GetSemanticModel(method.SyntaxTree);
        var methodLocation = method.Identifier.GetLocation();
        if (semantic.GetDiagnostics(method.Span, cancellationToken).FirstOrDefault(
                diagnostic => diagnostic.Severity == DiagnosticSeverity.Error) is { } syntaxError)
        {
            var diagnostic = new CompilerDiagnostic("BF002", "declaration", "The C# declaration must compile before it can be bound.")
            {
                Source = DeclarationInterpreter.Source(syntaxError.Location),
            };
            return new(null, [diagnostic]);
        }

        var body = semantic.GetOperation(method, cancellationToken) as IMethodBodyOperation;
        if (body is null || (body.BlockBody ?? body.ExpressionBody) is not { } root)
        {
            return new(null, [new("BF002", declaration.Name, "The declaration requires a supported C# body.")]);
        }

        var binder = new DeclarationInterpreter(compilation, allowedBindingAssemblies, cancellationToken);
        try
        {
            var service = new ServiceBuilder(key);
            binder.Declare(root, declaration.Parameters[0], service);
            var result = ServiceCompiler.Compile(service.Build(), modules);
            if (result.IsSuccess && handleTypes is not null)
            {
                foreach (var entry in binder.HandleTypes)
                {
                    handleTypes.Add(entry.Key, entry.Value);
                }
            }

            return result.IsSuccess ? result : result with
            {
                Diagnostics = [.. result.Diagnostics.Select(diagnostic => diagnostic with
                {
                    Source = DeclarationInterpreter.Source(binder.Locate(diagnostic.Path) ?? methodLocation),
                })],
            };
        }
        catch (DeclarationException error)
        {
            return new(null, [error.Diagnostic]);
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            var diagnostic = new CompilerDiagnostic("BF103", "declaration", "The declaration supplies an invalid portable argument.")
            {
                Source = DeclarationInterpreter.Source(binder.LastInvocation ?? methodLocation),
            };
            return new(null, [diagnostic]);
        }
    }

    internal static INamedTypeSymbol? GetAuthoringType(Compilation compilation, string metadataName) =>
        compilation.SourceModule.ReferencedAssemblySymbols
            .Where(assembly => StringComparer.Ordinal.Equals(assembly.Identity.Name, "Strategos"))
            .Select(assembly => assembly.GetTypeByMetadataName(metadataName))
            .FirstOrDefault(symbol => symbol is not null);

    internal static bool Is(ISymbol? actual, ISymbol? expected) =>
        actual is not null && expected is not null && SymbolEqualityComparer.Default.Equals(actual, expected);
}
