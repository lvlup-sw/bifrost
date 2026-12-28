// =============================================================================
// <copyright file="DeclarationInterpreter.Routes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private const string Routes = "Bifrost.Services.Routes.";
    private readonly Dictionary<ISymbol, JobBuilder<object, object>> routeJobs = new(SymbolEqualityComparer.Default);

    internal ServiceCompilation CompileRoutes(INamedTypeSymbol catalog, AttributeData[] inclusions,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules)
    {
        var serviceAttr = this.Attribute(catalog, "Bifrost.Services.ServiceAttribute", 1);
        var serviceKey = RoslynSymbols.TryGetConstructorArg(serviceAttr, 0, out var keyArg) ? keyArg.Value as string : null;
        var service = new ServiceBuilder(serviceKey ?? throw Invalid(catalog, "ServiceAttribute requires a non-null key."));
        if (!catalog.IsStatic || catalog.Arity != 0 || catalog.ContainingType is not null ||
            !catalog.DeclaringSyntaxReferences.Any(r => r.GetSyntax() is ClassDeclarationSyntax c && c.Modifiers.Any(SyntaxKind.PartialKeyword)) ||
            catalog.GetMembers("Define").Length != 0)
        {
            throw Invalid(catalog, "Use a top-level static partial catalog with descriptor properties.");
        }

        RequireInitializerOnly(catalog);
        this.DeclareCatalog(service, catalog);

        var workflows = new List<INamedTypeSymbol>();
        foreach (var include in inclusions)
        {
            var includedSymbol = include.AttributeClass is { IsGenericType: true, TypeArguments.Length: 1 } genericInclude
                ? genericInclude.TypeArguments[0] as INamedTypeSymbol
                : include.ConstructorArguments.FirstOrDefault().Value as INamedTypeSymbol;
            if (includedSymbol is not { TypeKind: not TypeKind.Error } type ||
                !AuthoringSymbols.Is(type.ContainingAssembly, catalog.ContainingAssembly))
            {
                throw Invalid(catalog, "Include a workflow declared in this compilation.");
            }

            workflows.Add(type);
        }

        this.WorkflowRoutes(service, workflows);
        return ServiceCompiler.Compile(service.Build(), modules);
    }

    private string RouteBinding(IOperation value, ServiceRole role = ServiceRole.Coordinator)
    {
        var method = this.Value<IMethodSymbol>(value);
        var bindingAttr = this.Attribute(method, Routes + "BindingAttribute", 1);
        var id = (RoslynSymbols.TryGetConstructorArg(bindingAttr, 0, out var idArg) ? idArg.Value as string : null)
            ?? throw Invalid(method, "BindingAttribute requires a non-null identifier.");
        return this.RegisterBinding(id, new BindingImplementation.Named(method), role, value);
    }

    private static void RequireInitializerOnly(INamedTypeSymbol type)
    {
        var constructor = type.Constructors.FirstOrDefault(ctor => !ctor.IsImplicitlyDeclared);
        if (constructor is not null)
        {
            throw Invalid(constructor, "Declare pools, jobs and nodes in their property initializers; constructors may not replace them.");
        }
    }

    private static void RequireDescriptorProperties(INamedTypeSymbol type, Func<ITypeSymbol, bool> isDescriptor)
    {
        foreach (var field in type.GetMembers().OfType<IFieldSymbol>())
        {
            if (!field.IsImplicitlyDeclared && isDescriptor(field.Type))
            {
                throw Invalid(field, "Declare this descriptor as a get-only property with a direct initializer.");
            }
        }
    }

    private AttributeData Attribute(ISymbol owner, string metadataName, int argumentCount)
    {
        var attribute = owner.GetAttributes().FirstOrDefault(a => a.AttributeClass is { } type && this.IsType(type, metadataName));
        if (attribute is null || attribute.AttributeConstructor is null || attribute.ConstructorArguments.Length != argumentCount ||
            attribute.ConstructorArguments.Any(arg => arg.Kind == TypedConstantKind.Error || arg.IsNull))
        {
            throw Invalid(owner, $"Declare the stable identity with valid arguments to {metadataName}.");
        }

        return attribute;
    }

    private IObjectCreationOperation Initializer(IPropertySymbol property, bool isStatic)
    {
        if (property.IsStatic != isStatic || property.SetMethod is not null ||
            property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is not PropertyDeclarationSyntax
                { Initializer.Value: { } value, AccessorList: { } accessors } ||
            accessors.Accessors.Count != 1 || accessors.Accessors[0] is not { Body: null, ExpressionBody: null } ||
            this.Operation(value) is not IObjectCreationOperation creation ||
            !AuthoringSymbols.Is(creation.Type, property.Type))
        {
            throw Invalid(property, "Use a get-only auto-property with an object initializer of the declared type.");
        }

        this.lastInvocation = RoslynSymbols.SourceLocationOrNone(property);
        return creation;
    }

    private IOperation? Operation(SyntaxNode syntax)
    {
        if (!this.semanticModels.TryGetValue(syntax.SyntaxTree, out var model))
        {
            model = this.compilation.GetSemanticModel(syntax.SyntaxTree);
            this.semanticModels.Add(syntax.SyntaxTree, model);
        }

        foreach (var diagnostic in model.GetDiagnostics(syntax.Span, this.cancellationToken))
        {
            if (diagnostic.Severity == DiagnosticSeverity.Error)
            {
                throw new DeclarationException(new("BF002", "declaration", diagnostic.GetMessage()) { Source = Source(diagnostic.Location) }, diagnostic.Location);
            }
        }

        return model.GetOperation(syntax, this.cancellationToken);
    }

    private static Dictionary<string, IOperation> Members(IObjectCreationOperation creation)
    {
        var values = new Dictionary<string, IOperation>(StringComparer.Ordinal);
        foreach (var entry in creation.Initializer?.Initializers ?? [])
        {
            if (entry is not ISimpleAssignmentOperation { Target: IPropertyReferenceOperation target } assignment)
            {
                throw Unsupported(entry, "Use named property assignments.");
            }

            values.Add(target.Property.Name, assignment.Value);
        }

        return values;
    }

    private bool HasType(ITypeSymbol type, string name) =>
        type is INamedTypeSymbol named && this.IsType(named.OriginalDefinition, Routes + name);

    private bool HasServiceType(ITypeSymbol type, string name) =>
        type is INamedTypeSymbol named && this.IsType(named.OriginalDefinition, "Bifrost.Services." + name);

    private T ConstructorArg<T>(IObjectCreationOperation creation, int ordinal) =>
        this.Value<T>(creation.Arguments.Single(a => a.Parameter?.Ordinal == ordinal).Value);

    private T Value<T>(IOperation operation) => this.Evaluate(operation) is T value
        ? value : throw Unsupported(operation, "Supply a constant or a named static binding of the required type.");

    private static IOperation Unwrap(IOperation value) =>
        RoslynUnwrap.ImplicitConversions(value) ?? value;

    private static T Reference<T>(IOperation value, Dictionary<ISymbol, T> symbols) =>
        value is IPropertyReferenceOperation { Instance: null } reference && symbols.TryGetValue(reference.Property, out var result)
            ? result : throw Unsupported(value, "Reference a property declared on this service catalog.");

    private static DeclarationException Invalid(ISymbol symbol, string message)
    {
        var location = RoslynSymbols.SourceLocationOrNone(symbol);
        return new(new("BF002", symbol.Name, message) { Source = Source(location) }, location);
    }
}
