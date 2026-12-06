// =============================================================================
// <copyright file="DeclarationInterpreter.Routes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis.Operations;
using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private const string Routes = "Strategos.Services.Routes.";
    private readonly Dictionary<ISymbol, JobBuilder<object, object>> routeJobs = new(SymbolEqualityComparer.Default);

    internal ServiceCompilation CompileRoutes(INamedTypeSymbol catalog, AttributeData[] inclusions,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules)
    {
        var key = this.Attribute(catalog, "Strategos.Services.ServiceAttribute", 1).ConstructorArguments[0];
        var service = new ServiceBuilder((string)key.Value!);
        if (!catalog.IsStatic || catalog.Arity != 0 || catalog.ContainingType is not null ||
            !catalog.DeclaringSyntaxReferences.Any(r => r.GetSyntax() is ClassDeclarationSyntax c && c.Modifiers.Any(SyntaxKind.PartialKeyword)) ||
            catalog.GetMembers("Define").Length != 0 || catalog.GetMembers().OfType<IMethodSymbol>().Any(m =>
                m.GetAttributes().Any(a => a.AttributeClass is { } attr && this.IsType(attr, "Strategos.Services.ServiceAttribute"))))
        {
            throw Invalid(catalog, "Use a top-level static partial catalog and choose one service declaration syntax.");
        }

        RequireInitializerOnly(catalog);
        var pools = new Dictionary<ISymbol, PoolBuilder>(SymbolEqualityComparer.Default);
        var properties = catalog.GetMembers().OfType<IPropertySymbol>().ToArray();
        foreach (var property in properties.Where(p => this.HasType(p.Type, "Pool")))
        {
            var creation = this.Initializer(property, isStatic: true);
            var pool = service.Pool(this.ConstructorArg<string>(creation, 0));
            this.locations[$"pools/{pool.Key}"] = property.Locations[0];
            foreach (var member in Members(creation))
            {
                var value = Unwrap(member.Value);
                switch (member.Key)
                {
                    case "PerTenantConcurrency":
                        pool.PerTenantConcurrency(this.Value<int>(value));
                        break;
                    case "PendingCapacity" when value is IObjectCreationOperation { Initializer: null } capacity:
                        pool.PendingCapacity(this.ConstructorArg<int>(capacity, 0), this.ConstructorArg<int>(capacity, 1),
                            this.ConstructorArg<int>(capacity, 2));
                        break;
                    default:
                        throw Unsupported(value, "Use a literal pending capacity or per-tenant limit.");
                }
            }

            pools.Add(property, pool);
        }

        foreach (var property in properties.Where(p => this.HasType(p.Type, "Job`2")))
        {
            var creation = this.Initializer(property, isStatic: true);
            var job = service.Job(this.ConstructorArg<string>(creation, 0), this.ConstructorArg<int>(creation, 1),
                new Schema<object>(this.ConstructorArg<string>(creation, 2)), new Schema<object>(this.ConstructorArg<string>(creation, 3)));
            this.locations[$"jobs/{job.Key.Name}:{job.Key.Version}"] = property.Locations[0];
            var settings = Members(creation);
            job.In(Reference(settings["Pool"], pools)).Handler(this.Value<string>(settings["HandlerKey"]));
            if (settings.TryGetValue("Recovery", out var recovery))
            {
                job.Recovery((JobRecovery)this.Value<int>(recovery));
            }

            this.routeJobs.Add(property, job);
            this.HandleTypes.Add(("Job", job.Key), ((INamedTypeSymbol)property.Type).TypeArguments);
        }

        foreach (var include in inclusions)
        {
            if (include.ConstructorArguments.FirstOrDefault().Value is not INamedTypeSymbol type ||
                !SemanticDeclarationBinder.Is(type.ContainingAssembly, catalog.ContainingAssembly))
            {
                throw Invalid(catalog, "Include a workflow declared in this compilation.");
            }

            this.WorkflowRoute(service, type);
        }

        return ServiceCompiler.Compile(service.Build(), modules);
    }

    private void WorkflowRoute(ServiceBuilder service, INamedTypeSymbol type)
    {
        if (type.BaseType is not { } parent || !this.HasType(parent, "WorkflowDefinition`1") || type.Arity != 0)
        {
            throw Invalid(type, "Derive a non-generic workflow directly from WorkflowDefinition<TState>.");
        }

        RequireInitializerOnly(type);
        var args = this.Attribute(type, Routes + "WorkflowAttribute", 3).ConstructorArguments;
        var flow = service.Workflow((string)args[0].Value!, (int)args[1].Value!, new Schema<object>((string)args[2].Value!));
        this.HandleTypes.Add(("Workflow", flow.Key), parent.TypeArguments);
        var method = type.GetMembers("Define").OfType<IMethodSymbol>().SingleOrDefault(m => m.IsOverride);
        if (method?.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is not MethodDeclarationSyntax definition)
        {
            throw Invalid(type, "Override Define to declare one complete route.");
        }

        var expression = definition.ExpressionBody?.Expression ??
            (definition.Body?.Statements.Count == 1 && definition.Body.Statements[0] is ExpressionStatementSyntax statement ? statement.Expression : null);
        if (expression is null || this.Operation(expression) is not IInvocationOperation last || last.TargetMethod.Name != "FinishWith")
        {
            throw Invalid(method, "Define one route from StartWith to FinishWith.");
        }

        var steps = new Stack<IInvocationOperation>();
        IOperation? receiver = last;
        while (receiver is IInvocationOperation call)
        {
            steps.Push(call);
            receiver = call.Instance;
        }

        if (receiver is not IParameterReferenceOperation start || !SemanticDeclarationBinder.Is(start.Parameter, method.Parameters[0]))
        {
            throw Invalid(method, "Start the route on its Define parameter.");
        }

        var nodes = new Dictionary<ISymbol, RouteNode>(SymbolEqualityComparer.Default);
        foreach (var property in type.GetMembers().OfType<IPropertySymbol>())
        {
            if (!this.HasType(property.Type, "Approval") && !this.HasType(property.Type, "Dispatch`3") && !this.HasType(property.Type, "End`1") && !this.HasType(property.Type, "End`2"))
            {
                if (property.GetAttributes().Any(a => a.AttributeClass is { } attribute && this.IsType(attribute, Routes + "NodeAttribute")))
                {
                    throw Invalid(property, "A named node must be an Approval, Dispatch, or End property.");
                }

                continue;
            }

            var key = (string)this.Attribute(property, Routes + "NodeAttribute", 1).ConstructorArguments[0].Value!;
            nodes.Add(property, new RouteNode(key, property, this.Initializer(property, isStatic: false)));
            this.locations[$"workflows/{flow.Key.Name}:{flow.Key.Version}/nodes/{key}"] = property.Locations[0];
        }

        RouteNode? previous = null;
        foreach (var call in steps)
        {
            if (!this.IsType(call.TargetMethod.ContainingType.OriginalDefinition, Routes + "WorkflowRoute`1") &&
                !this.IsType(call.TargetMethod.ContainingType.OriginalDefinition, Routes + "SuccessRoute`1") &&
                !this.IsType(call.TargetMethod.ContainingType.OriginalDefinition, Routes + "ApprovalRoute`1"))
            {
                throw Unsupported(call, "Use only the workflow route methods.");
            }

            if (call.Arguments.Length != 1 || Unwrap(call.Arguments[0].Value) is not IPropertyReferenceOperation { Instance: IInstanceReferenceOperation } reference ||
                !nodes.TryGetValue(reference.Property, out var node))
            {
                throw Unsupported(call, "Reference a named node property on this workflow instance.");
            }

            if (call.TargetMethod.Name == "IfRejectedOrTimedOut")
            {
                previous!.Rejected = node.Key;
                node.Used = true;
                continue;
            }

            if (previous is null)
            {
                flow.Entry(node.Key);
            }
            else
            {
                previous.Next = node.Key;
            }

            if (node.Used && !this.HasType(node.Property.Type, "End`1") && !this.HasType(node.Property.Type, "End`2"))
            {
                throw Unsupported(call, "A node can occur only once on the success route.");
            }

            node.Used = true;
            previous = node;
        }

        foreach (var node in nodes.Values)
        {
            if (!node.Used)
            {
                throw Invalid(node.Property, "Every declared node must be reachable from the route.");
            }

            this.LowerNode(flow, node);
        }
    }

    private void LowerNode(WorkflowBuilder<object> flow, RouteNode node)
    {
        var settings = Members(node.Creation);
        if (this.HasType(node.Property.Type, "Approval"))
        {
            Action<NodePolicyBuilder<object>>? policy = null;
            if (settings.TryGetValue("Timeout", out var timeout))
            {
                var delay = this.Value<TimeSpan>(timeout);
                policy = p => p.Timeout(delay);
            }

            flow.Approval(node.Key, this.Value<string>(settings["RequiredGrant"]), node.Next, node.Rejected, policy);
        }
        else if (this.HasType(node.Property.Type, "End`1"))
        {
            flow.End(node.Key);
        }
        else if (this.HasType(node.Property.Type, "End`2"))
        {
            flow.End(node.Key, this.RouteBinding(settings["Emit"]), new Schema<object>(this.ConstructorArg<string>(node.Creation, 0)),
                this.ConstructorArg<int>(node.Creation, 1), UnusedTerminal);
        }
        else
        {
            flow.Dispatch(node.Key, Reference(settings["Job"], this.routeJobs), dispatch =>
            {
                dispatch.Request(this.RouteBinding(settings["Request"]), UnusedObject);
                if (settings.TryGetValue("OperationKey", out var operation))
                {
                    dispatch.Operation(this.RouteBinding(operation), UnusedOperation);
                }

                dispatch.Deadline(this.RouteBinding(settings["AdmissionDeadline"]), UnusedDeadline);
                dispatch.OnSuccess(this.RouteBinding(settings["OnSuccess"]), UnusedReducer, node.Next);
            });
        }
    }

    private string RouteBinding(IOperation value)
    {
        var method = this.Value<IMethodSymbol>(value);
        var id = (string)this.Attribute(method, Routes + "BindingAttribute", 1).ConstructorArguments[0].Value!;
        return this.RegisterBinding(id, method, ServiceRole.Coordinator, value);
    }

    private static void RequireInitializerOnly(INamedTypeSymbol type)
    {
        var constructor = type.Constructors.FirstOrDefault(ctor => !ctor.IsImplicitlyDeclared);
        if (constructor is not null)
        {
            throw Invalid(constructor, "Declare pools, jobs and nodes in their property initializers; constructors may not replace them.");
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
            !SemanticDeclarationBinder.Is(creation.Type, property.Type))
        {
            throw Invalid(property, "Use a get-only auto-property with an object initializer of the declared type.");
        }

        this.lastInvocation = property.Locations[0];
        return creation;
    }

    private IOperation? Operation(SyntaxNode syntax)
    {
        var model = this.compilation.GetSemanticModel(syntax.SyntaxTree);
        if (model.GetDiagnostics(syntax.Span, this.cancellationToken).FirstOrDefault(d => d.Severity == DiagnosticSeverity.Error) is { } error)
        {
            throw new DeclarationException(new("BF002", "declaration", error.GetMessage()) { Source = Source(error.Location) }, error.Location);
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

    private T ConstructorArg<T>(IObjectCreationOperation creation, int ordinal) =>
        this.Value<T>(creation.Arguments.Single(a => a.Parameter?.Ordinal == ordinal).Value);

    private T Value<T>(IOperation operation) => this.Evaluate(operation) is T value
        ? value : throw Unsupported(operation, "Supply a constant or a named static binding of the required type.");

    private static IOperation Unwrap(IOperation value)
    {
        while (value is IConversionOperation { OperatorMethod: null, IsImplicit: true } conversion)
        {
            value = conversion.Operand;
        }

        return value;
    }

    private static T Reference<T>(IOperation value, Dictionary<ISymbol, T> symbols) =>
        value is IPropertyReferenceOperation { Instance: null } reference && symbols.TryGetValue(reference.Property, out var result)
            ? result : throw Unsupported(value, "Reference a property declared on this service catalog.");

    private static DeclarationException Invalid(ISymbol symbol, string message) =>
        new(new("BF002", symbol.Name, message) { Source = Source(symbol.Locations[0]) }, symbol.Locations[0]);

    private sealed record RouteNode(string Key, IPropertySymbol Property, IObjectCreationOperation Creation)
    {
        internal string? Next { get; set; }
        internal string? Rejected { get; set; }
        internal bool Used { get; set; }
    }
}
