using Microsoft.CodeAnalysis.Operations;
using Bifrost.Generators.ServiceModel;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Dictionary<ISymbol, WorkflowBuilder<object>> routeWorkflows = new(SymbolEqualityComparer.Default);

    private void WorkflowRoutes(ServiceBuilder service, IReadOnlyList<INamedTypeSymbol> types)
    {
        var declarations = new List<(INamedTypeSymbol Type, WorkflowBuilder<object> Flow, bool IsServiceFlow)>();
        foreach (var type in types)
        {
            var parent = type.BaseType;
            var isRouteDefinition = parent is not null && this.HasType(parent, "WorkflowDefinition`1");
            var isServiceFlow = parent is not null && this.HasServiceType(parent, "ServiceWorkflow`1");
            if (parent is null || (!isRouteDefinition && !isServiceFlow) || type.Arity != 0 || type.IsAbstract)
            {
                throw Invalid(type, "Derive a non-generic concrete workflow directly from WorkflowDefinition<TState> or ServiceWorkflow<TState>.");
            }

            RequireInitializerOnly(type);
            var args = this.WorkflowIdentityArguments(type, isServiceFlow);
            var flow = service.Workflow((string)args[0].Value!, (int)args[1].Value!, new Schema<object>((string)args[2].Value!));
            this.routeWorkflows[type] = flow;
            this.HandleTypes[("Workflow", flow.Key)] = parent.TypeArguments;
            declarations.Add((type, flow, isServiceFlow));
        }

        foreach (var (type, flow, isServiceFlow) in declarations)
        {
            if (isServiceFlow)
            {
                this.ReadServiceWorkflow(type, service.ServiceKey, flow);
            }
            else
            {
                this.ReadWorkflowRoute(type, service.ServiceKey, flow);
            }
        }
    }

    private ImmutableArray<TypedConstant> WorkflowIdentityArguments(INamedTypeSymbol type, bool isServiceFlow)
    {
        var routeAttr = type.GetAttributes().FirstOrDefault(a => a.AttributeClass is { } attr && this.IsType(attr, Routes + "WorkflowAttribute"));
        var serviceAttr = type.GetAttributes().FirstOrDefault(a => a.AttributeClass is { } attr && this.IsType(attr, "Bifrost.Services.ServiceWorkflowAttribute"));
        if (routeAttr is not null && serviceAttr is not null)
        {
            throw Invalid(type, "Declare a single workflow identity attribute.");
        }

        if (isServiceFlow)
        {
            if (routeAttr is not null)
            {
                throw Invalid(type, "Annotate ServiceWorkflow<TState> declarations with [ServiceWorkflow(key, version, stateSchema)].");
            }

            return this.Attribute(type, "Bifrost.Services.ServiceWorkflowAttribute", 3).ConstructorArguments;
        }

        if (serviceAttr is not null)
        {
            throw Invalid(type, "Annotate WorkflowDefinition<TState> declarations with [Workflow(key, version, stateSchema)].");
        }

        return this.Attribute(type, Routes + "WorkflowAttribute", 3).ConstructorArguments;
    }

    private void ReadWorkflowRoute(INamedTypeSymbol type, string serviceKey, WorkflowBuilder<object> flow)
    {
        var method = type.GetMembers("Define").OfType<IMethodSymbol>().SingleOrDefault(m => m.IsOverride);
        if (method?.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is not MethodDeclarationSyntax definition)
        {
            throw Invalid(type, "Override Define to declare the workflow's entry and transitions.");
        }

        RequireDescriptorProperties(type, memberType => this.GetNodeKind(memberType) is not null);
        var nodes = new Dictionary<ISymbol, RouteNode>(SymbolEqualityComparer.Default);
        foreach (var property in type.GetMembers().OfType<IPropertySymbol>())
        {
            var nodeKind = this.GetNodeKind(property.Type);
            if (nodeKind is null)
            {
                if (property.GetAttributes().Any(a => a.AttributeClass is { } attr && this.IsType(attr, Routes + "NodeAttribute")))
                {
                    throw Invalid(property, "Use a supported workflow node descriptor.");
                }

                continue;
            }

            if (property.Type is INamedTypeSymbol { Arity: > 0 } typed &&
                !AuthoringSymbols.Is(typed.TypeArguments[0], type.BaseType!.TypeArguments[0]))
            {
                throw Invalid(property, "The node's state type must match its workflow.");
            }

            var key = (string)this.Attribute(property, Routes + "NodeAttribute", 1).ConstructorArguments[0].Value!;
            nodes.Add(property, new(key, nodeKind.Value, property, this.Initializer(property, isStatic: false)));
            this.locations[$"workflows/{flow.Key.Name}:{flow.Key.Version}/nodes/{key}"] = property.Locations[0];
        }

        string? entry = null;
        foreach (var expression in Expressions(definition, method))
        {
            var calls = this.RouteCalls(expression, method.Parameters[0]);
            var start = calls.Pop();
            var node = NodeReference(Arg(start, 0), nodes);
            if (start.TargetMethod.Name == "StartWith")
            {
                if (entry is not null)
                {
                    throw Unsupported(start, "Select the entry exactly once with StartWith.");
                }

                entry = node.Key;
                flow.Entry(entry);
            }

            var traversed = new HashSet<RouteNode> { node };
            foreach (var call in calls)
            {
                var destination = this.ReadTransition(node, call, nodes, flow.State.Id);
                if (destination is not null)
                {
                    if (!traversed.Add(destination) && !ReferenceEquals(call, calls.Last()))
                    {
                        throw Unsupported(call, "Start a new From statement to declare a previously visited node's outgoing edges.");
                    }

                    node = destination;
                }
            }
        }

        if (entry is null)
        {
            throw Invalid(method, "Select the workflow entry with StartWith.");
        }

        foreach (var node in nodes.Values)
        {
            var lowered = this.LowerRouteNode(node, flow.State.Id);
            if (lowered.Kind == NodeKind.Approval)
            {
                this.ReadApprovalReview(serviceKey, flow.Key, node, lowered.ApprovalGrant!);
            }

            flow.Add(lowered);
        }
    }

    private NodeKind? GetNodeKind(ITypeSymbol type)
    {
        if (type is not INamedTypeSymbol named || !this.HasType(type, named.OriginalDefinition.MetadataName))
        {
            return null;
        }

        return named.MetadataName switch
        {
            "Step`1" => NodeKind.Step,
            "Dispatch`3" => NodeKind.Dispatch,
            "Branch" or "Branch`1" => NodeKind.Branch,
            "Fork" or "Fork`1" => NodeKind.Fork,
            "Join" or "Join`1" => NodeKind.Join,
            "Loop`1" => NodeKind.Loop,
            "Approval" or "Approval`1" => NodeKind.Approval,
            "Subworkflow`3" => NodeKind.Subworkflow,
            "End`1" or "End`2" => NodeKind.End,
            _ => null,
        };
    }

    private static IEnumerable<ExpressionSyntax> Expressions(MethodDeclarationSyntax definition, IMethodSymbol method)
    {
        if (definition.ExpressionBody is { } single)
        {
            yield return single.Expression;
        }
        else if (definition.Body is { } body)
        {
            foreach (var statement in body.Statements)
            {
                if (statement is not ExpressionStatementSyntax expression)
                {
                    throw Invalid(method, "Use route method calls in Define.");
                }

                yield return expression.Expression;
            }
        }
    }

    private Stack<IInvocationOperation> RouteCalls(ExpressionSyntax expression, IParameterSymbol parameter)
    {
        var calls = new Stack<IInvocationOperation>();
        var receiver = this.Operation(expression);
        while (receiver is IInvocationOperation call)
        {
            var owner = call.TargetMethod.ContainingType;
            if (!this.HasType(owner, owner.MetadataName))
            {
                throw Unsupported(call, "Use only the workflow route methods.");
            }

            calls.Push(call);
            receiver = call.Instance;
        }

        if (calls.Count == 0 || calls.Peek().TargetMethod.Name is not ("StartWith" or "From") ||
            receiver is not IParameterReferenceOperation reference || !AuthoringSymbols.Is(reference.Parameter, parameter))
        {
            throw Invalid(parameter, "Start each statement with StartWith or From on the Define parameter.");
        }

        return calls;
    }

    private static IOperation Arg(IInvocationOperation call, int index) =>
        call.Arguments.Single(a => a.Parameter?.Ordinal == index).Value;

    private static RouteNode NodeReference(IOperation value, Dictionary<ISymbol, RouteNode> nodes) =>
        Unwrap(value) is IPropertyReferenceOperation { Instance: IInstanceReferenceOperation { ReferenceKind: InstanceReferenceKind.ContainingTypeInstance } } reference &&
        nodes.TryGetValue(reference.Property, out var node)
            ? node : throw Unsupported(value, "Reference a named node property on this workflow instance.");

    private sealed class RouteNode(string key, NodeKind kind, IPropertySymbol property, IObjectCreationOperation creation)
    {
        internal string Key { get; } = key;
        internal NodeKind Kind { get; } = kind;
        internal IPropertySymbol Property { get; } = property;
        internal IObjectCreationOperation Creation { get; } = creation;
        internal List<EdgeDefinition> Edges { get; } = [];
        internal string[]? JoinSources { get; set; }
    }
}
