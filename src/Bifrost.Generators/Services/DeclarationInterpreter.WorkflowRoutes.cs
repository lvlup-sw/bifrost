using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Models;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Dictionary<ISymbol, WorkflowBuilder<object>> routeWorkflows = new(SymbolEqualityComparer.Default);
    private readonly Dictionary<VersionedKey, EquatableLocation> workflowLocations = [];
    private readonly Dictionary<VersionedKey, Dictionary<string, WorkflowNodeActionInfo>> workflowNodeActions = [];
    private readonly Dictionary<VersionedKey, Dictionary<string, EquatableLocation>> workflowNodeLocations = [];

    internal IReadOnlyDictionary<VersionedKey, EquatableLocation> WorkflowLocations => this.workflowLocations;

    internal IReadOnlyDictionary<VersionedKey, Dictionary<string, WorkflowNodeActionInfo>> WorkflowNodeActions => this.workflowNodeActions;

    internal IReadOnlyDictionary<VersionedKey, Dictionary<string, EquatableLocation>> WorkflowNodeLocations => this.workflowNodeLocations;

    internal Dictionary<string, IFieldSymbol> RouteGuards { get; } = new(StringComparer.Ordinal);

    private static DeclarationException RouteError(IOperation value, string message, Location? related = null)
    {
        var location = value.Syntax.GetLocation();
        return new(new("BF118", "branch", message) { Source = Source(location) }, location) { RelatedLocation = related };
    }

    private void LowerTypedBranch(string key, IInvocationOperation call, string? continuation, ServiceFlowContext ctx)
    {
        var selector = this.RequiredServiceArg(call, "selector");
        var implementation = this.ReadRouteSelector(selector);
        if (implementation.ReturnType is not INamedTypeSymbol { TypeKind: TypeKind.Enum } routeType ||
            !this.compilation.IsSymbolAccessibleWithin(routeType, this.compilation.Assembly))
        {
            throw RouteError(selector, "Return an enum accessible to the generated catalog.");
        }

        var declared = routeType.GetMembers().OfType<IFieldSymbol>().Where(field => field.HasConstantValue).ToArray();
        var cases = this.RequiredServiceArg(call, "cases");
        var elements = Elements(cases);
        var seen = new Dictionary<object, Location>();
        var labels = new Dictionary<string, Location>(StringComparer.Ordinal);
        var destinations = new Dictionary<string, Location>(StringComparer.Ordinal);
        var edges = new List<EdgeDefinition>();
        foreach (var element in elements)
        {
            var item = this.ResolveWhenCall(element, ctx);
            var route = this.RequiredServiceArg(item, "route");
            if (route is not IFieldReferenceOperation { Field: { HasConstantValue: true, ConstantValue: { } value } field } ||
                !AuthoringSymbols.Is(field.ContainingType, routeType))
            {
                throw RouteError(route, "Use a declared enum member for each When route.");
            }

            if (seen.TryGetValue(value, out var previous))
            {
                throw RouteError(route, "Duplicate route. Use each enum value exactly once.", previous);
            }

            seen.Add(value, route.Syntax.GetLocation());
            var labelArgument = this.RequiredServiceArg(item, "label");
            var label = this.Value<string>(labelArgument);
            if (labels.TryGetValue(label, out previous))
            {
                throw RouteError(labelArgument, "Duplicate branch label. Give each route a stable, unique label.", previous);
            }

            labels.Add(label, labelArgument.Syntax.GetLocation());
            var flow = this.RequiredServiceArg(item, "flow");
            var plan = this.ServicePlanElements(flow);
            if (plan.IsEmpty)
            {
                throw RouteError(flow, "Supply at least one item in each branch.");
            }

            var entry = this.LowerServiceSequence(plan, continuation, ctx);
            if (destinations.TryGetValue(entry, out previous))
            {
                throw RouteError(flow, "Duplicate branch destination. Use a distinct entry for each route.", previous);
            }

            destinations.Add(entry, flow.Syntax.GetLocation());
            if (edges.Count == elements.Length - 1)
            {
                edges.Add(new(EdgeKind.Otherwise, label, entry));
            }
            else
            {
                var guard = this.RegisterRouteGuard(ctx, key, label, selector, implementation, field);
                edges.Add(new(EdgeKind.Case, label, entry, guard));
            }
        }

        foreach (var field in declared)
        {
            if (field.ConstantValue is not { } value || !seen.ContainsKey(value))
            {
                throw RouteError(cases, $"Missing route. Add When for {routeType.Name}.{field.Name}.", SourceLocationOrNull(field));
            }
        }

        if (edges.Count < 2)
        {
            throw RouteError(cases, "Supply at least two distinct branch cases.");
        }

        var branch = new NodeDefinition(key, NodeKind.Branch, [.. edges]);
        ctx.Nodes.Add(this.ApplyServicePolicies(branch, call, ctx.Flow.Key, ctx.WorkflowType, ctx.Flow.State.Id));
    }

    private BindingImplementation ReadRouteSelector(IOperation selector)
    {
        var target = selector is IDelegateCreationOperation creation ? creation.Target : selector;
        if (target is IAnonymousFunctionOperation lambda)
        {
            return CheckedInlineExpression.Lower(this, lambda, selector: true);
        }

        if (target is not IMethodReferenceOperation reference)
        {
            throw RouteError(selector, "Supply a static expression lambda or a named static expression method.");
        }

        var method = this.ReadMethod(reference);
        if (method.IsAsync || method.IsGenericMethod ||
            RoslynSymbols.SingleDeclaration(method) is not MethodDeclarationSyntax { ExpressionBody: not null } declaration ||
            this.Operation(declaration) is not IMethodBodyOperation { ExpressionBody: { } body })
        {
            throw RouteError(selector, "Supply a static expression selector declared in this compilation.");
        }

        CheckedInlineExpression.CheckSelector(this, body);
        return new BindingImplementation.Named(method);
    }

    private BindingReference RegisterRouteGuard(ServiceFlowContext ctx, string key, string label,
        IOperation selector, BindingImplementation implementation, IFieldSymbol field)
    {
        var workflow = ctx.Flow.Key;
        var binding = implementation.Attributes.FirstOrDefault(a =>
            a.AttributeClass is { } type && this.IsType(type, Routes + "BindingAttribute"));
        var explicitPrefix = RoslynSymbols.TryGetConstructorArg(binding, 0, out var prefixArg)
            ? prefixArg.Value as string
            : null;
        var prefix = explicitPrefix ??
            FormattableString.Invariant($"wf:{workflow.Name.Length}:{workflow.Name}:{workflow.Version}:{key.Length}:{key}");
        var identity = prefix + ":guard:" + label;
        var id = identity.Length <= 128 ? identity : "wf:" + Bifrost.Buffers.Utf8Sha256.HexLower(identity);
        if (this.RouteGuards.TryGetValue(id, out var prior) && !AuthoringSymbols.Is(prior, field))
        {
            throw RouteError(selector, "This selector identity maps the same label to different routes. Use a distinct binding ID.");
        }

        this.RouteGuards[id] = field;
        return ServiceBuilder.DeclareBinding(this.RegisterBinding(id, implementation, ServiceRole.Coordinator, selector),
            PlatformSchemas.Boolean, ctx.Flow.State.Id);
    }

    private void RecordNodeLocation(VersionedKey workflow, string nodeKey, Location location)
    {
        if (!this.workflowNodeLocations.TryGetValue(workflow, out var map))
        {
            map = new Dictionary<string, EquatableLocation>(StringComparer.Ordinal);
            this.workflowNodeLocations[workflow] = map;
        }

        map[nodeKey] = EquatableLocation.FromLocation(location);
    }

    private void RecordNodeActionInfo(VersionedKey workflow, string nodeKey, WorkflowNodeActionInfo info)
    {
        if (!this.workflowNodeActions.TryGetValue(workflow, out var map))
        {
            map = new Dictionary<string, WorkflowNodeActionInfo>(StringComparer.Ordinal);
            this.workflowNodeActions[workflow] = map;
        }

        map[nodeKey] = info;
    }

    private void WorkflowRoutes(ServiceBuilder service, IReadOnlyList<INamedTypeSymbol> types)
    {
        var declarations = new List<(INamedTypeSymbol Type, WorkflowBuilder<object> Flow, bool IsServiceFlow, IMethodSymbol? DurableBody)>();
        foreach (var type in types)
        {
            if (this.FindDurableBody(type) is { } durable)
            {
                var durableFlow = service.Workflow(
                    RoslynSymbols.ConstructorValue(durable.Attribute, 0) as string ?? throw Invalid(type, "Workflow name must be a string."),
                    RoslynSymbols.ConstructorValue(durable.Attribute, 1) is int durableVersion ? durableVersion : throw Invalid(type, "Workflow version must be an integer."),
                    new Schema<object>(RoslynSymbols.ConstructorValue(durable.Attribute, 2) as string ?? throw Invalid(type, "Workflow state schema must be a string.")));
                this.workflowLocations[durableFlow.Key] = EquatableLocation.FromLocation(RoslynSymbols.SourceLocationOrNone(type));
                this.routeWorkflows[type] = durableFlow;
                this.HandleTypes[("Workflow", durableFlow.Key)] = durable.WorkflowInterface.TypeArguments;
                declarations.Add((type, durableFlow, false, durable.Body));
                continue;
            }

            var parent = type.BaseType;
            var isRouteDefinition = parent is not null && this.HasType(parent, "WorkflowDefinition`1");
            var isServiceFlow = parent is not null && this.HasServiceType(parent, "Workflow`1");
            if (parent is null || (!isRouteDefinition && !isServiceFlow) || type.Arity != 0 || type.IsAbstract)
            {
                throw Invalid(type, "Derive a non-generic concrete workflow directly from Workflow<TState> or Routes.WorkflowDefinition<TState>, or implement IWorkflow<TState> with a [DurableBody] method.");
            }

            RequireInitializerOnly(type);
            var identity = this.WorkflowIdentity(type);
            var flow = service.Workflow(identity.Name, identity.Version, new Schema<object>(identity.Schema));
            this.workflowLocations[flow.Key] = EquatableLocation.FromLocation(RoslynSymbols.SourceLocationOrNone(type));
            this.routeWorkflows[type] = flow;
            this.HandleTypes[("Workflow", flow.Key)] = parent.TypeArguments;
            declarations.Add((type, flow, isServiceFlow, null));
        }

        foreach (var (type, flow, isServiceFlow, durableBody) in declarations)
        {
            if (durableBody is not null)
            {
                this.ReadImperativeWorkflow(type, durableBody, service.ServiceKey, flow);
            }
            else if (isServiceFlow)
            {
                this.ReadServiceWorkflow(type, service.ServiceKey, flow);
            }
            else
            {
                this.ReadWorkflowRoute(type, service.ServiceKey, flow);
            }
        }
    }

    private (string Name, int Version, string Schema) WorkflowIdentity(INamedTypeSymbol type)
    {
        var identity = this.FindDurableBody(type)?.Attribute ?? this.Attribute(type, "Bifrost.Services.WorkflowAttribute", 3);
        return RoslynSymbols.ConstructorValue(identity, 0) is string name
            && RoslynSymbols.ConstructorValue(identity, 1) is int version
            && RoslynSymbols.ConstructorValue(identity, 2) is string schema
            ? (name, version, schema)
            : throw Invalid(type, "Declare the workflow identity as a name string, a version integer and a state schema string.");
    }

    private void ReadWorkflowRoute(INamedTypeSymbol type, string serviceKey, WorkflowBuilder<object> flow)
    {
        var method = type.GetMembers("Define").OfType<IMethodSymbol>().SingleOrDefault(m => m.IsOverride);
        if (RoslynSymbols.SingleDeclaration(method) is not MethodDeclarationSyntax definition)
        {
            throw Invalid(type, "Override Define to declare the workflow's entry and transitions.");
        }

        RequireDescriptorProperties(type, memberType => this.GetNodeKind(memberType) is not null);
        var nodes = new Dictionary<ISymbol, RouteNode>(SymbolEqualityComparer.Default);
        var baseType = type.BaseType ?? throw Invalid(type, "Workflow route must declare a base type.");
        foreach (var property in type.GetMembers().OfType<IPropertySymbol>())
        {
            var nodeKind = this.GetNodeKind(property.Type);
            if (nodeKind is null)
            {
                if (this.HasRouteNodeAttribute(property))
                {
                    throw Invalid(property, "Use a supported workflow node descriptor.");
                }

                continue;
            }

            if (property.Type is INamedTypeSymbol { Arity: > 0 } typed &&
                !AuthoringSymbols.Is(typed.TypeArguments[0], baseType.TypeArguments[0]))
            {
                throw Invalid(property, "The node's state type must match its workflow.");
            }

            var nodeAttr = this.Attribute(property, Routes + "NodeAttribute", 1);
            var key = (RoslynSymbols.TryGetConstructorArg(nodeAttr, 0, out var keyArg) ? keyArg.Value as string : null)
                ?? throw Invalid(property, "NodeAttribute requires a non-null key.");
            var propLocation = RoslynSymbols.SourceLocationOrNone(property);
            nodes.Add(property, new(key, nodeKind.Value, property, this.Initializer(property, isStatic: false)));
            this.locations[$"workflows/{flow.Key.Name}:{flow.Key.Version}/nodes/{key}"] = propLocation;
            this.RecordNodeLocation(flow.Key, key, propLocation);
        }

        this.ReadRouteTransitions(method, definition, nodes, flow);
        foreach (var node in nodes.Values)
        {
            var lowered = this.LowerRouteNode(node, flow.Key, type, flow.State.Id);
            if (lowered.Kind == NodeKind.Approval && lowered.ApprovalGrant is { } approvalGrant)
            {
                this.ReadApprovalReview(serviceKey, flow.Key, node, approvalGrant);
            }

            flow.Add(lowered);
        }
    }

    private void ReadRouteTransitions(
        IMethodSymbol method, MethodDeclarationSyntax definition,
        Dictionary<ISymbol, RouteNode> nodes, WorkflowBuilder<object> flow)
    {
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
                if (destination is null)
                {
                    continue;
                }

                if (!traversed.Add(destination) && !ReferenceEquals(call, calls.Last()))
                {
                    throw Unsupported(call, "Start a new From statement to declare a previously visited node's outgoing edges.");
                }

                node = destination;
            }
        }

        if (entry is null)
        {
            throw Invalid(method, "Select the workflow entry with StartWith.");
        }
    }

    private bool HasRouteNodeAttribute(IPropertySymbol property) =>
        property.GetAttributes().Any(a => a.AttributeClass is { } attr && this.IsType(attr, Routes + "NodeAttribute"));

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
            "Sleep`1" => NodeKind.Sleep,
            "Signal`2" => NodeKind.Signal,
            "Subworkflow`3" or "AwaitFirstChild`3" => NodeKind.Subworkflow,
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
