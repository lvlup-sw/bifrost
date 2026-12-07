using Microsoft.CodeAnalysis.Operations;
using Strategos.Generators.ServiceModel;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private NodeDefinition LowerRouteNode(RouteNode node, string state)
    {
        var settings = Members(node.Creation);
        var definition = new NodeDefinition(node.Key, node.Kind, [.. node.Edges]);
        IOperation? Optional(string name) => settings.TryGetValue(name, out var value) && !IsAbsent(value) ? Unwrap(value) : null;

        switch (node.Kind)
        {
            case NodeKind.Step:
                definition = WithDefault(definition, EdgeKind.Next, "next") with
                {
                    Function = this.RouteFunction(settings["Run"], state, state),
                };
                break;
            case NodeKind.Join:
                definition = WithDefault(definition, EdgeKind.Next, "next") with
                {
                    JoinSources = [.. node.JoinSources ?? []],
                    Function = Optional("Merge") is { } merge ? this.RouteFunction(merge, state, state, PlatformSchemas.JoinArms) : null,
                };
                break;
            case NodeKind.Loop:
                var condition = this.RouteFunction(settings["While"], PlatformSchemas.Boolean, state);
                definition = definition with
                {
                    MaxIterations = this.Value<int>(settings["MaxIterations"]),
                    Edges = [.. definition.Edges.Select(e => e.Kind == EdgeKind.Iterate ? e with { Function = condition } : e)],
                };
                break;
            case NodeKind.Approval:
                definition = WithDefault(WithDefault(definition, EdgeKind.Approved, "approved"), EdgeKind.Rejected, "rejected") with
                {
                    ApprovalGrant = this.Value<string>(settings["RequiredGrant"]),
                };
                break;
            case NodeKind.Subworkflow:
                var childType = ((INamedTypeSymbol)node.Property.Type).TypeArguments[2];
                if (!this.routeWorkflows.TryGetValue(childType, out var child))
                {
                    throw Invalid(node.Property, "Include the referenced child workflow declaration in the same service.");
                }

                definition = WithDefault(definition, EdgeKind.Next, "next") with
                {
                    Subworkflow = new(child.Key, this.RouteFunction(settings["Input"], child.State.Id, state),
                        this.RouteFunction(settings["OnCompleted"], state, state, child.State.Id)),
                };
                break;
            case NodeKind.Dispatch:
                definition = this.LowerRouteDispatch(definition, settings, state);
                break;
            case NodeKind.End when this.HasType(node.Property.Type, "End`2"):
                var contract = this.TerminalContract(node.Creation);
                var schema = this.ConstructorArg<string>(contract, 0);
                definition = definition with
                {
                    Emit = new(this.RouteFunction(settings["Emit"], schema, state, TerminalEmission.ReceiptSchema),
                        this.ConstructorArg<int>(contract, 1)),
                };
                break;
        }

        return definition with
        {
            Retry = Optional("Retry") is { } retry ? this.RouteRetry(retry) : null,
            Timeout = Optional("Timeout") is { } timeout ? this.Value<TimeSpan>(timeout) : null,
            Context = Optional("Context") is { } context ? this.Value<string>(context) : null,
            Diagnostic = Optional("Diagnostic") is { } diagnostic ? this.Value<string>(diagnostic) : null,
            Compensation = Optional("Compensation") is { } compensation ? this.RouteCompensation(compensation, state) : null,
        };
    }

    private IObjectCreationOperation TerminalContract(IObjectCreationOperation end)
    {
        if (end.Arguments.Length == 2)
        {
            return end;
        }

        var value = end.Arguments.Single().Value;
        if (value is IObjectCreationOperation literal)
        {
            return literal;
        }

        if (value is IPropertyReferenceOperation { Instance: null } reference)
        {
            if (reference.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared))
            {
                throw Invalid(reference.Property, "Declare the message contract in its initializer; a static constructor may replace it.");
            }

            return this.Initializer(reference.Property, isStatic: true);
        }

        throw Unsupported(value, "Supply a message contract literal or a static get-only contract property.");
    }

    private NodeDefinition LowerRouteDispatch(NodeDefinition definition, Dictionary<string, IOperation> settings, string state)
    {
        var job = Reference(settings["Job"], this.routeJobs);
        var edges = DispatchOutcomeDefaults.Fill(WithDefault(definition, EdgeKind.Success, "success").Edges);
        var dispatch = new DispatchDefinition(job.Key, this.RouteFunction(settings["Request"], job.Input.Id, state),
            settings.TryGetValue("OperationKey", out var operation) && !IsAbsent(operation)
                ? this.RouteFunction(operation, PlatformSchemas.OperationKey, state) : null,
            this.RouteFunction(settings["AdmissionDeadline"], PlatformSchemas.Instant, state));
        return definition with
        {
            Dispatch = dispatch,
            Edges = [.. edges.Select(edge =>
            {
                var input = edge.Kind switch
                {
                    EdgeKind.Success => job.Result.Id,
                    EdgeKind.Failure => PlatformSchemas.Failure,
                    EdgeKind.Cancelled => PlatformSchemas.Cancellation,
                    EdgeKind.Superseded => PlatformSchemas.Supersession,
                    EdgeKind.ReviewRequired => PlatformSchemas.ReviewRequired,
                    _ => throw new InvalidOperationException(),
                };
                return settings.TryGetValue("On" + edge.Kind, out var method) && !IsAbsent(method)
                    ? edge with { Function = this.RouteFunction(method, state, state, input) } : edge;
            })],
        };
    }

    private RetryPolicy RouteRetry(IOperation value)
    {
        if (value is not IObjectCreationOperation creation)
        {
            throw Unsupported(value, "Declare the retry budget and delay in the initializer.");
        }

        RequirePositional(creation);
        return new(this.ConstructorArg<int>(creation, 0), this.ConstructorArg<TimeSpan>(creation, 1));
    }

    private CompensationDefinition RouteCompensation(IOperation value, string state)
    {
        if (value is not IObjectCreationOperation creation)
        {
            throw Unsupported(value, "Declare the compensation key and reducer in the initializer.");
        }

        RequirePositional(creation);
        return new(this.ConstructorArg<string>(creation, 0), this.RouteFunction(creation.Arguments.Single(a => a.Parameter?.Ordinal == 1).Value,
            state, state, PlatformSchemas.Compensation));
    }

    private static NodeDefinition WithDefault(NodeDefinition node, EdgeKind kind, string label) =>
        node.Edges.Any(e => e.Kind == kind) ? node : node with { Edges = node.Edges.Add(new(kind, label)) };
}
