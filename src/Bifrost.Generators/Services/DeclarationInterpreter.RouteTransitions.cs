using Microsoft.CodeAnalysis.Operations;
using Bifrost.Generators.ServiceModel;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private RouteNode? ReadTransition(RouteNode node, IInvocationOperation call, Dictionary<ISymbol, RouteNode> nodes, string state)
    {
        var name = call.TargetMethod.Name;
        if (name == "ForkTo" && node.Kind == NodeKind.Fork)
        {
            foreach (var element in RouteArray(Arg(call, 0)))
            {
                this.AddForkToArm(node, element, nodes);
            }

            return null;
        }

        if (name == "WaitFor" && node.Kind == NodeKind.Join)
        {
            if (node.JoinSources is not null)
            {
                throw Unsupported(call, "Declare the join predecessors once.");
            }

            node.JoinSources = RouteArray(Arg(call, 0)).Select(item => NodeReference(item, nodes).Key).ToArray();
            return null;
        }

        if (name == "When" && node.Kind == NodeKind.Branch)
        {
            var label = this.Value<string>(Arg(call, 0));
            var guard = this.RouteFunction(Arg(call, 1), PlatformSchemas.Boolean, state);
            node.Edges.Add(new(EdgeKind.Case, label, NodeReference(Arg(call, 2), nodes).Key, guard));
            return null;
        }

        var (kind, defaultLabel) = name switch
        {
            "IfRejectedOrTimedOut" when node.Kind == NodeKind.Approval => (EdgeKind.Rejected, "rejected"),
            "IfTimedOut" when node.Kind == NodeKind.Signal => (EdgeKind.TimedOut, "timed-out"),
            "IfFailed" when node.Kind == NodeKind.Dispatch => (EdgeKind.Failure, "failure"),
            "IfCancelled" when node.Kind == NodeKind.Dispatch => (EdgeKind.Cancelled, "cancelled"),
            "IfSuperseded" when node.Kind == NodeKind.Dispatch => (EdgeKind.Superseded, "superseded"),
            "IfReviewRequired" when node.Kind == NodeKind.Dispatch => (EdgeKind.ReviewRequired, "review-required"),
            "Iterate" when node.Kind == NodeKind.Loop => (EdgeKind.Iterate, "iterate"),
            "ExitTo" when node.Kind == NodeKind.Loop => (EdgeKind.Exit, "exit"),
            "Otherwise" when node.Kind == NodeKind.Branch => (EdgeKind.Otherwise, "otherwise"),
            "Then" or "Complete" or "FinishWith" => ResolveSuccessOrNextTransition(node.Kind, call),
            _ => throw Unsupported(call, "This transition does not apply to the source node."),
        };

        if (node.Edges.Any(edge => edge.Kind == kind))
        {
            throw Unsupported(call, $"The {kind} destination is already declared for {node.Key}.");
        }

        var targetValue = name == "Complete" ? null : Arg(call, 0);
        var nullableDestination = kind is EdgeKind.Rejected or EdgeKind.TimedOut or EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.ReviewRequired;
        var destination = targetValue is null || (nullableDestination && IsAbsent(targetValue))
            ? null : NodeReference(targetValue, nodes);
        var labelValue = call.Arguments.FirstOrDefault(a => a.Parameter?.Name == "label")?.Value;
        var edgeLabel = labelValue is null || IsAbsent(labelValue)
            ? defaultLabel : this.Value<string>(labelValue);
        node.Edges.Add(new(kind, edgeLabel, destination?.Key));
        return name is "Then" or "FinishWith" ? destination : null;
    }

    private void AddForkToArm(RouteNode node, IOperation element, Dictionary<ISymbol, RouteNode> nodes)
    {
        if (Unwrap(element) is IObjectCreationOperation arm && arm.Type is { } type && this.HasType(type, "ForkArm"))
        {
            var label = this.ConstructorArg<string>(arm, 0);
            RequirePositional(arm);
            var target = NodeReference(arm.Arguments.Single(a => a.Parameter?.Ordinal == 1).Value, nodes);
            node.Edges.Add(new(EdgeKind.Next, label, target.Key));
            return;
        }

        var directTarget = NodeReference(element, nodes);
        node.Edges.Add(new(EdgeKind.Next, directTarget.Key, directTarget.Key));
    }

    private static (EdgeKind Kind, string DefaultLabel) ResolveSuccessOrNextTransition(
        NodeKind nodeKind,
        IInvocationOperation call) =>
        nodeKind switch
        {
            NodeKind.Approval => (EdgeKind.Approved, "approved"),
            NodeKind.Signal => (EdgeKind.Signaled, "signaled"),
            NodeKind.Dispatch => (EdgeKind.Success, "success"),
            NodeKind.Join or NodeKind.Step or NodeKind.Subworkflow or NodeKind.Sleep => (EdgeKind.Next, "next"),
            _ => throw Unsupported(call, "This node kind does not have a success or next destination."),
        };

    private static IEnumerable<IOperation> RouteArray(IOperation argument) => Unwrap(argument) switch
    {
        IArrayCreationOperation { Initializer: { } initializer } => initializer.ElementValues,
        ICollectionExpressionOperation collection => collection.Elements,
        _ => throw Unsupported(argument, "List the node properties or labeled arms directly."),
    };

    private static void RequirePositional(IObjectCreationOperation creation)
    {
        if (creation.Initializer is not null)
        {
            throw Unsupported(creation, "Supply the descriptor's constructor arguments directly.");
        }
    }

    private BindingReference RouteFunction(IOperation value, string output, params string[] inputs) =>
        ServiceBuilder.DeclareBinding(this.RouteBinding(value), output, inputs);
}
