// =============================================================================
// <copyright file="DeclarationInterpreter.ServiceFlows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Conventions;
using Bifrost.Generators.Models;
using Bifrost.Generators.ServiceModel;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private void ReadServiceWorkflow(INamedTypeSymbol type, string serviceKey, WorkflowBuilder<object> flow)
    {
        RequireDescriptorProperties(type, this.IsServiceFlowDescriptor);
        var stateType = (type.BaseType ?? throw new InvalidOperationException("Service workflow declaration requires a generic base type.")).TypeArguments[0];
        var helperProperties = new List<IPropertySymbol>();
        foreach (var property in type.GetMembers().OfType<IPropertySymbol>())
        {
            if (property.Name == "Flow" && property.IsOverride)
            {
                continue;
            }

            if (!this.IsServiceFlowDescriptor(property.Type))
            {
                continue;
            }

            if (property.Type is INamedTypeSymbol { Arity: > 0 } typed &&
                !AuthoringSymbols.Is(typed.TypeArguments[0], stateType))
            {
                throw Invalid(property, "The flow descriptor's state type must match its workflow.");
            }

            helperProperties.Add(property);
        }

        var flowProperty = type.GetMembers("Flow").OfType<IPropertySymbol>().SingleOrDefault(p => p.IsOverride);
        if (flowProperty is null)
        {
            throw Invalid(type, "Override Flow to declare the workflow's ordered plan.");
        }

        var ctx = new ServiceFlowContext(type, serviceKey, flow);
        var planOperation = this.ServicePropertyOperation(flowProperty, allowStatic: false);
        var items = this.ServicePlanElements(planOperation);
        if (items.Length == 0)
        {
            throw Invalid(flowProperty, "Declare at least one item in Flow.");
        }

        var entry = this.LowerServiceSequence(items, continuation: null, ctx);
        flow.Entry(entry);

        foreach (var helper in helperProperties)
        {
            if (this.IsServiceFlowItemType(helper.Type) && !ctx.LoweredProperties.ContainsKey(helper))
            {
                this.LowerServicePropertyReference(helper, continuation: null, ctx, RoslynSymbols.SourceLocationOrNone(helper));
            }
        }

        CheckTerminalTails(ctx, entry);
        foreach (var lowered in ctx.Nodes)
        {
            flow.Add(lowered);
        }
    }

    private bool IsServiceFlowItemType(ITypeSymbol? type)
    {
        for (var current = type as INamedTypeSymbol; current is not null; current = current.BaseType)
        {
            if (this.HasServiceType(current, "WorkflowFlowItem`1"))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsServiceFlowDescriptor(ITypeSymbol type)
    {
        if (type is not INamedTypeSymbol named)
        {
            return false;
        }

        return this.HasServiceType(named, "WorkflowPlan`1")
            || this.IsServiceFlowItemType(named)
            || this.HasServiceType(named, "VisitPolicy`1")
            || this.HasServiceType(named, "WorkflowFlowBranch`1")
            || this.HasServiceType(named, "WorkflowFlowArm`1")
            || this.HasServiceType(named, "WorkflowSwitchCase`1")
            || this.HasServiceType(named, "WorkflowBranchCase`2")
            || this.HasServiceType(named, "WorkflowOutcomeTarget`1")
            || this.GetNodeKind(named) is not null;
    }

    private IOperation ServicePropertyOperation(IPropertySymbol property, bool allowStatic)
    {
        if ((!allowStatic && property.IsStatic) || property.SetMethod is not null ||
            RoslynSymbols.SingleDeclaration(property, this.cancellationToken) is not PropertyDeclarationSyntax syntax)
        {
            throw Invalid(property, "Declare Flow and shared targets as get-only properties with a direct expression or initializer.");
        }

        ExpressionSyntax? expression = null;
        if (syntax.ExpressionBody is { } arrow)
        {
            expression = arrow.Expression;
        }
        else if (syntax.Initializer is { } initializer &&
            syntax.AccessorList is { Accessors.Count: 1 } accessors &&
            accessors.Accessors[0] is { Body: null, ExpressionBody: null })
        {
            expression = initializer.Value;
        }
        else if (syntax.Initializer is null &&
            syntax.AccessorList is { Accessors.Count: 1 } getterAccessors &&
            getterAccessors.Accessors[0] is { Body: null, ExpressionBody.Expression: { } getterExpr })
        {
            expression = getterExpr;
        }

        if (expression is null || this.Operation(expression) is not { } operation)
        {
            throw Invalid(property, "Declare Flow and shared targets as get-only properties with a direct expression or initializer.");
        }

        this.lastInvocation = RoslynSymbols.SourceLocationOrNone(property);
        return operation;
    }

    private ImmutableArray<IOperation> ServicePlanElements(IOperation value)
    {
        var unwrapped = UnwrapServiceConversion(value);
        return unwrapped switch
        {
            ICollectionExpressionOperation collection => collection.Elements,
            IArrayCreationOperation { Initializer: { } array } => array.ElementValues,
            IObjectCreationOperation { Arguments.Length: 1 } creation
                when creation.Type is { } createdType
                    && (this.HasServiceType(createdType, "WorkflowPlan`1") || this.HasServiceType(createdType, "WorkflowFlowBranch`1")) =>
                this.ServicePlanElements(creation.Arguments[0].Value),
            IInvocationOperation { TargetMethod.Name: "Create" or "CreateBranch" or "CreateArm", Arguments.Length: 1 } builderCall
                when this.IsType(builderCall.TargetMethod.ContainingType, "Bifrost.Services.WorkflowPlanCollection") =>
                this.ServicePlanElements(builderCall.Arguments[0].Value),
            _ => throw Unsupported(value, "Declare flow items in a collection expression."),
        };
    }

    [ResourcePrimitive]
    private readonly struct PropertyScope(ServiceFlowContext context, IPropertySymbol property) : IDisposable
    {
        public void Dispose() => context.ExpandingProperties.Remove(property);
    }

    private static PropertyScope EnterProperty(ServiceFlowContext context, IPropertySymbol property)
    {
        if (!context.ExpandingProperties.Add(property))
        {
            throw Invalid(property, "A workflow descriptor property cannot reference itself recursively.");
        }

        return new PropertyScope(context, property);
    }

    private string ResolveServiceItemEntryKey(IOperation operation, ServiceFlowContext ctx)
    {
        var current = UnwrapServiceConversion(operation);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var property))
        {
            using var expansion = EnterProperty(ctx, property);
            var body = this.ServicePropertyOperation(property, allowStatic: true);
            return this.ResolveServiceItemEntryKey(body, ctx);
        }

        var call = this.RequireServiceFactoryCall(current, ctx.WorkflowType);
        return this.OccurrenceKey(call);
    }

    private string LowerServiceItem(IOperation operation, string? continuation, ServiceFlowContext ctx, string? scopedKey)
    {
        var current = UnwrapServiceConversion(operation);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var property))
        {
            return this.LowerServicePropertyReference(property, continuation, ctx, current.Syntax.GetLocation());
        }

        var call = this.RequireServiceFactoryCall(current, ctx.WorkflowType);
        return this.LowerServiceFactoryCall(call, continuation, ctx, call.Syntax.GetLocation(), scopedKey);
    }

    private string LowerServicePropertyReference(IPropertySymbol property, string? continuation, ServiceFlowContext ctx, Location referenceLocation)
    {
        var isTerminal = this.HasServiceType(property.Type, "WorkflowTerminalTarget`1");
        if (ctx.LoweredProperties.TryGetValue(property, out var existing))
        {
            if (!isTerminal && !string.Equals(existing.Continuation, continuation, StringComparison.Ordinal))
            {
                throw UnsupportedFromLocation(referenceLocation, "Only terminal Finish or Emit properties may be shared across distinct continuations.");
            }

            return existing.Key;
        }

        using var expansion = EnterProperty(ctx, property);
        var body = this.ServicePropertyOperation(property, allowStatic: true);
        var key = this.ResolveServiceItemEntryKey(body, ctx);
        ctx.LoweredProperties.Add(property, (key, continuation));
        var call = this.RequireServiceFactoryCall(UnwrapServiceConversion(body), ctx.WorkflowType);
        return this.LowerServiceFactoryCall(call, continuation, ctx, RoslynSymbols.SourceLocationOrNone(property));
    }

    private IInvocationOperation RequireServiceFactoryCall(IOperation operation, INamedTypeSymbol workflowType)
    {
        if (operation is IInvocationOperation call &&
            AuthoringSymbols.Is(call.TargetMethod.ContainingType, workflowType.BaseType))
        {
            this.lastInvocation = call.Syntax.GetLocation();
            return call;
        }

        throw Unsupported(operation, "Use the protected factory methods on Workflow<TState> or a get-only property on this workflow.");
    }

    private string LowerServiceFactoryCall(IInvocationOperation call, string? continuation, ServiceFlowContext ctx, Location nodeLocation, string? scopedKey = null)
    {
        var key = scopedKey ?? this.OccurrenceKey(call);
        if (call.TargetMethod.Name == "Dispatch")
        {
            var job = Reference(this.RequiredServiceArg(call, "job"), this.routeJobs);
            this.CheckDispatchOccurrence(ctx, call, job.Key.Name);
        }

        this.RecordOccurrence(ctx, key, nodeLocation);
        var state = ctx.Flow.State.Id;
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        switch (call.TargetMethod.Name)
        {
            case "Step":
            {
                var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
                var run = this.FlowBinding(ctx, key, "run", this.RequiredServiceArg(call, "run"), state, state);
                var node = new NodeDefinition(key, NodeKind.Step, [new(EdgeKind.Next, nextLabel, continuation)], Function: run);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Dispatch":
            {
                ctx.Nodes.Add(this.LowerServiceDispatchCall(key, call, continuation, ctx));
                return key;
            }

            case "Approve":
            {
                var grant = this.Value<string>(this.RequiredServiceArg(call, "grant"));
                var approvedLabel = this.OptionalServiceString(call, "approvedLabel") ?? "approved";
                var rejectedLabel = this.OptionalServiceString(call, "rejectedLabel") ?? "rejected";
                var rejectedTarget = this.ResolveBranchTarget(call, "onRejectedOrTimedOut", ctx);
                if (ServiceArgByName(call, "review") is { } reviewOp)
                {
                    this.ReadServiceApprovalReview(ctx, key, grant, reviewOp);
                }

                var node = new NodeDefinition(
                    key,
                    NodeKind.Approval,
                    [
                        new(EdgeKind.Approved, approvedLabel, continuation),
                        new(EdgeKind.Rejected, rejectedLabel, rejectedTarget),
                    ],
                    ApprovalGrant: grant);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Delay":
            {
                var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
                var durationArg = this.RequiredServiceArg(call, "duration");
                var durationParamType = call.TargetMethod.Parameters.FirstOrDefault(p => p.Name == "duration")?.Type;
                var isStaticDuration = durationParamType is INamedTypeSymbol namedDuration
                    && this.IsType(namedDuration, "System.TimeSpan");
                TimeSpan? staticDuration = isStaticDuration ? this.Value<TimeSpan>(durationArg) : null;
                var node = staticDuration is { } fixedDuration
                    ? new NodeDefinition(key, NodeKind.Sleep, [new(EdgeKind.Next, nextLabel, continuation)], Timeout: fixedDuration)
                    : new NodeDefinition(key, NodeKind.Sleep, [new(EdgeKind.Next, nextLabel, continuation)], Function: this.FlowBinding(ctx, key, "duration", durationArg, PlatformSchemas.Duration, state));
                node = this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state);

                ctx.Nodes.Add(staticDuration is { } declared ? node with { Timeout = declared } : node);
                return key;
            }

            case "AwaitSignal":
            {
                string signalName;
                string payloadSchema;
                if (ServiceArgByName(call, "signal") is { } signal)
                {
                    if (signal is not IPropertyReferenceOperation { Instance: null } reference ||
                        !this.signals.TryGetValue(reference.Property, out var declared))
                    {
                        throw Unsupported(signal, "Use a static get-only WorkflowSignal<TPayload> property on this service catalog.");
                    }

                    (signalName, payloadSchema, _, _) = declared;
                }
                else
                {
                    signalName = this.Value<string>(this.RequiredServiceArg(call, "signalName"));
                    payloadSchema = ServiceArgByName(call, "payloadSchema") is { } schema
                        ? this.Value<string>(schema)
                        : this.ConstructorArg<string>(this.ResolveMessageContractCreation(this.RequiredServiceArg(call, "contract")), 0);
                }

                var signaledLabel = this.OptionalServiceString(call, "signaledLabel") ?? "signaled";
                var timedOutLabel = this.OptionalServiceString(call, "timedOutLabel") ?? "timed-out";
                this.ContractTypes[("Signal:" + key, ctx.Flow.Key)] = call.TargetMethod.TypeArguments;
                var onSignaled = this.FlowBinding(ctx, key, "onSignaled", this.RequiredServiceArg(call, "onSignaled"), state, state, payloadSchema);
                var onTimedOut = ServiceArgByName(call, "onTimedOut") is { } timedOutReducer
                    ? this.FlowBinding(ctx, key, "onTimedOut", timedOutReducer, state, state)
                    : null;
                var timedOutTarget = this.ResolveBranchTarget(call, "ifTimedOut", ctx);
                var node = new NodeDefinition(
                    key,
                    NodeKind.Signal,
                    [
                        new(EdgeKind.Signaled, signaledLabel, continuation, onSignaled),
                        new(EdgeKind.TimedOut, timedOutLabel, timedOutTarget, onTimedOut),
                    ])
                {
                    Signal = new SignalDefinition(signalName, payloadSchema),
                };
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Parallel":
            {
                this.LowerServiceParallelCall(key, call, continuation, ctx, nodeLocation);
                return key;
            }

            case "RepeatWhile":
            {
                var maxIterations = this.Value<int>(this.RequiredServiceArg(call, "maxIterations"));
                var condition = this.FlowBinding(ctx, key, "condition", this.RequiredServiceArg(call, "condition"), PlatformSchemas.Boolean, state);
                var bodyElements = this.ServicePlanElements(this.RequiredServiceArg(call, "body"));
                if (bodyElements.Length == 0)
                {
                    throw Unsupported(call, "Declare at least one item in the RepeatWhile body.");
                }

                var bodyEntry = this.LowerServiceSequence(bodyElements, continuation: key, ctx);
                var iterateLabel = this.OptionalServiceString(call, "iterateLabel") ?? "iterate";
                var exitLabel = this.OptionalServiceString(call, "exitLabel") ?? "exit";
                var node = new NodeDefinition(
                    key,
                    NodeKind.Loop,
                    [
                        new(EdgeKind.Iterate, iterateLabel, bodyEntry, condition),
                        new(EdgeKind.Exit, exitLabel, continuation),
                    ],
                    MaxIterations: maxIterations);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Branch":
                this.LowerTypedBranch(key, call, continuation, ctx);
                return key;

            case "Switch":
            {
                this.LowerServiceSwitchCall(key, call, continuation, ctx);
                return key;
            }

            case "Call":
            {
                var childWorkflowType = call.TargetMethod.TypeArguments[1];
                if (!this.routeWorkflows.TryGetValue(childWorkflowType, out var child))
                {
                    throw Unsupported(call, "Include the referenced child workflow declaration in the same service.");
                }

                var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
                var subworkflow = new SubworkflowDefinition(
                    child.Key,
                    this.FlowBinding(ctx, key, "input", this.RequiredServiceArg(call, "input"), child.State.Id, state),
                    this.FlowBinding(ctx, key, "onCompleted", this.RequiredServiceArg(call, "onCompleted"), state, state, child.State.Id));
                var node = new NodeDefinition(
                    key,
                    NodeKind.Subworkflow,
                    [new(EdgeKind.Next, nextLabel, continuation)],
                    Subworkflow: subworkflow);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Finish":
            {
                var node = new NodeDefinition(key, NodeKind.End, []);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Emit":
            {
                var (schema, messageVersion) = this.ResolveServiceEmitContract(call);
                var projection = this.FlowBinding(ctx, key, "emit", this.RequiredServiceArg(call, "emit"), schema, state, TerminalEmission.ReceiptSchema);
                var node = new NodeDefinition(key, NodeKind.End, [])
                {
                    Emit = new(projection, messageVersion),
                };
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            default:
                throw Unsupported(call, $"Unsupported service flow method '{call.TargetMethod.Name}'.");
        }
    }

    private NodeDefinition LowerServiceDispatchCall(string key, IInvocationOperation call, string? continuation, ServiceFlowContext ctx)
    {
        var state = ctx.Flow.State.Id;
        var job = Reference(this.RequiredServiceArg(call, "job"), this.routeJobs);
        var request = this.FlowBinding(ctx, key, "request", this.RequiredServiceArg(call, "request"), job.Input.Id, state);
        var operationKey = ServiceArgByName(call, "operationKey") is { } op
            ? this.FlowBinding(ctx, key, "operationKey", op, PlatformSchemas.OperationKey, state)
            : null;
        var deadline = this.FlowBinding(ctx, key, "deadline", ServiceArgByName(call, "deadline") ?? this.RequiredServiceArg(call, "admissionDeadline"), PlatformSchemas.Instant, state);
        (IMethodSymbol Method, IOperation Argument)? combined = ServiceArgByName(call, "reduce") is { } reduce
            ? (this.ExhaustiveReducer(reduce), reduce)
            : null;
        var success = combined is { } onSuccess
            ? this.OutcomeBinding(onSuccess.Method, onSuccess.Argument, "Succeeded", "onSuccess", state, job.Result.Id)
            : this.FlowBinding(ctx, key, "onSuccess", this.RequiredServiceArg(call, "onSuccess"), state, state, job.Result.Id);
        var dispatch = new DispatchDefinition(job.Key, request, operationKey, deadline);

        var successLabel = this.OptionalServiceString(call, "successLabel") ?? "success";
        var explicitEdges = new List<EdgeDefinition>
        {
            new(EdgeKind.Success, successLabel, continuation, Function: success),
        };

        this.AppendDispatchOutcomeEdge(explicitEdges, call, "ifFailed", EdgeKind.Failure, "failure", ctx);
        this.AppendDispatchOutcomeEdge(explicitEdges, call, "ifCancelled", EdgeKind.Cancelled, "cancelled", ctx);
        this.AppendDispatchOutcomeEdge(explicitEdges, call, "ifSuperseded", EdgeKind.Superseded, "superseded", ctx);
        this.AppendDispatchOutcomeEdge(explicitEdges, call, "ifReviewRequired", EdgeKind.ReviewRequired, "review-required", ctx);

        var allEdges = DispatchOutcomeDefaults.Fill(explicitEdges).Select(edge =>
        {
            if (edge.Kind == EdgeKind.Success)
            {
                return edge;
            }

            var (argName, inputSchema) = edge.Kind switch
            {
                EdgeKind.Failure => ("onFailure", PlatformSchemas.Failure),
                EdgeKind.Cancelled => ("onCancelled", PlatformSchemas.Cancellation),
                EdgeKind.Superseded => ("onSuperseded", PlatformSchemas.Supersession),
                EdgeKind.ReviewRequired => ("onReviewRequired", PlatformSchemas.ReviewRequired),
                _ => throw new InvalidOperationException(),
            };

            if (combined is { } outcome)
            {
                var name = edge.Kind == EdgeKind.Failure ? "Failed" : edge.Kind.ToString();
                return edge with { Function = this.OutcomeBinding(outcome.Method, outcome.Argument, name, argName, state, inputSchema) };
            }

            return ServiceArgByName(call, argName) is { } reducer
                ? edge with { Function = this.FlowBinding(ctx, key, argName, reducer, state, state, inputSchema) }
                : edge;
        }).ToImmutableArray();

        var node = new NodeDefinition(key, NodeKind.Dispatch, allEdges, Dispatch: dispatch);
        return this.ApplyDispatchRetry(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state), call, job);
    }

    internal Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> ContractTypes { get; } = [];

    internal Dictionary<string, INamedTypeSymbol> OutcomeCases { get; } = new(StringComparer.Ordinal);

    private IMethodSymbol ExhaustiveReducer(IOperation value)
    {
        var method = this.Value<IMethodSymbol>(value);
        if (method.Parameters.Length != 2 || method.Parameters[1].Type is not INamedTypeSymbol outcome ||
            !this.HasServiceType(outcome, "DispatchOutcome`1") ||
            RoslynSymbols.SingleDeclaration(method) is not MethodDeclarationSyntax
                { ExpressionBody.Expression: SwitchExpressionSyntax expression } ||
            this.Operation(expression) is not ISwitchExpressionOperation { Value: IParameterReferenceOperation parameter } choice ||
            !AuthoringSymbols.Is(parameter.Parameter, method.Parameters[1]))
        {
            throw Unsupported(value, "Use a named static method with a switch expression over the dispatch outcome.");
        }

        foreach (var type in outcome.GetTypeMembers().Where(t => AuthoringSymbols.Is(t.BaseType, outcome)))
        {
            if (!choice.Arms.Any(arm => arm.Guard is null && arm.Pattern is ITypePatternOperation or IDeclarationPatternOperation &&
                AuthoringSymbols.Is(arm.Pattern.NarrowedType, type)))
            {
                throw Unsupported(choice, $"Handle {type.Name} with an unguarded type pattern in the outcome reducer.");
            }
        }

        return method;
    }

    private BindingReference OutcomeBinding(IMethodSymbol method, IOperation value, string name, string role, string state, string schema)
    {
        var bindingAttr = this.Attribute(method, Routes + "BindingAttribute", 1);
        var prefix = (RoslynSymbols.TryGetConstructorArg(bindingAttr, 0, out var prefixArg) ? prefixArg.Value as string : null)
            ?? throw Invalid(method, "BindingAttribute requires a non-null identifier.");
        var identity = prefix + ":" + role;
        var id = identity.Length <= 128 ? identity : "wf:" + PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(identity));
        var outcome = (INamedTypeSymbol)method.Parameters[1].Type;
        this.OutcomeCases[id] = outcome.GetTypeMembers(name).Single();
        return ServiceBuilder.DeclareBinding(this.RegisterBinding(id, new BindingImplementation.Named(method), ServiceRole.Coordinator, value), state, state, schema);
    }

    private void AppendDispatchOutcomeEdge(
        List<EdgeDefinition> edges,
        IInvocationOperation call,
        string parameterName,
        EdgeKind kind,
        string defaultLabel,
        ServiceFlowContext ctx)
    {
        if (ServiceArgByName(call, parameterName) is not { } targetOp)
        {
            return;
        }

        var (targetKey, label) = this.ResolveServiceOutcomeTarget(targetOp, defaultLabel, ctx);
        edges.Add(new(kind, label, targetKey));
    }

    private (string? TargetKey, string Label) ResolveServiceOutcomeTarget(IOperation operation, string defaultLabel, ServiceFlowContext ctx)
    {
        var unwrapped = UnwrapServiceConversion(operation);
        if (unwrapped.Type?.SpecialType == SpecialType.System_String)
        {
            return (this.Value<string>(unwrapped), defaultLabel);
        }

        if (unwrapped is IInvocationOperation { TargetMethod.Name: "To" } toCall &&
            this.HasServiceType(toCall.TargetMethod.ContainingType, "WorkflowOutcomeTarget`1"))
        {
            var label = this.OptionalServiceString(toCall, "label") ?? defaultLabel;
            if (ServiceArgByName(toCall, "terminal") is { } terminalOp)
            {
                return (this.LowerServiceTerminalTarget(terminalOp, ctx), label);
            }

            if (ServiceArgByName(toCall, "targetKey") is { } keyOp)
            {
                return (this.Value<string>(keyOp), label);
            }

            return (null, label);
        }

        return (this.LowerServiceTerminalTarget(unwrapped, ctx), defaultLabel);
    }

    private string? ResolveBranchTarget(IInvocationOperation call, string parameterName, ServiceFlowContext ctx)
    {
        var branch = ServiceArgByName(call, parameterName);
        if (branch is null)
        {
            return null;
        }

        var unwrapped = UnwrapServiceConversion(branch);
        if (TryGetWorkflowProperty(unwrapped, ctx.WorkflowType, out var prop) &&
            this.HasServiceType(prop.Type, "WorkflowTerminalTarget`1"))
        {
            return this.LowerServicePropertyReference(prop, continuation: null, ctx, unwrapped.Syntax.GetLocation());
        }

        if (unwrapped is IInvocationOperation { TargetMethod.Name: "Finish" or "Emit" } terminalCall &&
            AuthoringSymbols.Is(terminalCall.TargetMethod.ContainingType, ctx.WorkflowType.BaseType))
        {
            return this.LowerServiceFactoryCall(terminalCall, continuation: null, ctx, terminalCall.Syntax.GetLocation());
        }

        var items = this.ServicePlanElements(unwrapped);
        return items.Length == 0 ? null : this.LowerServiceSequence(items, continuation: null, ctx);
    }

    private string LowerServiceTerminalTarget(IOperation operation, ServiceFlowContext ctx)
    {
        var current = UnwrapServiceConversion(operation);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var property))
        {
            if (!this.HasServiceType(property.Type, "WorkflowTerminalTarget`1"))
            {
                throw Invalid(property, "Declare shared terminal targets with WorkflowTerminalTarget<TState> using Finish or Emit.");
            }

            return this.LowerServicePropertyReference(property, continuation: null, ctx, current.Syntax.GetLocation());
        }

        var call = this.RequireServiceFactoryCall(current, ctx.WorkflowType);
        if (call.TargetMethod.Name is not ("Finish" or "Emit"))
        {
            throw Unsupported(call, "Supply a Finish or Emit terminal target.");
        }

        return this.LowerServiceFactoryCall(call, continuation: null, ctx, call.Syntax.GetLocation());
    }

    private void LowerServiceParallelCall(
        string forkKey,
        IInvocationOperation call,
        string? continuation,
        ServiceFlowContext ctx,
        Location forkLocation)
    {
        var state = ctx.Flow.State.Id;
        var joinKey = this.Value<string>(this.RequiredServiceArg(call, "joinKey"));
        var joinLoc = this.RequiredServiceArg(call, "joinKey").Syntax.GetLocation();
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{joinKey}"] = joinLoc;
        this.RecordOccurrence(ctx, joinKey, joinLoc);
        this.RecordNodeLocation(ctx.Flow.Key, joinKey, joinLoc);

        var armElements = Elements(this.RequiredServiceArg(call, "arms"));
        var forkEdges = new List<EdgeDefinition>(armElements.Length);
        var joinSources = new List<string>(armElements.Length);
        var joinSourceSet = new HashSet<string>(StringComparer.Ordinal);

        foreach (var armElement in armElements)
        {
            var (explicitLabel, armPlan, armLocation) = this.ResolveServiceArm(armElement, ctx);
            if (armPlan.Length == 0)
            {
                throw UnsupportedFromLocation(armLocation, "Declare at least one item in each Parallel arm.");
            }

            var beforeCount = ctx.Nodes.Count;
            var armEntry = this.LowerServiceSequence(armPlan, continuation: joinKey, ctx);
            var armLabel = explicitLabel ?? armEntry;
            forkEdges.Add(new(EdgeKind.Next, armLabel, armEntry));
            CollectParallelJoinSources(ctx.Nodes, beforeCount, joinKey, joinSourceSet, joinSources);
        }

        var forkNode = new NodeDefinition(forkKey, NodeKind.Fork, [.. forkEdges]);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{forkKey}"] = forkLocation;
        this.RecordNodeLocation(ctx.Flow.Key, forkKey, forkLocation);
        ctx.Nodes.Add(this.ApplyServicePolicies(forkNode, call, ctx.Flow.Key, ctx.WorkflowType, state));

        var merge = this.FlowBinding(ctx, joinKey, "merge", this.RequiredServiceArg(call, "merge"), state, state, PlatformSchemas.JoinArms);
        var joinNextLabel = this.OptionalServiceString(call, "joinNextLabel") ?? "next";
        var joinNode = new NodeDefinition(
            joinKey,
            NodeKind.Join,
            [new(EdgeKind.Next, joinNextLabel, continuation)],
            Function: merge,
            JoinSources: [.. joinSources]);
        ctx.Nodes.Add(this.ApplyVisitPolicy(joinNode, ServiceArgByName(call, "joinPolicy"), ctx.Flow.Key, ctx.WorkflowType, state));
    }

    private static void CollectParallelJoinSources(
        List<NodeDefinition> nodes,
        int beforeCount,
        string joinKey,
        HashSet<string> joinSourceSet,
        List<string> joinSources)
    {
        for (var index = beforeCount; index < nodes.Count; index++)
        {
            var emitted = nodes[index];
            if (emitted.Edges.Any(edge => string.Equals(edge.Target, joinKey, StringComparison.Ordinal))
                && joinSourceSet.Add(emitted.Key))
            {
                joinSources.Add(emitted.Key);
            }
        }
    }

    private (string? Label, ImmutableArray<IOperation> Elements, Location Location) ResolveServiceArm(
        IOperation operation,
        ServiceFlowContext ctx)
    {
        var current = UnwrapServiceConversion(operation);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var prop))
        {
            current = UnwrapServiceConversion(this.ServicePropertyOperation(prop, allowStatic: true));
        }

        if (current is ICollectionExpressionOperation collection)
        {
            return (null, collection.Elements, collection.Syntax.GetLocation());
        }

        if (current is IInvocationOperation { TargetMethod.Name: "CreateArm", Arguments.Length: 1 } builderCall &&
            this.IsType(builderCall.TargetMethod.ContainingType, "Bifrost.Services.WorkflowPlanCollection"))
        {
            return (null, this.ServicePlanElements(builderCall.Arguments[0].Value), builderCall.Syntax.GetLocation());
        }

        var call = this.RequireServiceFactoryCall(current, ctx.WorkflowType);
        if (call.TargetMethod.Name != "Arm")
        {
            throw Unsupported(call, "Declare each Parallel branch as a collection expression [...] or Arm(label, [...]).");
        }

        return (
            this.OptionalServiceString(call, "label"),
            this.ServicePlanElements(this.RequiredServiceArg(call, "flow")),
            call.Syntax.GetLocation());
    }

    private void LowerServiceSwitchCall(string branchKey, IInvocationOperation call, string? continuation, ServiceFlowContext ctx)
    {
        var state = ctx.Flow.State.Id;
        var caseElements = Elements(this.RequiredServiceArg(call, "cases"));
        var branchEdges = new List<EdgeDefinition>(caseElements.Length + 1);

        foreach (var caseElement in caseElements)
        {
            var whenCall = this.ResolveWhenCall(caseElement, ctx);
            var label = this.Value<string>(this.RequiredServiceArg(whenCall, "label"));
            var guard = this.FlowBinding(ctx, branchKey, "guard:" + label, this.RequiredServiceArg(whenCall, "guard"), PlatformSchemas.Boolean, state);
            var casePlan = this.ServicePlanElements(this.RequiredServiceArg(whenCall, "flow"));
            if (casePlan.Length == 0)
            {
                throw Unsupported(whenCall, "Declare at least one item in each When case.");
            }

            var caseEntry = this.LowerServiceSequence(casePlan, continuation, ctx);
            branchEdges.Add(new(EdgeKind.Case, label, caseEntry, guard));
        }

        string? otherwiseTarget;
        if (ServiceArgByName(call, "otherwise") is { } otherwiseOp)
        {
            var otherwisePlan = this.ServicePlanElements(otherwiseOp);
            otherwiseTarget = otherwisePlan.Length == 0
                ? continuation
                : this.LowerServiceSequence(otherwisePlan, continuation, ctx);
        }
        else
        {
            otherwiseTarget = continuation;
        }

        var otherwiseLabel = this.OptionalServiceString(call, "otherwiseLabel") ?? "otherwise";
        branchEdges.Add(new(EdgeKind.Otherwise, otherwiseLabel, otherwiseTarget));

        var branchNode = new NodeDefinition(branchKey, NodeKind.Branch, [.. branchEdges]);
        ctx.Nodes.Add(this.ApplyServicePolicies(branchNode, call, ctx.Flow.Key, ctx.WorkflowType, state));
    }

    private IInvocationOperation ResolveWhenCall(IOperation operation, ServiceFlowContext ctx)
    {
        var current = UnwrapServiceConversion(operation);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var prop))
        {
            current = UnwrapServiceConversion(this.ServicePropertyOperation(prop, allowStatic: true));
        }

        var call = this.RequireServiceFactoryCall(current, ctx.WorkflowType);
        if (call.TargetMethod.Name != "When")
        {
            throw Unsupported(call, "Use When(...) to declare each Switch case.");
        }

        return call;
    }

    private (string Schema, int Version) ResolveServiceEmitContract(IInvocationOperation call)
    {
        var contractOp = this.RequiredServiceArg(call, "contract");
        var creation = this.ResolveMessageContractCreation(contractOp);
        return (this.ConstructorArg<string>(creation, 0), this.ConstructorArg<int>(creation, 1));
    }

    private IObjectCreationOperation ResolveMessageContractCreation(IOperation value)
    {
        var unwrapped = Unwrap(value);
        if (unwrapped is IObjectCreationOperation literal)
        {
            return literal;
        }

        if (unwrapped is IPropertyReferenceOperation { Instance: null } reference)
        {
            if (reference.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared))
            {
                throw Invalid(reference.Property, "Declare the message contract in its initializer; a static constructor may replace it.");
            }

            return this.Initializer(reference.Property, isStatic: true);
        }

        throw Unsupported(value, "Supply a message contract literal or a static get-only contract property.");
    }

    private void ReadServiceApprovalReview(ServiceFlowContext ctx, string nodeKey, string grant, IOperation reviewOp)
    {
        var current = Unwrap(reviewOp);
        if (TryGetWorkflowProperty(current, ctx.WorkflowType, out var workflowProp))
        {
            current = Unwrap(this.ServicePropertyOperation(workflowProp, allowStatic: true));
        }
        else if (current is IPropertyReferenceOperation { Instance: null } staticProp)
        {
            if (staticProp.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared))
            {
                throw Invalid(staticProp.Property, "Declare the approval review in its initializer; a static constructor may replace it.");
            }

            current = this.Initializer(staticProp.Property, isStatic: true);
        }

        this.ReadApprovalReviewValue(ctx.ServiceKey, ctx.Flow.Key, nodeKey, grant, current);
    }

    private NodeDefinition ApplyServicePolicies(
        NodeDefinition node,
        IInvocationOperation call,
        VersionedKey workflowKey,
        INamedTypeSymbol workflowType,
        string state)
    {
        var result = this.ApplyVisitPolicy(node, ServiceArgByName(call, "policy"), workflowKey, workflowType, state);
        if (ServiceArgByName(call, "timeout") is { } directTimeout)
        {
            result = result with { Timeout = this.Value<TimeSpan>(directTimeout) };
        }

        return result;
    }

    private NodeDefinition ApplyVisitPolicy(
        NodeDefinition node,
        IOperation? policyOp,
        VersionedKey workflowKey,
        INamedTypeSymbol workflowType,
        string state)
    {
        if (policyOp is null)
        {
            return node;
        }

        var current = Unwrap(policyOp);
        if (TryGetWorkflowProperty(current, workflowType, out var workflowProp))
        {
            current = Unwrap(this.ServicePropertyOperation(workflowProp, allowStatic: true));
        }
        else if (current is IPropertyReferenceOperation { Instance: null } staticProp)
        {
            if (staticProp.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared))
            {
                throw Invalid(staticProp.Property, "Declare the visit policy in its initializer; a static constructor may replace it.");
            }

            current = Unwrap(this.Initializer(staticProp.Property, isStatic: true));
        }

        if (current is not IObjectCreationOperation creation ||
            creation.Type is not { } createdType ||
            !this.HasServiceType(createdType, "VisitPolicy`1"))
        {
            throw Unsupported(policyOp, "Supply a VisitPolicy<TState> literal or a get-only VisitPolicy<TState> property.");
        }

        ReadVisitPolicySlots(
            creation,
            out var retryOp,
            out var timeoutOp,
            out var compensationOp,
            out var contextOp,
            out var diagnosticOp,
            out var actionOp);

        var action = this.RouteActionReference(actionOp, workflowType, out var actionModel, out var actionResolution);
        CompensationDefinition? compensation = node.Compensation;
        WorkflowActionReferenceModel? inverseModel = null;
        var inverseResolution = WorkflowActionReferenceResolution.Missing;
        string? inverseIdentity = null;
        if (compensationOp is not null)
        {
            compensation = this.RouteCompensation(
                compensationOp,
                workflowType,
                state,
                out inverseModel,
                out inverseResolution,
                out inverseIdentity);
        }

        if (actionResolution != WorkflowActionReferenceResolution.Missing || compensationOp is not null)
        {
            this.RecordNodeActionInfo(
                workflowKey,
                node.Key,
                new WorkflowNodeActionInfo(
                    actionModel,
                    actionResolution,
                    compensation is not null,
                    inverseModel,
                    inverseResolution,
                    inverseIdentity));
        }

        var dispatchJob = node.Dispatch is { } dispatch
            ? this.routeJobs.Values.First(job => job.Key == dispatch.Job)
            : null;
        return node with
        {
            Retry = retryOp is not null ? this.RouteRetry(retryOp, dispatchJob) : node.Retry,
            Timeout = timeoutOp is not null ? this.Value<TimeSpan>(timeoutOp) : node.Timeout,
            Compensation = compensation,
            Context = contextOp is not null ? this.Value<string>(contextOp) : node.Context,
            Diagnostic = diagnosticOp is not null ? this.Value<string>(diagnosticOp) : node.Diagnostic,
            Action = action ?? node.Action,
        };
    }

    private static void ReadVisitPolicySlots(
        IObjectCreationOperation creation,
        out IOperation? retryOp,
        out IOperation? timeoutOp,
        out IOperation? compensationOp,
        out IOperation? contextOp,
        out IOperation? diagnosticOp,
        out IOperation? actionOp)
    {
        retryOp = null;
        timeoutOp = null;
        compensationOp = null;
        contextOp = null;
        diagnosticOp = null;
        actionOp = null;

        foreach (var arg in creation.Arguments)
        {
            if (arg.ArgumentKind == ArgumentKind.DefaultValue || IsServiceArgAbsent(arg.Value))
            {
                continue;
            }

            AssignVisitPolicySlot(
                arg.Parameter?.Name,
                Unwrap(arg.Value),
                ref retryOp,
                ref timeoutOp,
                ref compensationOp,
                ref contextOp,
                ref diagnosticOp,
                ref actionOp);
        }

        if (creation.Initializer is not { } initializer)
        {
            return;
        }

        foreach (var init in initializer.Initializers)
        {
            if (init is not ISimpleAssignmentOperation { Target: IPropertyReferenceOperation propRef } assignment ||
                IsServiceArgAbsent(assignment.Value))
            {
                continue;
            }

            AssignVisitPolicySlot(
                propRef.Property.Name,
                Unwrap(assignment.Value),
                ref retryOp,
                ref timeoutOp,
                ref compensationOp,
                ref contextOp,
                ref diagnosticOp,
                ref actionOp);
        }
    }

    private static void AssignVisitPolicySlot(
        string? slotName,
        IOperation val,
        ref IOperation? retryOp,
        ref IOperation? timeoutOp,
        ref IOperation? compensationOp,
        ref IOperation? contextOp,
        ref IOperation? diagnosticOp,
        ref IOperation? actionOp)
    {
        switch (slotName)
        {
            case "Retry":
                retryOp = val;
                break;
            case "Timeout":
                timeoutOp = val;
                break;
            case "Compensation":
                compensationOp = val;
                break;
            case "Context":
                contextOp = val;
                break;
            case "Diagnostic":
                diagnosticOp = val;
                break;
            case "Action":
                actionOp = val;
                break;
        }
    }

    private string? OptionalServiceString(IInvocationOperation call, string parameterName) =>
        ServiceArgByName(call, parameterName) is { } arg ? this.Value<string>(arg) : null;

    private IOperation RequiredServiceArg(IInvocationOperation call, string parameterName) =>
        ServiceArgByName(call, parameterName)
        ?? throw Unsupported(call, $"Supply a value for '{parameterName}'.");

    private static IOperation? ServiceArgByName(IInvocationOperation call, string parameterName)
    {
        var argument = call.Arguments.FirstOrDefault(a => a.Parameter?.Name == parameterName);
        if (argument is null || argument.ArgumentKind == ArgumentKind.DefaultValue || IsServiceArgAbsent(argument.Value))
        {
            return null;
        }

        return Unwrap(argument.Value);
    }

    private static bool IsServiceArgAbsent(IOperation value)
    {
        if (IsAbsent(value))
        {
            return true;
        }

        return Unwrap(value) is IDefaultValueOperation { Type: INamedTypeSymbol { MetadataName: "ImmutableArray`1" } };
    }

    private static IOperation UnwrapServiceConversion(IOperation value) =>
        RoslynUnwrap.ImplicitConversions(value) ?? value;

    private static bool TryGetWorkflowProperty(IOperation operation, INamedTypeSymbol workflowType, out IPropertySymbol property)
    {
        if (operation is IPropertyReferenceOperation reference &&
            AuthoringSymbols.Is(reference.Property.ContainingType, workflowType) &&
            (reference.Instance is null ||
             reference.Instance is IInstanceReferenceOperation { ReferenceKind: InstanceReferenceKind.ContainingTypeInstance }))
        {
            property = reference.Property;
            return true;
        }

        property = null!;
        return false;
    }

    private static DeclarationException UnsupportedFromLocation(Location location, string message) =>
        new(new("BF002", "declaration", message) { Source = Source(location) }, location);

    private sealed class ServiceFlowContext(INamedTypeSymbol workflowType, string serviceKey, WorkflowBuilder<object> flow)
    {
        internal INamedTypeSymbol WorkflowType { get; } = workflowType;

        internal string ServiceKey { get; } = serviceKey;

        internal WorkflowBuilder<object> Flow { get; } = flow;

        internal Dictionary<string, Location> Occurrences { get; } = new(StringComparer.Ordinal);

        internal List<(string Key, Location Use, Location Terminal)> Tails { get; } = [];

        internal FragmentTrace? Fragment { get; set; }

        internal Dictionary<string, bool> DispatchKeys { get; } = new(StringComparer.Ordinal);

        internal List<NodeDefinition> Nodes { get; } = [];

        internal Dictionary<IPropertySymbol, (string Key, string? Continuation)> LoweredProperties { get; } =
            new(SymbolEqualityComparer.Default);

        internal HashSet<IPropertySymbol> ExpandingProperties { get; } =
            new(SymbolEqualityComparer.Default);
    }
}
