using Bifrost.Generators.Models;
using Bifrost.Generators.ServiceModel;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private NodeDefinition LowerRouteNode(RouteNode node, VersionedKey workflowKey, INamedTypeSymbol workflowType, string state)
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
            case NodeKind.Sleep:
            {
                var sleepDuration = Optional("Duration");
                var sleepTimeout = Optional("Timeout");
                var sleepSelector = Optional("SelectDuration");
                if (sleepDuration is not null && sleepTimeout is not null)
                {
                    throw Invalid(node.Property, "Configure Duration without also setting Timeout on a Sleep node.");
                }

                var effectiveDuration = sleepDuration ?? sleepTimeout;
                if ((effectiveDuration is not null) == (sleepSelector is not null))
                {
                    throw Invalid(node.Property, "Configure either Duration or SelectDuration on a Sleep node, not both.");
                }

                definition = WithDefault(definition, EdgeKind.Next, "next") with
                {
                    Timeout = effectiveDuration is not null ? this.Value<TimeSpan>(effectiveDuration) : null,
                    Function = sleepSelector is not null ? this.RouteFunction(sleepSelector, PlatformSchemas.Duration, state) : null,
                };
                break;
            }
            case NodeKind.Signal:
            {
                var signalName = this.ConstructorArg<string>(node.Creation, 0);
                var payloadSchema = this.ResolveRouteSignalPayloadSchema(node.Creation);
                var onSignaled = this.RouteFunction(settings["OnSignaled"], state, state, payloadSchema);
                var onTimedOut = Optional("OnTimedOut") is { } timedOutFn
                    ? this.RouteFunction(timedOutFn, state, state)
                    : null;
                definition = WithDefault(WithDefault(definition, EdgeKind.Signaled, "signaled"), EdgeKind.TimedOut, "timed-out");
                definition = definition with
                {
                    Signal = new SignalDefinition(signalName, payloadSchema),
                    Edges =
                    [
                        .. definition.Edges.Select(e => e.Kind switch
                        {
                            EdgeKind.Signaled => e with { Function = onSignaled },
                            EdgeKind.TimedOut => e with { Function = onTimedOut },
                            _ => e,
                        }),
                    ],
                };
                break;
            }
            case NodeKind.Subworkflow:
                var childType = ((INamedTypeSymbol)node.Property.Type).TypeArguments[2];
                if (!this.routeWorkflows.TryGetValue(childType, out var child))
                {
                    throw Invalid(node.Property, "Include the referenced child workflow declaration in the same service.");
                }

                definition = WithDefault(definition, EdgeKind.Next, "next") with
                {
                    Subworkflow = this.HasType(node.Property.Type, "AwaitFirstChild`3")
                        ? new(child.Key, this.RouteFunction(settings["Select"], SubworkflowDefinition.SelectionSchema(child.State.Id), state),
                            this.RouteFunction(settings["OnFirst"], state, state, SubworkflowDefinition.CompletionSchema(child.State.Id)))
                        {
                            MaxOutstanding = this.Value<int>(settings["MaxOutstanding"]),
                        }
                        : new(child.Key, this.RouteFunction(settings["Input"], child.State.Id, state),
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

        var actionOp = Optional("Action");
        var action = this.RouteActionReference(actionOp, workflowType, out var actionModel, out var actionResolution);
        var compensationOp = Optional("Compensation");
        CompensationDefinition? compensation = null;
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

        if (actionResolution != WorkflowActionReferenceResolution.Missing || compensation is not null)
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

        var retryJob = node.Kind == NodeKind.Dispatch ? Reference(settings["Job"], this.routeJobs) : null;
        return definition with
        {
            Retry = Optional("Retry") is { } retry ? this.RouteRetry(retry, retryJob) : null,
            Timeout = Optional("Timeout") is { } timeout ? this.Value<TimeSpan>(timeout) : definition.Timeout,
            Context = Optional("Context") is { } context ? this.Value<string>(context) : null,
            Diagnostic = Optional("Diagnostic") is { } diagnostic ? this.Value<string>(diagnostic) : null,
            Compensation = compensation,
            Action = action,
        };
    }

    private string ResolveRouteSignalPayloadSchema(IObjectCreationOperation signalCreation)
    {
        var secondArg = signalCreation.Arguments.Single(a => a.Parameter?.Ordinal == 1).Value;
        var unwrapped = Unwrap(secondArg);
        if (unwrapped.Type?.SpecialType == SpecialType.System_String)
        {
            return this.Value<string>(unwrapped);
        }

        var contractCreation = this.ResolveMessageContractCreation(unwrapped);
        return this.ConstructorArg<string>(contractCreation, 0);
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

    private NodeDefinition ApplyDispatchRetry(NodeDefinition node, IInvocationOperation call, JobBuilder<object, object> job)
    {
        if (!call.TargetMethod.Parameters.Any(parameter => parameter.Name == "retry"))
        {
            return node;
        }

        if (ServiceArgByName(call, "retry") is { } direct)
        {
            if (node.Retry is not null)
            {
                throw Unsupported(direct, Retry.DuplicatePolicy);
            }

            node = node with { Retry = this.RouteRetry(direct, job) };
        }

        if (node.Retry is { } budget)
        {
            var source = ServiceArgByName(call, "retry") ?? ServiceArgByName(call, "policy") ?? call;
            ValidateBudget(budget, job, source, source);
        }

        return node;
    }

    private static void ValidateBudget(RetryPolicy budget, JobBuilder<object, object>? job, IOperation attempts, IOperation delay)
    {
        if (Retry.Error(budget.MaxAttempts, budget.Delay, job?.Build().Recovery) is { } error)
        {
            throw Unsupported(error == Retry.DelayRange ? delay : attempts, error);
        }
    }

    private RetryPolicy RouteRetry(IOperation value, JobBuilder<object, object>? job = null)
    {
        if (value is IInvocationOperation { TargetMethod.Name: "UpTo" } factory &&
            this.HasServiceType(factory.TargetMethod.ContainingType, "Retry"))
        {
            var attempts = this.RequiredServiceArg(factory, "maxAttempts");
            var delay = ServiceArgByName(factory, "delay");
            var budget = new RetryPolicy(this.Value<int>(attempts),
                delay is null or IDefaultValueOperation ? TimeSpan.Zero : this.Value<TimeSpan>(delay));
            ValidateBudget(budget, job, attempts, delay ?? factory);
            return budget;
        }

        if (value is not IObjectCreationOperation creation)
        {
            throw Unsupported(value, "Declare the retry budget and delay in the initializer.");
        }

        RequirePositional(creation);
        var policy = new RetryPolicy(this.ConstructorArg<int>(creation, 0), this.ConstructorArg<TimeSpan>(creation, 1));
        ValidateBudget(policy, job, creation, creation);
        return policy;
    }

    private WorkflowActionReference? RouteActionReference(
        IOperation? value,
        INamedTypeSymbol workflowType,
        out WorkflowActionReferenceModel? model,
        out WorkflowActionReferenceResolution resolution)
    {
        if (value is null || IsServiceArgAbsent(value))
        {
            model = null;
            resolution = WorkflowActionReferenceResolution.Missing;
            return null;
        }

        var current = Unwrap(value);
        if (TryGetWorkflowProperty(current, workflowType, out var workflowProp))
        {
            if (workflowProp.SetMethod is not null
                || workflowProp.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is not PropertyDeclarationSyntax wfSyntax)
            {
                model = null;
                resolution = WorkflowActionReferenceResolution.DynamicOrInvalid;
                return null;
            }

            var expr = wfSyntax.ExpressionBody?.Expression ?? wfSyntax.Initializer?.Value;
            if (expr is null || this.Operation(expr) is not { } resolvedOp)
            {
                model = null;
                resolution = WorkflowActionReferenceResolution.DynamicOrInvalid;
                return null;
            }

            current = Unwrap(resolvedOp);
        }
        else if (current is IPropertyReferenceOperation { Instance: null } staticProp)
        {
            if (staticProp.Property.SetMethod is not null
                || staticProp.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared)
                || staticProp.Property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is not PropertyDeclarationSyntax stSyntax)
            {
                model = null;
                resolution = WorkflowActionReferenceResolution.DynamicOrInvalid;
                return null;
            }

            var expr = stSyntax.ExpressionBody?.Expression ?? stSyntax.Initializer?.Value;
            if (expr is null || this.Operation(expr) is not { } resolvedOp)
            {
                model = null;
                resolution = WorkflowActionReferenceResolution.DynamicOrInvalid;
                return null;
            }

            current = Unwrap(resolvedOp);
        }

        if (current is IObjectCreationOperation creation
            && creation.Type is INamedTypeSymbol createdType
            && this.IsType(createdType, "Bifrost.Definitions.WorkflowActionReference")
            && creation.Initializer is null
            && creation.Arguments.Length == 3)
        {
            var arg0 = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 0)?.Value;
            var arg1 = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 1)?.Value;
            var arg2 = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 2)?.Value;
            if (arg0?.ConstantValue is { HasValue: true, Value: string domain } && !string.IsNullOrWhiteSpace(domain) &&
                arg1?.ConstantValue is { HasValue: true, Value: string objectType } && !string.IsNullOrWhiteSpace(objectType) &&
                arg2?.ConstantValue is { HasValue: true, Value: string action } && !string.IsNullOrWhiteSpace(action))
            {
                model = new WorkflowActionReferenceModel(domain, objectType, action);
                resolution = WorkflowActionReferenceResolution.Resolved;
                return new WorkflowActionReference(domain, objectType, action);
            }
        }

        model = null;
        resolution = WorkflowActionReferenceResolution.DynamicOrInvalid;
        return null;
    }

    private CompensationDefinition RouteCompensation(
        IOperation value,
        INamedTypeSymbol workflowType,
        string state,
        out WorkflowActionReferenceModel? inverseModel,
        out WorkflowActionReferenceResolution inverseResolution,
        out string? inverseIdentity)
    {
        var current = Unwrap(value);
        if (TryGetWorkflowProperty(current, workflowType, out var workflowProp))
        {
            current = Unwrap(this.ServicePropertyOperation(workflowProp, allowStatic: true));
        }
        else if (current is IPropertyReferenceOperation { Instance: null } staticProp)
        {
            if (staticProp.Property.ContainingType.StaticConstructors.Any(ctor => !ctor.IsImplicitlyDeclared))
            {
                throw Invalid(staticProp.Property, "Declare compensation in its initializer; a static constructor may replace it.");
            }

            current = Unwrap(this.Initializer(staticProp.Property, isStatic: true));
        }

        if (current is IObjectCreationOperation creation)
        {
            var keyArg = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 0)?.Value
                ?? throw Unsupported(creation, "Declare the compensation key and reducer in the initializer.");
            var runArg = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 1)?.Value
                ?? throw Unsupported(creation, "Declare the compensation key and reducer in the initializer.");
            IOperation? inverseOp = null;
            var invArg = creation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 2);
            if (invArg is not null && invArg.ArgumentKind != ArgumentKind.DefaultValue && !IsServiceArgAbsent(invArg.Value))
            {
                inverseOp = Unwrap(invArg.Value);
            }

            if (creation.Initializer is { } initializer)
            {
                inverseOp = ReadCompensationInitializerInverse(initializer, inverseOp);
            }

            var key = this.Value<string>(keyArg);
            var function = this.RouteFunction(runArg, state, state, PlatformSchemas.Compensation);
            var inverseRef = this.RouteActionReference(inverseOp, workflowType, out inverseModel, out inverseResolution);
            inverseIdentity = inverseModel is not null
                ? $"{inverseModel.DomainName}/{inverseModel.ObjectTypeName}/{inverseModel.ActionName}"
                : null;
            return new CompensationDefinition(key, function)
            {
                InverseAction = inverseRef,
            };
        }

        if (current is IInvocationOperation call)
        {
            var methodName = call.TargetMethod.Name;
            var owner = call.TargetMethod.ContainingType;
            var isWorkflowHelper = AuthoringSymbols.Is(owner, workflowType.BaseType);
            var isCompensationStatic = this.HasType(owner, "Compensation`1");

            if ((isWorkflowHelper && methodName == "Compensate")
                || (isCompensationStatic && methodName == "Pure"))
            {
                var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
                var run = this.RouteFunction(this.RequiredServiceArg(call, "run"), state, state, PlatformSchemas.Compensation);
                var inverseRef = this.RouteActionReference(ServiceArgByName(call, "inverseAction"), workflowType, out inverseModel, out inverseResolution);
                inverseIdentity = inverseModel is not null
                    ? $"{inverseModel.DomainName}/{inverseModel.ObjectTypeName}/{inverseModel.ActionName}"
                    : null;
                return new CompensationDefinition(key, run)
                {
                    InverseAction = inverseRef,
                };
            }

            if ((isWorkflowHelper && methodName == "CompensateJob")
                || (isCompensationStatic && methodName == "FromJob"))
            {
                var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
                var job = Reference(this.RequiredServiceArg(call, "job"), this.routeJobs);
                var req = this.RouteFunction(this.RequiredServiceArg(call, "request"), job.Input.Id, state, PlatformSchemas.Compensation);
                var apply = ServiceArgByName(call, "onSuccess") is { } onSucc
                    ? this.RouteFunction(onSucc, state, state, job.Result.Id)
                    : null;
                var opKey = ServiceArgByName(call, "operationKey") is { } opArg
                    ? this.RouteFunction(opArg, PlatformSchemas.OperationKey, state, PlatformSchemas.Compensation)
                    : null;
                var deadline = ServiceArgByName(call, "admissionDeadline") is { } dlArg
                    ? this.RouteFunction(dlArg, PlatformSchemas.Instant, state, PlatformSchemas.Compensation)
                    : null;
                var retry = ServiceArgByName(call, "retry") is { } retryArg
                    ? this.RouteRetry(retryArg, job)
                    : null;
                var inverseRef = this.RouteActionReference(ServiceArgByName(call, "inverseAction"), workflowType, out inverseModel, out inverseResolution);
                inverseIdentity = inverseModel is not null
                    ? $"{inverseModel.DomainName}/{inverseModel.ObjectTypeName}/{inverseModel.ActionName}"
                    : null;
                return new CompensationDefinition(key)
                {
                    Dispatch = new CompensationDispatchDefinition(job.Key, req, opKey, deadline, apply, retry),
                    InverseAction = inverseRef,
                };
            }
        }

        throw Unsupported(value, "Declare compensation with new Compensation<TState>(...), Compensation<TState>.FromJob(...), Compensate(...), or CompensateJob(...).");
    }

    private static IOperation? ReadCompensationInitializerInverse(
        IObjectOrCollectionInitializerOperation initializer,
        IOperation? currentInverse)
    {
        var inverseOp = currentInverse;
        foreach (var init in initializer.Initializers)
        {
            if (init is not ISimpleAssignmentOperation { Target: IPropertyReferenceOperation { Property.Name: "InverseAction" } } assign
                || IsServiceArgAbsent(assign.Value))
            {
                throw Unsupported(init, "Only InverseAction may be assigned in a Compensation<TState> object initializer.");
            }

            inverseOp = Unwrap(assign.Value);
        }

        return inverseOp;
    }

    private static NodeDefinition WithDefault(NodeDefinition node, EdgeKind kind, string label) =>
        node.Edges.Any(e => e.Kind == kind) ? node : node with { Edges = node.Edges.Add(new(kind, label)) };
}
