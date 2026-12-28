// =============================================================================
// <copyright file="DeclarationInterpreter.Imperative.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text;
using Bifrost.Analyzers.Shared;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.FlowAnalysis;
using Microsoft.CodeAnalysis.Operations;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private sealed class ImperativeContext(
        ServiceFlowContext flow,
        IMethodSymbol body,
        IParameterSymbol workflowParameter,
        IParameterSymbol stateParameter,
        IReadOnlyDictionary<TextSpan, ImmutableArray<ILocalSymbol>> liveAtSuspensions,
        string? scopePrefix = null)
    {
        internal ServiceFlowContext Flow { get; } = flow;

        internal IMethodSymbol Body { get; } = body;

        internal IParameterSymbol WorkflowParameter { get; } = workflowParameter;

        internal IParameterSymbol StateParameter { get; } = stateParameter;

        internal IReadOnlyDictionary<TextSpan, ImmutableArray<ILocalSymbol>> LiveAtSuspensions { get; } = liveAtSuspensions;

        internal string? ScopePrefix { get; } = scopePrefix;

        internal string ReducerParameter(string name) => name == this.StateParameter.Name ? "_" + name : name;

        internal string ScopedKey(string rawKey) => this.ScopePrefix is null ? rawKey : this.ScopePrefix + ":" + rawKey;

        internal Dictionary<ILocalSymbol, IInvocationOperation> SignalLocals { get; } = new(SymbolEqualityComparer.Default);

        internal Dictionary<ILocalSymbol, IPropertySymbol> PersistedSlots { get; } = new(SymbolEqualityComparer.Default);
    }

    private (IMethodSymbol Body, AttributeData Attribute, INamedTypeSymbol WorkflowInterface)? FindDurableBody(INamedTypeSymbol type)
    {
        var marker = AuthoringSymbols.GetAuthoringType(this.compilation, "Bifrost.Services.DurableBodyAttribute");
        if (marker is null)
        {
            return null;
        }

        var candidates = type.GetMembers()
            .OfType<IMethodSymbol>()
            .Where(m => m.GetAttributes().Any(a => AuthoringSymbols.Is(a.AttributeClass, marker)))
            .ToArray();

        if (candidates.Length == 0)
        {
            return null;
        }

        var workflowInterfaceDef = AuthoringSymbols.GetAuthoringType(this.compilation, "Bifrost.Services.IWorkflow`1");
        var contextDef = AuthoringSymbols.GetAuthoringType(this.compilation, "Bifrost.Services.WorkflowContext`1");
        var taskDef = AuthoringSymbols.GetAuthoringType(this.compilation, "Bifrost.Services.WorkflowTask`1");

        var matchingInterface = type.Interfaces.FirstOrDefault(i =>
            i.IsGenericType && AuthoringSymbols.Is(i.OriginalDefinition, workflowInterfaceDef));

        if (candidates.Length != 1 ||
            matchingInterface is null ||
            type.Arity != 0 ||
            type.IsAbstract ||
            !type.IsSealed)
        {
            throw ImperativeSignatureError(
                type,
                "Declare one sealed, non-generic class implementing IWorkflow<TState> with a single [DurableBody] method.");
        }

        var candidate = candidates[0];
        var attr = candidate.GetAttributes().First(a => AuthoringSymbols.Is(a.AttributeClass, marker));
        var stateType = matchingInterface.TypeArguments[0];

        if (candidate.DeclaredAccessibility != Accessibility.Private ||
            !candidate.IsStatic ||
            !candidate.IsAsync ||
            candidate.Arity != 0 ||
            candidate.Parameters.Length != 2 ||
            candidate.Parameters.Any(p => p.RefKind != RefKind.None || p.IsOptional) ||
            candidate.Parameters[0].Type is not INamedTypeSymbol ctxType ||
            !AuthoringSymbols.Is(ctxType.OriginalDefinition, contextDef) ||
            !AuthoringSymbols.Is(ctxType.TypeArguments[0], stateType) ||
            !AuthoringSymbols.Is(candidate.Parameters[1].Type, stateType) ||
            candidate.ReturnType is not INamedTypeSymbol retType ||
            !AuthoringSymbols.Is(retType.OriginalDefinition, taskDef) ||
            !AuthoringSymbols.Is(retType.TypeArguments[0], stateType) ||
            candidate.GetAttributes().Any(a => a.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.AsyncMethodBuilderAttribute") ||
            attr.ConstructorArguments.Length != 3 ||
            !RoslynSymbols.TryGetConstructorArg(attr, 0, out var wfKeyArg) || wfKeyArg.Value is not string wfKey || string.IsNullOrWhiteSpace(wfKey) ||
            !RoslynSymbols.TryGetConstructorArg(attr, 1, out var versionArg) || versionArg.Value is not int version || version <= 0 ||
            !RoslynSymbols.TryGetConstructorArg(attr, 2, out var schemaArg) || schemaArg.Value is not string stateSchema || string.IsNullOrWhiteSpace(stateSchema))
        {
            throw ImperativeSignatureError(
                candidate,
                "Declare one private static async WorkflowTask<TState> method taking (WorkflowContext<TState>, TState) with a valid [DurableBody(key, version, stateSchema)].");
        }

        return (candidate, attr, matchingInterface);
    }

    private void ReadImperativeWorkflow(
        INamedTypeSymbol type,
        IMethodSymbol body,
        string serviceKey,
        WorkflowBuilder<object> flow)
    {
        if (body.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is not MethodDeclarationSyntax { Body: { } block } syntax)
        {
            throw ImperativeSignatureError(body, "Provide a block body for the [DurableBody] workflow method.");
        }

        var model = this.compilation.GetSemanticModel(syntax.SyntaxTree);
        var syntaxError = model.GetDiagnostics(block.Span, this.cancellationToken)
            .FirstOrDefault(d => d.Severity == DiagnosticSeverity.Error);
        if (syntaxError is not null)
        {
            throw ImperativeError("BF124", "durable-body", syntaxError.Location, syntaxError.GetMessage());
        }

        if (model.GetOperation(syntax, this.cancellationToken) is not IMethodBodyOperation bodyOperation)
        {
            throw ImperativeUnsupported(syntax);
        }

        this.ValidateImperativeDeterminism(body, block, bodyOperation);
        var cfg = ControlFlowGraph.Create(bodyOperation, this.cancellationToken);
        var live = ImperativeLiveness.Analyze(cfg, this.cancellationToken);

        var ctx = new ServiceFlowContext(type, serviceKey, flow);
        var ictx = new ImperativeContext(ctx, body, body.Parameters[0], body.Parameters[1], live);
        this.BindCrossWaitLocalSlots(block, ictx);

        var entry = this.LowerImperativeStatements(block.Statements, continuation: null, ictx);
        if (entry is null)
        {
            throw ImperativeFlowError(block, "Return an explicit terminal result (workflow.Finish or workflow.Emit) on every path.");
        }

        flow.Entry(entry);
        CheckTerminalTails(ctx, entry);
        foreach (var lowered in ctx.Nodes)
        {
            flow.Add(lowered);
        }
    }

    private string? LowerImperativeStatements(
        IReadOnlyList<StatementSyntax> statements,
        string? continuation,
        ImperativeContext ictx)
    {
        var next = continuation;
        for (var i = statements.Count - 1; i >= 0; i--)
        {
            var statement = statements[i];

            if (i > 0 && this.TryLowerPairedSignalWait(statements[i - 1], statement, next, ictx, out var signalEntry))
            {
                next = signalEntry;
                i--;
                continue;
            }

            if (i > 0 && this.TryLowerPairedDispatchOutcome(statements[i - 1], statement, next, ictx, out var dispatchEntry))
            {
                next = dispatchEntry;
                i--;
                continue;
            }

            next = this.LowerImperativeStatement(statement, next, ictx);
        }

        return next;
    }

    private string LowerImperativeStatement(
        StatementSyntax statement,
        string? continuation,
        ImperativeContext ictx)
    {
        switch (statement)
        {
            case BlockSyntax block:
            {
                var entry = this.LowerImperativeStatements(block.Statements, continuation, ictx);
                return entry ?? throw ImperativeFlowError(block, "Block cannot be empty on a terminal path.");
            }

            case ReturnStatementSyntax { Expression: { } expr } ret:
                return this.LowerImperativeReturn(ret, expr, ictx);

            case ExpressionStatementSyntax exprStmt:
                return this.LowerImperativeExpressionStatement(exprStmt, continuation, ictx);

            case LocalDeclarationStatementSyntax localDecl:
                return this.LowerImperativeLocalDeclaration(localDecl, continuation, ictx);

            case IfStatementSyntax ifStmt:
                return this.LowerImperativeIf(ifStmt, continuation, ictx);

            case SwitchStatementSyntax switchStmt:
                return this.LowerImperativeSwitch(switchStmt, continuation, ictx);

            case WhileStatementSyntax whileStmt:
                return this.LowerImperativeWhile(whileStmt, continuation, ictx);

            default:
                throw ImperativeUnsupported(statement);
        }
    }

    private string LowerImperativeReturn(ReturnStatementSyntax ret, ExpressionSyntax expression, ImperativeContext ictx)
    {
        var op = Unwrap(this.Operation(expression));
        if (op is not IInvocationOperation call || !this.IsWorkflowContextCall(call, ictx))
        {
            throw ImperativeFlowError(ret, "Return workflow.Finish(...), workflow.Emit(...), or workflow.Unreachable().");
        }

        var end = this.LowerImperativeTerminalCall(call, ictx, out var state);
        return this.LowerTerminalState(ictx, end, state ?? throw ImperativeFlowError(ret, "Terminal workflow call requires a state argument."));
    }

    // End has no reducer. Only add a transition when the incoming edge did not apply the change.
    private string LowerTerminalState(ImperativeContext ictx, string end, IOperation state)
    {
        if (this.IsUnmodifiedStateParameter(state, ictx))
        {
            return end;
        }

        var ctx = ictx.Flow;
        var key = end + ":state";
        var location = state.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, location);
        this.RecordNodeLocation(ctx.Flow.Key, key, location);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = location;
        var schema = ctx.Flow.State.Id;
        var reducer = this.LowerImperativeExpressionBinding(
            ictx, key, "run", state, schema, [(ictx.StateParameter.Name, ictx.StateParameter.Type)], [schema]);
        ctx.Nodes.Add(new NodeDefinition(key, NodeKind.Step, [new(EdgeKind.Next, "next", end)], Function: reducer));
        return key;
    }

    private string LowerImperativeTerminalCall(
        IInvocationOperation call,
        ImperativeContext ictx,
        out IOperation? stateArg)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var nodeLocation = call.Syntax.GetLocation();

        switch (call.TargetMethod.Name)
        {
            case "Finish":
            {
                var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
                stateArg = this.RequiredServiceArg(call, "state");
                this.RecordOccurrence(ctx, key, nodeLocation);
                this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
                this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);
                var node = new NodeDefinition(key, NodeKind.End, []);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "Emit":
            {
                var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
                stateArg = this.RequiredServiceArg(call, "state");
                this.RecordOccurrence(ctx, key, nodeLocation);
                this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
                this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

                string schema;
                int version;
                BindingReference projection;
                if (ServiceArgByName(call, "contract") is not null)
                {
                    (schema, version) = this.ResolveServiceEmitContract(call);
                    projection = this.FlowBinding(ctx, key, "emit", this.RequiredServiceArg(call, "emit"), schema, state, TerminalEmission.ReceiptSchema);
                }
                else
                {
                    schema = this.Value<string>(this.RequiredServiceArg(call, "messageSchema"));
                    version = this.Value<int>(this.RequiredServiceArg(call, "messageVersion"));
                    var messageArg = this.RequiredServiceArg(call, "message");
                    projection = this.LowerImperativeExpressionBinding(
                        ictx,
                        key,
                        "emit",
                        messageArg,
                        schema,
                        [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                        [state]);
                }

                var node = new NodeDefinition(key, NodeKind.End, [])
                {
                    Emit = new(projection, version),
                };
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            default:
                throw ImperativeFlowError(call.Syntax, "Return workflow.Finish(...) or workflow.Emit(...) on terminal paths.");
        }
    }

    private string LowerImperativeExpressionStatement(
        ExpressionStatementSyntax stmt,
        string? continuation,
        ImperativeContext ictx)
    {
        var op = Unwrap(this.Operation(stmt.Expression));

        if (op is ISimpleAssignmentOperation assign &&
            assign.Target is IParameterReferenceOperation paramRef &&
            AuthoringSymbols.Is(paramRef.Parameter, ictx.StateParameter))
        {
            op = Unwrap(assign.Value);
            if (op is IAwaitOperation awaited &&
                Unwrap(awaited.Operation) is not IInvocationOperation { TargetMethod.Name: "ScopeAsync" })
            {
                throw ImperativeFlowError(stmt, "Use an explicit reducer to store an awaited result in workflow state.");
            }
        }

        if (op is IAwaitOperation awaitOp)
        {
            var call = this.RequireContextInvocation(awaitOp.Operation, ictx);
            return this.LowerImperativeAwaitCall(call, continuation, ictx);
        }

        if (op is IInvocationOperation syncCall && this.IsWorkflowContextCall(syncCall, ictx))
        {
            if (syncCall.TargetMethod.Name == "Step")
            {
                return this.LowerImperativeStepCall(syncCall, continuation, ictx);
            }
        }

        throw ImperativeUnsupported(stmt);
    }

    private string LowerImperativeLocalDeclaration(
        LocalDeclarationStatementSyntax localDecl,
        string? continuation,
        ImperativeContext ictx)
    {
        if (localDecl.Declaration.Variables.Count != 1 ||
            localDecl.Declaration.Variables[0].Initializer is not { Value: { } initExpr })
        {
            throw ImperativeUnsupported(localDecl);
        }

        var op = Unwrap(this.Operation(initExpr));
        if (op is IAwaitOperation awaitOp)
        {
            var call = this.RequireContextInvocation(awaitOp.Operation, ictx);
            return this.LowerImperativeAwaitCall(call, continuation, ictx);
        }

        throw ImperativeUnsupported(localDecl, "Await a WorkflowContext<TState> operation or inline pure projections.");
    }

    private string LowerImperativeAwaitCall(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var nodeLocation = call.Syntax.GetLocation();

        switch (call.TargetMethod.Name)
        {
            case "DelayAsync":
            {
                var key = ictx.ScopedKey(this.Value<string>(this.RequiredServiceArg(call, "key")));
                var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
                this.RecordOccurrence(ctx, key, nodeLocation);
                this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
                this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);
                var delayArg = this.RequiredServiceArg(call, "delay");
                if (this.TryEvaluateConstantTimeSpan(delayArg, out var duration))
                {
                    var node = new NodeDefinition(key, NodeKind.Sleep, [new(EdgeKind.Next, nextLabel, continuation)], Timeout: duration);
                    node = this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state);
                    ctx.Nodes.Add(node with { Timeout = duration });
                }
                else
                {
                    var durationBinding = this.LowerImperativeExpressionBinding(
                        ictx,
                        key,
                        "duration",
                        delayArg,
                        PlatformSchemas.Duration,
                        [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                        [state]);
                    var node = new NodeDefinition(key, NodeKind.Sleep, [new(EdgeKind.Next, nextLabel, continuation)], Function: durationBinding);
                    ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                }

                return key;
            }

            case "DelayUntilAsync":
            {
                var key = ictx.ScopedKey(this.Value<string>(this.RequiredServiceArg(call, "key")));
                var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
                this.RecordOccurrence(ctx, key, nodeLocation);
                this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
                this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);
                var untilArg = this.RequiredServiceArg(call, "until");
                var untilBinding = this.LowerImperativeExpressionBinding(
                    ictx,
                    key,
                    "duration",
                    untilArg,
                    PlatformSchemas.Instant,
                    [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                    [state]);
                var node = new NodeDefinition(key, NodeKind.Sleep, [new(EdgeKind.Next, nextLabel, continuation)], Function: untilBinding);
                ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
                return key;
            }

            case "DispatchAsync":
                return this.LowerImperativeDispatchCall(call, continuation, ictx);

            case "CallAsync":
                return this.LowerImperativeCallAsync(call, continuation, ictx);

            case "ParallelAsync":
                return this.LowerImperativeParallelAsync(call, continuation, ictx);

            case "ScopeAsync":
                return this.LowerImperativeScopeAsync(call, continuation, ictx);

            default:
                throw ImperativeUnsupported(call.Syntax, $"Unsupported awaited WorkflowContext operation '{call.TargetMethod.Name}'.");
        }
    }

    private string LowerImperativeStepCall(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var key = ictx.ScopedKey(this.Value<string>(this.RequiredServiceArg(call, "key")));
        var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
        var nodeLocation = call.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var nextStateArg = this.RequiredServiceArg(call, "nextState");
        var run = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "run",
            nextStateArg,
            state,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);
        var node = new NodeDefinition(key, NodeKind.Step, [new(EdgeKind.Next, nextLabel, continuation)], Function: run);
        ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
        return key;
    }

    private string LowerImperativeDispatchCall(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var job = Reference(this.RequiredServiceArg(call, "job"), this.routeJobs);
        var keyArg = ServiceArgByName(call, "key");
        var key = ictx.ScopedKey(keyArg is null ? job.Key.Name : this.Value<string>(keyArg));
        this.CheckImperativeDispatchOccurrence(ctx, call, job.Key.Name, keyArg is null && ictx.ScopePrefix is null);

        var nodeLocation = call.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var request = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "request",
            this.RequiredServiceArg(call, "input"),
            job.Input.Id,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);

        var deadline = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "deadline",
            this.RequiredServiceArg(call, "deadline"),
            PlatformSchemas.Instant,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);

        BindingReference success;
        if (ServiceArgByName(call, "onSuccess") is { } onSuccessArg && !IsNullConstant(onSuccessArg))
        {
            success = this.FlowBinding(ctx, key, "onSuccess", onSuccessArg, state, state, job.Result.Id);
        }
        else
        {
            success = this.RegisterIdentityReducer(ictx, key, "onSuccess", state, job.Result.Id, call);
        }

        BindingReference? operationKey = null;
        if (ServiceArgByName(call, "operationKey") is { } opKeyArg && !IsNullConstant(opKeyArg))
        {
            operationKey = this.LowerImperativeExpressionBinding(
                ictx,
                key,
                "operationKey",
                opKeyArg,
                PlatformSchemas.OperationKey,
                [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                [state]);
        }

        var dispatch = new DispatchDefinition(job.Key, request, operationKey, deadline);
        var successLabel = this.OptionalServiceString(call, "successLabel") ?? "success";
        var explicitEdges = new List<EdgeDefinition>
        {
            new(EdgeKind.Success, successLabel, continuation, Function: success),
        };

        var groupedHandlers = this.TryReadOutcomeHandlers(call);
        var allEdges = DispatchOutcomeDefaults.Fill(explicitEdges).Select(edge =>
        {
            if (edge.Kind == EdgeKind.Success)
            {
                return edge;
            }

            var (argName, propName, inputSchema) = edge.Kind switch
            {
                EdgeKind.Failure => ("onFailure", "OnFailure", PlatformSchemas.Failure),
                EdgeKind.Cancelled => ("onCancelled", "OnCancelled", PlatformSchemas.Cancellation),
                EdgeKind.Superseded => ("onSuperseded", "OnSuperseded", PlatformSchemas.Supersession),
                EdgeKind.ReviewRequired => ("onReviewRequired", "OnReviewRequired", PlatformSchemas.ReviewRequired),
                _ => throw new InvalidOperationException(),
            };

            var reducer = ServiceArgByName(call, argName);
            if (reducer is null || IsNullConstant(reducer))
            {
                groupedHandlers.TryGetValue(propName, out reducer);
            }

            return reducer is not null && !IsNullConstant(reducer)
                ? edge with { Function = this.FlowBinding(ctx, key, argName, reducer, state, state, inputSchema) }
                : edge;
        }).ToImmutableArray();

        var node = new NodeDefinition(key, NodeKind.Dispatch, allEdges, Dispatch: dispatch);
        ctx.Nodes.Add(this.ApplyDispatchRetry(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state), call, job));
        return key;
    }

    private bool TryLowerPairedSignalWait(
        StatementSyntax waitStatement,
        StatementSyntax branchStatement,
        string? continuation,
        ImperativeContext ictx,
        out string signalEntry)
    {
        signalEntry = string.Empty;
        if (waitStatement is not LocalDeclarationStatementSyntax { Declaration.Variables.Count: 1 } localDecl)
        {
            return false;
        }

        var declarator = localDecl.Declaration.Variables[0];
        if (declarator.Initializer is not { Value: { } initExpr })
        {
            return false;
        }

        if (Unwrap(this.Operation(initExpr)) is not IAwaitOperation awaitOp ||
            Unwrap(awaitOp.Operation) is not IInvocationOperation waitCall ||
            !this.IsWorkflowContextCall(waitCall, ictx) ||
            waitCall.TargetMethod.Name != "WaitForSignalAsync")
        {
            return false;
        }

        var localSymbol = this.compilation.GetSemanticModel(declarator.SyntaxTree).GetDeclaredSymbol(declarator, this.cancellationToken) as ILocalSymbol;
        if (localSymbol is null)
        {
            return false;
        }

        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var key = this.Value<string>(this.RequiredServiceArg(waitCall, "key"));
        var nodeLocation = waitCall.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var signalArg = this.RequiredServiceArg(waitCall, "signal");
        if (signalArg is not IPropertyReferenceOperation { Instance: null } reference ||
            !this.signals.TryGetValue(reference.Property, out var declared))
        {
            throw Unsupported(signalArg, "Use a static get-only WorkflowSignal<TPayload> property on this service catalog.");
        }

        var (signalName, payloadSchema, _, _) = declared;
        var payloadType = waitCall.TargetMethod.TypeArguments[0];
        this.ContractTypes[("Signal:" + key, ctx.Flow.Key)] = waitCall.TargetMethod.TypeArguments;

        TimeSpan? timeout = null;
        if (ServiceArgByName(waitCall, "timeout") is { } timeoutArg && !IsNullConstant(timeoutArg))
        {
            timeout = this.Value<TimeSpan>(timeoutArg);
        }

        string? signaledTarget;
        string? timedOutTarget;
        BindingReference onSignaled;
        BindingReference? onTimedOut = null;

        if (branchStatement is ReturnStatementSyntax { Expression: SwitchExpressionSyntax switchExpr })
        {
            if (!this.IsSignalReceivedAccess(switchExpr.GoverningExpression, localSymbol) ||
                switchExpr.Arms.Count != 2 ||
                switchExpr.Arms.Any(a => a.WhenClause is not null))
            {
                throw ImperativeFlowError(switchExpr, "Switch on outcome.Received with exactly two unguarded arms (true and false).");
            }

            ExtractBooleanSwitchArms(switchExpr, out var trueExpr, out var falseExpr);
            if (trueExpr is null || falseExpr is null)
            {
                throw ImperativeFlowError(switchExpr, "Cover both true (received) and false (timed out) arms.");
            }

            var trueCall = this.RequireContextInvocation(this.Operation(trueExpr), ictx);
            var falseCall = this.RequireContextInvocation(this.Operation(falseExpr), ictx);
            signaledTarget = this.LowerImperativeTerminalCall(trueCall, ictx, out var trueStateArg);
            timedOutTarget = this.LowerImperativeTerminalCall(falseCall, ictx, out var falseStateArg);
            var signaledState = trueStateArg ?? throw ImperativeFlowError(trueExpr, "Terminal signal arm must provide a state expression.");
            var timedOutState = falseStateArg ?? throw ImperativeFlowError(falseExpr, "Terminal timeout arm must provide a state expression.");

            onSignaled = this.LowerImperativeSignalExpressionBinding(
                ictx, key, "onSignaled", signaledState, state, payloadSchema, localSymbol, payloadType);
            onTimedOut = this.IsUnmodifiedStateParameter(timedOutState, ictx)
                ? null
                : this.LowerImperativeExpressionBinding(
                    ictx, key, "onTimedOut", timedOutState, state,
                    [(ictx.StateParameter.Name, ictx.StateParameter.Type)], [state]);
        }
        else if (branchStatement is IfStatementSyntax ifStmt &&
                 this.IsSignalReceivedAccess(ifStmt.Condition, localSymbol))
        {
            (signaledTarget, onSignaled) = this.LowerSignalArm(
                ifStmt.Statement, continuation, ictx, key, "onSignaled", state, payloadSchema, localSymbol, payloadType);

            if (ifStmt.Else is { Statement: { } elseStmt })
            {
                (timedOutTarget, onTimedOut) = this.LowerTimeoutArm(
                    elseStmt, continuation, ictx, key, state);
            }
            else
            {
                timedOutTarget = continuation;
            }
        }
        else
        {
            throw ImperativeFlowError(
                branchStatement,
                "Branch immediately on outcome.Received using an if/else statement or a two-arm switch expression.");
        }

        var signaledLabel = this.OptionalServiceString(waitCall, "signaledLabel") ?? "signaled";
        var timedOutLabel = this.OptionalServiceString(waitCall, "timedOutLabel") ?? "timed-out";
        var node = new NodeDefinition(
            key,
            NodeKind.Signal,
            [
                new(EdgeKind.Signaled, signaledLabel, signaledTarget, onSignaled),
                new(EdgeKind.TimedOut, timedOutLabel, timedOutTarget, onTimedOut),
            ],
            Timeout: timeout)
        {
            Signal = new SignalDefinition(signalName, payloadSchema),
        };
        node = this.ApplyServicePolicies(node, waitCall, ctx.Flow.Key, ctx.WorkflowType, state);
        ctx.Nodes.Add(timeout is { } declaredTimeout ? node with { Timeout = declaredTimeout } : node);
        signalEntry = key;
        return true;
    }

    private bool IsImperativeTransition(IOperation value, ImperativeContext ictx) =>
        Unwrap(value) is IAwaitOperation ||
        (Unwrap(value) is IInvocationOperation call && this.IsWorkflowContextCall(call, ictx));

    private (string? Target, BindingReference OnSignaled) LowerSignalArm(
        StatementSyntax armStatement,
        string? continuation,
        ImperativeContext ictx,
        string signalKey,
        string role,
        string stateSchema,
        string payloadSchema,
        ILocalSymbol signalLocal,
        ITypeSymbol payloadType)
    {
        IReadOnlyList<StatementSyntax> statements = armStatement is BlockSyntax block
            ? block.Statements
            : [armStatement];

        if (statements.Count == 1 &&
            statements[0] is ReturnStatementSyntax { Expression: { } expr } &&
            Unwrap(this.Operation(expr)) is IInvocationOperation retCall &&
            this.IsWorkflowContextCall(retCall, ictx) &&
            retCall.TargetMethod.Name is "Finish" or "Emit")
        {
            var target = this.LowerImperativeTerminalCall(retCall, ictx, out var stateArg);
            var stateExpr = stateArg ?? throw ImperativeFlowError(expr, "Terminal signal arm must provide a state expression.");
            var reducer = this.LowerImperativeSignalExpressionBinding(
                ictx, signalKey, role, stateExpr, stateSchema, payloadSchema, signalLocal, payloadType);
            return (target, reducer);
        }

        if (statements.Count > 0 &&
            statements[0] is ExpressionStatementSyntax firstExpr &&
            Unwrap(this.Operation(firstExpr.Expression)) is ISimpleAssignmentOperation assign &&
            assign.Target is IParameterReferenceOperation targetParam &&
            AuthoringSymbols.Is(targetParam.Parameter, ictx.StateParameter) &&
            !this.IsImperativeTransition(assign.Value, ictx))
        {
            var reducer = this.LowerImperativeSignalExpressionBinding(
                ictx, signalKey, role, assign.Value, stateSchema, payloadSchema, signalLocal, payloadType);
            var rest = statements.Skip(1).ToArray();
            var target = this.LowerImperativeStatements(rest, continuation, ictx);
            return (target, reducer);
        }

        var entry = this.LowerImperativeStatements(statements, continuation, ictx);
        var identity = this.RegisterIdentityReducer(ictx, signalKey, role, stateSchema, payloadSchema, this.Operation(armStatement));
        return (entry, identity);
    }

    private (string? Target, BindingReference? OnTimedOut) LowerTimeoutArm(
        StatementSyntax armStatement,
        string? continuation,
        ImperativeContext ictx,
        string signalKey,
        string stateSchema)
    {
        IReadOnlyList<StatementSyntax> statements = armStatement is BlockSyntax block
            ? block.Statements
            : [armStatement];

        if (statements.Count == 1 &&
            statements[0] is ReturnStatementSyntax { Expression: { } expr } &&
            Unwrap(this.Operation(expr)) is IInvocationOperation retCall &&
            this.IsWorkflowContextCall(retCall, ictx) &&
            retCall.TargetMethod.Name is "Finish" or "Emit")
        {
            var target = this.LowerImperativeTerminalCall(retCall, ictx, out var stateArg);
            var stateExpr = stateArg ?? throw ImperativeFlowError(expr, "Terminal timeout arm must provide a state expression.");
            var reducer = this.IsUnmodifiedStateParameter(stateExpr, ictx)
                ? null
                : this.LowerImperativeExpressionBinding(
                    ictx, signalKey, "onTimedOut", stateExpr, stateSchema,
                    [(ictx.StateParameter.Name, ictx.StateParameter.Type)], [stateSchema]);
            return (target, reducer);
        }

        var entry = this.LowerImperativeStatements(statements, continuation, ictx);
        return (entry, null);
    }

    private string LowerImperativeIf(
        IfStatementSyntax ifStmt,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var conditionOp = Unwrap(this.Operation(ifStmt.Condition));

        if (conditionOp is IAwaitOperation awaitOp)
        {
            var call = this.RequireContextInvocation(awaitOp.Operation, ictx);
            if (call.TargetMethod.Name != "ApproveAsync")
            {
                throw ImperativeUnsupported(ifStmt.Condition, "Only await workflow.ApproveAsync(...) is supported as an if condition.");
            }

            var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
            var grant = this.Value<string>(this.RequiredServiceArg(call, "permission"));
            var nodeLocation = call.Syntax.GetLocation();
            this.RecordOccurrence(ctx, key, nodeLocation);
            this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
            this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

            TimeSpan? timeout = null;
            if (ServiceArgByName(call, "timeout") is { } timeoutArg && !IsNullConstant(timeoutArg))
            {
                timeout = this.Value<TimeSpan>(timeoutArg);
            }

            if (ServiceArgByName(call, "review") is { } reviewOp && !IsNullConstant(reviewOp))
            {
                this.ReadServiceApprovalReview(ctx, key, grant, reviewOp);
            }

            var approvedTarget = this.LowerImperativeStatement(ifStmt.Statement, continuation, ictx);
            var rejectedTarget = ifStmt.Else is { Statement: { } elseStmt }
                ? this.LowerImperativeStatement(elseStmt, continuation, ictx)
                : continuation;

            var approvedLabel = this.OptionalServiceString(call, "approvedLabel") ?? "approved";
            var rejectedLabel = this.OptionalServiceString(call, "rejectedLabel") ?? "rejected";
            var node = new NodeDefinition(
                key,
                NodeKind.Approval,
                [
                    new(EdgeKind.Approved, approvedLabel, approvedTarget),
                    new(EdgeKind.Rejected, rejectedLabel, rejectedTarget),
                ],
                ApprovalGrant: grant,
                Timeout: timeout);
            node = this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state);
            ctx.Nodes.Add(timeout is { } declaredTimeout ? node with { Timeout = declaredTimeout } : node);
            return key;
        }

        if (conditionOp is IInvocationOperation decideCall &&
            this.IsWorkflowContextCall(decideCall, ictx) &&
            decideCall.TargetMethod.Name == "Decide")
        {
            var key = ictx.ScopedKey(this.Value<string>(this.RequiredServiceArg(decideCall, "key")));
            var nodeLocation = decideCall.Syntax.GetLocation();
            this.RecordOccurrence(ctx, key, nodeLocation);
            this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
            this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

            var edges = new List<EdgeDefinition>();
            var firstLabel = this.OptionalServiceString(decideCall, "label") ?? "true";
            var otherwiseLabel = this.OptionalServiceString(decideCall, "otherwiseLabel");
            var firstPredicate = this.LowerImperativeExpressionBinding(
                ictx,
                key,
                "case0",
                this.RequiredServiceArg(decideCall, "condition"),
                PlatformSchemas.Boolean,
                [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                [state]);
            var firstTarget = this.LowerImperativeStatement(ifStmt.Statement, continuation, ictx);
            edges.Add(new(EdgeKind.Case, firstLabel, firstTarget, firstPredicate));

            var currentElse = ifStmt.Else?.Statement;
            var caseIndex = 1;
            while (currentElse is IfStatementSyntax elseIf &&
                   Unwrap(this.Operation(elseIf.Condition)) is IInvocationOperation whenCall &&
                   this.IsWorkflowContextCall(whenCall, ictx) &&
                   whenCall.TargetMethod.Name == "When")
            {
                var armLabel = this.OptionalServiceString(whenCall, "label") ?? $"case{caseIndex}";
                var armPredicate = this.LowerImperativeExpressionBinding(
                    ictx,
                    key,
                    $"case{caseIndex}",
                    this.RequiredServiceArg(whenCall, "condition"),
                    PlatformSchemas.Boolean,
                    [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                    [state]);
                var armTarget = this.LowerImperativeStatement(elseIf.Statement, continuation, ictx);
                edges.Add(new(EdgeKind.Case, armLabel, armTarget, armPredicate));
                currentElse = elseIf.Else?.Statement;
                caseIndex++;
            }

            var elseTarget = currentElse is not null
                ? this.LowerImperativeStatement(currentElse, continuation, ictx)
                : continuation;
            var defaultOtherwise = caseIndex > 1 ? "otherwise" : "false";
            edges.Add(new(EdgeKind.Otherwise, otherwiseLabel ?? defaultOtherwise, elseTarget));

            ctx.Nodes.Add(new NodeDefinition(key, NodeKind.Branch, [.. edges]));
            return key;
        }

        throw ImperativeUnsupported(
            ifStmt.Condition,
            "Use workflow.Decide(key, condition), await workflow.ApproveAsync(...), or outcome.Received in if conditions.");
    }

    private string LowerImperativeSwitch(
        SwitchStatementSyntax switchStmt,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var routeOp = Unwrap(this.Operation(switchStmt.Expression));
        if (routeOp is not IInvocationOperation routeCall ||
            !this.IsWorkflowContextCall(routeCall, ictx) ||
            routeCall.TargetMethod.Name != "Route")
        {
            throw ImperativeUnsupported(switchStmt.Expression, "Switch on workflow.Route(key, choice) with an accessible enum type.");
        }

        var key = this.Value<string>(this.RequiredServiceArg(routeCall, "key"));
        var choiceArg = this.RequiredServiceArg(routeCall, "choice");
        var nodeLocation = routeCall.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var selectorImpl = this.ResolveImperativeSelector(ictx, choiceArg);
        if (selectorImpl.ReturnType is not INamedTypeSymbol { TypeKind: TypeKind.Enum } routeType ||
            !this.compilation.IsSymbolAccessibleWithin(routeType, this.compilation.Assembly))
        {
            throw RouteError(choiceArg, "Return an enum accessible to the generated catalog.");
        }

        var declaredFields = routeType.GetMembers().OfType<IFieldSymbol>().Where(f => f.HasConstantValue).ToArray();
        var seen = new Dictionary<object, Location>();
        var labels = new Dictionary<string, Location>(StringComparer.Ordinal);
        var destinations = new Dictionary<string, Location>(StringComparer.Ordinal);
        var caseSections = new List<(IFieldSymbol Field, string Label, IReadOnlyList<StatementSyntax> Body, Location Location)>();
        var hasUnreachableDefault = false;

        foreach (var section in switchStmt.Sections)
        {
            if (section.Labels.Count != 1)
            {
                throw RouteError(this.Operation(section), "Use a single enum case label per switch section.");
            }

            if (section.Labels[0] is DefaultSwitchLabelSyntax)
            {
                if (section.Statements.Count != 1 ||
                    section.Statements[0] is not ReturnStatementSyntax { Expression: { } defExpr } ||
                    Unwrap(this.Operation(defExpr)) is not IInvocationOperation defCall ||
                    !this.IsWorkflowContextCall(defCall, ictx) ||
                    defCall.TargetMethod.Name != "Unreachable")
                {
                    throw ImperativeFlowError(section, "End a closed enum switch default arm with `return workflow.Unreachable();`.");
                }

                hasUnreachableDefault = true;
                continue;
            }

            if (section.Labels[0] is not CaseSwitchLabelSyntax caseLabel)
            {
                throw RouteError(this.Operation(section.Labels[0]), "Use a declared enum member for each switch case.");
            }

            var labelOp = Unwrap(this.Operation(caseLabel.Value));
            if (labelOp is not IFieldReferenceOperation { Field: { HasConstantValue: true, ConstantValue: { } constVal } field } ||
                !AuthoringSymbols.Is(field.ContainingType, routeType))
            {
                throw RouteError(labelOp, "Use a declared enum member for each switch case.");
            }

            if (seen.TryGetValue(constVal, out var previous))
            {
                throw RouteError(labelOp, "Duplicate route. Use each enum value exactly once.", previous);
            }

            seen.Add(constVal, caseLabel.GetLocation());

            IReadOnlyList<StatementSyntax> bodyStatements = section.Statements;
            var edgeLabel = field.Name;
            if (bodyStatements.Count > 0 &&
                bodyStatements[0] is ExpressionStatementSyntax labelStmt &&
                Unwrap(this.Operation(labelStmt.Expression)) is IInvocationOperation labelCall &&
                this.IsWorkflowContextCall(labelCall, ictx) &&
                labelCall.TargetMethod.Name == "Label")
            {
                edgeLabel = this.Value<string>(this.RequiredServiceArg(labelCall, "label"));
                bodyStatements = bodyStatements.Skip(1).ToArray();
            }

            if (labels.TryGetValue(edgeLabel, out previous))
            {
                throw RouteError(this.Operation(section), "Duplicate branch label. Give each route a stable, unique label.", previous);
            }

            labels.Add(edgeLabel, section.GetLocation());
            caseSections.Add((field, edgeLabel, bodyStatements, section.GetLocation()));
        }

        if (!hasUnreachableDefault || seen.Count < 2 || seen.Count != declaredFields.Length)
        {
            throw ImperativeFlowError(switchStmt, "Cover at least two cases and every declared enum member and end with `default: return workflow.Unreachable();`.");
        }

        var edges = new List<EdgeDefinition>(caseSections.Count);
        for (var idx = 0; idx < caseSections.Count; idx++)
        {
            var (field, edgeLabel, bodyStatements, sectionLoc) = caseSections[idx];
            var entry = this.LowerImperativeStatements(bodyStatements, continuation, ictx)
                ?? throw ImperativeFlowError(switchStmt, "Each switch arm must execute at least one operation or return a terminal result.");
            if (destinations.TryGetValue(entry, out var previous))
            {
                throw RouteError(this.Operation(switchStmt), "Duplicate branch destination. Use a distinct entry for each route.", previous);
            }

            destinations.Add(entry, sectionLoc);
            if (idx == caseSections.Count - 1)
            {
                edges.Add(new(EdgeKind.Otherwise, edgeLabel, entry));
            }
            else
            {
                var guard = this.RegisterRouteGuard(ctx, key, edgeLabel, choiceArg, selectorImpl, field);
                edges.Add(new(EdgeKind.Case, edgeLabel, entry, guard));
            }
        }

        ctx.Nodes.Add(new NodeDefinition(key, NodeKind.Branch, [.. edges]));
        return key;
    }

    private string LowerImperativeWhile(
        WhileStatementSyntax whileStmt,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var condOp = Unwrap(this.Operation(whileStmt.Condition));
        if (condOp is not IInvocationOperation call ||
            !this.IsWorkflowContextCall(call, ictx) ||
            call.TargetMethod.Name != "ContinueLoop")
        {
            throw ImperativeControlFlowError(whileStmt, ictx.Body);
        }

        var key = this.Value<string>(this.RequiredServiceArg(call, "key"));
        var maxIterations = this.Value<int>(this.RequiredServiceArg(call, "maxIterations"));
        var nodeLocation = call.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var condition = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "condition",
            this.RequiredServiceArg(call, "condition"),
            PlatformSchemas.Boolean,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);

        var iterateLabel = this.OptionalServiceString(call, "iterateLabel") ?? "iterate";
        var exitLabel = this.OptionalServiceString(call, "exitLabel") ?? "exit";
        var bodyEntry = this.LowerImperativeStatement(whileStmt.Statement, continuation: key, ictx);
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

    private string LowerImperativeCallAsync(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var key = ictx.ScopedKey(this.Value<string>(this.RequiredServiceArg(call, "key")));
        var nextLabel = this.OptionalServiceString(call, "nextLabel") ?? "next";
        var childWorkflowType = call.TargetMethod.TypeArguments[1];
        if (!this.routeWorkflows.TryGetValue(childWorkflowType, out var child))
        {
            throw Unsupported(call, "Include the referenced child workflow declaration in the same service.");
        }

        var nodeLocation = call.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var inputBinding = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "input",
            this.RequiredServiceArg(call, "input"),
            child.State.Id,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);
        var onCompleted = this.FlowBinding(ctx, key, "onCompleted", this.RequiredServiceArg(call, "onCompleted"), state, state, child.State.Id);
        var subworkflow = new SubworkflowDefinition(child.Key, inputBinding, onCompleted);
        var node = new NodeDefinition(
            key,
            NodeKind.Subworkflow,
            [new(EdgeKind.Next, nextLabel, continuation)],
            Subworkflow: subworkflow);
        ctx.Nodes.Add(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state));
        return key;
    }

    private string LowerImperativeParallelAsync(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var forkKey = this.Value<string>(this.RequiredServiceArg(call, "forkKey"));
        var joinKey = this.Value<string>(this.RequiredServiceArg(call, "joinKey"));
        var forkLocation = call.Syntax.GetLocation();
        var joinLocation = this.RequiredServiceArg(call, "joinKey").Syntax.GetLocation();

        this.RecordOccurrence(ctx, forkKey, forkLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{forkKey}"] = forkLocation;
        this.RecordNodeLocation(ctx.Flow.Key, forkKey, forkLocation);

        this.RecordOccurrence(ctx, joinKey, joinLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{joinKey}"] = joinLocation;
        this.RecordNodeLocation(ctx.Flow.Key, joinKey, joinLocation);

        var armElements = Elements(this.RequiredServiceArg(call, "arms"));
        if (armElements.Length == 0)
        {
            throw Unsupported(call, "Supply at least one arm in ParallelAsync.");
        }

        var forkEdges = new List<EdgeDefinition>(armElements.Length);
        var joinSources = new List<string>(armElements.Length);
        var joinSourceSet = new HashSet<string>(StringComparer.Ordinal);

        foreach (var armElement in armElements)
        {
            var (explicitLabel, armBodyOp) = this.UnwrapParallelArm(armElement, ictx);
            var target = Unwrap(armBodyOp) is IDelegateCreationOperation dc ? dc.Target : Unwrap(armBodyOp);
            if (target is not IAnonymousFunctionOperation lambda ||
                lambda.Syntax is not LambdaExpressionSyntax { Block: { } armBlock } ||
                lambda.Symbol.Parameters.Length != 2)
            {
                throw Unsupported(armElement, "Pass an async block lambda `(w, s) => { ... return s; }` or `workflow.Arm(\"label\", ...)` for each ParallelAsync arm.");
            }

            var armStatements = armBlock.Statements.ToList();
            if (armStatements.Count > 0 &&
                armStatements[armStatements.Count - 1] is ReturnStatementSyntax { Expression: { } retExpr } &&
                Unwrap(this.Operation(retExpr)) is IParameterReferenceOperation retParam &&
                AuthoringSymbols.Is(retParam.Parameter, lambda.Symbol.Parameters[1]))
            {
                armStatements.RemoveAt(armStatements.Count - 1);
            }

            if (armStatements.Count == 0)
            {
                throw Unsupported(armElement, "Declare at least one workflow operation in each ParallelAsync arm.");
            }

            var armCtx = new ImperativeContext(ctx, lambda.Symbol, lambda.Symbol.Parameters[0], lambda.Symbol.Parameters[1], ictx.LiveAtSuspensions);
            this.BindCrossWaitLocalSlots(armBlock, armCtx);
            var beforeCount = ctx.Nodes.Count;
            var armEntry = this.LowerImperativeStatements(armStatements, continuation: joinKey, armCtx)
                ?? throw Unsupported(armElement, "Each ParallelAsync arm must produce an entry node.");
            forkEdges.Add(new(EdgeKind.Next, explicitLabel ?? armEntry, armEntry));
            CollectParallelJoinSources(ctx.Nodes, beforeCount, joinKey, joinSourceSet, joinSources);
        }

        var forkNode = new NodeDefinition(forkKey, NodeKind.Fork, [.. forkEdges]);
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
        return forkKey;
    }

    private static void ExtractBooleanSwitchArms(
        SwitchExpressionSyntax switchExpr,
        out ExpressionSyntax? trueExpr,
        out ExpressionSyntax? falseExpr)
    {
        trueExpr = null;
        falseExpr = null;
        foreach (var arm in switchExpr.Arms)
        {
            if (arm.Pattern is not ConstantPatternSyntax { Expression: LiteralExpressionSyntax lit })
            {
                continue;
            }

            if (lit.IsKind(SyntaxKind.TrueLiteralExpression))
            {
                trueExpr = arm.Expression;
            }
            else if (lit.IsKind(SyntaxKind.FalseLiteralExpression))
            {
                falseExpr = arm.Expression;
            }
        }
    }

    private BindingImplementation ResolveImperativeSelector(ImperativeContext ictx, IOperation choiceArg)
    {
        var unwrapped = Unwrap(choiceArg);
        if (unwrapped is IInvocationOperation invoke &&
            invoke.TargetMethod is { IsStatic: true, MethodKind: MethodKind.Ordinary } method &&
            invoke.Arguments.Length == 1 &&
            this.IsUnmodifiedStateParameter(invoke.Arguments[0].Value, ictx))
        {
            this.ValidateImperativeSelectorMethodBody(method);
            return new BindingImplementation.Named(method);
        }

        return CheckedInlineExpression.LowerImperative(
            this,
            ictx.Body,
            unwrapped,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            unwrapped.Type ?? throw ImperativeUnsupported(unwrapped.Syntax),
            op => this.SubstituteImperativeOperation(op, ictx, signalLocal: null),
            selector: true);
    }

    private void ValidateImperativeSelectorMethodBody(IMethodSymbol method)
    {
        var syntax = method.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken);
        if (syntax is not MethodDeclarationSyntax)
        {
            return;
        }

        var bodyOp = this.compilation.GetSemanticModel(syntax.SyntaxTree).GetOperation(syntax, this.cancellationToken) as IMethodBodyOperation;
        if (bodyOp?.BlockBody is { } block)
        {
            CheckedInlineExpression.CheckSelector(this, block);
        }
        else if (bodyOp?.ExpressionBody is { } exprBlock)
        {
            CheckedInlineExpression.CheckSelector(this, exprBlock);
        }
    }

    private BindingReference LowerImperativeExpressionBinding(
        ImperativeContext ictx,
        string nodeKey,
        string role,
        IOperation expression,
        string outputSchema,
        ImmutableArray<(string Name, ITypeSymbol Type)> parameters,
        string[] inputSchemas)
    {
        var unwrapped = Unwrap(expression);

        if (unwrapped is IInvocationOperation call &&
            call.TargetMethod is { IsStatic: true, MethodKind: MethodKind.Ordinary } method &&
            call.Arguments.Length == parameters.Length &&
            call.Arguments.Length == 1 &&
            this.IsUnmodifiedStateParameter(call.Arguments[0].Value, ictx))
        {
            var bindingAttr = method.GetAttributes().FirstOrDefault(a =>
                a.AttributeClass is { } attrType && this.IsType(attrType, Routes + "BindingAttribute"));
            if (bindingAttr?.ConstructorArguments.FirstOrDefault().Value is string bindingId)
            {
                return ServiceBuilder.DeclareBinding(
                    this.RegisterBinding(bindingId, new BindingImplementation.Named(method), ServiceRole.Coordinator, call),
                    outputSchema,
                    inputSchemas);
            }
        }

        var lowered = CheckedInlineExpression.LowerImperative(
            this,
            ictx.Body,
            unwrapped,
            parameters,
            unwrapped.Type ?? throw ImperativeUnsupported(unwrapped.Syntax),
            op => this.SubstituteImperativeOperation(op, ictx, signalLocal: null));

        var id = SynthesizeInlineBindingId(ictx.Flow.Flow.Key, nodeKey, role);
        return ServiceBuilder.DeclareBinding(
            this.RegisterBinding(id, lowered, ServiceRole.Coordinator, unwrapped),
            outputSchema,
            inputSchemas);
    }

    private BindingReference LowerImperativeSignalExpressionBinding(
        ImperativeContext ictx,
        string nodeKey,
        string role,
        IOperation expression,
        string stateSchema,
        string payloadSchema,
        ILocalSymbol signalLocal,
        ITypeSymbol payloadType)
    {
        var unwrapped = Unwrap(expression);

        if (unwrapped is IInvocationOperation call &&
            call.TargetMethod is { IsStatic: true, MethodKind: MethodKind.Ordinary } method &&
            call.Arguments.Length == 2 &&
            this.IsUnmodifiedStateParameter(call.Arguments[0].Value, ictx) &&
            IsSignalValueAccess(call.Arguments[1].Value, signalLocal))
        {
            var bindingAttr = method.GetAttributes().FirstOrDefault(a =>
                a.AttributeClass is { } attrType && this.IsType(attrType, Routes + "BindingAttribute"));
            if (bindingAttr?.ConstructorArguments.FirstOrDefault().Value is string bindingId)
            {
                return ServiceBuilder.DeclareBinding(
                    this.RegisterBinding(bindingId, new BindingImplementation.Named(method), ServiceRole.Coordinator, call),
                    stateSchema,
                    stateSchema,
                    payloadSchema);
            }
        }

        var lowered = CheckedInlineExpression.LowerImperative(
            this,
            ictx.Body,
            unwrapped,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type), (ictx.ReducerParameter("payload"), payloadType)],
            unwrapped.Type ?? throw ImperativeUnsupported(unwrapped.Syntax),
            op => this.SubstituteImperativeOperation(op, ictx, signalLocal));

        var id = SynthesizeInlineBindingId(ictx.Flow.Flow.Key, nodeKey, role);
        return ServiceBuilder.DeclareBinding(
            this.RegisterBinding(id, lowered, ServiceRole.Coordinator, unwrapped),
            stateSchema,
            stateSchema,
            payloadSchema);
    }

    private BindingReference RegisterIdentityReducer(
        ImperativeContext ictx,
        string nodeKey,
        string role,
        string stateSchema,
        string secondInputSchema,
        IOperation site)
    {
        var stateParam = ictx.StateParameter;
        var secondType = this.compilation.GetSpecialType(SpecialType.System_Object);
        var body = new CheckedInlineExpression.Node(
            OperationKind.ParameterReference,
            stateParam.Type,
            [],
            Symbol: stateParam,
            Constant: stateParam.Name);
        var expr = CheckedInlineExpression.LowerImperative(
            this,
            ictx.Body,
            site,
            [(stateParam.Name, stateParam.Type), (ictx.ReducerParameter("_ignored"), secondType)],
            stateParam.Type,
            _ => body);
        var id = SynthesizeInlineBindingId(ictx.Flow.Flow.Key, nodeKey, role);
        return ServiceBuilder.DeclareBinding(
            this.RegisterBinding(id, expr, ServiceRole.Coordinator, site),
            stateSchema,
            stateSchema,
            secondInputSchema);
    }

    private CheckedInlineExpression.Node? SubstituteImperativeOperation(
        IOperation op,
        ImperativeContext ictx,
        ILocalSymbol? signalLocal)
    {
        if (op is IParameterReferenceOperation paramRef && AuthoringSymbols.Is(paramRef.Parameter, ictx.StateParameter))
        {
            return new CheckedInlineExpression.Node(
                OperationKind.ParameterReference,
                paramRef.Type,
                [],
                Symbol: paramRef.Parameter,
                Constant: ictx.StateParameter.Name);
        }

        if (signalLocal is not null && IsSignalValueAccess(op, signalLocal))
        {
            return new CheckedInlineExpression.Node(
                OperationKind.ParameterReference,
                op.Type,
                [],
                Symbol: signalLocal,
                Constant: ictx.ReducerParameter("payload"));
        }

        if (op is ILocalReferenceOperation localRef && ictx.PersistedSlots.TryGetValue(localRef.Local, out var slotProp))
        {
            var stateNode = new CheckedInlineExpression.Node(
                OperationKind.ParameterReference,
                ictx.StateParameter.Type,
                [],
                Symbol: ictx.StateParameter,
                Constant: ictx.StateParameter.Name);
            return new CheckedInlineExpression.Node(
                OperationKind.PropertyReference,
                slotProp.Type,
                [stateNode],
                Symbol: slotProp,
                SuppressNullableWarning: slotProp.NullableAnnotation == NullableAnnotation.Annotated);
        }

        return null;
    }

    private Dictionary<string, IOperation> TryReadOutcomeHandlers(IInvocationOperation dispatchCall)
    {
        var map = new Dictionary<string, IOperation>(StringComparer.Ordinal);
        if (ServiceArgByName(dispatchCall, "outcomes") is not { } outcomesArg || IsNullConstant(outcomesArg))
        {
            return map;
        }

        var creation = this.ResolveObjectCreation(outcomesArg);
        if (creation is null)
        {
            throw Unsupported(outcomesArg, "Pass a direct `new DispatchOutcomeHandlers<TState>(...)` or static get-only property.");
        }

        foreach (var arg in creation.Arguments)
        {
            if (arg.Parameter is { Name: { } name } && !IsNullConstant(arg.Value))
            {
                map[name] = arg.Value;
            }
        }

        if (creation.Initializer is { } init)
        {
            ApplyOutcomeHandlerInitializer(init, map);
        }

        return map;
    }

    private static void ApplyOutcomeHandlerInitializer(
        IObjectOrCollectionInitializerOperation init,
        Dictionary<string, IOperation> map)
    {
        foreach (var assignment in init.Initializers.OfType<ISimpleAssignmentOperation>())
        {
            if (assignment.Target is not IPropertyReferenceOperation { Property.Name: { } name })
            {
                continue;
            }

            if (IsNullConstant(assignment.Value))
            {
                map.Remove(name);
            }
            else
            {
                map[name] = assignment.Value;
            }
        }
    }

    private IObjectCreationOperation? ResolveObjectCreation(IOperation operation)
    {
        var unwrapped = Unwrap(operation);
        if (unwrapped is IObjectCreationOperation created)
        {
            return created;
        }

        if (unwrapped is not IPropertyReferenceOperation { Instance: null, Property: { } prop } ||
            prop.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is not PropertyDeclarationSyntax propSyntax)
        {
            return null;
        }

        var expr = propSyntax.Initializer?.Value ?? propSyntax.ExpressionBody?.Expression;
        return expr is not null && Unwrap(this.Operation(expr)) is IObjectCreationOperation propCreated
            ? propCreated
            : null;
    }

    private void CheckImperativeDispatchOccurrence(ServiceFlowContext ctx, IInvocationOperation call, string job, bool inferred)
    {
        if (ctx.DispatchKeys.TryGetValue(job, out var earlierInferred) && (inferred || earlierInferred))
        {
            var location = this.RequiredServiceArg(call, "job").Syntax.GetLocation();
            throw new DeclarationException(
                new("BF115", "dispatch", $"Job '{job}' occurs more than once. Supply a distinct explicit key for each DispatchAsync.")
                {
                    Source = Source(location),
                },
                location);
        }

        ctx.DispatchKeys[job] = inferred;
    }

    private bool IsWorkflowContextCall(IInvocationOperation call, ImperativeContext ictx) =>
        call.Instance is IParameterReferenceOperation paramRef &&
        AuthoringSymbols.Is(paramRef.Parameter, ictx.WorkflowParameter);

    private IInvocationOperation RequireContextInvocation(IOperation operation, ImperativeContext ictx)
    {
        var unwrapped = Unwrap(operation);
        if (unwrapped is IInvocationOperation call && this.IsWorkflowContextCall(call, ictx))
        {
            return call;
        }

        throw ImperativeUnsupported(operation.Syntax, "Invoke a WorkflowContext<TState> method.");
    }

    private bool IsSignalReceivedAccess(ExpressionSyntax expression, ILocalSymbol signalLocal) =>
        Unwrap(this.Operation(expression)) is IPropertyReferenceOperation
        {
            Property.Name: "Received",
            Instance: ILocalReferenceOperation localRef,
        } && AuthoringSymbols.Is(localRef.Local, signalLocal);

    private static bool IsSignalValueAccess(IOperation operation, ILocalSymbol signalLocal) =>
        Unwrap(operation) is IPropertyReferenceOperation
        {
            Property.Name: "Value",
            Instance: ILocalReferenceOperation localRef,
        } && AuthoringSymbols.Is(localRef.Local, signalLocal);

    private bool IsUnmodifiedStateParameter(IOperation operation, ImperativeContext ictx) =>
        Unwrap(operation) is IParameterReferenceOperation paramRef &&
        AuthoringSymbols.Is(paramRef.Parameter, ictx.StateParameter);

    private static bool IsNullConstant(IOperation operation)
    {
        var unwrapped = Unwrap(operation);
        return unwrapped.ConstantValue is { HasValue: true, Value: null }
            || unwrapped is IDefaultValueOperation { Type.IsReferenceType: true };
    }

    private static string SynthesizeInlineBindingId(VersionedKey workflow, string key, string role)
    {
        var identity = FormattableString.Invariant(
            $"wf:{workflow.Name.Length}:{workflow.Name}:{workflow.Version}:{key.Length}:{key}:{role}");
        return identity.Length <= 128
            ? identity
            : "wf:" + PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(identity));
    }
}
