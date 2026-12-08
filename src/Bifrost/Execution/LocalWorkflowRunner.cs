using System.Buffers;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>Prompt supplied to an in-process approval callback during local workflow execution.</summary>
public sealed record LocalApprovalPrompt(
    VersionedKey Workflow,
    string Node,
    string Grant,
    TimeSpan? Timeout,
    JsonElement State);

/// <summary>Decision returned by an in-process approval callback.</summary>
public enum LocalApprovalDecision
{
    /// <summary>Advance along the approved edge.</summary>
    Approved,

    /// <summary>Advance along the rejected edge.</summary>
    Rejected,

    /// <summary>Advance along the timed-out edge.</summary>
    TimedOut,
}

/// <summary>Records a completed compensable forward visit during a local workflow run.</summary>
public sealed record LocalCompletedVisit(
    long Sequence,
    string Node,
    Guid InvocationId,
    Guid WorkId,
    bool RolledBack);

/// <summary>Terminal outcome, final state, and compensation audit trail of an in-process workflow run.</summary>
public sealed record LocalWorkflowRunResult<TState>(
    EdgeKind Outcome,
    TState State,
    ImmutableArray<LocalCompletedVisit> CompletedVisits,
    bool RolledBack);

/// <summary>JSON-projected terminal outcome, final state, and compensation audit trail of an in-process workflow run.</summary>
public sealed record LocalWorkflowJsonResult(
    EdgeKind Outcome,
    JsonElement State,
    ImmutableArray<LocalCompletedVisit> CompletedVisits,
    bool RolledBack);

/// <summary>Registers trim-safe JSON adapters for dispatching compiled jobs through a <see cref="LocalDispatcher"/>.</summary>
public sealed class LocalWorkflowJobs
{
    private readonly Dictionary<VersionedKey, IJobAdapter> adapters = [];

    /// <summary>Registers a typed job handle and its JSON metadata for workflow dispatch.</summary>
    public LocalWorkflowJobs Bind<TRequest, TResult>(
        TypedJob<TRequest, TResult> job,
        JsonTypeInfo<TRequest> inputTypeInfo,
        JsonTypeInfo<TResult> resultTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(inputTypeInfo);
        ArgumentNullException.ThrowIfNull(resultTypeInfo);
        if (!this.adapters.TryAdd(job.Key, new TypedJobAdapter<TRequest, TResult>(job, inputTypeInfo, resultTypeInfo)))
        {
            throw new InvalidOperationException($"A local workflow job adapter is already registered for '{job.Key.Name}@{job.Key.Version}'.");
        }

        return this;
    }

    internal FrozenDictionary<VersionedKey, IJobAdapter> Freeze() => this.adapters.ToFrozenDictionary();

    internal interface IJobAdapter
    {
        string InputSchema { get; }

        string ResultSchema { get; }

        ValueTask<(EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail)> DispatchAsync(
            LocalDispatcher dispatcher,
            string tenant,
            string scope,
            long generation,
            Guid invocationId,
            OperationKey operation,
            DateTimeOffset deadline,
            TimeSpan? attemptTimeout,
            RetryPolicy? retry,
            JsonElement input,
            TimeProvider clock,
            CancellationToken cancellationToken);
    }

    private sealed class TypedJobAdapter<TRequest, TResult>(
        TypedJob<TRequest, TResult> job,
        JsonTypeInfo<TRequest> inputTypeInfo,
        JsonTypeInfo<TResult> resultTypeInfo) : IJobAdapter
    {
        public string InputSchema => job.Input.Id;

        public string ResultSchema => job.Result.Id;

        public async ValueTask<(EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail)> DispatchAsync(
            LocalDispatcher dispatcher,
            string tenant,
            string scope,
            long generation,
            Guid invocationId,
            OperationKey operation,
            DateTimeOffset deadline,
            TimeSpan? attemptTimeout,
            RetryPolicy? retry,
            JsonElement input,
            TimeProvider clock,
            CancellationToken cancellationToken)
        {
            TRequest typedInput = input.Deserialize(inputTypeInfo)
                ?? throw new InvalidOperationException($"The request binding for '{job.Key.Name}@{job.Key.Version}' returned null.");

            int maxAttempts = Math.Max(1, retry?.MaxAttempts ?? 1);
            TimeSpan retryDelay = retry?.Delay ?? TimeSpan.Zero;
            Guid effectId = Guid.NewGuid();
            Guid lastWorkId = Guid.Empty;

            for (int attempt = 1; attempt <= maxAttempts; attempt++)
            {
                Guid attemptInvocation = attempt == 1 ? invocationId : Guid.NewGuid();
                OperationKey attemptOperation = attempt == 1
                    ? operation
                    : new OperationKey($"{operation.Value}:attempt-{attempt}");
                var request = new LocalDispatchRequest<TRequest>(
                    tenant,
                    attemptInvocation,
                    attemptOperation,
                    deadline,
                    typedInput,
                    EffectId: effectId)
                {
                    AttemptTimeout = attemptTimeout,
                    Scope = scope,
                    Generation = generation,
                };

                var admission = await dispatcher.DispatchValueAsync(job, request, cancellationToken);
                if (!admission.Accepted)
                {
                    return (EdgeKind.Failure, Guid.Empty, default, $"Local pool rejected admission with '{admission.Outcome}'.");
                }

                lastWorkId = admission.Ticket.WorkId;
                try
                {
                    TResult result = await admission.Ticket.Completion;
                    JsonElement resultJson = JsonSerializer.SerializeToElement(result, resultTypeInfo);
                    return (EdgeKind.Success, lastWorkId, resultJson, null);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return (EdgeKind.Cancelled, lastWorkId, default, "Cancelled by caller.");
                }
                catch (Exception ex)
                {
                    if (attempt < maxAttempts)
                    {
                        if (retryDelay > TimeSpan.Zero)
                        {
                            await Task.Delay(retryDelay, clock, cancellationToken);
                        }

                        continue;
                    }

                    return (EdgeKind.Failure, lastWorkId, default, ex.Message);
                }
            }

            return (EdgeKind.Failure, lastWorkId, default, "Exhausted dispatch attempts.");
        }
    }
}

/// <summary>Executes compiled workflows in-process against a <see cref="LocalDispatcher"/> with parallel fork quiescence and reverse-sequence compensation.</summary>
public sealed class LocalWorkflowRunner
{
    private readonly CompiledService service;
    private readonly IContinuationBindings bindings;
    private readonly LocalDispatcher dispatcher;
    private readonly FrozenDictionary<VersionedKey, LocalWorkflowJobs.IJobAdapter> jobs;
    private readonly FrozenDictionary<VersionedKey, WorkflowTransitionTable> tables;
    private readonly TimeProvider clock;
    private readonly Func<LocalApprovalPrompt, CancellationToken, ValueTask<LocalApprovalDecision>>? approvalHandler;

    /// <summary>Creates an in-process runner over a compiled service, deterministic bindings, and a local dispatcher.</summary>
    public LocalWorkflowRunner(
        CompiledService service,
        IContinuationBindings bindings,
        LocalDispatcher dispatcher,
        LocalWorkflowJobs jobs,
        TimeProvider? clock = null,
        Func<LocalApprovalPrompt, CancellationToken, ValueTask<LocalApprovalDecision>>? approvalHandler = null)
    {
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(jobs);

        this.service = service;
        this.bindings = bindings;
        this.dispatcher = dispatcher;
        this.jobs = jobs.Freeze();
        this.clock = clock ?? TimeProvider.System;
        this.approvalHandler = approvalHandler;

        var tableMap = new Dictionary<VersionedKey, WorkflowTransitionTable>();
        foreach (var table in service.Transitions)
        {
            tableMap[table.Key] = table;
        }

        this.tables = tableMap.ToFrozenDictionary();
    }

    /// <summary>Executes a typed workflow to completion or rollback.</summary>
    public async Task<LocalWorkflowRunResult<TState>> RunAsync<TState>(
        VersionedKey workflow,
        string tenant,
        string scope,
        TState initialState,
        JsonTypeInfo<TState> stateTypeInfo,
        long generation = 1,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stateTypeInfo);
        JsonElement initialJson = JsonSerializer.SerializeToElement(initialState, stateTypeInfo);
        var jsonResult = await this.RunJsonAsync(workflow, tenant, scope, initialJson, generation, cancellationToken);
        TState finalState = jsonResult.State.Deserialize(stateTypeInfo)
            ?? throw new InvalidOperationException("The final workflow state deserialized to null.");
        return new LocalWorkflowRunResult<TState>(
            jsonResult.Outcome,
            finalState,
            jsonResult.CompletedVisits,
            jsonResult.RolledBack);
    }

    /// <summary>Executes a JSON-projected workflow to completion or rollback.</summary>
    public async Task<LocalWorkflowJsonResult> RunJsonAsync(
        VersionedKey workflow,
        string tenant,
        string scope,
        JsonElement initialState,
        long generation = 1,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        if (initialState.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Initial workflow state must be a defined JSON value.", nameof(initialState));
        }

        if (!this.tables.TryGetValue(workflow, out var table))
        {
            throw new ArgumentException($"Workflow '{workflow.Name}@{workflow.Version}' is not part of the compiled service.", nameof(workflow));
        }

        var tracker = new VisitTracker();
        return await this.ExecuteTableAsync(table, tenant, scope, generation, initialState.Clone(), tracker, isChild: false, cancellationToken);
    }

    private async Task<LocalWorkflowJsonResult> ExecuteTableAsync(
        WorkflowTransitionTable table,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        bool isChild,
        CancellationToken cancellationToken)
    {
        string? node = table.Entry;
        var iterations = ImmutableDictionary<string, int>.Empty;

        while (node is not null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var definition = table.Nodes[node];
            switch (definition.Kind)
            {
                case NodeKind.Step:
                    state = this.bindings.Invoke(definition.Function!, [state]).Clone();
                    node = table.FindEdge(node, EdgeKind.Next)?.Target;
                    break;

                case NodeKind.Branch:
                {
                    var current = state;
                    node = table.SelectBranch(node, guard => this.bindings.Invoke(guard, [current]).GetBoolean()).Target;
                    break;
                }

                case NodeKind.Loop:
                {
                    var current = state;
                    int count = iterations.GetValueOrDefault(node);
                    var edge = table.SelectLoop(node, count, guard => this.bindings.Invoke(guard, [current]).GetBoolean());
                    iterations = edge.Kind == EdgeKind.Iterate ? iterations.SetItem(node, count + 1) : iterations.Remove(node);
                    node = edge.Target;
                    break;
                }

                case NodeKind.End:
                    return new LocalWorkflowJsonResult(EdgeKind.Success, state, tracker.Snapshot(), RolledBack: false);

                case NodeKind.Approval:
                {
                    if (this.approvalHandler is null)
                    {
                        throw new InvalidOperationException($"Workflow '{table.Key.Name}@{table.Key.Version}' reached approval node '{node}' without a configured approval handler.");
                    }

                    var decision = await this.approvalHandler(
                        new LocalApprovalPrompt(table.Key, node, definition.ApprovalGrant ?? string.Empty, definition.Timeout, state),
                        cancellationToken);
                    var edgeKind = decision switch
                    {
                        LocalApprovalDecision.Approved => EdgeKind.Approved,
                        LocalApprovalDecision.Rejected => EdgeKind.Rejected,
                        LocalApprovalDecision.TimedOut => EdgeKind.Failure,
                        _ => throw new InvalidOperationException($"Unsupported approval decision '{decision}'."),
                    };
                    var edge = table.FindEdge(node, edgeKind)
                        ?? throw new InvalidOperationException($"Approval node '{node}' has no '{edgeKind}' edge.");
                    if (edge.Function is { } approvalReducer)
                    {
                        state = edgeKind == EdgeKind.Failure
                            ? this.bindings.Invoke(approvalReducer, [state, OutcomePayload(EdgeKind.Failure, "approval-timeout")]).Clone()
                            : this.bindings.Invoke(approvalReducer, [state]).Clone();
                    }

                    node = edge.Target;
                    break;
                }

                case NodeKind.Subworkflow:
                {
                    var sub = definition.Subworkflow!;
                    if (!this.tables.TryGetValue(sub.Workflow, out var childTable))
                    {
                        throw new InvalidOperationException($"Child workflow '{sub.Workflow.Name}@{sub.Workflow.Version}' is not compiled in this service.");
                    }

                    JsonElement childInput = this.bindings.Invoke(sub.Input!, [state]).Clone();
                    var childTracker = new VisitTracker();
                    var childResult = await this.ExecuteTableAsync(
                        childTable,
                        tenant,
                        $"{scope}:child:{Guid.NewGuid():N}",
                        1,
                        childInput,
                        childTracker,
                        isChild: true,
                        cancellationToken);
                    var childEdge = table.FindEdge(node, childResult.Outcome);
                    if (childEdge is null)
                    {
                        if (childResult.Outcome == EdgeKind.Failure && !isChild && tracker.HasUnrolledVisits())
                        {
                            state = await this.UnwindAsync(table, tenant, scope, generation, state, tracker, cancellationToken);
                            return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: true);
                        }

                        return new LocalWorkflowJsonResult(childResult.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    if (childEdge.Function is { } childReducer)
                    {
                        state = childResult.Outcome == EdgeKind.Success
                            ? this.bindings.Invoke(childReducer, [state, childResult.State]).Clone()
                            : this.bindings.Invoke(childReducer, [state, OutcomePayload(childResult.Outcome, "subworkflow-terminal")]).Clone();
                    }

                    if (childResult.Outcome == EdgeKind.Failure && childEdge.Target is null && !isChild && tracker.HasUnrolledVisits())
                    {
                        state = await this.UnwindAsync(table, tenant, scope, generation, state, tracker, cancellationToken);
                        return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: true);
                    }

                    node = childEdge.Target;
                    if (node is null)
                    {
                        return new LocalWorkflowJsonResult(childResult.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    break;
                }

                case NodeKind.Dispatch:
                {
                    var dispatchOut = await this.ExecuteDispatchNodeAsync(
                        table, node, definition, tenant, scope, generation, state, tracker, stopFlag: null, cancellationToken);
                    state = dispatchOut.State;
                    if (dispatchOut.UnhandledFailure)
                    {
                        if (!isChild && tracker.HasUnrolledVisits())
                        {
                            state = await this.UnwindAsync(table, tenant, scope, generation, state, tracker, cancellationToken);
                            return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: true);
                        }

                        return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: false);
                    }

                    if (dispatchOut.NextNode is null)
                    {
                        return new LocalWorkflowJsonResult(dispatchOut.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    node = dispatchOut.NextNode;
                    break;
                }

                case NodeKind.Fork:
                {
                    var forkResult = await this.ExecuteForkAsync(
                        table, node, tenant, scope, generation, state, iterations, tracker, cancellationToken);
                    state = forkResult.State;
                    if (forkResult.UnhandledFailure)
                    {
                        if (!isChild && tracker.HasUnrolledVisits())
                        {
                            state = await this.UnwindAsync(table, tenant, scope, generation, state, tracker, cancellationToken);
                            return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: true);
                        }

                        return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: false);
                    }

                    node = forkResult.NextNode;
                    break;
                }

                default:
                    throw new NotSupportedException($"Node kind '{definition.Kind}' is not supported by LocalWorkflowRunner.");
            }
        }

        return new LocalWorkflowJsonResult(EdgeKind.Success, state, tracker.Snapshot(), RolledBack: false);
    }

    private async Task<(EdgeKind Outcome, JsonElement State, string? NextNode, bool UnhandledFailure)> ExecuteDispatchNodeAsync(
        WorkflowTransitionTable table,
        string node,
        NodeDefinition definition,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        QuiescenceFlag? stopFlag,
        CancellationToken cancellationToken)
    {
        var dispatch = definition.Dispatch!;
        if (!this.jobs.TryGetValue(dispatch.Job, out var adapter))
        {
            throw new InvalidOperationException($"No local workflow job adapter was registered for '{dispatch.Job.Name}@{dispatch.Job.Version}'.");
        }

        ImmutableArray<JsonElement> stateArg = [state];
        JsonElement request = this.bindings.Invoke(dispatch.Request!, stateArg);
        Guid invocationId = Guid.NewGuid();
        OperationKey opKey = dispatch.Operation is { } opBinding
            ? new OperationKey(this.bindings.Invoke(opBinding, stateArg).GetString()!)
            : new OperationKey(invocationId.ToString("N"));
        DateTimeOffset deadline = this.bindings.Invoke(dispatch.Deadline!, stateArg).GetDateTimeOffset().ToUniversalTime();

        var (kind, workId, resultJson, detail) = await adapter.DispatchAsync(
            this.dispatcher,
            tenant,
            scope,
            generation,
            invocationId,
            opKey,
            deadline,
            definition.Timeout,
            definition.Retry,
            request,
            this.clock,
            cancellationToken);

        if (kind == EdgeKind.Success && definition.Compensation is not null)
        {
            tracker.Record(node, invocationId, workId);
        }

        var edge = table.FindEdge(node, kind)
            ?? throw new InvalidOperationException($"Dispatch node '{node}' has no compiled '{kind}' edge.");
        JsonElement nextState = edge.Function is { } reducer
            ? (kind == EdgeKind.Success
                ? this.bindings.Invoke(reducer, [state, resultJson]).Clone()
                : this.bindings.Invoke(reducer, [state, OutcomePayload(kind, detail)]).Clone())
            : state.Clone();

        bool unhandledFailure = kind == EdgeKind.Failure && edge.Target is null;
        if (unhandledFailure && stopFlag is not null)
        {
            stopFlag.Trip();
        }

        string? nextNode = stopFlag?.IsTripped == true ? null : edge.Target;
        return (kind, nextState, nextNode, unhandledFailure);
    }

    private async Task<(JsonElement State, string? NextNode, bool UnhandledFailure)> ExecuteForkAsync(
        WorkflowTransitionTable table,
        string forkNode,
        string tenant,
        string scope,
        long generation,
        JsonElement seedState,
        ImmutableDictionary<string, int> seedIterations,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        var plan = table.FindFork(forkNode)
            ?? throw new InvalidOperationException($"Fork node '{forkNode}' does not resolve to an all-terminal join.");

        var quiescence = new QuiescenceFlag();
        var tasks = new Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure)>[plan.Arms.Length];
        for (int i = 0; i < plan.Arms.Length; i++)
        {
            var arm = plan.Arms[i];
            tasks[i] = this.RunForkArmAsync(
                table,
                plan.Join,
                arm.Label,
                arm.Entry,
                tenant,
                scope,
                generation,
                seedState.Clone(),
                seedIterations,
                tracker,
                quiescence,
                cancellationToken);
        }

        var armResults = await Task.WhenAll(tasks);
        for (int i = 0; i < armResults.Length; i++)
        {
            if (armResults[i].UnhandledFailure)
            {
                return (seedState, null, UnhandledFailure: true);
            }
        }

        var mergeBinding = table.Nodes[plan.Join].Function!;
        JsonElement mergedState = InvokeJoinMerge(this.bindings, mergeBinding, seedState, armResults);
        string? afterJoin = table.FindEdge(plan.Join, EdgeKind.Next)?.Target;
        return (mergedState, afterJoin, UnhandledFailure: false);
    }

    private async Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure)> RunForkArmAsync(
        WorkflowTransitionTable table,
        string joinNode,
        string label,
        string? node,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        ImmutableDictionary<string, int> iterations,
        VisitTracker tracker,
        QuiescenceFlag quiescence,
        CancellationToken cancellationToken)
    {
        string lastOutcome = "succeeded";
        while (node is not null && node != joinNode)
        {
            if (quiescence.IsTripped)
            {
                return (label, "cancelled", state, UnhandledFailure: false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            var definition = table.Nodes[node];
            switch (definition.Kind)
            {
                case NodeKind.Step:
                    state = this.bindings.Invoke(definition.Function!, [state]).Clone();
                    node = table.FindEdge(node, EdgeKind.Next)?.Target;
                    break;

                case NodeKind.Branch:
                {
                    var current = state;
                    node = table.SelectBranch(node, guard => this.bindings.Invoke(guard, [current]).GetBoolean()).Target;
                    break;
                }

                case NodeKind.Loop:
                {
                    var current = state;
                    int count = iterations.GetValueOrDefault(node);
                    var edge = table.SelectLoop(node, count, guard => this.bindings.Invoke(guard, [current]).GetBoolean());
                    iterations = edge.Kind == EdgeKind.Iterate ? iterations.SetItem(node, count + 1) : iterations.Remove(node);
                    node = edge.Target;
                    break;
                }

                case NodeKind.End:
                    return (label, lastOutcome, state, UnhandledFailure: false);

                case NodeKind.Dispatch:
                {
                    var dispatchOut = await this.ExecuteDispatchNodeAsync(
                        table, node, definition, tenant, scope, generation, state, tracker, quiescence, cancellationToken);
                    state = dispatchOut.State;
                    lastOutcome = OutcomeName(dispatchOut.Outcome);
                    if (dispatchOut.UnhandledFailure)
                    {
                        return (label, lastOutcome, state, UnhandledFailure: true);
                    }

                    node = dispatchOut.NextNode;
                    break;
                }

                default:
                    throw new NotSupportedException($"Node kind '{definition.Kind}' is not supported inside a local fork arm.");
            }
        }

        return (label, lastOutcome, state, UnhandledFailure: false);
    }

    private async Task<JsonElement> UnwindAsync(
        WorkflowTransitionTable table,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        Guid rollbackId = Guid.NewGuid();
        while (tracker.TryPopNextToUnwind(out var visit))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var compContext = new CompensationContext(
                visit.InvocationId.ToString("N"),
                string.Empty,
                rollbackId,
                visit.Sequence,
                visit.Node);
            var transition = table.FindCompensation(visit.Node, compContext)
                ?? throw new InvalidOperationException($"Node '{visit.Node}' does not declare a compiled compensation.");

            var contextJson = JsonSerializer.SerializeToElement(compContext, ContinuationJsonContext.Default.CompensationContext);
            if (transition.Dispatch is { } compDispatch)
            {
                if (!this.jobs.TryGetValue(compDispatch.Job, out var adapter))
                {
                    throw new InvalidOperationException($"No local workflow job adapter was registered for compensating job '{compDispatch.Job.Name}@{compDispatch.Job.Version}'.");
                }

                ImmutableArray<JsonElement> args = [state, contextJson];
                JsonElement request = this.bindings.Invoke(compDispatch.Request!, args);
                Guid compInvId = Guid.NewGuid();
                OperationKey opKey = compDispatch.Operation is { } opBinding
                    ? new OperationKey(this.bindings.Invoke(opBinding, args).GetString()!)
                    : new OperationKey(compInvId.ToString("N"));
                DateTimeOffset deadline = compDispatch.Deadline is { } deadlineBinding
                    ? this.bindings.Invoke(deadlineBinding, args).GetDateTimeOffset().ToUniversalTime()
                    : this.clock.GetUtcNow().AddHours(1);

                var (kind, _, resultJson, detail) = await adapter.DispatchAsync(
                    this.dispatcher,
                    tenant,
                    scope,
                    generation,
                    compInvId,
                    opKey,
                    deadline,
                    attemptTimeout: null,
                    compDispatch.Retry,
                    request,
                    this.clock,
                    cancellationToken);
                if (kind != EdgeKind.Success)
                {
                    throw new InvalidOperationException($"Compensating job '{compDispatch.Job.Name}@{compDispatch.Job.Version}' for node '{visit.Node}' failed: {detail}");
                }

                if (compDispatch.OnSuccess is { } onSuccess)
                {
                    state = this.bindings.Invoke(onSuccess, [state, resultJson]).Clone();
                }

                tracker.MarkRolledBack(visit.Sequence);
            }
            else if (transition.Function is { } fn)
            {
                state = this.bindings.Invoke(fn, [state, contextJson]).Clone();
                tracker.MarkRolledBack(visit.Sequence);
            }
        }

        return state;
    }

    private static JsonElement InvokeJoinMerge(
        IContinuationBindings bindings,
        BindingReference merge,
        JsonElement seed,
        (string Label, string Outcome, JsonElement State, bool UnhandledFailure)[] arms)
    {
        var buffer = new ArrayBufferWriter<byte>(512);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();
            foreach (var arm in arms)
            {
                writer.WriteStartObject();
                writer.WriteString("arm"u8, arm.Label);
                writer.WriteString("outcome"u8, arm.Outcome);
                writer.WritePropertyName("state"u8);
                writer.WriteRawValue(JsonMarshal.GetRawUtf8Value(arm.State), skipInputValidation: true);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }

        using var doc = JsonDocument.Parse(buffer.WrittenMemory);
        return bindings.Invoke(merge, [seed, doc.RootElement]).Clone();
    }

    private static JsonElement OutcomePayload(EdgeKind kind, string? detail) => kind switch
    {
        EdgeKind.Failure => JsonSerializer.SerializeToElement(
            new DispatchFailure("failed", detail), ContinuationJsonContext.Default.DispatchFailure),
        EdgeKind.Cancelled => JsonSerializer.SerializeToElement(
            new DispatchCancellation(detail), ContinuationJsonContext.Default.DispatchCancellation),
        _ => throw new InvalidOperationException($"Unsupported outcome payload kind '{kind}'."),
    };

    private static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success => "succeeded",
        EdgeKind.Failure => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException($"Unsupported fork outcome '{outcome}'."),
    };

    private sealed class QuiescenceFlag
    {
        private int tripped;

        public bool IsTripped => Volatile.Read(ref this.tripped) != 0;

        public void Trip() => Interlocked.Exchange(ref this.tripped, 1);
    }

    private sealed class VisitTracker
    {
        private readonly Lock gate = new();
        private readonly List<LocalCompletedVisit> visits = [];
        private int unwindCursor = -1;

        public void Record(string node, Guid invocationId, Guid workId)
        {
            lock (this.gate)
            {
                long seq = this.visits.Count + 1L;
                this.visits.Add(new LocalCompletedVisit(seq, node, invocationId, workId, RolledBack: false));
                this.unwindCursor = this.visits.Count - 1;
            }
        }

        public bool HasUnrolledVisits()
        {
            lock (this.gate)
            {
                for (int i = 0; i < this.visits.Count; i++)
                {
                    if (!this.visits[i].RolledBack)
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        public bool TryPopNextToUnwind(out LocalCompletedVisit visit)
        {
            lock (this.gate)
            {
                while (this.unwindCursor >= 0)
                {
                    var candidate = this.visits[this.unwindCursor];
                    this.unwindCursor--;
                    if (!candidate.RolledBack)
                    {
                        visit = candidate;
                        return true;
                    }
                }

                visit = default!;
                return false;
            }
        }

        public void MarkRolledBack(long sequence)
        {
            lock (this.gate)
            {
                for (int i = 0; i < this.visits.Count; i++)
                {
                    if (this.visits[i].Sequence == sequence)
                    {
                        this.visits[i] = this.visits[i] with { RolledBack = true };
                        return;
                    }
                }
            }
        }

        public ImmutableArray<LocalCompletedVisit> Snapshot()
        {
            lock (this.gate)
            {
                return [.. this.visits];
            }
        }
    }
}
