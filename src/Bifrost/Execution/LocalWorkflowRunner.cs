using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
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

    /// <summary>Record a timeout and advance along the rejected edge.</summary>
    TimedOut,
}

/// <summary>Disposition of an external signal delivered to a <see cref="LocalWorkflowRunner"/>.</summary>
public enum LocalSignalDeliveryDisposition
{
    /// <summary>An active signal waiter immediately consumed the payload.</summary>
    Consumed,

    /// <summary>No active waiter was registered yet; the signal was buffered in FIFO order.</summary>
    Buffered,

    /// <summary>The same delivery identity and payload were already recorded.</summary>
    Duplicate,
}

/// <summary>Outcome of delivering an external signal to a <see cref="LocalWorkflowRunner"/>.</summary>
public sealed record LocalSignalDeliveryResult(
    LocalSignalDeliveryDisposition Disposition,
    string SignalName,
    string DeliveryId);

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
    private const string DeferredPastDeadline = "DeferredPastDeadline";
    private readonly Dictionary<VersionedKey, IJobAdapter> adapters = [];

    /// <summary>The longest single timer interval that <see cref="Task.Delay(TimeSpan, TimeProvider, CancellationToken)"/> accepts.</summary>
    private static readonly TimeSpan MaximumDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>Receives terminal local job exceptions with the tenant and work ID. Observer errors are isolated.</summary>
    public Func<string, Guid, Exception, Task>? FailureObserver { get; init; }

    /// <summary>
    /// Derives the operation key of a retry or a deferred attempt. A key that would pass the 128-character identifier limit
    /// keeps a prefix of the original key, a digest of the whole original key and the attempt suffix, so it stays unique.
    /// </summary>
    private static OperationKey DeriveOperation(OperationKey operation, int attempt, int deferrals)
    {
        string suffix = deferrals == 0
            ? string.Create(CultureInfo.InvariantCulture, $":attempt-{attempt}")
            : string.Create(CultureInfo.InvariantCulture, $":attempt-{attempt}:deferred-{deferrals}");
        if (operation.Value.Length + suffix.Length <= 128)
        {
            return new OperationKey(operation.Value + suffix);
        }

        string digest = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(operation.Value)))[..32];
        int keep = 128 - suffix.Length - digest.Length - 1;
        return new OperationKey(string.Concat(operation.Value.AsSpan(0, keep), ":", digest, suffix));
    }

    /// <summary>Waits until <paramref name="until"/> on <paramref name="clock"/>, in intervals that a single timer accepts.</summary>
    private static async Task WaitUntilAsync(DateTimeOffset until, TimeProvider clock, CancellationToken cancellationToken)
    {
        for (var wait = until - clock.GetUtcNow(); wait > TimeSpan.Zero; wait = until - clock.GetUtcNow())
        {
            await Task.Delay(wait < MaximumDelay ? wait : MaximumDelay, clock, cancellationToken);
        }
    }

    /// <summary>Registers a typed job handle and its JSON metadata for workflow dispatch.</summary>
    public LocalWorkflowJobs Bind<TRequest, TResult>(
        TypedJob<TRequest, TResult> job,
        JsonTypeInfo<TRequest> inputTypeInfo,
        JsonTypeInfo<TResult> resultTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(inputTypeInfo);
        ArgumentNullException.ThrowIfNull(resultTypeInfo);
        HostPreflight.ValidateSerializerContract(inputTypeInfo);
        HostPreflight.ValidateSerializerContract(resultTypeInfo);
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
            PoolWorkClass workClass,
            Guid invocationId,
            OperationKey operation,
            DateTimeOffset deadline,
            TimeSpan? attemptTimeout,
            RetryPolicy? retry,
            JsonElement input,
            TimeProvider clock,
            CancellationToken cancellationToken,
            Action<Guid>? recordSuccess = null, Guid? replayEffect = null, Func<string, Guid, Exception, Task>? failureObserver = null);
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
            PoolWorkClass workClass,
            Guid invocationId,
            OperationKey operation,
            DateTimeOffset deadline,
            TimeSpan? attemptTimeout,
            RetryPolicy? retry,
            JsonElement input,
            TimeProvider clock,
            CancellationToken cancellationToken,
            Action<Guid>? recordSuccess = null, Guid? replayEffect = null, Func<string, Guid, Exception, Task>? failureObserver = null)
        {
            TRequest typedInput = input.Deserialize(inputTypeInfo)
                ?? throw new InvalidOperationException($"The request binding for '{job.Key.Name}@{job.Key.Version}' returned null.");

            int maxAttempts = Math.Max(1, retry?.MaxAttempts ?? 1);
            TimeSpan retryDelay = retry?.Delay ?? TimeSpan.Zero;
            Guid effectId = replayEffect ?? LocalPool.NextEphemeralGuid();
            try
            {
                return await this.DispatchAttemptsAsync(
                    dispatcher, tenant, scope, generation, workClass, invocationId, operation, deadline, attemptTimeout,
                    maxAttempts, retryDelay, effectId, typedInput, clock, cancellationToken, recordSuccess, failureObserver);
            }
            finally
            {
                if (dispatcher.StepMemoizer is InMemoryAttemptStepMemoizer memoizer)
                {
                    memoizer.ReleaseEffect(tenant, effectId);
                }
            }
        }

        private async ValueTask<(EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail)> DispatchAttemptsAsync(
            LocalDispatcher dispatcher,
            string tenant,
            string scope,
            long generation,
            PoolWorkClass workClass,
            Guid invocationId,
            OperationKey operation,
            DateTimeOffset deadline,
            TimeSpan? attemptTimeout,
            int maxAttempts,
            TimeSpan retryDelay,
            Guid effectId,
            TRequest typedInput,
            TimeProvider clock,
            CancellationToken cancellationToken,
            Action<Guid>? recordSuccess = null, Func<string, Guid, Exception, Task>? failureObserver = null)
        {
            Guid lastWorkId = Guid.Empty;
            int deferrals = 0;

            for (int attempt = 1; attempt <= maxAttempts; attempt++)
            {
                bool first = attempt == 1 && deferrals == 0;
                Guid attemptInvocation = first ? invocationId : LocalPool.NextEphemeralGuid();
                OperationKey attemptOperation = first ? operation : DeriveOperation(operation, attempt, deferrals);
                var request = new LocalDispatchRequest<TRequest>(
                    tenant,
                    attemptInvocation,
                    attemptOperation,
                    deadline,
                    typedInput,
                    workClass,
                    effectId)
                {
                    AttemptTimeout = attemptTimeout,
                    Scope = scope,
                    Generation = generation,
                };

                cancellationToken.ThrowIfCancellationRequested();
                var admission = await dispatcher.DispatchValueAsync(job, request, recordSuccess is null ? cancellationToken : CancellationToken.None);
                if (!admission.Accepted)
                {
                    return (EdgeKind.Failure, Guid.Empty, default, $"Local pool rejected admission with '{admission.Outcome}'.");
                }

                lastWorkId = admission.Ticket.WorkId;
                TResult result;
                try
                {
                    result = await admission.Ticket.Completion;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return (EdgeKind.Cancelled, lastWorkId, default, "Cancelled by caller.");
                }
                catch (JobDeferredException deferred)
                {
                    if (deferred.RetryAt >= deadline)
                    {
                        return (EdgeKind.Failure, lastWorkId, default, DeferredPastDeadline);
                    }

                    try
                    {
                        await WaitUntilAsync(deferred.RetryAt, clock, cancellationToken);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        return (EdgeKind.Cancelled, lastWorkId, default, "Cancelled by caller.");
                    }

                    deferrals++;
                    attempt--;
                    continue;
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

                    if (failureObserver is not null)
                    {
                        try
                        {
                            await failureObserver(tenant, lastWorkId, ex);
                        }
                        catch (Exception)
                        {
                        }
                    }

                    return (EdgeKind.Failure, lastWorkId, default, ex.Message);
                }

                recordSuccess?.Invoke(lastWorkId);
                JsonElement resultJson = JsonSerializer.SerializeToElement(result, resultTypeInfo);
                return (EdgeKind.Success, lastWorkId, resultJson, null);
            }

            return (EdgeKind.Failure, lastWorkId, default, "Exhausted dispatch attempts.");
        }
    }
}

/// <summary>Executes compiled workflows in-process against a <see cref="LocalDispatcher"/> with parallel fork quiescence and reverse-sequence compensation.</summary>
public sealed partial class LocalWorkflowRunner
{
    private const int DefaultMaxRetainedSignalMailboxes = 16_384;

    private readonly Func<string, Guid, Exception, Task>? failureObserver;
    private readonly CompiledService service;
    private readonly IContinuationBindings bindings;
    private readonly LocalDispatcher dispatcher;
    private readonly FrozenDictionary<VersionedKey, LocalWorkflowJobs.IJobAdapter> jobs;
    private readonly FrozenDictionary<VersionedKey, WorkflowTransitionTable> tables;
    private readonly TimeProvider clock;
    private readonly Func<LocalApprovalPrompt, CancellationToken, ValueTask<LocalApprovalDecision>>? approvalHandler;
    private readonly ConcurrentDictionary<(string Tenant, string Scope, long Generation, string SignalName), SignalMailbox> signalMailboxes = new();
    private readonly ConcurrentQueue<(string Tenant, string Scope, long Generation, string SignalName)> mailboxOrder = new();
    private readonly FrozenSet<(string SignalName, string PayloadSchema)> signalContracts;
    // A generation can receive retries even after its last waiter has completed. Keep the
    // delivery history for the runner lifetime, independently of the evictable FIFO and waiters.
    private readonly ConcurrentDictionary<(string Tenant, string Scope, long Generation, string SignalName, string DeliveryId), SignalEntry> signalHistory = new();
    private int mailboxCount;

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
        this.failureObserver = jobs.FailureObserver;
        this.clock = clock ?? TimeProvider.System;
        this.approvalHandler = approvalHandler;

        var tableMap = new Dictionary<VersionedKey, WorkflowTransitionTable>();
        var contracts = new HashSet<(string SignalName, string PayloadSchema)>();
        foreach (var table in service.Transitions)
        {
            tableMap[table.Key] = table;
            int nodeCount = table.NodeCount;
            for (int i = 0; i < nodeCount; i++)
            {
                var node = table.SlotAt(i).Definition;
                if (node.Kind == NodeKind.Signal && node.Signal is { } signal)
                {
                    contracts.Add((signal.SignalName, signal.PayloadSchema));
                }
            }
        }

        this.tables = tableMap.ToFrozenDictionary();
        this.signalContracts = contracts.ToFrozenSet();
    }

    internal int MaxRetainedSignalMailboxes { get; init; } = DefaultMaxRetainedSignalMailboxes;

    internal int RetainedSignalMailboxCount => this.signalMailboxes.Count;

    /// <summary>Executes a typed workflow to completion or rollback, dispatching its jobs as batch work.</summary>
    public Task<LocalWorkflowRunResult<TState>> RunAsync<TState>(
        VersionedKey workflow,
        LocalWorkflowScope scope,
        TState initialState,
        JsonTypeInfo<TState> stateTypeInfo,
        CancellationToken cancellationToken = default) =>
        this.RunAsync(workflow, scope, initialState, stateTypeInfo, PoolWorkClass.Batch, cancellationToken);

    /// <summary>Executes a typed workflow to completion or rollback, dispatching its jobs and fork arms in the given work class.</summary>
    /// <remarks>Compensating jobs run as batch work, as they do on the durable runtime.</remarks>
    public async Task<LocalWorkflowRunResult<TState>> RunAsync<TState>(
        VersionedKey workflow,
        LocalWorkflowScope scope,
        TState initialState,
        JsonTypeInfo<TState> stateTypeInfo,
        PoolWorkClass workClass,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stateTypeInfo);
        HostPreflight.ValidateSerializerContract(stateTypeInfo);
        JsonElement initialJson = JsonSerializer.SerializeToElement(initialState, stateTypeInfo);
        var jsonResult = await this.RunCoreAsync(workflow, scope, initialJson, cloneInitialState: false, workClass, cancellationToken);
        TState finalState = jsonResult.State.Deserialize(stateTypeInfo)
            ?? throw new InvalidOperationException("The final workflow state deserialized to null.");
        return new LocalWorkflowRunResult<TState>(
            jsonResult.Outcome,
            finalState,
            jsonResult.CompletedVisits,
            jsonResult.RolledBack);
    }

    /// <summary>Executes a JSON-projected workflow to completion or rollback, dispatching its jobs as batch work.</summary>
    public Task<LocalWorkflowJsonResult> RunJsonAsync(
        VersionedKey workflow,
        LocalWorkflowScope scope,
        JsonElement initialState,
        CancellationToken cancellationToken = default) =>
        this.RunJsonAsync(workflow, scope, initialState, PoolWorkClass.Batch, cancellationToken);

    /// <summary>Executes a JSON-projected workflow to completion or rollback, dispatching its jobs and fork arms in the given work class.</summary>
    /// <remarks>Compensating jobs run as batch work, as they do on the durable runtime.</remarks>
    public Task<LocalWorkflowJsonResult> RunJsonAsync(
        VersionedKey workflow,
        LocalWorkflowScope scope,
        JsonElement initialState,
        PoolWorkClass workClass,
        CancellationToken cancellationToken = default) =>
        this.RunCoreAsync(workflow, scope, initialState, cloneInitialState: true, workClass, cancellationToken);

    private async Task<LocalWorkflowJsonResult> RunCoreAsync(
        VersionedKey workflow,
        LocalWorkflowScope scope,
        JsonElement initialState,
        bool cloneInitialState,
        PoolWorkClass workClass,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(scope);
        if (workClass is not (PoolWorkClass.Batch or PoolWorkClass.Interactive or PoolWorkClass.Default))
        {
            throw new ArgumentOutOfRangeException(nameof(workClass), workClass, "Unknown pool work class.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(scope.Tenant, nameof(scope));
        ArgumentException.ThrowIfNullOrWhiteSpace(scope.Scope, nameof(scope));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(scope.Generation, nameof(scope));
        if (initialState.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Initial workflow state must be a defined JSON value.", nameof(initialState));
        }

        if (!this.tables.TryGetValue(workflow, out var table))
        {
            throw new ArgumentException($"Workflow '{workflow.Name}@{workflow.Version}' is not part of the compiled service.", nameof(workflow));
        }

        JsonElement detachedInitial = cloneInitialState ? initialState.Clone() : initialState;
        var tracker = new VisitTracker(workClass);
        LocalWorkflowJsonResult result;
        try
        {
            result = await this.ExecuteTableAsync(table, scope.Tenant, scope.Scope, scope.Generation, detachedInitial,
                tracker, isChild: false, cancellationToken);
        }
        catch (OperationCanceledException) when (this.Lifetime is { Reserved: true } lifetime)
        {
            result = new(EdgeKind.Cancelled, lifetime.Position, tracker.Snapshot(), RolledBack: false);
        }
        catch (Exception) when (this.Lifetime is not null && tracker.HasUnrolledVisits())
        {
            result = new(EdgeKind.Failure, this.Lifetime.Position, tracker.Snapshot(), RolledBack: false);
        }

        if (this.Lifetime?.Finish() == true)
        {
            result = result with { Outcome = EdgeKind.Cancelled };
        }

        if ((result.Outcome == EdgeKind.Failure || (result.Outcome == EdgeKind.Cancelled && this.Lifetime is not null))
            && tracker.HasUnrolledVisits())
        {
            if (this.Lifetime is { } owner)
            {
                owner.Position = result.State;
            }

            try
            {
                var state = await this.UnwindAsync(table, scope.Tenant, scope.Scope, scope.Generation, result.State, tracker,
                    this.Lifetime is null ? cancellationToken : CancellationToken.None);
                return new(result.Outcome, state, tracker.Snapshot(), RolledBack: true);
            }
            catch (Exception) when (this.Lifetime is not null)
            {
                return new(EdgeKind.Failure, this.Lifetime.Position, tracker.Snapshot(), RolledBack: false);
            }
        }

        return result;
    }

    internal enum ReplayId
    {
        Invocation,
        Effect,
        Rollback,
        CompensationInvocation,
        CompensationEffect,
    }

    internal Func<VersionedKey, string, ReplayId, Guid>? ReplayIdentity { get; init; }

    internal LocalWorkflowLifetime? Lifetime { get; set; }

    internal Action? UntimedSignalWaiting { get; init; }

    internal ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(
        VersionedKey workflow, LocalWorkflowScope scope, WorkflowSignalCatalog catalog,
        WorkflowSignal<TPayload> signal, TPayload payload, string deliveryKey, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope.Tenant, nameof(scope));
        ArgumentException.ThrowIfNullOrWhiteSpace(scope.Scope, nameof(scope));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(scope.Generation, nameof(scope));
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryKey);
        cancellationToken.ThrowIfCancellationRequested();
        if (catalog.Digest != this.service.Digest || !catalog.BelongsTo(this.bindings) || !catalog.TryResolve(workflow, signal, out var reader))
        {
            return ValueTask.FromResult(WorkflowSignalDisposition.Conflict);
        }

        var json = JsonSerializer.SerializeToElement(payload, reader);
        return ValueTask.FromResult(this.DeliverToMailbox(scope.Tenant, scope.Scope, scope.Generation, signal.Name, deliveryKey, signal.Contract.Schema, json));
    }

    /// <summary>Delivers a typed external signal to a local workflow scope, consuming an active waiter or buffering early arrivals in FIFO order.</summary>
    public ValueTask<LocalSignalDeliveryResult> DeliverSignalAsync<TPayload>(
        LocalWorkflowScope scope,
        WorkflowSignal signal,
        TPayload payload,
        JsonTypeInfo<TPayload> payloadTypeInfo,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payloadTypeInfo);
        JsonElement json = JsonSerializer.SerializeToElement(payload, payloadTypeInfo);
        return this.DeliverSignalCore(scope, signal, json, clonePayload: false, cancellationToken);
    }

    /// <summary>Delivers a JSON-projected external signal to a local workflow scope, consuming an active waiter or buffering early arrivals in FIFO order.</summary>
    public ValueTask<LocalSignalDeliveryResult> DeliverSignalJsonAsync(
        LocalWorkflowScope scope,
        WorkflowSignal signal,
        JsonElement payload,
        CancellationToken cancellationToken = default) =>
        this.DeliverSignalCore(scope, signal, payload, clonePayload: true, cancellationToken);

    private ValueTask<LocalSignalDeliveryResult> DeliverSignalCore(
        LocalWorkflowScope scope,
        WorkflowSignal signal,
        JsonElement payload,
        bool clonePayload,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(signal);
        var (tenant, scopeKey, generation) = (scope.Tenant, scope.Scope, scope.Generation);
        var (signalName, deliveryId, payloadSchema) = (signal.Name, signal.DeliveryKey, signal.PayloadSchema);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant, nameof(scope));
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey, nameof(scope));
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(payloadSchema, nameof(signal));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation, nameof(scope));
        if (payload.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Signal payload must be a defined JSON value.", nameof(payload));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!this.signalContracts.Contains((signalName, payloadSchema)))
        {
            throw new InvalidOperationException(
                $"No workflow in this service declares signal '{signalName}' with payload schema '{payloadSchema}'.");
        }

        JsonElement detachedPayload = clonePayload ? payload.Clone() : payload;
        var disposition = this.DeliverToMailbox(tenant, scopeKey, generation, signalName, deliveryId, payloadSchema, detachedPayload) switch
        {
            WorkflowSignalDisposition.Buffered => LocalSignalDeliveryDisposition.Buffered,
            WorkflowSignalDisposition.Consumed => LocalSignalDeliveryDisposition.Consumed,
            WorkflowSignalDisposition.Duplicate => LocalSignalDeliveryDisposition.Duplicate,
            _ => throw new InvalidOperationException($"Signal delivery '{deliveryId}' already exists with a different payload or schema."),
        };
        return ValueTask.FromResult(new LocalSignalDeliveryResult(disposition, signalName, deliveryId));
    }

    private static int AdvanceToTarget(WorkflowTransitionTable table, EdgeDefinition? edge, int targetIndex)
    {
        if (edge is null || targetIndex == -1)
        {
            return -1;
        }

        if (targetIndex >= 0)
        {
            return targetIndex;
        }

        _ = table.Nodes[edge.Target!];
        return -1;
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
        int nodeIndex = table.EntryIndex;
        if (nodeIndex < 0)
        {
            _ = table.Nodes[table.Entry];
            return new LocalWorkflowJsonResult(EdgeKind.Success, state, tracker.Snapshot(), RolledBack: false);
        }

        long childVisit = 0;
        int[] iterations = table.LoopCount == 0 ? [] : new int[table.LoopCount];

        while (nodeIndex >= 0)
        {
            if (!isChild && this.Lifetime is { } lifetime)
            {
                lifetime.Position = state;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var slot = table.SlotAt(nodeIndex);
            var definition = slot.Definition;
            switch (definition.Kind)
            {
                case NodeKind.Step:
                {
                    if (!slot.EdgesInitialized)
                    {
                        _ = table.FindEdge(slot.Key, EdgeKind.Next);
                    }

                    state = this.bindings.Invoke(definition.Function!, [state]).Clone();
                    var nextEdge = slot.FindEdge(EdgeKind.Next, out int nextTarget);
                    nodeIndex = AdvanceToTarget(table, nextEdge, nextTarget);
                    break;
                }

                case NodeKind.Branch:
                {
                    var branchEdge = table.SelectBranchSlot(in slot, this.bindings, in state, out int branchTarget);
                    nodeIndex = AdvanceToTarget(table, branchEdge, branchTarget);
                    break;
                }

                case NodeKind.Loop:
                {
                    int loopSlot = slot.LoopSlotIndex;
                    int count = iterations[loopSlot];
                    var loopEdge = table.SelectLoopSlot(in slot, count, this.bindings, in state, out int loopTarget);
                    iterations[loopSlot] = loopEdge.Kind == EdgeKind.Iterate ? count + 1 : 0;
                    nodeIndex = AdvanceToTarget(table, loopEdge, loopTarget);
                    break;
                }

                case NodeKind.End:
                    return new LocalWorkflowJsonResult(EdgeKind.Success, state, tracker.Snapshot(), RolledBack: false);

                case NodeKind.Approval:
                {
                    if (this.approvalHandler is null)
                    {
                        throw new InvalidOperationException($"Workflow '{table.Key.Name}@{table.Key.Version}' reached approval node '{slot.Key}' without a configured approval handler.");
                    }

                    var decision = await this.approvalHandler(
                        new LocalApprovalPrompt(table.Key, slot.Key, definition.ApprovalGrant ?? string.Empty, definition.Timeout, state),
                        cancellationToken);
                    var approvalEdge = ApprovalResolution.Resolve(table, slot.Key, decision);
                    nodeIndex = AdvanceToTarget(table, approvalEdge, table.ResolveTargetIndex(approvalEdge.Target));
                    break;
                }

                case NodeKind.Subworkflow:
                {
                    var sub = definition.Subworkflow!;
                    if (!this.tables.TryGetValue(sub.Workflow, out var childTable))
                    {
                        throw new InvalidOperationException($"Child workflow '{sub.Workflow.Name}@{sub.Workflow.Version}' is not compiled in this service.");
                    }

                    if (sub.MaxOutstanding is { } limit)
                    {
                        state = await this.ExecuteFirstChildrenAsync(sub, childTable, limit, tenant, scope, generation, slot.Key,
                            ++childVisit, state, tracker.WorkClass, isChild, cancellationToken);
                        if (!slot.EdgesInitialized)
                        {
                            _ = table.FindEdge(slot.Key, EdgeKind.Next);
                        }

                        var subNextEdge = slot.FindEdge(EdgeKind.Next, out int subNextTarget);
                        nodeIndex = AdvanceToTarget(table, subNextEdge, subNextTarget);
                        break;
                    }

                    JsonElement childInput = this.bindings.Invoke(sub.Input!, [state]).Clone();
                    var childTracker = new VisitTracker(tracker.WorkClass);
                    var childResult = await this.ExecuteTableAsync(
                        childTable,
                        tenant,
                        $"{scope}:child:{LocalPool.NextEphemeralGuid():N}",
                        1,
                        childInput,
                        childTracker,
                        isChild: true,
                        cancellationToken);
                    if (!slot.EdgesInitialized)
                    {
                        _ = table.FindEdge(slot.Key, childResult.Outcome);
                    }

                    var childEdge = slot.FindEdge(childResult.Outcome, out int childTarget);
                    if (childEdge is null)
                    {
                        return new LocalWorkflowJsonResult(childResult.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    if (childEdge.Function is { } childReducer)
                    {
                        state = childResult.Outcome == EdgeKind.Success
                            ? this.bindings.Invoke(childReducer, [state, childResult.State]).Clone()
                            : this.bindings.Invoke(childReducer, [state, OutcomePayload(childResult.Outcome, "subworkflow-terminal")]).Clone();
                    }

                    if (childEdge.Target is null)
                    {
                        return new LocalWorkflowJsonResult(childResult.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    nodeIndex = AdvanceToTarget(table, childEdge, childTarget);
                    break;
                }

                case NodeKind.Dispatch:
                {
                    var dispatchOut = await this.ExecuteDispatchNodeAsync(
                        table, nodeIndex, tenant, scope, generation, state, tracker, stopFlag: null, cancellationToken);
                    state = dispatchOut.State;
                    if (dispatchOut.UnhandledFailure)
                    {
                        return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: false);
                    }

                    if (!dispatchOut.HasNextNode)
                    {
                        return new LocalWorkflowJsonResult(dispatchOut.Outcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    nodeIndex = dispatchOut.NextNodeIndex;
                    break;
                }

                case NodeKind.Fork:
                {
                    var forkResult = await this.ExecuteForkAsync(
                        table, nodeIndex, tenant, scope, generation, state, iterations, tracker, cancellationToken);
                    state = forkResult.State;
                    if (forkResult.UnhandledFailure)
                    {
                        return new LocalWorkflowJsonResult(EdgeKind.Failure, state, tracker.Snapshot(), RolledBack: false);
                    }

                    nodeIndex = forkResult.NextNodeIndex;
                    break;
                }

                case NodeKind.Sleep:
                {
                    await this.ExecuteSleepNodeAsync(slot.Key, definition, state, cancellationToken);
                    if (!slot.EdgesInitialized)
                    {
                        _ = table.FindEdge(slot.Key, EdgeKind.Next);
                    }

                    var sleepEdge = slot.FindEdge(EdgeKind.Next, out int sleepTarget);
                    nodeIndex = AdvanceToTarget(table, sleepEdge, sleepTarget);
                    break;
                }

                case NodeKind.Signal:
                {
                    var signalOut = await this.ExecuteSignalNodeAsync(
                        table, nodeIndex, tenant, scope, generation, state, cancellationToken);
                    state = signalOut.State;
                    if (!signalOut.HasNextNode)
                    {
                        var terminalOutcome = signalOut.Outcome == EdgeKind.Signaled ? EdgeKind.Success : EdgeKind.TimedOut;
                        return new LocalWorkflowJsonResult(terminalOutcome, state, tracker.Snapshot(), RolledBack: false);
                    }

                    nodeIndex = signalOut.NextNodeIndex;
                    break;
                }

                default:
                    throw new NotSupportedException($"Node kind '{definition.Kind}' is not supported by LocalWorkflowRunner.");
            }
        }

        return new LocalWorkflowJsonResult(EdgeKind.Success, state, tracker.Snapshot(), RolledBack: false);
    }

    private async Task<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure)> ExecuteDispatchNodeAsync(
        WorkflowTransitionTable table,
        int nodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        QuiescenceFlag? stopFlag,
        CancellationToken cancellationToken)
    {
        var slot = table.SlotAt(nodeIndex);
        string node = slot.Key;
        var definition = slot.Definition;
        var dispatch = definition.Dispatch!;
        if (!this.jobs.TryGetValue(dispatch.Job, out var adapter))
        {
            throw new InvalidOperationException($"No local workflow job adapter was registered for '{dispatch.Job.Name}@{dispatch.Job.Version}'.");
        }

        ImmutableArray<JsonElement> stateArg = [state];
        JsonElement request = this.bindings.Invoke(dispatch.Request!, stateArg).Clone();
        Guid invocationId = this.ReplayIdentity?.Invoke(table.Key, node, ReplayId.Invocation) ?? LocalPool.NextEphemeralGuid();
        OperationKey opKey = dispatch.Operation is { } opBinding
            ? new OperationKey(this.bindings.Invoke(opBinding, stateArg).GetString()!)
            : new OperationKey(invocationId.ToString("N"));
        DateTimeOffset deadline = this.bindings.Invoke(dispatch.Deadline!, stateArg).GetDateTimeOffset().ToUniversalTime();

        var effect = definition.Compensation is null ? null : this.Lifetime;
        bool succeeded = false;
        void Record(Guid workId)
        {
            tracker.Record(node, invocationId, workId);
            succeeded = true;
        }

        (EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail) outcome;
        effect?.BeginEffect();
        try
        {
            outcome = await adapter.DispatchAsync(
                this.dispatcher, tenant, scope, generation, tracker.WorkClass, invocationId, opKey, deadline,
                definition.Timeout, definition.Retry, request, this.clock, cancellationToken, effect is null ? null : Record,
                this.ReplayIdentity?.Invoke(table.Key, node, ReplayId.Effect), this.failureObserver);
            if (!succeeded && outcome.Kind == EdgeKind.Success && definition.Compensation is not null)
            {
                Record(outcome.WorkId);
            }
        }
        finally
        {
            effect?.EndEffect(succeeded);
        }

        var (kind, _, resultJson, detail) = outcome;
        if (kind != EdgeKind.Success && this.Lifetime is not null)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        if (!slot.EdgesInitialized)
        {
            _ = table.FindEdge(node, kind);
        }

        var edge = slot.FindEdge(kind, out int targetIndex)
            ?? throw new InvalidOperationException($"Dispatch node '{node}' has no compiled '{kind}' edge.");
        bool unhandledFailure = kind == EdgeKind.Failure && edge.Target is null;
        if (unhandledFailure && stopFlag is not null)
        {
            stopFlag.Trip();
        }

        JsonElement nextState = edge.Function is { } reducer
            ? (kind == EdgeKind.Success
                ? this.bindings.Invoke(reducer, [state, resultJson]).Clone()
                : this.bindings.Invoke(reducer, [state, OutcomePayload(kind, detail)]).Clone())
            : state;

        if (stopFlag?.IsTripped == true || edge.Target is null)
        {
            return (kind, nextState, -1, false, unhandledFailure);
        }

        return (kind, nextState, AdvanceToTarget(table, edge, targetIndex), true, unhandledFailure);
    }

    private async Task<(JsonElement State, int NextNodeIndex, bool UnhandledFailure)> ExecuteForkAsync(
        WorkflowTransitionTable table,
        int forkNodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement seedState,
        int[] seedIterations,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        var forkSlot = table.SlotAt(forkNodeIndex);
        WorkflowForkPlan plan;
        int joinIndex;
        int[]? armEntryIndices = null;
        if (forkSlot.HasPrecomputedFork)
        {
            var compiledFork = forkSlot.CompiledFork
                ?? throw new InvalidOperationException($"Fork node '{forkSlot.Key}' does not resolve to an all-terminal join.");
            plan = compiledFork.Plan;
            joinIndex = compiledFork.JoinIndex;
            armEntryIndices = compiledFork.ArmEntryIndices;
        }
        else
        {
            plan = table.FindFork(forkSlot.Key)
                ?? throw new InvalidOperationException($"Fork node '{forkSlot.Key}' does not resolve to an all-terminal join.");
            joinIndex = table.ResolveTargetIndex(plan.Join);
        }

        var quiescence = new QuiescenceFlag();
        var tasks = new Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure)>[plan.Arms.Length];
        for (int i = 0; i < plan.Arms.Length; i++)
        {
            var arm = plan.Arms[i];
            int armEntryIndex = armEntryIndices is not null ? armEntryIndices[i] : table.ResolveTargetIndex(arm.Entry);
            if (armEntryIndex == -2)
            {
                _ = table.Nodes[arm.Entry];
            }

            int[] armIterations = seedIterations.Length == 0 ? seedIterations : seedIterations.AsSpan().ToArray();
            tasks[i] = this.RunForkArmAsync(
                table,
                joinIndex,
                arm.Label,
                armEntryIndex,
                tenant,
                scope,
                generation,
                seedState,
                armIterations,
                tracker,
                quiescence,
                cancellationToken);
        }

        var armResults = await Task.WhenAll(tasks);
        for (int i = 0; i < armResults.Length; i++)
        {
            if (armResults[i].UnhandledFailure)
            {
                return (seedState, -1, UnhandledFailure: true);
            }
        }

        if (joinIndex < 0)
        {
            _ = table.Nodes[plan.Join];
        }

        var joinSlot = table.SlotAt(joinIndex);
        var mergeBinding = joinSlot.Definition.Function!;
        JsonElement mergedState = InvokeJoinMerge(this.bindings, mergeBinding, seedState, armResults);
        if (!joinSlot.EdgesInitialized)
        {
            _ = table.FindEdge(joinSlot.Key, EdgeKind.Next);
        }

        var afterJoinEdge = joinSlot.FindEdge(EdgeKind.Next, out int afterJoinTarget);
        return (mergedState, AdvanceToTarget(table, afterJoinEdge, afterJoinTarget), UnhandledFailure: false);
    }

    private async Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure)> RunForkArmAsync(
        WorkflowTransitionTable table,
        int joinIndex,
        string label,
        int nodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        int[] iterations,
        VisitTracker tracker,
        QuiescenceFlag quiescence,
        CancellationToken cancellationToken)
    {
        string lastOutcome = "succeeded";
        while (nodeIndex >= 0 && nodeIndex != joinIndex)
        {
            if (quiescence.IsTripped)
            {
                return (label, "cancelled", state, UnhandledFailure: false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            var slot = table.SlotAt(nodeIndex);
            var definition = slot.Definition;
            switch (definition.Kind)
            {
                case NodeKind.Step:
                {
                    if (!slot.EdgesInitialized)
                    {
                        _ = table.FindEdge(slot.Key, EdgeKind.Next);
                    }

                    state = this.bindings.Invoke(definition.Function!, [state]).Clone();
                    var nextEdge = slot.FindEdge(EdgeKind.Next, out int nextTarget);
                    nodeIndex = AdvanceToTarget(table, nextEdge, nextTarget);
                    break;
                }

                case NodeKind.Branch:
                {
                    var branchEdge = table.SelectBranchSlot(in slot, this.bindings, in state, out int branchTarget);
                    nodeIndex = AdvanceToTarget(table, branchEdge, branchTarget);
                    break;
                }

                case NodeKind.Loop:
                {
                    int loopSlot = slot.LoopSlotIndex;
                    int count = iterations[loopSlot];
                    var loopEdge = table.SelectLoopSlot(in slot, count, this.bindings, in state, out int loopTarget);
                    iterations[loopSlot] = loopEdge.Kind == EdgeKind.Iterate ? count + 1 : 0;
                    nodeIndex = AdvanceToTarget(table, loopEdge, loopTarget);
                    break;
                }

                case NodeKind.End:
                    return (label, lastOutcome, state, UnhandledFailure: false);

                case NodeKind.Dispatch:
                {
                    var dispatchOut = await this.ExecuteDispatchNodeAsync(
                        table, nodeIndex, tenant, scope, generation, state, tracker, quiescence, cancellationToken);
                    state = dispatchOut.State;
                    lastOutcome = OutcomeName(dispatchOut.Outcome);
                    if (dispatchOut.UnhandledFailure)
                    {
                        return (label, lastOutcome, state, UnhandledFailure: true);
                    }

                    nodeIndex = dispatchOut.HasNextNode ? dispatchOut.NextNodeIndex : -1;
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
        Guid rollbackId = this.ReplayIdentity?.Invoke(table.Key, string.Empty, ReplayId.Rollback) ?? LocalPool.NextEphemeralGuid();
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
                JsonElement request = this.bindings.Invoke(compDispatch.Request!, args).Clone();
                Guid compInvId = this.ReplayIdentity?.Invoke(table.Key, visit.Node, ReplayId.CompensationInvocation) ?? LocalPool.NextEphemeralGuid();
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
                    PoolWorkClass.Batch,
                    compInvId,
                    opKey,
                    deadline,
                    attemptTimeout: null,
                    compDispatch.Retry,
                    request,
                    this.clock,
                    cancellationToken,
                    replayEffect: this.ReplayIdentity?.Invoke(table.Key, visit.Node, ReplayId.CompensationEffect), failureObserver: this.failureObserver);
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

            if (this.Lifetime is { } lifetime)
            {
                lifetime.Position = state;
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
        EdgeKind.Success or EdgeKind.Signaled => "succeeded",
        EdgeKind.Failure or EdgeKind.TimedOut => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException($"Unsupported fork outcome '{outcome}'."),
    };

    private static TimeSpan ParseDuration(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String
            || value.GetString() is not { } text
            || !TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var duration))
        {
            throw new InvalidOperationException("The sleep duration binding did not return a valid invariant TimeSpan string.");
        }

        return duration;
    }

    private SignalMailbox GetMailbox(string tenant, string scope, long generation, string signalName)
    {
        var key = (tenant, scope, generation, signalName);
        while (true)
        {
            if (this.signalMailboxes.TryGetValue(key, out var existing))
            {
                if (!existing.IsEvicted)
                {
                    return existing;
                }

                this.RemoveMailbox(key, existing);
            }

            var created = new SignalMailbox(this, key);
            if (this.signalMailboxes.TryAdd(key, created))
            {
                this.mailboxOrder.Enqueue(key);
                int total = Interlocked.Increment(ref this.mailboxCount);
                if (total > this.MaxRetainedSignalMailboxes)
                {
                    this.PruneQuiescentMailboxes();
                }

                return created;
            }
        }
    }

    private void RemoveMailbox((string Tenant, string Scope, long Generation, string SignalName) key, SignalMailbox mailbox)
    {
        if (this.signalMailboxes.TryRemove(new KeyValuePair<(string Tenant, string Scope, long Generation, string SignalName), SignalMailbox>(key, mailbox)))
        {
            Interlocked.Decrement(ref this.mailboxCount);
        }
    }

    private void PruneQuiescentMailboxes()
    {
        int limit = Math.Max(1, this.MaxRetainedSignalMailboxes);
        int budget = Math.Min(64, this.mailboxOrder.Count);
        while (Volatile.Read(ref this.mailboxCount) > limit && budget-- > 0 && this.mailboxOrder.TryDequeue(out var candidateKey))
        {
            if (!this.signalMailboxes.TryGetValue(candidateKey, out var candidate))
            {
                continue;
            }

            if (candidate.TryMarkEvictedIfQuiescent())
            {
                this.RemoveMailbox(candidateKey, candidate);
            }
            else
            {
                this.mailboxOrder.Enqueue(candidateKey);
            }
        }
    }

    private WorkflowSignalDisposition DeliverToMailbox(
        string tenant,
        string scope,
        long generation,
        string signalName,
        string deliveryId,
        string payloadSchema,
        JsonElement payload)
    {
        while (true)
        {
            var mailbox = this.GetMailbox(tenant, scope, generation, signalName);
            if (mailbox.TryDeliver(deliveryId, payloadSchema, payload) is { } disposition)
            {
                return disposition;
            }
        }
    }

    private async Task ExecuteSleepNodeAsync(
        string node,
        NodeDefinition definition,
        JsonElement state,
        CancellationToken cancellationToken)
    {
        TimeSpan duration = definition.Timeout ?? ParseDuration(this.bindings.Invoke(definition.Function!, [state]));
        if (duration < TimeSpan.Zero)
        {
            throw new InvalidOperationException($"Sleep node '{node}' computed a negative duration '{duration}'.");
        }

        if (duration > TimeSpan.Zero)
        {
            await Task.Delay(duration, this.clock, cancellationToken);
            return;
        }

        await Task.Yield();
        cancellationToken.ThrowIfCancellationRequested();
    }

    private async Task<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode)> ExecuteSignalNodeAsync(
        WorkflowTransitionTable table,
        int nodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        CancellationToken cancellationToken)
    {
        var slot = table.SlotAt(nodeIndex);
        string node = slot.Key;
        var definition = slot.Definition;
        var signal = definition.Signal
            ?? throw new InvalidOperationException($"Signal node '{node}' is missing a compiled signal contract.");
        SignalEntry? entry;
        while (true)
        {
            var mailbox = this.GetMailbox(tenant, scope, generation, signal.SignalName);
            if (mailbox.TryDequeueBuffered(signal.PayloadSchema, out bool mailboxEvicted, out entry))
            {
                break;
            }

            if (mailboxEvicted)
            {
                continue;
            }

            var waited = await mailbox.WaitForDeliveryAsync(
                signal.PayloadSchema,
                definition.Timeout,
                this.clock,
                definition.Timeout is null ? this.UntimedSignalWaiting : null,
                cancellationToken);
            if (!waited.Evicted)
            {
                entry = waited.Entry;
                break;
            }
        }

        if (!slot.EdgesInitialized)
        {
            _ = table.FindEdge(node, entry is null ? EdgeKind.TimedOut : EdgeKind.Signaled);
        }

        if (entry is not { } delivered)
        {
            var timedOutEdge = slot.FindEdge(EdgeKind.TimedOut, out int timedOutTarget)
                ?? throw new InvalidOperationException($"Signal node '{node}' has no compiled TimedOut edge.");
            JsonElement timedOutState = timedOutEdge.Function is { } timeoutReducer
                ? this.bindings.Invoke(timeoutReducer, [state]).Clone()
                : state;
            if (timedOutEdge.Target is null)
            {
                return (EdgeKind.TimedOut, timedOutState, -1, false);
            }

            return (EdgeKind.TimedOut, timedOutState, AdvanceToTarget(table, timedOutEdge, timedOutTarget), true);
        }

        var signaledEdge = slot.FindEdge(EdgeKind.Signaled, out int signaledTarget)
            ?? throw new InvalidOperationException($"Signal node '{node}' has no compiled Signaled edge.");
        JsonElement nextState = this.bindings.Invoke(signaledEdge.Function!, [state, delivered.Payload]).Clone();
        if (signaledEdge.Target is null)
        {
            return (EdgeKind.Signaled, nextState, -1, false);
        }

        return (EdgeKind.Signaled, nextState, AdvanceToTarget(table, signaledEdge, signaledTarget), true);
    }

    // Deduplicates deliveries per signal name, and keeps one FIFO buffer per payload schema, so a delivery is only
    // ever handed to a waiter or buffer of its own contract and can never block another contract.
    private sealed class SignalMailbox(LocalWorkflowRunner runner, (string Tenant, string Scope, long Generation, string SignalName) key)
    {
        private readonly Lock gate = new();
        private bool initialized;
        private readonly Dictionary<string, Queue<SignalEntry>> buffered = new(StringComparer.Ordinal);
        private readonly List<SignalWaiter> waiters = [];
        private int bufferedCount;
        private bool evicted;

        public bool IsEvicted => Volatile.Read(ref this.evicted);

        public Lock Gate => this.gate;

        public void RemoveWaiterLocked(SignalWaiter waiter) => this.waiters.Remove(waiter);

        public bool TryMarkEvictedIfQuiescent()
        {
            lock (this.gate)
            {
                if (this.evicted)
                {
                    return true;
                }

                this.waiters.RemoveAll(static waiter => waiter.Expired);
                if (!this.initialized || this.waiters.Count != 0 || this.bufferedCount != 0)
                {
                    return false;
                }

                Volatile.Write(ref this.evicted, true);
                return true;
            }
        }

        public WorkflowSignalDisposition? TryDeliver(string deliveryId, string payloadSchema, JsonElement payload)
        {
            SignalWaiter? target = null;
            var incoming = new SignalEntry(deliveryId, payloadSchema, payload);
            lock (this.gate)
            {
                if (this.evicted)
                {
                    return null;
                }

                this.initialized = true;
                var deliveryKey = (key.Tenant, key.Scope, key.Generation, key.SignalName, deliveryId);
                if (!runner.signalHistory.TryAdd(deliveryKey, incoming))
                {
                    var existing = runner.signalHistory[deliveryKey];
                    if (!StringComparer.Ordinal.Equals(existing.PayloadSchema, payloadSchema)
                        || !JsonElement.DeepEquals(existing.Payload, payload))
                    {
                        return WorkflowSignalDisposition.Conflict;
                    }

                    return WorkflowSignalDisposition.Duplicate;
                }

                this.waiters.RemoveAll(static waiter => waiter.Expired);
                int index = this.waiters.FindIndex(waiter => StringComparer.Ordinal.Equals(waiter.ExpectedPayloadSchema, payloadSchema));
                if (index >= 0)
                {
                    target = this.waiters[index];
                    this.waiters.RemoveAt(index);
                    target.Delivered = incoming;
                }
                else
                {
                    if (!this.buffered.TryGetValue(payloadSchema, out var queue))
                    {
                        queue = new Queue<SignalEntry>();
                        this.buffered.Add(payloadSchema, queue);
                    }

                    queue.Enqueue(incoming);
                    this.bufferedCount++;
                }
            }

            if (target is null)
            {
                return WorkflowSignalDisposition.Buffered;
            }

            target.Completion.TrySetResult(incoming);
            return WorkflowSignalDisposition.Consumed;
        }

        public bool TryDequeueBuffered(
            string expectedPayloadSchema,
            out bool mailboxEvicted,
            out SignalEntry? bufferedEntry)
        {
            lock (this.gate)
            {
                if (this.evicted)
                {
                    mailboxEvicted = true;
                    bufferedEntry = null;
                    return false;
                }

                mailboxEvicted = false;
                if (this.buffered.TryGetValue(expectedPayloadSchema, out var queue) && queue.TryDequeue(out var next))
                {
                    this.bufferedCount--;
                    bufferedEntry = next;
                    return true;
                }

                bufferedEntry = null;
                return false;
            }
        }

        public async Task<(bool Evicted, SignalEntry? Entry)> WaitForDeliveryAsync(
            string expectedPayloadSchema,
            TimeSpan? timeout,
            TimeProvider clock,
            Action? untimedSignalWaiting,
            CancellationToken cancellationToken)
        {
            var completion = new TaskCompletionSource<SignalEntry>(TaskCreationOptions.RunContinuationsAsynchronously);
            SignalWaiter waiter;
            lock (this.gate)
            {
                if (this.evicted)
                {
                    return (true, null);
                }

                if (this.buffered.TryGetValue(expectedPayloadSchema, out var queue) && queue.TryDequeue(out var next))
                {
                    this.bufferedCount--;
                    return (false, next);
                }

                waiter = new SignalWaiter(this, expectedPayloadSchema, completion, cancellationToken);
                this.waiters.Add(waiter);
                this.initialized = true;
            }

            using var reg = cancellationToken.CanBeCanceled
                ? cancellationToken.UnsafeRegister(static state => ((SignalWaiter)state!).ExpireOnCancel(), waiter)
                : default;

            if (timeout is not { } limit)
            {
                if (!completion.Task.IsCompleted)
                {
                    untimedSignalWaiting?.Invoke();
                }

                return (false, await completion.Task);
            }

            try
            {
                return (false, await completion.Task.WaitAsync(limit, clock, cancellationToken));
            }
            catch (TimeoutException)
            {
                cancellationToken.ThrowIfCancellationRequested();
                lock (this.gate)
                {
                    if (waiter.Delivered is { } raced)
                    {
                        return (false, raced);
                    }

                    waiter.Expired = true;
                    this.waiters.Remove(waiter);
                }

                return (false, null);
            }
        }
    }

    private readonly record struct SignalEntry(string DeliveryId, string PayloadSchema, JsonElement Payload);

    private sealed class SignalWaiter(
        SignalMailbox owner,
        string expectedPayloadSchema,
        TaskCompletionSource<SignalEntry> completion,
        CancellationToken cancellationToken)
    {
        public SignalMailbox Owner { get; } = owner;

        public string ExpectedPayloadSchema { get; } = expectedPayloadSchema;

        public TaskCompletionSource<SignalEntry> Completion { get; } = completion;

        public CancellationToken CancellationToken { get; } = cancellationToken;

        public SignalEntry? Delivered { get; set; }

        public bool Expired { get; set; }

        public void ExpireOnCancel()
        {
            bool shouldCancel = false;
            lock (this.Owner.Gate)
            {
                if (this.Delivered is null && !this.Expired)
                {
                    this.Expired = true;
                    this.Owner.RemoveWaiterLocked(this);
                    shouldCancel = true;
                }
            }

            if (shouldCancel)
            {
                this.Completion.TrySetCanceled(this.CancellationToken);
            }
        }
    }

    private sealed class QuiescenceFlag
    {
        private int tripped;

        public bool IsTripped => Volatile.Read(ref this.tripped) != 0;

        public void Trip() => Interlocked.Exchange(ref this.tripped, 1);
    }

    private sealed class VisitTracker(PoolWorkClass workClass)
    {
        private readonly Lock gate = new();
        private readonly List<LocalCompletedVisit> visits = [];
        private int unwindCursor = -1;

        public PoolWorkClass WorkClass { get; } = workClass;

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
