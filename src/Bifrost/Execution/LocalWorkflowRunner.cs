using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Transport;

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
    bool RolledBack)
{
    /// <summary>
    /// Gets the reason of a decision failure of a format 4 program, when <see cref="Outcome"/> is
    /// <see cref="EdgeKind.ReviewRequired"/>: the program digest, the node key, the fault or limit and the input. The state is
    /// then the state from before the transition that failed, because the input was not consumed.
    /// </summary>
    /// <remarks>The reason is part of the result value: a copy made with a <c>with</c> expression keeps it, and equality compares it.</remarks>
    public string? ReviewReason { get; init; }
}

/// <summary>JSON-projected terminal outcome, final state, and compensation audit trail of an in-process workflow run.</summary>
public sealed record LocalWorkflowJsonResult(
    EdgeKind Outcome,
    JsonElement State,
    ImmutableArray<LocalCompletedVisit> CompletedVisits,
    bool RolledBack)
{
    /// <summary>
    /// Gets the reason of a decision failure of a format 4 program, when <see cref="Outcome"/> is
    /// <see cref="EdgeKind.ReviewRequired"/>: the program digest, the node key, the fault or limit and the input. The state is
    /// then the state from before the transition that failed, because the input was not consumed.
    /// </summary>
    /// <remarks>The reason is part of the result value: a copy made with a <c>with</c> expression keeps it, and equality compares it.</remarks>
    public string? ReviewReason { get; init; }
}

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

        string digest = Bifrost.Buffers.Utf8Sha256.HexLower(operation.Value)[..32];
        int keep = 128 - suffix.Length - digest.Length - 1;
        return new OperationKey(string.Concat(operation.Value.AsSpan(0, keep), ":", digest, suffix));
    }

    /// <summary>Waits in intervals a single timer accepts. Returns false if the caller cancels the delay.</summary>
    private static async ValueTask<bool> WaitForDeferralAsync(DateTimeOffset until, TimeProvider clock, CancellationToken cancellationToken)
    {
        try
        {
            for (var wait = until - clock.GetUtcNow(); wait > TimeSpan.Zero; wait = until - clock.GetUtcNow())
            {
                await Task.Delay(wait < MaximumDelay ? wait : MaximumDelay, clock, cancellationToken);
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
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

            var attempts = StartAttempts(retry, clock);
            Guid effectId = replayEffect ?? LocalPool.NextEphemeralGuid();
            using var effectRelease = new EffectMemoReleaseScope(dispatcher.StepMemoizer as InMemoryAttemptStepMemoizer, tenant, effectId);
            Guid lastWorkId = Guid.Empty;
            int deferrals = 0;

            while (true)
            {
                bool first = attempts.Attempt == 1 && deferrals == 0;
                Guid attemptInvocation = first ? invocationId : LocalPool.NextEphemeralGuid();
                OperationKey attemptOperation = first ? operation : DeriveOperation(operation, attempts.Attempt, deferrals);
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
                JobDeferredException? deferral = null;
                TResult? result = default;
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
                    deferral = deferred;
                }
                catch (Exception error) when (attempts.ShouldRetry(error))
                {
                    await attempts.DelayNextAsync(cancellationToken);
                    continue;
                }
                catch (Exception ex)
                {
                    await NotifyFailureObserverAsync(failureObserver, tenant, lastWorkId, ex);
                    return (EdgeKind.Failure, lastWorkId, default, ex.Message);
                }

                if (deferral is null)
                {
                    recordSuccess?.Invoke(lastWorkId);
                    JsonElement resultJson = JsonSerializer.SerializeToElement(result!, resultTypeInfo);
                    return (EdgeKind.Success, lastWorkId, resultJson, null);
                }

                if (deferral.RetryAt >= deadline)
                {
                    return (EdgeKind.Failure, lastWorkId, default, DeferredPastDeadline);
                }

                if (!await WaitForDeferralAsync(deferral.RetryAt, clock, cancellationToken))
                {
                    return (EdgeKind.Cancelled, lastWorkId, default, "Cancelled by caller.");
                }

                deferrals++;
            }
        }

        private static BackoffRetry StartAttempts(RetryPolicy? retry, TimeProvider clock) =>
            retry is { MaxAttempts: > 1 }
                ? BackoffRetry.Start(clock, retry.Delay > TimeSpan.Zero ? retry.Delay : TimeSpan.Zero, maxAttempts: retry.MaxAttempts)
                : BackoffRetry.Immediate(maxAttempts: 1);

        [Bifrost.Conventions.ExpectedTransientException(Reason = "Failure observer exceptions are intentionally isolated from workflow dispatch.")]
        private static async ValueTask NotifyFailureObserverAsync(
            Func<string, Guid, Exception, Task>? failureObserver,
            string tenant,
            Guid workId,
            Exception ex)
        {
            if (failureObserver is null)
            {
                return;
            }

            try
            {
                await failureObserver(tenant, workId, ex);
            }
            catch (Exception)
            {
            }
        }

        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        private readonly struct EffectMemoReleaseScope(InMemoryAttemptStepMemoizer? memoizer, string tenant, Guid effectId) : IDisposable
        {
            public void Dispose() => memoizer?.ReleaseEffect(tenant, effectId);
        }
    }
}

/// <summary>Executes compiled workflows in-process against a <see cref="LocalDispatcher"/> with parallel fork quiescence and reverse-sequence compensation.</summary>
public sealed partial class LocalWorkflowRunner : IWorkflowIdentitySource
{
    private const int DefaultMaxRetainedSignalMailboxes = 16_384;

    private readonly Func<string, Guid, Exception, Task>? failureObserver;
    private readonly CompiledService service;
    private readonly IContinuationBindings bindings;
    private readonly IContinuationBindings functions;
    private readonly LocalDispatcher dispatcher;
    private readonly FrozenDictionary<VersionedKey, LocalWorkflowJobs.IJobAdapter> jobs;
    private readonly FrozenDictionary<VersionedKey, WorkflowPlanner>? planners;
    private readonly PortableProgramCache? programs;
    private readonly bool portable;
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
        : this(service, bindings, dispatcher, jobs, clock, approvalHandler, programs: null)
    {
    }

    /// <summary>Creates an in-process runner that takes the compiled functions of a format 4 program from a cache.</summary>
    /// <param name="service">The compiled service.</param>
    /// <param name="bindings">The functions of the host. With a cache, a format 4 program takes every function from its expressions.</param>
    /// <param name="dispatcher">The local dispatcher.</param>
    /// <param name="jobs">The job adapters.</param>
    /// <param name="clock">The clock, or null for the system clock.</param>
    /// <param name="approvalHandler">The approval callback, or null.</param>
    /// <param name="programs">
    /// The cache of compiled programs, or null. With a cache, each run of a format 4 program takes a lease on the program of
    /// its tenant and holds it until the run ends, so the runner compiles nothing, and a warm run allocates nothing to find it.
    /// A legacy catalog ignores the cache.
    /// </param>
    internal LocalWorkflowRunner(
        CompiledService service,
        IContinuationBindings bindings,
        LocalDispatcher dispatcher,
        LocalWorkflowJobs jobs,
        TimeProvider? clock,
        Func<LocalApprovalPrompt, CancellationToken, ValueTask<LocalApprovalDecision>>? approvalHandler,
        PortableProgramCache? programs)
    {
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(jobs);

        this.service = service;
        this.bindings = bindings;
        this.portable = PortableFunctions.IsPortable(service);
        this.programs = this.portable ? programs : null;
        this.functions = this.programs is null ? PortableFunctions.For(service, bindings) : bindings;
        this.planners = this.programs is null ? WorkflowPlanner.CreateSet(service.Transitions, this.functions) : null;
        this.dispatcher = dispatcher;
        this.jobs = jobs.Freeze();
        this.failureObserver = jobs.FailureObserver;
        this.clock = clock ?? TimeProvider.System;
        this.approvalHandler = approvalHandler;
        this.signalContracts = CollectSignalContracts(service.Transitions);
    }

    private static FrozenSet<(string SignalName, string PayloadSchema)> CollectSignalContracts(
        ImmutableArray<WorkflowTransitionTable> tables)
    {
        var contracts = new HashSet<(string SignalName, string PayloadSchema)>();
        foreach (var table in tables)
        {
            AddTableSignalContracts(table, contracts);
        }

        return contracts.ToFrozenSet();
    }

    private static void AddTableSignalContracts(
        WorkflowTransitionTable table,
        HashSet<(string SignalName, string PayloadSchema)> contracts)
    {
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
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(stateTypeInfo);
        HostPreflight.ValidateSerializerContract(stateTypeInfo);
        if (PortableFunctions.IsPortable(this.service))
        {
            HostPreflight.ValidatePortableProfile(stateTypeInfo);
        }

        JsonElement initialJson = JsonSerializer.SerializeToElement(initialState, stateTypeInfo);
        var jsonResult = await this.RunCoreAsync(workflow, scope, initialJson, cloneInitialState: false, workClass, cancellationToken);
        TState finalState = jsonResult.State.Deserialize(stateTypeInfo)
            ?? throw new InvalidOperationException("The final workflow state deserialized to null.");
        return new LocalWorkflowRunResult<TState>(
            jsonResult.Outcome,
            finalState,
            jsonResult.CompletedVisits,
            jsonResult.RolledBack)
        {
            ReviewReason = jsonResult.ReviewReason,
        };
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
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        return this.RunCoreAsync(workflow, scope, initialState, cloneInitialState: true, workClass, cancellationToken);
    }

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

        using var lease = this.planners is null
            ? this.programs!.Acquire(new PortableProgramKey(scope.Tenant, this.service.Digest, PortableProgramCache.SemanticsVersion), this.service)
            : default;
        var planners = this.planners ?? lease.Functions.Planners;
        if (!planners.TryGetValue(workflow, out var planner))
        {
            throw new ArgumentException($"Workflow '{workflow.Name}@{workflow.Version}' is not part of the compiled service.", nameof(workflow));
        }

        JsonElement detachedInitial = cloneInitialState ? initialState.Clone() : initialState;
        if (planner.Functions is PortableFunctions program
            && program.CheckIngested(planner.Table.StateSchema, JsonMarshal.GetRawUtf8Value(detachedInitial)) is { } fault)
        {
            throw new ArgumentException(
                $"The initial state does not fit the state schema '{planner.Table.StateSchema}' of the program: {fault}. The run was not started.",
                nameof(initialState));
        }

        var tracker = new VisitTracker(workClass);
        LocalWorkflowJsonResult result;
        try
        {
            result = await this.ExecuteTableAsync(planner, scope.Tenant, scope.Scope, scope.Generation, detachedInitial,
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

        if (this.Lifetime?.Finish() == true && result.Outcome != EdgeKind.ReviewRequired)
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
                var (state, unwindReviewReason) = await this.UnwindAsync(planner, scope.Tenant, scope.Scope, scope.Generation, result.State, tracker,
                    this.Lifetime is null ? cancellationToken : CancellationToken.None);
                if (unwindReviewReason is not null)
                {
                    return new(EdgeKind.ReviewRequired, state, tracker.Snapshot(), RolledBack: false)
                    {
                        ReviewReason = unwindReviewReason,
                    };
                }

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
        if (this.CheckIngested(scope.Tenant, signal.Contract.Schema, json) is not null)
        {
            return ValueTask.FromResult(WorkflowSignalDisposition.Conflict);
        }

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

        if (this.CheckIngested(tenant, payloadSchema, payload) is { } fault)
        {
            throw new ArgumentException(
                $"Signal delivery '{deliveryId}' does not fit the payload schema '{payloadSchema}' of the program: {fault}. It was not delivered.",
                nameof(payload));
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

    /// <inheritdoc />
    Guid IWorkflowIdentitySource.Next(WorkflowIdentityRole role, VersionedKey workflow, string node) =>
        this.ReplayIdentity?.Invoke(
            workflow,
            node,
            role == WorkflowIdentityRole.CompensationInvocation ? ReplayId.CompensationInvocation : ReplayId.Invocation)
        ?? LocalPool.NextEphemeralGuid();

    /// <summary>
    /// Runs the planner walk for the main path of a run. When a function throws, the cursor holds the state
    /// from before the node that failed. A run with a lifetime records that state as its position,
    /// because rollback starts from the position.
    /// </summary>
    /// <param name="planner">The planner of the workflow.</param>
    /// <param name="cursor">The position to move.</param>
    /// <param name="isChild">True for a child run, which records no position.</param>
    /// <returns>True when the walk visited a node. False when the cursor is on a node that the walk does not run.</returns>
    private bool WalkTracked(WorkflowPlanner planner, ref PlanCursor cursor, bool isChild)
    {
        try
        {
            return planner.Walk(ref cursor);
        }
        catch (Exception) when (!isChild && this.Lifetime is { } lifetime)
        {
            lifetime.Position = cursor.State;
            throw;
        }
    }

    /// <summary>
    /// Runs one workflow from its entry node to a terminal outcome. At each boundary that this host serves, this method does
    /// the host work of the node, then moves the cursor along the edge that the planner selects.
    /// It gives every other node to the walk of the planner, and a node that the walk does not move past is not supported.
    /// It records the position and checks for cancellation before each walk and before each boundary.
    /// </summary>
    /// <remarks>
    /// A format 4 program also gets a <see cref="TransitionMeter"/>. At each boundary the meter commits the state after it
    /// checks it against the state schema and the size limit, and each outcome of a boundary begins the budget of a new
    /// transition (DR-4). A fault of an expression, a limit of the budget, or a state that does not fit ends the run with
    /// <see cref="EdgeKind.ReviewRequired"/> and the last committed state, because the input was not consumed (DR-5).
    /// A legacy catalog gets no meter, so its path is unchanged.
    /// </remarks>
    private async Task<LocalWorkflowJsonResult> ExecuteTableAsync(
        WorkflowPlanner planner,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        bool isChild,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        var cursor = planner.Enter(state);
        var meter = planner.IsPortable ? new TransitionMeter(this.service.Digest, table.Entry, state) : null;
        long childVisit = 0;

        try
        {
            while (cursor.Node >= 0)
            {
                this.UpdateLifetimePosition(cursor.State, isChild);
                cancellationToken.ThrowIfCancellationRequested();
                var definition = table.SlotAt(cursor.Node).Definition;
                if (TryCommitBoundaryState(meter, planner, definition, cursor.State, tracker) is { } refusedResult)
                {
                    return refusedResult;
                }

                if (definition.Kind == NodeKind.End)
                {
                    return new LocalWorkflowJsonResult(EdgeKind.Success, cursor.State, tracker.Snapshot(), RolledBack: false);
                }

                if (this.TryWalkPureNodes(planner, definition, ref cursor, isChild, meter))
                {
                    continue;
                }

                var step = await this.ExecuteBoundaryNodeAsync(
                    planner, definition, cursor, childVisit, tenant, scope, generation, tracker, isChild, meter, cancellationToken);
                if (step.Terminal is { } terminal)
                {
                    return terminal;
                }

                cursor = step.Cursor;
                childVisit = step.ChildVisit;
            }
        }
        catch (PortableEvaluationException fault) when (meter is not null)
        {
            return meter.Review(fault, tracker);
        }
        catch (PortableReviewException review) when (meter is not null)
        {
            return meter.Review(review.Message, tracker, review.Input);
        }

        return meter?.Commit(planner, null, cursor.State) is { } last
            ? meter.Review(last, tracker)
            : new LocalWorkflowJsonResult(EdgeKind.Success, cursor.State, tracker.Snapshot(), RolledBack: false);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateLifetimePosition(JsonElement state, bool isChild)
    {
        if (!isChild && this.Lifetime is { } lifetime)
        {
            lifetime.Position = state;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static LocalWorkflowJsonResult? TryCommitBoundaryState(
        TransitionMeter? meter,
        WorkflowPlanner planner,
        NodeDefinition definition,
        JsonElement state,
        VisitTracker tracker)
    {
        if (meter is not null
            && definition.Kind is not (NodeKind.Step or NodeKind.Branch or NodeKind.Loop)
            && meter.Commit(planner, definition.Key, state) is { } refused)
        {
            return meter.Review(refused, tracker);
        }

        return null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryWalkPureNodes(
        WorkflowPlanner planner,
        NodeDefinition definition,
        ref PlanCursor cursor,
        bool isChild,
        TransitionMeter? meter)
    {
        if (definition.Kind is NodeKind.Approval or NodeKind.Subworkflow or NodeKind.Dispatch or NodeKind.Fork or NodeKind.Sleep or NodeKind.Signal)
        {
            return false;
        }

        using var budgetScope = Enter(meter);
        if (!this.WalkTracked(planner, ref cursor, isChild))
        {
            throw new NotSupportedException($"Node kind '{definition.Kind}' is not supported by LocalWorkflowRunner.");
        }

        return true;
    }

    private ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteBoundaryNodeAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        string tenant,
        string scope,
        long generation,
        VisitTracker tracker,
        bool isChild,
        TransitionMeter? meter,
        CancellationToken cancellationToken) =>
        definition.Kind switch
        {
            NodeKind.Approval => this.ExecuteApprovalBoundaryAsync(planner, definition, cursor, childVisit, tracker, meter, cancellationToken),
            NodeKind.Subworkflow => this.ExecuteSubworkflowBoundaryAsync(planner, definition, cursor, childVisit, tenant, scope, generation, tracker, isChild, meter, cancellationToken),
            NodeKind.Dispatch => this.ExecuteDispatchBoundaryAsync(planner, definition, cursor, childVisit, tenant, scope, generation, tracker, meter, cancellationToken),
            NodeKind.Fork => this.ExecuteForkBoundaryAsync(planner, cursor, childVisit, tenant, scope, generation, tracker, meter, cancellationToken),
            NodeKind.Sleep => this.ExecuteSleepBoundaryAsync(planner, definition, cursor, childVisit, meter, cancellationToken),
            NodeKind.Signal => this.ExecuteSignalBoundaryAsync(planner, definition, cursor, childVisit, tenant, scope, generation, tracker, meter, cancellationToken),
            _ => throw new NotSupportedException($"Node kind '{definition.Kind}' is not supported by LocalWorkflowRunner."),
        };

    private async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteApprovalBoundaryAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        VisitTracker tracker,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        if (this.approvalHandler is null)
        {
            throw new InvalidOperationException($"Workflow '{table.Key.Name}@{table.Key.Version}' reached approval node '{definition.Key}' without a configured approval handler.");
        }

        var decision = await this.approvalHandler(
            new LocalApprovalPrompt(table.Key, definition.Key, definition.ApprovalGrant ?? string.Empty, definition.Timeout, cursor.State),
            cancellationToken);
        if (meter is not null)
        {
            if (!Enum.IsDefined(decision))
            {
                return (cursor, childVisit, meter.Review($"the approval decision {(int)decision} is not a decision of the contract", tracker, "approval decision"));
            }

            meter.Begin("approval decision " + decision);
        }

        cursor.Node = planner.Target(ApprovalResolution.Resolve(table, definition.Key, decision));
        return (cursor, childVisit, null);
    }

    private async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteSubworkflowBoundaryAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        string tenant,
        string scope,
        long generation,
        VisitTracker tracker,
        bool isChild,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var sub = definition.Subworkflow!;
        if (!planner.Siblings.TryGetValue(sub.Workflow, out var child))
        {
            throw new InvalidOperationException($"Child workflow '{sub.Workflow.Name}@{sub.Workflow.Version}' is not compiled in this service.");
        }

        if (sub.MaxOutstanding is { } limit)
        {
            long nextVisit = childVisit + 1;
            var (childrenState, childReviewRequired, childReviewReason) = await this.ExecuteFirstChildrenAsync(
                sub, child, limit, tenant, scope, generation, definition.Key,
                nextVisit, cursor.State, tracker.WorkClass, isChild, meter, cancellationToken);
            cursor.State = childrenState;
            if (childReviewRequired)
            {
                var reviewResult = new LocalWorkflowJsonResult(EdgeKind.ReviewRequired, cursor.State, tracker.Snapshot(), RolledBack: false)
                {
                    ReviewReason = childReviewReason,
                };
                return (cursor, nextVisit, reviewResult);
            }

            planner.Follow(ref cursor, EdgeKind.Next);
            return (cursor, nextVisit, null);
        }

        var childInput = EvaluateMetered(planner, sub.Input, cursor.State, meter);
        Guid callId = LocalPool.NextEphemeralGuid();
        var childResult = await this.ExecuteTableAsync(
            child,
            tenant,
            $"{scope}:child:{callId:N}",
            1,
            childInput,
            new VisitTracker(tracker.WorkClass),
            isChild: true,
            cancellationToken);
        var afterCall = planner.Edge(in planner.Table.SlotAt(cursor.Node), EdgeKind.Next, out int afterCallTarget);
        if (childResult.Outcome != EdgeKind.Success)
        {
            var failedChild = new LocalWorkflowJsonResult(childResult.Outcome, cursor.State, tracker.Snapshot(), RolledBack: false)
            {
                ReviewReason = childResult.ReviewReason,
            };
            return (cursor, childVisit, failedChild);
        }

        meter?.Begin("child call " + callId.ToString("N"));
        cursor.State = FoldChildMetered(planner, sub, cursor.State, callId, childResult.Outcome, childResult.State, meter);
        cursor.Node = planner.Target(afterCall, afterCallTarget);
        return (cursor, childVisit, null);
    }

    private static JsonElement EvaluateMetered(WorkflowPlanner planner, BindingReference function, JsonElement state, TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.Evaluate(function, state);
    }

    private static JsonElement FoldChildMetered(
        WorkflowPlanner planner,
        SubworkflowDefinition sub,
        JsonElement state,
        Guid callId,
        EdgeKind outcome,
        JsonElement childState,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.FoldChild(sub, state, callId, outcome, childState);
    }

    private ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteDispatchBoundaryAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        string tenant,
        string scope,
        long generation,
        VisitTracker tracker,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var pending = this.ExecuteDispatchNodeAsync(
            planner, cursor.Node, tenant, scope, generation, cursor.State, tracker, stopFlag: null, meter, cancellationToken);
        if (pending.IsCompletedSuccessfully)
        {
            return new ValueTask<(PlanCursor, long, LocalWorkflowJsonResult?)>(
                CompleteDispatchBoundary(planner, definition, cursor, childVisit, tracker, meter, pending.Result));
        }

        return AwaitDispatchBoundaryAsync(pending, planner, definition, cursor, childVisit, tracker, meter);
    }

    private static async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> AwaitDispatchBoundaryAsync(
        ValueTask<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure)> pending,
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        VisitTracker tracker,
        TransitionMeter? meter)
    {
        var dispatchOut = await pending;
        return CompleteDispatchBoundary(planner, definition, cursor, childVisit, tracker, meter, dispatchOut);
    }

    private static (PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal) CompleteDispatchBoundary(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        VisitTracker tracker,
        TransitionMeter? meter,
        (EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure) dispatchOut)
    {
        cursor.State = dispatchOut.State;
        if (dispatchOut.UnhandledFailure)
        {
            var failureResult = meter?.Commit(planner, definition.Key, cursor.State) is { } failureFinal
                ? meter.Review(failureFinal, tracker)
                : new LocalWorkflowJsonResult(EdgeKind.Failure, cursor.State, tracker.Snapshot(), RolledBack: false);
            return (cursor, childVisit, failureResult);
        }

        if (!dispatchOut.HasNextNode)
        {
            var terminalResult = meter?.Commit(planner, definition.Key, cursor.State) is { } final
                ? meter.Review(final, tracker)
                : new LocalWorkflowJsonResult(dispatchOut.Outcome, cursor.State, tracker.Snapshot(), RolledBack: false);
            return (cursor, childVisit, terminalResult);
        }

        cursor.Node = dispatchOut.NextNodeIndex;
        return (cursor, childVisit, null);
    }

    private async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteForkBoundaryAsync(
        WorkflowPlanner planner,
        PlanCursor cursor,
        long childVisit,
        string tenant,
        string scope,
        long generation,
        VisitTracker tracker,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var forkResult = await this.ExecuteForkAsync(
            planner, cursor.Node, tenant, scope, generation, cursor.State, cursor.Iterations, tracker, meter, cancellationToken);
        cursor.State = forkResult.State;
        if (forkResult.UnhandledFailure)
        {
            return (cursor, childVisit, new LocalWorkflowJsonResult(EdgeKind.Failure, cursor.State, tracker.Snapshot(), RolledBack: false));
        }

        cursor.Node = forkResult.NextNodeIndex;
        return (cursor, childVisit, null);
    }

    private async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteSleepBoundaryAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var duration = EvaluateSleepDurationMetered(planner, definition, cursor.State, this.clock.GetUtcNow(), meter);
        await this.ExecuteSleepNodeAsync(duration, cancellationToken);
        meter?.Begin("sleep timer");
        planner.Follow(ref cursor, EdgeKind.Next);
        return (cursor, childVisit, null);
    }

    private static TimeSpan EvaluateSleepDurationMetered(
        WorkflowPlanner planner,
        NodeDefinition definition,
        JsonElement state,
        DateTimeOffset now,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.SleepDuration(definition.Key, definition, state, now);
    }

    private async ValueTask<(PlanCursor Cursor, long ChildVisit, LocalWorkflowJsonResult? Terminal)> ExecuteSignalBoundaryAsync(
        WorkflowPlanner planner,
        NodeDefinition definition,
        PlanCursor cursor,
        long childVisit,
        string tenant,
        string scope,
        long generation,
        VisitTracker tracker,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var signalOut = await this.ExecuteSignalNodeAsync(
            planner, cursor.Node, tenant, scope, generation, cursor.State, meter, cancellationToken);
        cursor.State = signalOut.State;
        if (!signalOut.HasNextNode)
        {
            var terminalOutcome = signalOut.Outcome == EdgeKind.Signaled ? EdgeKind.Success : EdgeKind.TimedOut;
            var terminalResult = meter?.Commit(planner, definition.Key, cursor.State) is { } final
                ? meter.Review(final, tracker)
                : new LocalWorkflowJsonResult(terminalOutcome, cursor.State, tracker.Snapshot(), RolledBack: false);
            return (cursor, childVisit, terminalResult);
        }

        cursor.Node = signalOut.NextNodeIndex;
        return (cursor, childVisit, null);
    }

    /// <summary>
    /// Runs one dispatch visit: the planner prepares the request, the pool runs the job, and the planner selects
    /// the outcome edge and applies its reducer.
    /// </summary>
    /// <remarks>
    /// A job result of a format 4 program that does not fit its result schema is a final failure with the code
    /// <c>invalid-result</c>. When the visit holds a compensable effect with a recorded work id, the run instead ends in
    /// review with the result as evidence, so the effect is held for review and is not rolled back (DR-5).
    /// </remarks>
    private ValueTask<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure)> ExecuteDispatchNodeAsync(
        WorkflowPlanner planner,
        int nodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        QuiescenceFlag? stopFlag,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        var definition = table.SlotAt(nodeIndex).Definition;
        string node = definition.Key;
        var dispatch = definition.Dispatch!;
        if (!this.jobs.TryGetValue(dispatch.Job, out var adapter))
        {
            throw new InvalidOperationException($"No local workflow job adapter was registered for '{dispatch.Job.Name}@{dispatch.Job.Version}'.");
        }

        var prepared = this.PrepareDispatchMetered(planner, dispatch, node, state, meter);
        bool expired = meter is not null && prepared.Deadline <= this.clock.GetUtcNow();
        if (definition.Compensation is not null)
        {
            return this.ExecuteCompensableDispatchNodeAsync(
                planner,
                nodeIndex,
                definition,
                adapter,
                prepared,
                tenant,
                scope,
                generation,
                state,
                tracker,
                stopFlag,
                meter,
                expired,
                cancellationToken);
        }

        var pending = adapter.DispatchAsync(
            this.dispatcher,
            tenant,
            scope,
            generation,
            tracker.WorkClass,
            prepared.InvocationId,
            OperationKey.FromValidated(prepared.Operation),
            prepared.Deadline,
            definition.Timeout,
            definition.Retry,
            prepared.Request,
            this.clock,
            cancellationToken,
            recordSuccess: null,
            this.ReplayIdentity?.Invoke(table.Key, node, ReplayId.Effect),
            this.failureObserver);
        if (pending.IsCompletedSuccessfully)
        {
            return new ValueTask<(EdgeKind, JsonElement, int, bool, bool)>(this.CompleteDispatchNode(
                planner,
                nodeIndex,
                node,
                adapter,
                generation,
                state,
                stopFlag,
                meter,
                expired,
                pending.Result,
                succeeded: false,
                cancellationToken));
        }

        return this.AwaitDispatchNodeAsync(
            pending,
            planner,
            nodeIndex,
            node,
            adapter,
            generation,
            state,
            stopFlag,
            meter,
            expired,
            cancellationToken);
    }

    private async ValueTask<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure)> AwaitDispatchNodeAsync(
        ValueTask<(EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail)> pending,
        WorkflowPlanner planner,
        int nodeIndex,
        string node,
        LocalWorkflowJobs.IJobAdapter adapter,
        long generation,
        JsonElement state,
        QuiescenceFlag? stopFlag,
        TransitionMeter? meter,
        bool expired,
        CancellationToken cancellationToken)
    {
        var outcome = await pending;
        return this.CompleteDispatchNode(
            planner,
            nodeIndex,
            node,
            adapter,
            generation,
            state,
            stopFlag,
            meter,
            expired,
            outcome,
            succeeded: false,
            cancellationToken);
    }

    private async ValueTask<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure)> ExecuteCompensableDispatchNodeAsync(
        WorkflowPlanner planner,
        int nodeIndex,
        NodeDefinition definition,
        LocalWorkflowJobs.IJobAdapter adapter,
        PreparedDispatch prepared,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        QuiescenceFlag? stopFlag,
        TransitionMeter? meter,
        bool expired,
        CancellationToken cancellationToken)
    {
        string node = definition.Key;
        using var effectScope = CompensableEffectScope.Start(this.Lifetime, tracker, node, prepared.InvocationId);
        var outcome = await adapter.DispatchAsync(
            this.dispatcher,
            tenant,
            scope,
            generation,
            tracker.WorkClass,
            prepared.InvocationId,
            OperationKey.FromValidated(prepared.Operation),
            prepared.Deadline,
            definition.Timeout,
            definition.Retry,
            prepared.Request,
            this.clock,
            cancellationToken,
            effectScope.Callback,
            this.ReplayIdentity?.Invoke(planner.Table.Key, node, ReplayId.Effect),
            this.failureObserver);
        if (!effectScope.Succeeded && outcome.Kind == EdgeKind.Success)
        {
            effectScope.RecordFallback(tracker, node, prepared.InvocationId, outcome.WorkId);
        }

        return this.CompleteDispatchNode(
            planner,
            nodeIndex,
            node,
            adapter,
            generation,
            state,
            stopFlag,
            meter,
            expired,
            outcome,
            effectScope.Succeeded,
            cancellationToken);
    }

    private (EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode, bool UnhandledFailure) CompleteDispatchNode(
        WorkflowPlanner planner,
        int nodeIndex,
        string node,
        LocalWorkflowJobs.IJobAdapter adapter,
        long generation,
        JsonElement state,
        QuiescenceFlag? stopFlag,
        TransitionMeter? meter,
        bool expired,
        (EdgeKind Kind, Guid WorkId, JsonElement Result, string? Detail) outcome,
        bool succeeded,
        CancellationToken cancellationToken)
    {
        var (kind, workId, resultJson, detail) = outcome;
        string? failureCode = null;
        if (kind != EdgeKind.Success && this.Lifetime is not null)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        if (kind == EdgeKind.Success && planner.Functions is PortableFunctions program
            && program.CheckIngested(adapter.ResultSchema, JsonMarshal.GetRawUtf8Value(resultJson)) is { } refused)
        {
            if (succeeded && meter is not null)
            {
                throw new PortableReviewException(
                    $"the result of work {workId:N} does not fit the result schema '{adapter.ResultSchema}': {refused}, and the visit holds a compensable effect",
                    $"Success outcome of work {workId:N} with result {resultJson.GetRawText()}");
            }

            kind = EdgeKind.Failure;
            failureCode = InvalidResultCode;
            detail = $"The result of work {workId:N} does not fit the result schema '{adapter.ResultSchema}': {refused}.";
            resultJson = default;
        }

        var table = planner.Table;
        var edge = planner.Edge(in table.SlotAt(nodeIndex), kind, out int targetIndex)
            ?? throw new InvalidOperationException($"Dispatch node '{node}' has no compiled '{kind}' edge.");
        bool unhandledFailure = kind == EdgeKind.Failure && edge.Target is null;
        if (unhandledFailure && stopFlag is not null)
        {
            stopFlag.Trip();
        }

        MeterDispatchTransition(planner, table, node, kind, workId, expired, this.FoldIgnoresBudget, meter);

        var nextState = ReduceDispatchOutcomeMetered(
            planner,
            edge,
            state,
            new WorkflowDispatchOutcome(kind, resultJson, failureCode, detail, generation),
            meter);
        if (stopFlag?.IsTripped == true || edge.Target is null)
        {
            return (kind, nextState, -1, false, unhandledFailure);
        }

        return (kind, nextState, planner.Target(edge, targetIndex), true, unhandledFailure);
    }

    private static void MeterDispatchTransition(
        WorkflowPlanner planner,
        WorkflowTransitionTable table,
        string node,
        EdgeKind kind,
        Guid workId,
        bool expired,
        bool foldIgnoresBudget,
        TransitionMeter? meter)
    {
        if (meter is null)
        {
            return;
        }

        string input = kind + " outcome of work " + workId.ToString("N");
        if (expired && kind == EdgeKind.Failure)
        {
            meter.Fold(((PortableFunctions)planner.Functions).CostOf(table).Hop(node, EdgeKind.Failure), foldIgnoresBudget, input);
            return;
        }

        meter.Begin(input);
    }

    private PreparedDispatch PrepareDispatchMetered(
        WorkflowPlanner planner,
        DispatchDefinition dispatch,
        string node,
        JsonElement state,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.PrepareDispatch(dispatch, node, state, this);
    }

    private static JsonElement ReduceDispatchOutcomeMetered(
        WorkflowPlanner planner,
        EdgeDefinition edge,
        JsonElement state,
        WorkflowDispatchOutcome outcome,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.Reduce(edge, state, outcome);
    }

    private async Task<(JsonElement State, int NextNodeIndex, bool UnhandledFailure)> ExecuteForkAsync(
        WorkflowPlanner planner,
        int forkNodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement seedState,
        int[] seedIterations,
        VisitTracker tracker,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        ref readonly var forkSlot = ref table.SlotAt(forkNodeIndex);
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
        var tasks = new Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure, Exception? ReviewFault)>[plan.Arms.Length];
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
                planner,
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
                meter?.Arm(arm.Label),
                cancellationToken);
        }

        var armResults = await Task.WhenAll(tasks);
        for (int i = 0; i < armResults.Length; i++)
        {
            if (armResults[i].ReviewFault is { } reviewFault)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(reviewFault).Throw();
            }
        }

        var mergedArms = new (string Label, string Outcome, JsonElement State, bool UnhandledFailure)[armResults.Length];
        for (int i = 0; i < armResults.Length; i++)
        {
            if (armResults[i].UnhandledFailure)
            {
                return (seedState, -1, UnhandledFailure: true);
            }

            mergedArms[i] = (armResults[i].Label, armResults[i].Outcome, armResults[i].State, false);
        }

        if (joinIndex < 0)
        {
            _ = table.Nodes[plan.Join];
        }

        var mergeBinding = table.SlotAt(joinIndex).Definition.Function!;
        meter?.Begin("the outcomes of " + armResults.Length.ToString(CultureInfo.InvariantCulture) + " fork arms");
        var mergedState = InvokeJoinMergeMetered(planner, mergeBinding, seedState, mergedArms, meter);

        var afterJoinEdge = planner.Edge(in table.SlotAt(joinIndex), EdgeKind.Next, out int afterJoinTarget);
        return (mergedState, planner.Target(afterJoinEdge, afterJoinTarget), UnhandledFailure: false);
    }

    /// <summary>
    /// Runs one fork arm from its entry node to the join. An arm serves only dispatch and end nodes itself.
    /// It gives every other node to the walk of the planner, which stops at the join, and a node that the walk does not move past is not supported.
    /// The arm checks the quiescence flag and cancellation before each walk and before each boundary.
    /// </summary>
    private async Task<(string Label, string Outcome, JsonElement State, bool UnhandledFailure, Exception? ReviewFault)> RunForkArmAsync(
        WorkflowPlanner planner,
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
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var cursor = new PlanCursor(nodeIndex, state, iterations);
        string lastOutcome = "succeeded";
        string armInput = "fork arm '" + label + "'";
        string? lastNodeKey = null;
        try
        {
            while (cursor.Node >= 0 && cursor.Node != joinIndex)
            {
                if (quiescence.IsTripped)
                {
                    return (label, "cancelled", cursor.State, UnhandledFailure: false, ReviewFault: null);
                }

                cancellationToken.ThrowIfCancellationRequested();
                var definition = planner.Table.SlotAt(cursor.Node).Definition;
                lastNodeKey = definition.Key;
                var kind = definition.Kind;
                if (kind == NodeKind.End)
                {
                    return CompleteForkArmEnd(planner, definition.Key, label, lastOutcome, armInput, cursor.State, quiescence, meter);
                }

                if (TryWalkForkArmSegment(planner, kind, ref cursor, joinIndex, meter))
                {
                    continue;
                }

                if (TryRefuseForkArmCommit(planner, definition.Key, label, armInput, cursor.State, quiescence, meter) is { } dispatchRefused)
                {
                    return dispatchRefused;
                }

                var dispatchOut = await this.ExecuteDispatchNodeAsync(
                    planner, cursor.Node, tenant, scope, generation, cursor.State, tracker, quiescence, meter, cancellationToken);
                cursor.State = dispatchOut.State;
                lastOutcome = OutcomeName(dispatchOut.Outcome);
                if (dispatchOut.UnhandledFailure)
                {
                    return CompleteForkArmFailure(planner, definition.Key, label, lastOutcome, armInput, cursor.State, quiescence, meter);
                }

                cursor.Node = dispatchOut.HasNextNode ? dispatchOut.NextNodeIndex : -1;
            }

            string? boundaryKey = cursor.Node == joinIndex && joinIndex >= 0
                ? planner.Table.SlotAt(joinIndex).Definition.Key
                : lastNodeKey;
            if (!quiescence.IsTripped && meter?.Commit(planner, boundaryKey, cursor.State) is { } joinRefused)
            {
                quiescence.Trip();
                return (label, "review", cursor.State, UnhandledFailure: false, ReviewFault: new PortableReviewException(joinRefused, armInput));
            }

            return (label, lastOutcome, cursor.State, UnhandledFailure: false, ReviewFault: null);
        }
        catch (Exception fault) when (meter is not null && fault is PortableEvaluationException or PortableReviewException)
        {
            quiescence.Trip();
            return (label, "review", cursor.State, UnhandledFailure: false, ReviewFault: fault);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static (string Label, string Outcome, JsonElement State, bool UnhandledFailure, Exception? ReviewFault) CompleteForkArmEnd(
        WorkflowPlanner planner,
        string nodeKey,
        string label,
        string lastOutcome,
        string armInput,
        JsonElement state,
        QuiescenceFlag quiescence,
        TransitionMeter? meter)
    {
        if (meter?.Commit(planner, nodeKey, state) is { } endRefused)
        {
            quiescence.Trip();
            return (label, "review", state, UnhandledFailure: false, ReviewFault: new PortableReviewException(endRefused, armInput));
        }

        return (label, lastOutcome, state, UnhandledFailure: false, ReviewFault: null);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static (string Label, string Outcome, JsonElement State, bool UnhandledFailure, Exception? ReviewFault)? TryRefuseForkArmCommit(
        WorkflowPlanner planner,
        string nodeKey,
        string label,
        string armInput,
        JsonElement state,
        QuiescenceFlag quiescence,
        TransitionMeter? meter)
    {
        if (meter?.Commit(planner, nodeKey, state) is not { } refused)
        {
            return null;
        }

        quiescence.Trip();
        return (label, "review", state, UnhandledFailure: false, ReviewFault: new PortableReviewException(refused, armInput));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static (string Label, string Outcome, JsonElement State, bool UnhandledFailure, Exception? ReviewFault) CompleteForkArmFailure(
        WorkflowPlanner planner,
        string nodeKey,
        string label,
        string lastOutcome,
        string armInput,
        JsonElement state,
        QuiescenceFlag quiescence,
        TransitionMeter? meter)
    {
        if (meter?.Commit(planner, nodeKey, state) is { } armFailureRefused)
        {
            quiescence.Trip();
            return (label, "review", state, UnhandledFailure: false, ReviewFault: new PortableReviewException(armFailureRefused, armInput));
        }

        return (label, lastOutcome, state, UnhandledFailure: true, ReviewFault: null);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryWalkForkArmSegment(
        WorkflowPlanner planner,
        NodeKind kind,
        ref PlanCursor cursor,
        int joinIndex,
        TransitionMeter? meter)
    {
        if (kind == NodeKind.Dispatch)
        {
            return false;
        }

        using var budgetScope = Enter(meter);
        if (!planner.Walk(ref cursor, joinIndex))
        {
            throw new NotSupportedException($"Node kind '{kind}' is not supported inside a local fork arm.");
        }

        return true;
    }

    private async Task<(JsonElement State, string? ReviewReason)> UnwindAsync(
        WorkflowPlanner planner,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        var program = planner.Functions as PortableFunctions;
        TransitionMeter? meter = program is not null
            ? new TransitionMeter(this.service.Digest, table.Entry, state)
            : null;
        Guid rollbackId = this.ReplayIdentity?.Invoke(table.Key, string.Empty, ReplayId.Rollback) ?? LocalPool.NextEphemeralGuid();
        while (tracker.TryPopNextToUnwind(out var visit))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var step = await this.UnwindVisitAsync(
                planner, program, meter, rollbackId, visit, tenant, scope, generation, state, tracker, cancellationToken);
            if (step.ShouldReturn)
            {
                return (step.State, step.ReviewReason);
            }

            state = step.State;
            if (this.Lifetime is { } lifetime)
            {
                lifetime.Position = state;
            }
        }

        return (state, null);
    }

    private async Task<(JsonElement State, bool ShouldReturn, string? ReviewReason)> UnwindVisitAsync(
        WorkflowPlanner planner,
        PortableFunctions? program,
        TransitionMeter? meter,
        Guid rollbackId,
        LocalCompletedVisit visit,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        var compContext = new CompensationContext(
            visit.InvocationId.ToString("N"),
            string.Empty,
            rollbackId,
            visit.Sequence,
            visit.Node);
        var transition = table.FindCompensation(visit.Node, compContext)
            ?? throw new InvalidOperationException($"Node '{visit.Node}' does not declare a compiled compensation.");

        var contextJson = planner.CompensationArgument(compContext);
        meter?.Begin("compensation of node '" + visit.Node + "'");
        try
        {
            if (transition.Dispatch is { } compDispatch)
            {
                return await this.UnwindDispatchVisitAsync(
                    planner, program, meter, compDispatch, visit, contextJson, tenant, scope, generation, state, tracker, cancellationToken);
            }

            if (transition.Function is { } fn)
            {
                return UnwindFunctionVisit(planner, meter, fn, visit, contextJson, state, tracker);
            }

            return (state, false, null);
        }
        catch (PortableEvaluationException fault) when (meter is not null)
        {
            return (state, true, meter.Review(fault, tracker).ReviewReason);
        }
        catch (PortableReviewException fault) when (meter is not null)
        {
            return (state, true, meter.Review(fault.Message, tracker, fault.Input).ReviewReason);
        }
    }

    private async Task<(JsonElement State, bool ShouldReturn, string? ReviewReason)> UnwindDispatchVisitAsync(
        WorkflowPlanner planner,
        PortableFunctions? program,
        TransitionMeter? meter,
        CompensationDispatchDefinition compDispatch,
        LocalCompletedVisit visit,
        JsonElement contextJson,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        VisitTracker tracker,
        CancellationToken cancellationToken)
    {
        if (!this.jobs.TryGetValue(compDispatch.Job, out var adapter))
        {
            throw new InvalidOperationException($"No local workflow job adapter was registered for compensating job '{compDispatch.Job.Name}@{compDispatch.Job.Version}'.");
        }

        var prepared = this.PrepareCompensationMetered(planner, compDispatch, visit.Node, state, contextJson, meter);
        var (kind, workId, resultJson, detail) = await adapter.DispatchAsync(
            this.dispatcher,
            tenant,
            scope,
            generation,
            PoolWorkClass.Batch,
            prepared.InvocationId,
            new OperationKey(prepared.Operation),
            prepared.Deadline,
            attemptTimeout: null,
            compDispatch.Retry,
            prepared.Request.Clone(),
            this.clock,
            cancellationToken,
            replayEffect: this.ReplayIdentity?.Invoke(planner.Table.Key, visit.Node, ReplayId.CompensationEffect),
            failureObserver: this.failureObserver);
        if (kind != EdgeKind.Success)
        {
            throw new InvalidOperationException($"Compensating job '{compDispatch.Job.Name}@{compDispatch.Job.Version}' for node '{visit.Node}' failed: {detail}");
        }

        if (program is not null && meter is not null
            && program.CheckIngested(adapter.ResultSchema, JsonMarshal.GetRawUtf8Value(resultJson)) is { } resultRefused)
        {
            string? reason = meter.Review(
                $"the result of compensating work {workId:N} does not fit the result schema '{adapter.ResultSchema}': {resultRefused}",
                tracker,
                $"Success outcome of compensating work {workId:N}").ReviewReason;
            return (state, true, reason);
        }

        if (compDispatch.OnSuccess is { } onSuccess)
        {
            meter?.Begin("compensation outcome of node '" + visit.Node + "'");
            var nextState = EvaluateTwoArgsMetered(planner, onSuccess, state, resultJson, meter);
            if (meter?.Commit(planner, visit.Node, nextState) is { } onSuccessRefused)
            {
                return (state, true, meter.Review(onSuccessRefused, tracker).ReviewReason);
            }

            state = nextState;
        }

        tracker.MarkRolledBack(visit.Sequence);
        return (state, false, null);
    }

    private PreparedDispatch PrepareCompensationMetered(
        WorkflowPlanner planner,
        CompensationDispatchDefinition compDispatch,
        string node,
        JsonElement state,
        JsonElement contextJson,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.PrepareCompensation(
            compDispatch,
            node,
            state,
            contextJson,
            attempt: 1,
            compDispatch.Deadline is null ? this.clock.GetUtcNow().AddHours(1) : default,
            this);
    }

    private static (JsonElement State, bool ShouldReturn, string? ReviewReason) UnwindFunctionVisit(
        WorkflowPlanner planner,
        TransitionMeter? meter,
        BindingReference fn,
        LocalCompletedVisit visit,
        JsonElement contextJson,
        JsonElement state,
        VisitTracker tracker)
    {
        var nextState = EvaluateTwoArgsMetered(planner, fn, state, contextJson, meter);
        if (meter?.Commit(planner, visit.Node, nextState) is { } fnRefused)
        {
            return (state, true, meter.Review(fnRefused, tracker).ReviewReason);
        }

        tracker.MarkRolledBack(visit.Sequence);
        return (nextState, false, null);
    }

    private static JsonElement EvaluateTwoArgsMetered(
        WorkflowPlanner planner,
        BindingReference function,
        JsonElement first,
        JsonElement second,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.Evaluate(function, first, second);
    }

    private static JsonElement InvokeJoinMergeMetered(
        WorkflowPlanner planner,
        BindingReference merge,
        JsonElement seed,
        (string Label, string Outcome, JsonElement State, bool UnhandledFailure)[] arms,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        int count = arms.Length;
        if (count <= 16)
        {
            InlineJoinArms16 inlineArms = default;
            Span<JoinArmOutcome> target = MemoryMarshal.CreateSpan(ref Unsafe.As<InlineJoinArms16, JoinArmOutcome>(ref inlineArms), count);
            FillJoinArms(arms, target);
            return planner.Join(merge, seed, target);
        }

        using var rented = PooledArrayLease<JoinArmOutcome>.Rent(count);
        FillJoinArms(arms, rented.Span);
        return planner.Join(merge, seed, rented.Span);
    }

    private static void FillJoinArms(
        (string Label, string Outcome, JsonElement State, bool UnhandledFailure)[] source,
        Span<JoinArmOutcome> destination)
    {
        for (int i = 0; i < source.Length; i++)
        {
            var arm = source[i];
            destination[i] = new JoinArmOutcome(arm.Label, arm.Outcome, arm.State);
        }
    }

    [InlineArray(16)]
    private struct InlineJoinArms16
    {
        private JoinArmOutcome element0;
    }

    private static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success or EdgeKind.Signaled => "succeeded",
        EdgeKind.Failure or EdgeKind.TimedOut => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException($"Unsupported fork outcome '{outcome}'."),
    };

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
            if (!this.signalMailboxes.TryAdd(key, created))
            {
                continue;
            }

            this.mailboxOrder.Enqueue(key);
            int total = Interlocked.Increment(ref this.mailboxCount);
            if (total > this.MaxRetainedSignalMailboxes)
            {
                this.PruneQuiescentMailboxes();
            }

            return created;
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

    private static readonly TimeSpan MaximumTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private async Task ExecuteSleepNodeAsync(TimeSpan duration, CancellationToken cancellationToken)
    {
        if (duration > TimeSpan.Zero)
        {
            var remaining = duration;
            while (remaining > TimeSpan.Zero)
            {
                var slice = remaining > MaximumTimerDelay ? MaximumTimerDelay : remaining;
                await Task.Delay(slice, this.clock, cancellationToken);
                remaining -= slice;
            }

            return;
        }

        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        cancellationToken.ThrowIfCancellationRequested();
    }

    private async Task<(EdgeKind Outcome, JsonElement State, int NextNodeIndex, bool HasNextNode)> ExecuteSignalNodeAsync(
        WorkflowPlanner planner,
        int nodeIndex,
        string tenant,
        string scope,
        long generation,
        JsonElement state,
        TransitionMeter? meter,
        CancellationToken cancellationToken)
    {
        var table = planner.Table;
        var definition = table.SlotAt(nodeIndex).Definition;
        string node = definition.Key;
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
            if (waited.Evicted)
            {
                continue;
            }

            entry = waited.Entry;
            break;
        }

        if (entry is not { } delivered)
        {
            var timedOutEdge = planner.Edge(in table.SlotAt(nodeIndex), EdgeKind.TimedOut, out int timedOutTarget)
                ?? throw new InvalidOperationException($"Signal node '{node}' has no compiled TimedOut edge.");
            meter?.Begin("signal timeout");
            var timedOutState = ReduceEdgeMetered(planner, timedOutEdge, state, meter);
            if (timedOutEdge.Target is null)
            {
                return (EdgeKind.TimedOut, timedOutState, -1, false);
            }

            return (EdgeKind.TimedOut, timedOutState, planner.Target(timedOutEdge, timedOutTarget), true);
        }

        var signaledEdge = planner.Edge(in table.SlotAt(nodeIndex), EdgeKind.Signaled, out int signaledTarget)
            ?? throw new InvalidOperationException($"Signal node '{node}' has no compiled Signaled edge.");
        meter?.Begin("signal delivery '" + delivered.DeliveryId + "'");
        var nextState = ReduceSignalEdgeMetered(planner, signaledEdge, state, delivered.Payload, meter);
        if (signaledEdge.Target is null)
        {
            return (EdgeKind.Signaled, nextState, -1, false);
        }

        return (EdgeKind.Signaled, nextState, planner.Target(signaledEdge, signaledTarget), true);
    }

    private static JsonElement ReduceEdgeMetered(
        WorkflowPlanner planner,
        EdgeDefinition edge,
        JsonElement state,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.Reduce(edge, state);
    }

    private static JsonElement ReduceSignalEdgeMetered(
        WorkflowPlanner planner,
        EdgeDefinition edge,
        JsonElement state,
        JsonElement payload,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return planner.Reduce(edge, state, payload);
    }

    private sealed class CompensableEffectRecorder(VisitTracker tracker, string node, Guid invocationId)
    {
        public bool Succeeded { get; private set; }

        public void Record(Guid workId)
        {
            tracker.Record(node, invocationId, workId);
            this.Succeeded = true;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct CompensableEffectScope : IDisposable
    {
        private readonly LocalWorkflowLifetime? effect;
        private readonly CompensableEffectRecorder? recorder;
        private bool fallbackSucceeded;

        private CompensableEffectScope(LocalWorkflowLifetime? effect, CompensableEffectRecorder? recorder)
        {
            this.effect = effect;
            this.recorder = recorder;
            this.fallbackSucceeded = false;
        }

        public readonly Action<Guid>? Callback => this.recorder is { } active ? active.Record : null;

        public readonly bool Succeeded => this.recorder?.Succeeded == true || this.fallbackSucceeded;

        public static CompensableEffectScope Start(
            LocalWorkflowLifetime? effect,
            VisitTracker tracker,
            string node,
            Guid invocationId)
        {
            if (effect is null)
            {
                return default;
            }

            var recorder = new CompensableEffectRecorder(tracker, node, invocationId);
            effect.BeginEffect();
            return new CompensableEffectScope(effect, recorder);
        }

        public void RecordFallback(VisitTracker tracker, string node, Guid invocationId, Guid workId)
        {
            if (this.recorder is { } active)
            {
                active.Record(workId);
                return;
            }

            tracker.Record(node, invocationId, workId);
            this.fallbackSucceeded = true;
        }

        public readonly void Dispose() => this.effect?.EndEffect(this.Succeeded);
    }

    /// <summary>
    /// Deduplicates deliveries per signal name and keeps one FIFO buffer per payload schema, so a delivery is only
    /// ever handed to a waiter or buffer of its own contract and can never block another contract.
    /// </summary>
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
                int index = this.waiters.FindIndex(payloadSchema, static (payloadSchema, waiter) => StringComparer.Ordinal.Equals(waiter.ExpectedPayloadSchema, payloadSchema));
                if (index >= 0)
                {
                    target = this.waiters[index];
                    this.waiters.RemoveAt(index);
                    target.Delivered = incoming;
                }
                else
                {
                    this.EnqueueBufferedLocked(payloadSchema, incoming);
                }
            }

            if (target is null)
            {
                return WorkflowSignalDisposition.Buffered;
            }

            target.Completion.TrySetResult(incoming);
            return WorkflowSignalDisposition.Consumed;
        }

        private void EnqueueBufferedLocked(string payloadSchema, SignalEntry incoming)
        {
            if (!this.buffered.TryGetValue(payloadSchema, out var queue))
            {
                queue = new Queue<SignalEntry>();
                this.buffered.Add(payloadSchema, queue);
            }

            queue.Enqueue(incoming);
            this.bufferedCount++;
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

        private SignalWaiter? RegisterWaiter(string expectedPayloadSchema, CancellationToken cancellationToken,
            out (bool Evicted, SignalEntry? Entry) immediate)
        {
            lock (this.gate)
            {
                if (this.evicted)
                {
                    immediate = (true, null);
                    return null;
                }

                if (this.buffered.TryGetValue(expectedPayloadSchema, out var queue) && queue.TryDequeue(out var next))
                {
                    this.bufferedCount--;
                    immediate = (false, next);
                    return null;
                }

                immediate = default;
                this.waiters.Add(new SignalWaiter(this, expectedPayloadSchema, cancellationToken));
                this.initialized = true;
                return this.waiters[^1];
            }
        }

        /// <summary>Waits for a signal and disposes its deadline before callers observe the result in virtual time.</summary>
        public async Task<(bool Evicted, SignalEntry? Entry)> WaitForDeliveryAsync(
            string expectedPayloadSchema,
            TimeSpan? timeout,
            TimeProvider clock,
            Action? untimedSignalWaiting,
            CancellationToken cancellationToken)
        {
            using var waiter = this.RegisterWaiter(expectedPayloadSchema, cancellationToken, out var immediate);
            if (waiter is null)
            {
                return immediate;
            }

            var completion = waiter.Completion;
            using var reg = cancellationToken.CanBeCanceled
                ? cancellationToken.UnsafeRegister(static state => ((SignalWaiter)state!).Expire(), waiter)
                : default;

            if (timeout is not { } limit)
            {
                if (!completion.Task.IsCompleted)
                {
                    untimedSignalWaiting?.Invoke();
                }

                return (false, await waiter.WaitAsync());
            }

            if (limit <= TimeSpan.Zero && limit != Timeout.InfiniteTimeSpan)
            {
                waiter.Expire();
            }

            if (!completion.Task.IsCompleted && limit != Timeout.InfiniteTimeSpan)
            {
                waiter.ArmDeadline(clock, limit);
            }

            return (false, await waiter.WaitAsync());
        }
    }

    private readonly record struct SignalEntry(string DeliveryId, string PayloadSchema, JsonElement Payload);

    private sealed class SignalWaiter(
        SignalMailbox owner,
        string expectedPayloadSchema,
        CancellationToken cancellationToken) : IDisposable
    {
        private readonly Lock timerGate = new();
        private ITimer? timer;
        private TimeSpan remaining;
        private bool timerDisposed;

        public SignalMailbox Owner { get; } = owner;

        public string ExpectedPayloadSchema { get; } = expectedPayloadSchema;

        public TaskCompletionSource<SignalEntry?> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Joins a mailbox delivery, expiry or cancellation observed by this waiter.</summary>
        internal ValueTask<SignalEntry?> WaitAsync() => new(this.Completion.Task);

        public CancellationToken CancellationToken { get; } = cancellationToken;

        public SignalEntry? Delivered { get; set; }

        public bool Expired { get; set; }

        public void ArmDeadline(TimeProvider clock, TimeSpan limit)
        {
            lock (this.timerGate)
            {
                if (this.timerDisposed || this.Completion.Task.IsCompleted)
                {
                    return;
                }

                var slice = limit > MaximumTimerDelay ? MaximumTimerDelay : limit;
                this.remaining = limit - slice;
                this.timer = clock.CreateTimer(static state => ((SignalWaiter)state!).OnDeadlineSlice(), this, slice, Timeout.InfiniteTimeSpan);
            }
        }

        public void Dispose()
        {
            if (!this.Completion.Task.IsCompleted)
            {
                this.Expire();
            }

            ITimer? active;
            lock (this.timerGate)
            {
                this.timerDisposed = true;
                active = this.timer;
                this.timer = null;
            }

            active?.Dispose();
        }

        private void OnDeadlineSlice()
        {
            lock (this.timerGate)
            {
                if (this.timerDisposed || this.Completion.Task.IsCompleted)
                {
                    return;
                }

                if (this.remaining > TimeSpan.Zero && this.timer is { } active)
                {
                    var slice = this.remaining > MaximumTimerDelay ? MaximumTimerDelay : this.remaining;
                    this.remaining -= slice;
                    active.Change(slice, Timeout.InfiniteTimeSpan);
                    return;
                }
            }

            this.Expire();
        }

        public void Expire()
        {
            lock (this.Owner.Gate)
            {
                if (this.Delivered is not null || this.Expired)
                {
                    return;
                }

                this.Expired = true;
                this.Owner.RemoveWaiterLocked(this);
            }

            if (this.CancellationToken.IsCancellationRequested)
            {
                this.Completion.TrySetCanceled(this.CancellationToken);
            }
            else
            {
                this.Completion.TrySetResult(null);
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
                    if (candidate.RolledBack)
                    {
                        continue;
                    }

                    visit = candidate;
                    return true;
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
                    if (this.visits[i].Sequence != sequence)
                    {
                        continue;
                    }

                    this.visits[i] = this.visits[i] with { RolledBack = true };
                    return;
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
