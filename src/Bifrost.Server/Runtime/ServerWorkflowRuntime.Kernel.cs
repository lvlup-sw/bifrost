// =============================================================================
// <copyright file="ServerWorkflowRuntime.Kernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server;

public sealed partial class ServerWorkflowRuntime
{
    internal static int LanePaceQuietMicroseconds
    {
        get => WorkflowKernel.LanePaceQuietMicroseconds;
        set => WorkflowKernel.LanePaceQuietMicroseconds = value;
    }

    internal static int LanePaceCapMicroseconds
    {
        get => WorkflowKernel.LanePaceCapMicroseconds;
        set => WorkflowKernel.LanePaceCapMicroseconds = value;
    }

    internal static int LaneRoundMinimumStarts
    {
        get => WorkflowKernel.LaneRoundMinimumStarts;
        set => WorkflowKernel.LaneRoundMinimumStarts = value;
    }

    internal bool AdmitThroughAllocatorOnly
    {
        get => this.kernel.AdmitThroughAllocatorOnly;
        set
        {
            foreach (var lane in this.lanes)
            {
                lane.Kernel.AdmitThroughAllocatorOnly = value;
            }
        }
    }

    internal bool QueueDeniedStarts
    {
        get => this.kernel.QueueDeniedStarts;
        set => this.kernel.QueueDeniedStarts = value;
    }

    /// <summary>
    /// Gets the number of times a kernel lane sent an item again because another session held its run. A lane does not
    /// wait for such a run: the item is busy and the other items of the flush commit.
    /// </summary>
    internal long KernelLaneBusyRetryCount => this.kernel.BusyRetryCount;

    /// <summary>
    /// Registers the limits of a pool with the kernel of the default lane. When the pool is a served lane, that lane takes
    /// the same limits, so that its queued drain, its wait inputs and the hand-offs into it reserve under the one set of
    /// limits that the kernel admits with (U-14). Before, a lane kept the limits of its dispatcher, and a drain under load
    /// could admit a third run of a tenant whose limit was two.
    /// </summary>
    internal void RegisterKernelPool(
        string pool,
        WorkflowPendingLimits? pendingLimits = null,
        AllocationLimits? allocationLimits = null)
    {
        this.kernel.RegisterPool(pool, pendingLimits, allocationLimits);
        if (pendingLimits is { } pending && allocationLimits is { } allocation &&
            this.lanesByPool.TryGetValue(pool, out var served))
        {
            served.UseLimits(pending, allocation);
        }
    }

    private static WorkflowKernel.Run DescribeRun(DispatchedGrantPayload payload) =>
        new(
            payload.WorkflowName ?? throw new InvalidOperationException("Dispatched kernel grant requires a workflow name."),
            payload.EffectiveWorkflowVersion,
            payload.WorkflowScope ?? throw new InvalidOperationException("Dispatched kernel grant requires a workflow scope."),
            payload.DeploymentId ?? "default",
            payload.EffectiveGraphDigest,
            payload.EffectiveGeneration);

    internal static int ServerLowDepthBypassThreshold { get; set; } = 4;

    internal static int ServerRoundCouplingMinimumStarts { get; set; } = 32;

    internal void AttachBucketDirectoryCache(BucketEpochDirectoryCache directoryCache)
    {
        ArgumentNullException.ThrowIfNull(directoryCache);
        for (int i = 0; i < this.lanes.Length; i++)
        {
            this.lanes[i].Kernel.AttachAmbientBucketDirectoryCache(directoryCache, this.options.CellId);
            this.lanes[i].Kernel.DefaultExecutionDomain = this.options.DomainId;
        }
    }

    internal void NotifyCrossDomainAttachWaiter(string tenant, string workflowName, int workflowVersion, string scope)
    {
        if (this.attachWaiters.TryRemove((tenant, workflowName, workflowVersion, scope), out var waiter))
        {
            waiter.TrySetResult(true);
        }
    }

    /// <summary>
    /// One pool that the server serves (DR-12): its name, its dispatcher, its kernel with its own lanes, and its limits.
    /// The default pool is one lane, and each pool of <see cref="BifrostServerOptions.AdditionalPools"/> is one more.
    /// </summary>
    private sealed class ServerPoolLane
    {
        internal ServerPoolLane(
            ServerWorkflowRuntime runtime,
            string name,
            PostgresWorkDispatcher dispatcher,
            WorkflowPendingLimits pendingLimits,
            AllocationLimits allocationLimits)
        {
            this.Name = name;
            this.PlaceWakeKey = "__pool_place:" + name;
            this.Dispatcher = dispatcher;
            this.limits = new LaneLimits(pendingLimits, allocationLimits);
            this.Kernel = new ServerKernel(runtime, this)
            {
                QueueDeniedStarts = SupportsKernelStartQueue(allocationLimits),
                LocalCellId = runtime.options.CellId,
            };
            dispatcher.ReleaseUnusedKernelLeaseAsync = this.Kernel.ReleaseUnusedKernelLeaseAsync;
        }

        private LaneLimits limits;

        /// <summary>Gets the name of the pool.</summary>
        internal string Name { get; }

        /// <summary>Gets the PostgreSQL wake payload key fired when a place in this pool frees while runs wait.</summary>
        internal string PlaceWakeKey { get; }

        /// <summary>Gets the dispatcher of the pool. It runs the steps whose leases the pool grants.</summary>
        internal PostgresWorkDispatcher Dispatcher { get; }

        /// <summary>Gets the kernel of the pool. Its lanes start, hand off and finish the steps of the pool.</summary>
        internal ServerKernel Kernel { get; }

        /// <summary>Gets or sets the most recent due-wake horizon observed by this pool's timed sweep.</summary>
        internal DateTimeOffset? KnownWakeHorizon { get; set; }

        /// <summary>Gets or sets a value indicating whether the last timed sweep left a due wake, which is a delayed retry in the queue.</summary>
        /// <remarks>Only the timed sweep of the pool reads and writes it while holding this pool's sweep lease.</remarks>
        internal bool RetryDue { get; set; }

        private int placeWait;

        /// <summary>Starts the one wait of the pool for a free place.</summary>
        /// <returns>False when a wait runs, and its end sweeps the queue.</returns>
        internal bool TryBeginPlaceWait() => Interlocked.CompareExchange(ref this.placeWait, 1, 0) == 0;

        /// <summary>Ends the wait, so that the next sweep that finds no place starts a new one.</summary>
        internal void EndPlaceWait() => Interlocked.Exchange(ref this.placeWait, 0);

        /// <summary>Gets the pending limits of the pool.</summary>
        internal WorkflowPendingLimits PendingLimits => this.limits.Pending;

        /// <summary>Gets the allocation limits of the pool.</summary>
        internal AllocationLimits AllocationLimits => this.limits.Allocation;

        /// <summary>Replaces both limits of the pool at once, so that no reader sees one old and one new limit.</summary>
        internal void UseLimits(WorkflowPendingLimits pending, AllocationLimits allocation)
        {
            Volatile.Write(ref this.limits, new LaneLimits(pending, allocation));
            this.Kernel.QueueDeniedStarts = SupportsKernelStartQueue(allocation);
        }

        private static bool SupportsKernelStartQueue(AllocationLimits allocation) =>
            allocation.RelaxedPriority is null &&
            allocation.FairnessKey is null &&
            allocation.MaximumAdmissionWindow is null &&
            allocation.Capacity is null;

        /// <summary>Gets the options of a wait input whose successor runs in this pool, with the limits of this pool.</summary>
        internal WorkflowKernel.WaitInputBatchOptions WaitInputOptions(bool waitForLock = false)
        {
            var current = Volatile.Read(ref this.limits);
            return new()
            {
                Pool = this.Name,
                PendingLimits = current.Pending,
                AllocationLimits = current.Allocation,
                WaitForLock = waitForLock,
            };
        }

        private sealed record LaneLimits(WorkflowPendingLimits Pending, AllocationLimits Allocation);
    }

    /// <summary>Keep wire formats, resident payloads and notifications on the server side of the store.</summary>
    private sealed class ServerKernel : WorkflowKernel<DispatchedGrantPayload, ServerWorkflowSnapshot>
    {
        private readonly ServerWorkflowRuntime runtime;
        private readonly ServerPoolLane lane;
        private readonly DispatcherKernelWorkerPool workerPool;
        private readonly GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> retryRotationLane;
        private readonly GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?> retryBackoffParkLane;
        private readonly GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> waitInputProposalLane;
        private readonly GroupCommitLane<WaitRegistration, WaitRegistrationResult> waitRegistrationLane;
        private readonly GroupCommitLane<ChildrenStart, ChildrenStartResult> childrenStartLane;
        private readonly GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> parallelArmFoldLane;

        internal ServerKernel(ServerWorkflowRuntime runtime, ServerPoolLane lane)
        {
            this.runtime = runtime;
            this.lane = lane;
            this.workerPool = new DispatcherKernelWorkerPool(lane.Dispatcher);
            runtime.resources.AttachLane(this.CreateRetryRotationLane(), out this.retryRotationLane);
            runtime.resources.AttachLane(this.CreateRetryBackoffParkLane(), out this.retryBackoffParkLane);
            runtime.resources.AttachLane(this.CreateWaitInputProposalLane(), out this.waitInputProposalLane);
            runtime.resources.AttachLane(this.CreateWaitRegistrationLane(), out this.waitRegistrationLane);
            runtime.resources.AttachLane(this.CreateChildrenStartLane(), out this.childrenStartLane);
            runtime.resources.AttachLane(this.CreateParallelArmFoldLane(), out this.parallelArmFoldLane);
        }

        protected override GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> RetryRotationLane => this.retryRotationLane;

        protected override GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?> RetryBackoffParkLane => this.retryBackoffParkLane;

        protected override GroupCommitLane<SignalIngressBatchItem, WaitInputResult>? SignalIngressLane => this.runtime.signalIngressLane;

        protected override GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> WaitInputProposalLane => this.waitInputProposalLane;

        protected override GroupCommitLane<WaitRegistration, WaitRegistrationResult> WaitRegistrationLane => this.waitRegistrationLane;

        protected override GroupCommitLane<ChildrenStart, ChildrenStartResult> ChildrenStartLane => this.childrenStartLane;

        protected override GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> ParallelArmFoldLane => this.parallelArmFoldLane;

        protected override CancellationToken LifetimeToken => this.runtime.Detached.Token;

        protected override void TrackDetached(Task task) => this.runtime.Detached.Track(task);

        protected override int EffectiveLowDepthBypassThreshold =>
            LaneRoundMinimumStarts == 4 ? ServerLowDepthBypassThreshold : LaneRoundMinimumStarts;

        protected override int EffectiveRoundCouplingMinimumStarts =>
            LaneRoundMinimumStarts == 4 ? ServerRoundCouplingMinimumStarts : LaneRoundMinimumStarts;

        protected override int InProcessStartTargetWaitMicroseconds => 400;

        protected override NpgsqlDataSource DataSource => this.runtime.dataSource;

        protected override string DefaultPool => this.lane.Name;

        protected override TimeSpan StepLeaseDuration => this.runtime.options.StepLeaseDuration;

        protected override IKernelWorkerPool WorkerPool => this.workerPool;

        protected override WorkflowPendingLimits PendingLimits =>
            this.TryGetRegisteredPoolLimits(this.DefaultPool, out var pending, out _) ? pending : this.lane.PendingLimits;

        protected override AllocationLimits AllocationLimits =>
            this.TryGetRegisteredPoolLimits(this.DefaultPool, out _, out var alloc) ? alloc : this.lane.AllocationLimits;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) =>
            ServerWorkflowRuntime.SerializeCarrierStubPayload(workflowName, workflowVersion);

        protected override void CacheResidentGrantPayload(Guid invocationId, DispatchedGrantPayload payload) =>
            this.runtime.CacheResidentGrantPayload(invocationId, payload);

        protected override void EvictResidentGrantPayload(Guid invocationId) =>
            this.runtime.TryTakeResidentGrantPayload(invocationId, out _);

        protected override void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started)
        {
            this.runtime.RememberStartedWorkflowRun(tenant, workflowName, workflowVersion, scope);
        }

        protected override void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope) =>
            this.runtime.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);

        protected override ValueTask<ServerWorkflowSnapshot?> QueryWorkflowStateAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            this.runtime.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

        protected override ValueTask<ServerWorkflowSnapshot?> QueryExistingStartAsync(
            string tenant, Run run, string? operationKey, CancellationToken cancellationToken) =>
            this.runtime.QueryStartedRunAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, operationKey, cancellationToken);

        protected override ValueTask<ServerWorkflowSnapshot?> DrainBufferedSignalsAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            this.runtime.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

        protected override DispatchedGrantPayload? TryHydrateQueuedStepPayload(RecoveredStep step) =>
            this.runtime.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: step.Attempt > 0);

        protected override void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
        {
            this.runtime.ArmLocalWakeTimer(wakeAtUtc, notifyPeers: true, pool);
        }

        protected override async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync()
        {
            if (this.runtime.directClaimSession is { } session)
            {
                return (await session.RentWorkflowBatchConnectionAsync(), true);
            }

            var conn = await WorkflowConnectionScope.OpenRetainedAsync(this.runtime.dataSource, CancellationToken.None);
            return (conn, false);
        }

        protected override async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted)
        {
            if (rented && this.runtime.directClaimSession is { } session)
            {
                await session.ReturnWorkflowBatchConnectionAsync(connection, faulted);
                return;
            }

            await connection.DisposeAsync();
        }
    }

    /// <summary>
    /// The proposal of a server run: the one path for both kinds of program (DR-12). A worker graph gives its
    /// continuation, and a published program gives the plan of the shared planner, with the status of an end that is
    /// not a success and the evidence of a failed decision. A lane commits a dispatch or the end of a run. A wait never
    /// goes through a lane: it commits with its visit through <c>register_wait_v1</c> or <c>apply_wait_inputs_v1</c>,
    /// so this type gives a lane no wake time and no sleep ticket.
    /// </summary>
    [Bifrost.Conventions.CanonicalTransition]
    private sealed class ServerTransition : ServerKernel.Transition
    {
        private readonly ServerWorkflowRuntime runtime;
        private readonly SpeculativeContinuationV1 continuation;
        private readonly ValidatedStateEnvelope validatedState;
        private readonly ServerWorkflowRunStatus resolvedStatus;
        private readonly IReadOnlyDictionary<string, int> snappedLoops;
        private readonly IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords;
        private readonly bool isPortableProgram;
        private string? cachedStateJson;
        private string? cachedLoopsJson;
        private StagedDispatchEnvelope? cachedStagedEnvelope;

        public ServerTransition(
            ServerWorkflowRuntime runtime,
            SpeculativeContinuationV1 continuation,
            ValidatedStateEnvelope validatedState,
            ServerWorkflowRunStatus status,
            WorkflowKernel.DecisionFailure? failure,
            IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords,
            string? pool,
            TimeSpan? sleepDelay,
            DateTimeOffset? admissionDeadline,
            EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start? children,
            bool endsFailed,
            bool isPortableProgram,
            DateTimeOffset? sleepUntil)
        {
            this.runtime = runtime;
            this.continuation = continuation;
            this.validatedState = validatedState;
            this.resolvedStatus = status;
            this.snappedLoops = SnapshotLoopIterations(continuation.LoopIterations);
            this.Failure = failure;
            this.sideRecords = sideRecords;
            this.Pool = pool;
            this.SleepDelay = sleepDelay;
            this.AdmissionDeadline = admissionDeadline;
            this.Children = children;
            this.EndsFailed = endsFailed;
            this.isPortableProgram = isPortableProgram;
            this.SleepUntil = sleepUntil;
        }

        public static ServerTransition FromContinuation(
            ServerWorkflowRuntime runtime,
            SpeculativeContinuationV1 continuation,
            ValidatedStateEnvelope validatedState,
            DateTimeOffset? admissionDeadline = null) =>
            new(
                runtime,
                continuation,
                validatedState,
                DetermineStatusFromContinuation(continuation),
                failure: null,
                sideRecords: null,
                pool: null,
                sleepDelay: SleepDelayFromMs(continuation.SleepDurationMs),
                admissionDeadline: admissionDeadline,
                children: null,
                endsFailed: false,
                isPortableProgram: false,
                sleepUntil: null);

        /// <summary>Gets a value indicating whether this transition belongs to a published portable program.</summary>
        internal bool IsPortableProgram => this.isPortableProgram;

        /// <summary>Gets the checked state of the transition.</summary>
        internal ValidatedStateEnvelope ValidatedState => this.validatedState;

        /// <summary>Gets the served pool of the next dispatch, or null for the default pool. The planner of a published program sets it from the pool that the program states for the job (DR-12).</summary>
        internal string? Pool { get; }

        /// <summary>Gets the exact target instant of a portable <c>Sleep.until</c> wait, or null when the wait is relative or not an instant sleep.</summary>
        internal DateTimeOffset? SleepUntil { get; }

        internal ServerTransition WithSideRecord(WorkflowKernel.KernelSideRecord record) =>
            new(
                this.runtime,
                this.continuation,
                this.validatedState,
                this.resolvedStatus,
                this.Failure,
                this.sideRecords is { Count: > 0 } existing ? [.. existing, record] : [record],
                this.Pool,
                this.SleepDelay,
                this.AdmissionDeadline,
                this.Children,
                this.EndsFailed,
                this.isPortableProgram,
                this.SleepUntil);

        /// <summary>
        /// Gets or sets the served pool whose timers hold a wait that the transition enters, or null for the default
        /// pool. A run of a published program waits in the pool of the step that it leaves (DR-12).
        /// </summary>
        internal string? WaitPool { get; set; }

        /// <summary>Gets the full sleep duration of a sleep wait, without clamping to <see cref="int.MaxValue"/> milliseconds.</summary>
        internal TimeSpan? SleepDelay { get; }

        /// <summary>
        /// Gets the children or the arms that the transition starts, in the stored forms of the server, or null. The run
        /// then waits for them at <see cref="NextNode"/>, and their start carries the side records of the transition.
        /// </summary>
        internal EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start? Children { get; }

        /// <summary>
        /// Gets or sets the first step of the rollback that a wait input begins in place of the end of the run, in the stored
        /// forms of the server, or null. It is planned from the revision after the input, and its marks hold the side records
        /// of the transition.
        /// </summary>
        internal EmbeddedWorkflowKernelStore.KernelRollbackStep? Rollback { get; set; }

        /// <summary>Gets a value indicating whether the plan ends the run as failed, which a rollback replaces when steps applied.</summary>
        internal bool EndsFailed { get; }

        /// <summary>Gets a value indicating whether a wait input with this transition needs a second call in its transaction.</summary>
        internal bool FollowsInput => this.Children is not null || this.Rollback is not null;

        /// <summary>Gets the continuation that the transition commits.</summary>
        internal SpeculativeContinuationV1 Continuation => this.continuation;

        /// <summary>Gets the status of the run after the transition.</summary>
        internal ServerWorkflowRunStatus RunStatus => this.resolvedStatus;

        /// <summary>
        /// Gets the evidence of a decision that failed (DR-5), or null. Its side record is one of <see cref="SideRecords"/>,
        /// and a wait input that goes to review carries it in its successor.
        /// </summary>
        internal WorkflowKernel.DecisionFailure? Failure { get; }

        /// <inheritdoc/>
        internal override IReadOnlyList<WorkflowKernel.KernelSideRecord>? SideRecords => this.sideRecords;

        internal override int ExpectedRunRevision => this.continuation.ExpectedRunRevision;

        internal override string? NextNode => this.continuation.NextNode;

        internal override bool HasDispatch => this.continuation.NextDispatch is not null;

        internal override bool CanDirect => this.continuation.NextDispatch is { } staged && string.IsNullOrEmpty(staged.FairnessKey);

        internal override string? DeadlineUtc => this.continuation.NextDispatch?.DeadlineUtc;

        internal override string Status => this.resolvedStatus switch
        {
            ServerWorkflowRunStatus.Running => "Running",
            ServerWorkflowRunStatus.Succeeded => "Succeeded",
            ServerWorkflowRunStatus.Failed => "Failed",
            ServerWorkflowRunStatus.Cancelled => "Cancelled",
            ServerWorkflowRunStatus.Paused => "Paused",
            ServerWorkflowRunStatus.ReviewRequired => "ReviewRequired",
            _ => this.resolvedStatus.ToString(),
        };

        internal override bool IsSettled => IsSettledForAttach(this.resolvedStatus);

        internal override string StateJson => this.cachedStateJson ??= SerializeStoredStateEnvelope(
            this.continuation.NextState,
            this.validatedState.Payload,
            this.validatedState.IsCompactInline);

        internal override string LoopsJson => this.cachedLoopsJson ??= this.snappedLoops.Count > 0
            ? (this.snappedLoops is Dictionary<string, int> dict
                ? HttpStepExecutor.SerializeToString(dict, ServerWireJson.DictionaryStringInt32)
                : JsonSerializer.Serialize(this.snappedLoops, WireOptions))
            : "{}";

        internal override string VisitedJson => this.NextNode is { } node
            ? HttpStepExecutor.SerializeToString([node], ServerWireJson.StringArray)
            : "[]";

        internal override StagedDispatchEnvelope StagedDispatch => this.cachedStagedEnvelope ??= this.continuation.NextDispatch is { } staged
            ? BuildStagedDispatchEnvelope(staged, this.continuation.NextState, this.validatedState.Payload, this.isPortableProgram)
            : StagedDispatchEnvelope.None.Instance;

        internal override ServerWorkflowSnapshot Started(string tenant, WorkflowKernel.Run run, Guid runId, DateTimeOffset startedAt) =>
            new()
            {
                RunId = runId,
                Tenant = tenant,
                WorkflowName = run.WorkflowName,
                WorkflowVersion = run.WorkflowVersion,
                Scope = run.Scope,
                DeploymentId = run.DeploymentId,
                GraphDigest = run.GraphDigest,
                Generation = run.Generation,
                Revision = 1,
                Status = this.resolvedStatus,
                CurrentNode = this.NextNode,
                State = this.continuation.NextState,
                StartedAtUtc = startedAt,
                UpdatedAtUtc = startedAt,
            };

        internal override AllocationRequest BuildAllocation(string tenant, WorkflowKernel.Run run, int revision, string effectScope)
        {
            var staged = this.continuation.NextDispatch!;
            Guid invocationId = this.runtime.CreateInvocationId();
            var compact = this.CompactPayload(run, revision, invocationId, effectScope);
            string operationKey = run.Generation > 1
                ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{run.Generation}")
                : staged.OperationKey;

            this.runtime.CacheResidentGrantPayload(invocationId, Hydrate(compact, run, effectScope));
            return new AllocationRequest(
                Tenant: tenant,
                Scope: FormatWorkflowAllocatorScope(run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation: run.Generation,
                InvocationId: invocationId,
                Pool: this.Pool ?? this.runtime.options.DefaultPool,
                OperationKey: operationKey,
                Payload: JsonSerializer.Serialize(compact, WireOptions),
                Deadline: AllocatorDeadlineOf(this.runtime.LaneOf(this.Pool), run.DeploymentId, staged))
            {
                FairnessKey = staged.FairnessKey,
            };
        }

        internal override DispatchedGrantPayload CreatePayload(WorkflowKernel.Run run, int revision, Guid invocationId, Guid effectId, string effectScope)
        {
            var (wfName, wfVer, scope, deploymentId, graphDigest, gen) = run;
            var staged = this.continuation.NextDispatch!;
            return new DispatchedGrantPayload
            {
                Kind = "workflow-step",
                DeploymentId = string.IsNullOrEmpty(deploymentId) ? null : deploymentId,
                GraphDigest = string.IsNullOrEmpty(graphDigest) ? EmptyGraphDigest : graphDigest,
                WorkflowName = wfName,
                WorkflowVersion = wfVer,
                WorkflowScope = scope,
                Generation = gen,
                JobName = staged.JobName,
                JobVersion = staged.JobVersion,
                OperationKey = staged.OperationKey,
                RequestSchemaId = string.IsNullOrEmpty(staged.RequestSchemaId) ? null : staged.RequestSchemaId,
                EffectScope = effectScope,
                ParsedEffectId = effectId,
                HydratePriorMemos = false,
                AdmissionDeadlineUtc = AuthoredDeadlineOf(deploymentId, staged),
                Input = UnwrapOrSerializeJsonElement(staged.Request),
                ContinuationContext = new StepContinuationContextV1
                {
                    WorkflowName = wfName,
                    WorkflowVersion = wfVer,
                    Scope = scope,
                    DeploymentId = deploymentId,
                    GraphDigest = graphDigest,
                    CurrentNode = this.NextNode!,
                    ExpectedRunRevision = revision,
                    CurrentState = this.continuation.NextState,
                    LoopIterations = this.snappedLoops,
                },
            };
        }

        private static DispatchedGrantPayload Hydrate(DispatchedGrantPayload compact, WorkflowKernel.Run run, string effectScope) =>
            compact with
            {
                GraphDigest = run.GraphDigest,
                EffectScope = effectScope,
                WorkflowScope = run.Scope,
                WorkflowVersion = run.WorkflowVersion,
                Generation = run.Generation,
            };

        private DispatchedGrantPayload CompactPayload(WorkflowKernel.Run run, int revision, Guid invocationId, string effectScope)
        {
            var (wfName, wfVer, scope, deploymentId, graphDigest, gen) = run;
            var staged = this.continuation.NextDispatch!;
            var continuationContext = new StepContinuationContextV1
            {
                WorkflowName = wfName,
                WorkflowVersion = wfVer,
                Scope = scope,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                CurrentNode = this.NextNode!,
                ExpectedRunRevision = revision,
                CurrentState = this.continuation.NextState,
                LoopIterations = this.snappedLoops,
            };

            return CreateCompactGrantPayload(
                kind: "workflow-step",
                deploymentId: deploymentId,
                graphDigest: graphDigest,
                workflowName: wfName,
                workflowVersion: wfVer,
                workflowScope: scope,
                generation: gen,
                jobName: staged.JobName,
                jobVersion: staged.JobVersion,
                operationKey: staged.OperationKey,
                requestSchemaId: staged.RequestSchemaId,
                effectScope: effectScope,
                hydratePriorMemos: false,
                input: UnwrapOrSerializeJsonElement(staged.Request),
                continuationContext: continuationContext,
                invocationId: invocationId,
                intentScope: scope) with
            {
                AdmissionDeadlineUtc = AuthoredDeadlineOf(deploymentId, staged),
            };
        }
    }
}
