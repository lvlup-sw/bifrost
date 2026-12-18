// =============================================================================
// <copyright file="ServerWorkflowRuntime.Kernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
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
        set => this.kernel.AdmitThroughAllocatorOnly = value;
    }

    internal bool QueueDeniedStarts
    {
        get => this.kernel.QueueDeniedStarts;
        set => this.kernel.QueueDeniedStarts = value;
    }

    internal void RegisterKernelPool(
        string pool,
        WorkflowPendingLimits? pendingLimits = null,
        AllocationLimits? allocationLimits = null) =>
        this.kernel.RegisterPool(pool, pendingLimits, allocationLimits);

    private static WorkflowKernel.Run DescribeRun(DispatchedGrantPayload payload) =>
        new(payload.WorkflowName!, payload.EffectiveWorkflowVersion, payload.WorkflowScope!,
            payload.DeploymentId ?? "default", payload.EffectiveGraphDigest, payload.EffectiveGeneration);

    internal static int ServerLowDepthBypassThreshold { get; set; } = 4;

    internal static int ServerRoundCouplingMinimumStarts { get; set; } = 32;

    /// <summary>Keep wire formats, resident payloads and notifications on the server side of the store.</summary>
    private sealed class ServerKernel(ServerWorkflowRuntime runtime) : WorkflowKernel<DispatchedGrantPayload, ServerWorkflowSnapshot>
    {
        private readonly DispatcherKernelWorkerPool workerPool = new(runtime.dispatcher);

        protected override int EffectiveLowDepthBypassThreshold =>
            LaneRoundMinimumStarts == 4 ? ServerLowDepthBypassThreshold : LaneRoundMinimumStarts;

        protected override int EffectiveRoundCouplingMinimumStarts =>
            LaneRoundMinimumStarts == 4 ? ServerRoundCouplingMinimumStarts : LaneRoundMinimumStarts;

        protected override int InProcessStartTargetWaitMicroseconds => 400;

        protected override NpgsqlDataSource DataSource => runtime.dataSource;

        protected override string DefaultPool => runtime.options.DefaultPool;

        protected override TimeSpan StepLeaseDuration => runtime.options.StepLeaseDuration;

        protected override IKernelWorkerPool WorkerPool => this.workerPool;

        protected override WorkflowPendingLimits PendingLimits =>
            this.TryGetRegisteredPoolLimits(this.DefaultPool, out var pending, out _) ? pending : runtime.pendingLimits;

        protected override AllocationLimits AllocationLimits =>
            this.TryGetRegisteredPoolLimits(this.DefaultPool, out _, out var alloc) ? alloc : runtime.allocationLimits;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) =>
            ServerWorkflowRuntime.SerializeCarrierStubPayload(workflowName, workflowVersion);

        protected override void CacheResidentGrantPayload(Guid invocationId, DispatchedGrantPayload payload) =>
            runtime.CacheResidentGrantPayload(invocationId, payload);

        protected override void EvictResidentGrantPayload(Guid invocationId) =>
            runtime.TryTakeResidentGrantPayload(invocationId, out _);

        protected override void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started)
        {
            runtime.RememberStartedWorkflowRun(tenant, workflowName, workflowVersion, scope);
        }

        protected override void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope) =>
            runtime.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);

        protected override ValueTask<ServerWorkflowSnapshot?> QueryWorkflowStateAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            runtime.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

        protected override ValueTask<ServerWorkflowSnapshot?> DrainBufferedSignalsAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            runtime.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

        protected override DispatchedGrantPayload? TryHydrateQueuedStepPayload(RecoveredStep step) =>
            runtime.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: false);

        protected override void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
        {
            _ = pool;
            runtime.ArmLocalWakeTimer(wakeAtUtc, notifyPeers: true);
        }

        protected override async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync()
        {
            if (runtime.directClaimSession is { } session)
            {
                return (await session.RentWorkflowBatchConnectionAsync(), true);
            }

            var conn = await runtime.dataSource.OpenConnectionAsync(CancellationToken.None);
            return (conn, false);
        }

        protected override async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted)
        {
            if (rented && runtime.directClaimSession is { } session)
            {
                await session.ReturnWorkflowBatchConnectionAsync(connection, faulted);
                return;
            }

            await connection.DisposeAsync();
        }
    }

    private sealed class ServerTransition : ServerKernel.Transition
    {
        private readonly ServerWorkflowRuntime runtime;
        private readonly SpeculativeContinuationV1 continuation;
        private readonly ValidatedStateEnvelope validatedState;
        private readonly ServerWorkflowRunStatus resolvedStatus;
        private readonly IReadOnlyDictionary<string, int> snappedLoops;
        private readonly TimeSpan? sleepDuration;
        private readonly DateTimeOffset? resolvedWakeAtUtc;
        private readonly Guid? preparedSleepCursorId;
        private string? cachedStateJson;
        private string? cachedLoopsJson;
        private string? cachedStagedJson;

        public ServerTransition(
            ServerWorkflowRuntime runtime,
            SpeculativeContinuationV1 continuation,
            ValidatedStateEnvelope validatedState)
        {
            this.runtime = runtime;
            this.continuation = continuation;
            this.validatedState = validatedState;
            this.resolvedStatus = DetermineStatusFromContinuation(continuation);
            this.snappedLoops = SnapshotLoopIterations(continuation.LoopIterations);
            if (continuation.NextDispatch is null &&
                !string.IsNullOrWhiteSpace(continuation.NextNode) &&
                continuation.SleepDurationMs is { } sleepMs)
            {
                DateTimeOffset now = runtime.clock.GetUtcNow();
                TimeSpan dur = TimeSpan.FromMilliseconds(Math.Max(0, sleepMs));
                this.sleepDuration = dur;
                this.resolvedWakeAtUtc = dur < DateTimeOffset.MaxValue - now ? now + dur : DateTimeOffset.MaxValue;
                this.preparedSleepCursorId = Guid.CreateVersion7();
            }
        }

        internal override int ExpectedRunRevision => this.continuation.ExpectedRunRevision;

        internal override string? NextNode => this.continuation.NextNode;

        internal override bool HasDispatch => this.continuation.NextDispatch is not null;

        internal override bool CanDirect => this.continuation.NextDispatch is { } staged && string.IsNullOrEmpty(staged.FairnessKey);

        internal override string? DeadlineUtc => this.continuation.NextDispatch?.DeadlineUtc;

        internal override DateTimeOffset? WakeAtUtc => this.resolvedWakeAtUtc;

        internal override Guid? PreparedInvocationId => this.preparedSleepCursorId;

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

        internal override string StagedJson => this.cachedStagedJson ??= this.continuation.NextDispatch is { } staged
            ? SerializeStoredStagedDispatch(staged)
            : (this.resolvedWakeAtUtc is { } wakeAt && this.preparedSleepCursorId is { } scid
                ? SerializeStoredSleepTicket(scid, wakeAt, this.sleepDuration ?? TimeSpan.Zero)
                : string.Empty);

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
            Guid invocationId = Guid.CreateVersion7();
            DateTimeOffset deadline = DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
                ? parsedDeadline
                : DateTimeOffset.UtcNow.AddHours(1);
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
                Pool: this.runtime.options.DefaultPool,
                OperationKey: operationKey,
                Payload: JsonSerializer.Serialize(compact, WireOptions),
                Deadline: deadline)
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
                intentScope: scope);
        }
    }
}
