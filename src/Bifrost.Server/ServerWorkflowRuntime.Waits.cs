// =============================================================================
// <copyright file="ServerWorkflowRuntime.Waits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// The waits of the server host. Each wait commits through the three operations of the kernel protocol (DR-7).
/// </summary>
/// <remarks>
/// <para>
/// A run enters a wait through <c>register_wait_v1</c>: the <c>Waiting</c> status, the visit and the timer are one
/// commit (defect B-4). An approval, a signal and a timer leave a wait through <c>apply_wait_inputs_v1</c>: the input
/// and the successor of the run are one commit (defect B-5). The server holds no lock while a worker evaluates a
/// legacy graph. It reads a snapshot, asks the worker, and sends the answer as a proposal with the revision that it
/// read. A proposal for another revision writes nothing.
/// </para>
/// <para>
/// A worker graph that the server holds no node table for cannot name the signal of a wait. The server opens such a
/// wait with the signal name <see cref="UntypedSignalWaitName"/>. A signal for that run is stored with its own name.
/// The server then offers each stored signal to the worker, oldest first. When the worker accepts one, the server
/// registers the wait again with the name of that signal and applies the signal. Each of the two commits is a
/// correct state, and the second visit has a run-ready wake, so a host that stops between them loses nothing.
/// </para>
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>The signal name of a wait that the server cannot name, because it holds no node table for the graph.</summary>
    internal const string UntypedSignalWaitName = "bifrost.server.untyped-wait";

    private const int WaitRaceLimit = 8;

    private const int ApprovalEvaluationLimit = 3;

    /// <summary>
    /// How many times a decision is sent again to a run that another transaction holds. A busy run is not a lost race:
    /// the holder commits in milliseconds, so the decision waits with a short pause that doubles to 8 ms, for about two
    /// seconds at most, and then reads what the holder stored.
    /// </summary>
    private const int ApprovalBusyLimit = 256;

    private static readonly TimeSpan LongestWaitDelay = TimeSpan.FromDays(36_500);

    private readonly ConcurrentDictionary<Guid, byte> workReleasedByWaitRegistration = new();

    /// <summary>
    /// Gets or sets a probe that runs immediately before each legacy evaluation of a wait input. A test uses it to
    /// see that the server holds no lock at that point.
    /// </summary>
    internal Func<ServerWaitEvaluation, CancellationToken, ValueTask>? BeforeWaitEvaluationProbe { get; set; }

    private static bool IsWaitContinuation(SpeculativeContinuationV1 continuation) =>
        continuation.NextDispatch is null && !string.IsNullOrWhiteSpace(continuation.NextNode);

    private static WorkflowKernel.RunKey KeyOf(string tenant, string workflowName, int workflowVersion, string scope) =>
        WorkflowKernel.RunKey.From(tenant, workflowName, workflowVersion, scope);

    private static T Refuse<T>(string reason) => throw new InvalidOperationException(reason);

    private WorkflowKernel.WaitInputBatchOptions WaitInputOptions(bool waitForLock = false) =>
        new()
        {
            Pool = this.options.DefaultPool,
            PendingLimits = this.pendingLimits,
            AllocationLimits = this.allocationLimits,
            WaitForLock = waitForLock,
        };

    private CancellationToken RuntimeStopToken()
    {
        lock (this.wakeTimerGate)
        {
            return this.timersDisposed ? new CancellationToken(canceled: true) : this.timerStopCts.Token;
        }
    }

    private static TimeSpan? SleepDelayFromMs(int? sleepDurationMs) =>
        sleepDurationMs is { } ms ? TimeSpan.FromMilliseconds(Math.Max(0, ms)) : null;

    /// <summary>
    /// Describes the wait at <paramref name="nodeKey"/>: a sleep when the planner or worker gave a duration, an approval or a
    /// named signal wait when the node table of the graph says so, and the unnamed signal wait in each other case.
    /// </summary>
    private static WorkflowKernel.WaitTarget DescribeWait(RegisteredWorkflowBinding? binding, string nodeKey, TimeSpan? sleepDelay)
    {
        var visit = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        if (sleepDelay is { } delay)
        {
            return WorkflowKernel.WaitTarget.Sleep(visit, WorkflowKernel.WaitDeadline.After(ClampDelay(delay)));
        }

        if (binding?.Table is { } table && table.Nodes.TryGetValue(nodeKey, out var node))
        {
            WorkflowKernel.WaitDeadline? timeout = node.Timeout is { } authored ? WorkflowKernel.WaitDeadline.After(ClampDelay(authored)) : null;
            if (node.Kind == NodeKind.Sleep)
            {
                return WorkflowKernel.WaitTarget.Sleep(visit, timeout ?? WorkflowKernel.WaitDeadline.After(TimeSpan.Zero));
            }

            WorkflowKernel.WakeToken? token = timeout is null ? null : WorkflowKernel.WakeToken.From(Guid.CreateVersion7());
            if (node.Kind == NodeKind.Approval)
            {
                return WorkflowKernel.WaitTarget.Approval(visit, token, node.ApprovalGrant, prompt: null, timeout);
            }

            if (node.Kind == NodeKind.Signal && node.Signal is { } signal)
            {
                return WorkflowKernel.WaitTarget.Signal(visit, signal.SignalName, token, signal.PayloadSchema, timeout);
            }
        }

        return WorkflowKernel.WaitTarget.Signal(visit, UntypedSignalWaitName, wakeToken: null);
    }

    /// <summary>Describes a wait of a run. It reads the node table of the pinned deployment only when the wait is not a sleep.</summary>
    /// <remarks>A run of a published program takes the node table of its pinned program, with no read when the host holds it.</remarks>
    private async ValueTask<WorkflowKernel.WaitTarget> DescribeWaitAsync(
        string tenant,
        WorkflowKernel.Run run,
        string nodeKey,
        TimeSpan? sleepDelay,
        CancellationToken cancellationToken)
    {
        if (sleepDelay is not null)
        {
            return DescribeWait(null, nodeKey, sleepDelay);
        }

        if (await this.ResolveProgramAsync(tenant, run.DeploymentId, run.GraphDigest, cancellationToken) is { } program)
        {
            return DescribeWait(new RegisteredWorkflowBinding(run.DeploymentId, run.GraphDigest, program.Table(run.WorkflowName, run.WorkflowVersion)), nodeKey, null);
        }

        return DescribeWait(
            await this.ReadWorkflowBindingAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.DeploymentId, cancellationToken),
            nodeKey,
            sleepDelay);
    }

    private static TimeSpan ClampDelay(TimeSpan delay) =>
        delay < TimeSpan.Zero ? TimeSpan.Zero : delay > LongestWaitDelay ? LongestWaitDelay : delay;

    /// <summary>
    /// Commits a wait with its visit and its timer in one exchange. With <paramref name="claim"/> the run leaves a
    /// step, and the function releases the pool place of that step in the same commit.
    /// </summary>
    /// <returns>True when the wait is committed. False when the claim or the revision is not current.</returns>
    private async ValueTask<bool> EnterWaitAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        WorkflowKernel.StepLeaseClaim? claim,
        CancellationToken cancellationToken,
        ServerTransition? planned = null)
    {
        var transition = planned ?? this.ValidatedTransition(continuation);
        var wait = await this.DescribeWaitAsync(tenant, run, continuation.NextNode!, transition.SleepDelay, cancellationToken);
        var result = await this.kernel.RegisterWaitAsync(
            new WorkflowKernel.WaitRegistration
            {
                Run = KeyOf(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = WorkflowKernel.RunRevision.From(expectedRevision),
                Claim = claim,
                Wait = wait,
                Node = continuation.NextNode!,
                StateJson = transition.StateJson,
                LoopsJson = transition.LoopsJson,
                Pool = transition.WaitPool ?? this.options.DefaultPool,
            },
            cancellationToken);
        var (registered, signalStored) = result.Match(
            applied: static wait => (true, wait.BufferedSignal is not null),
            stale: static _ => (false, false),
            busy: static _ => (false, false),
            notFound: static _ => (false, false),
            superseded: static _ => (false, false),
            terminal: static _ => (false, false),
            invalid: static invalid => Refuse<(bool, bool)>(invalid.Reason));
        if (!registered)
        {
            return false;
        }

        if (claim is { } released)
        {
            this.workReleasedByWaitRegistration[released.Work.Value] = 0;
        }

        if (signalStored || IsUntypedSignalWait(wait))
        {
            await this.OfferStoredSignalsAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);
        }

        return true;
    }

    /// <summary>
    /// Tells if a wait is the unnamed signal wait. The function cannot tell this host that a stored signal is ready for
    /// such a wait, so the host reads the stored signals when a run enters it.
    /// </summary>
    private static bool IsUntypedSignalWait(WorkflowKernel.WaitTarget? wait) =>
        wait is { Kind: WorkflowKernel.WaitKindSignal } && string.Equals(wait.SignalName, UntypedSignalWaitName, StringComparison.Ordinal);

    /// <summary>
    /// Calls <c>register_wait_v1</c> inside the transaction of a start or of an operator verb, for a run that holds no
    /// lease. The run row and the wait then commit together with the other writes of that transaction.
    /// </summary>
    /// <returns>The deadline of the new visit, or null.</returns>
    private async ValueTask<DateTimeOffset?> RegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        int revision,
        WorkflowKernel.WaitTarget wait,
        string nodeKey,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(WorkflowKernel.RegisterWaitCallSql, transaction.Connection, transaction);
        AddWaitScalar(cmd, NpgsqlDbType.Text, string.Empty);
        AddWaitScalar(cmd, NpgsqlDbType.Text, tenant);
        AddWaitScalar(cmd, NpgsqlDbType.Text, workflowName);
        AddWaitScalar(cmd, NpgsqlDbType.Integer, workflowVersion);
        AddWaitScalar(cmd, NpgsqlDbType.Text, scope);
        AddWaitScalar(cmd, NpgsqlDbType.Bigint, generation);
        AddWaitScalar(cmd, NpgsqlDbType.Integer, revision);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);
        AddWaitScalar(cmd, NpgsqlDbType.Smallint, wait.Kind);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, wait.Visit.Value);
        AddWaitScalar(cmd, NpgsqlDbType.Text, nodeKey);
        AddWaitScalar(cmd, NpgsqlDbType.Text, stateJson);
        AddWaitScalar(cmd, NpgsqlDbType.Text, loopsJson);
        AddWaitScalar(cmd, NpgsqlDbType.Text, string.Empty);
        AddWaitScalar(cmd, NpgsqlDbType.Text, this.options.DefaultPool);
        AddWaitScalar(cmd, NpgsqlDbType.Interval, wait.Deadline?.Delay);
        AddWaitScalar(cmd, NpgsqlDbType.TimestampTz, wait.Deadline?.Instant?.ToUniversalTime());
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, wait.WakeToken?.Value);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.SignalName);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.PayloadSchema);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.RequiredGrant);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.Prompt);
        AddWaitScalar(cmd, NpgsqlDbType.Boolean, true);
        AddWaitScalar(cmd, NpgsqlDbType.Boolean, true);
        new WorkflowKernel.KernelSideArrays().AddTo(cmd);
        AddWaitScalar(cmd, NpgsqlDbType.Text, null);
        AddWaitScalar(cmd, NpgsqlDbType.Bigint, null);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.GetInt16(0) != (short)WorkflowKernel.WaitInputCode.Applied)
        {
            throw new WorkflowOperatorConflictException(
                $"The wait of workflow run '{workflowName}@{workflowVersion}/{scope}' at node '{nodeKey}' was not registered, because the run moved.");
        }

        return await reader.IsDBNullAsync(3, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
    }

    /// <summary>
    /// Gives a run that an operator verb moved to a new generation its wait, inside the transaction of the verb. With
    /// <paramref name="keepOpenVisit"/> the open visit of the node keeps its id and its deadline and moves to the new
    /// generation and revision, so an approval stays decidable and its deadline still fires. With no open visit, or
    /// without the flag, the visits of the old generation close and the wait is registered again.
    /// </summary>
    /// <returns>The deadline of the visit, or null.</returns>
    private async ValueTask<DateTimeOffset?> RebindOrRegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        long priorGeneration,
        long newGeneration,
        int newRevision,
        string nodeKey,
        bool keepOpenVisit,
        WorkflowKernel.WaitTarget freshWait,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        if (keepOpenVisit)
        {
            long rebound;
            DateTimeOffset? due;
            await using (var rebind = new NpgsqlCommand(
                """
                WITH approvals AS (
                    UPDATE bifrost_server.workflow_approval SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), signals AS (
                    UPDATE bifrost_server.workflow_signal_cursor SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), timers AS (
                    UPDATE bifrost_server.workflow_timer SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING due_at AS due
                ), visits AS (
                    SELECT due FROM approvals UNION ALL SELECT due FROM signals UNION ALL SELECT due FROM timers
                )
                SELECT count(*), min(due) FROM visits
                """,
                transaction.Connection,
                transaction))
            {
                rebind.Parameters.AddWithValue(tenant);
                rebind.Parameters.AddWithValue(workflowName);
                rebind.Parameters.AddWithValue(workflowVersion);
                rebind.Parameters.AddWithValue(scope);
                rebind.Parameters.AddWithValue(priorGeneration);
                rebind.Parameters.AddWithValue(nodeKey);
                rebind.Parameters.AddWithValue(newGeneration);
                rebind.Parameters.AddWithValue(newRevision);
                await using var reader = await rebind.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                rebound = reader.GetInt64(0);
                due = await reader.IsDBNullAsync(1, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

            if (rebound > 0)
            {
                await using var sync = new NpgsqlCommand(
                    "SELECT bifrost_server.sync_wait_queue_v1($1, $2, $3, $4, $5, $6, $7, clock_timestamp())",
                    transaction.Connection,
                    transaction);
                sync.Parameters.AddWithValue(runId);
                sync.Parameters.AddWithValue(tenant);
                sync.Parameters.AddWithValue(workflowName);
                sync.Parameters.AddWithValue(workflowVersion);
                sync.Parameters.AddWithValue(scope);
                sync.Parameters.AddWithValue(newGeneration);
                sync.Parameters.AddWithValue(newRevision);
                await sync.ExecuteNonQueryAsync(cancellationToken);
                return due;
            }
        }

        await using (var close = new NpgsqlCommand(
            "SELECT bifrost_server.close_visits_v1($1, $2, $3, $4, $5, clock_timestamp())",
            transaction.Connection,
            transaction))
        {
            close.Parameters.AddWithValue(tenant);
            close.Parameters.AddWithValue(workflowName);
            close.Parameters.AddWithValue(workflowVersion);
            close.Parameters.AddWithValue(scope);
            close.Parameters.AddWithValue(priorGeneration);
            await close.ExecuteNonQueryAsync(cancellationToken);
        }

        return await this.RegisterWaitInTransactionAsync(
            transaction, tenant, workflowName, workflowVersion, scope, newGeneration, newRevision, freshWait, nodeKey, stateJson, loopsJson, cancellationToken);
    }

    private static void AddWaitScalar(NpgsqlCommand cmd, NpgsqlDbType type, object? value) =>
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });

    /// <summary>
    /// Makes the proposal for a wait input. A run of a published program is planned in process with the shared planner,
    /// and its signal payload is admitted against the pinned schema first (DR-5, DR-12). A legacy graph asks its worker.
    /// No transaction of this host is open during the call, so the run row, the visit row and the signal rows are not locked.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run.</param>
    /// <param name="revision">The revision of the snapshot.</param>
    /// <param name="nodeKey">The node of the wait.</param>
    /// <param name="stateJson">The stored state envelope.</param>
    /// <param name="loopsJson">The stored loop counters.</param>
    /// <param name="kind">The kind of the input.</param>
    /// <param name="arguments">The arguments of the input, as a worker reads them.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <param name="inputIdentity">The identity of the input, such as the delivery id of a signal, or null.</param>
    /// <returns>The proposal, or null with a flag that tells if the input is refused for good.</returns>
    private async ValueTask<(ServerTransition? Transition, bool Refused)> EvaluateWaitInputAsync(
        string tenant,
        WorkflowKernel.Run run,
        int revision,
        string? nodeKey,
        string stateJson,
        string? loopsJson,
        BindingEvaluateKindV1 kind,
        object[] arguments,
        CancellationToken cancellationToken,
        string? inputIdentity = null)
    {
        var state = DeserializeStoredStateEnvelope(stateJson);
        if (state is null)
        {
            return (null, false);
        }

        if (ServerProgramPlanner.IsProgramDeployment(run.DeploymentId))
        {
            return await this.EvaluatePortableWaitInputAsync(tenant, run, revision, nodeKey, state, loopsJson, kind, arguments, inputIdentity, cancellationToken);
        }

        if (this.BeforeWaitEvaluationProbe is { } probe)
        {
            await probe(new ServerWaitEvaluation(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, kind), cancellationToken);
        }

        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(string.IsNullOrEmpty(loopsJson) ? "{}" : loopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var evaluated = await this.remoteBindings.EvaluateItemAsync(
            tenant,
            run.DeploymentId,
            run.GraphDigest,
            new BindingEvaluateItemV1
            {
                ItemId = Guid.CreateVersion7().ToString("N"),
                EvaluateKind = kind,
                WorkflowName = run.WorkflowName,
                WorkflowVersion = run.WorkflowVersion,
                CurrentNode = nodeKey,
                ExpectedRunRevision = revision,
                CurrentState = state,
                Arguments = arguments,
                LoopIterations = loops,
                EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
            },
            cancellationToken);
        if (evaluated.Succeeded && evaluated.Continuation is { } continuation && this.TryPrepareStateEnvelope(continuation.NextState, out var validated, out _))
        {
            return (new ServerTransition(this, continuation, validated), false);
        }

        return (null, evaluated.ErrorCode is "InvalidSignal" or "RejectedSignal");
    }

    /// <summary>
    /// Makes the wait proposal for a decided transition. For a dispatch it reserves a place of this host when the pool
    /// can take the step directly, so the function can grant the lease in the commit of the input. A transition that ends
    /// the run in failure or goes to review commits that end with its evidence.
    /// </summary>
    private async ValueTask<DecidedSuccessor> DecideSuccessorAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        ServerTransition transition,
        CancellationToken cancellationToken)
    {
        var continuation = transition.Continuation;
        var decided = new DecidedSuccessor(tenant, run, expectedRevision, continuation, transition, this.LaneOf(transition.Pool));
        WorkflowKernel.WaitSuccessor successor;
        if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
        {
            var lane = decided.Lane;
            bool kernelQueueCompatible = lane.AllocationLimits.RelaxedPriority is null && lane.AllocationLimits.FairnessKey is null;
            decided.CanUseKernelQueue = transition.CanDirect && !this.AdmitThroughAllocatorOnly && kernelQueueCompatible &&
                !IsStagedDeadlinePassed(continuation.NextDispatch!, this.clock.GetUtcNow());
            if (decided.CanUseKernelQueue && lane.Dispatcher.AvailableDirectSlots > 0)
            {
                decided.Reserved = lane.Dispatcher.TryReserveDirectSlots(1, out object? token);
                decided.ReservedToken = token;
            }

            bool allowDirect = decided.CanUseKernelQueue && (decided.Reserved > 0 || lane.Dispatcher.AvailableDirectSlots < 0);
            successor = WorkflowKernel.WaitSuccessor.Dispatch(
                dispatchNode,
                WorkflowKernel.InvocationId.From(decided.InvocationId),
                allowDirect
                    ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(decided.WorkId), WorkflowKernel.LeaseId.From(decided.LeaseId))
                    : null,
                decided.EffectScope,
                transition.StagedJson,
                pool: ReferenceEquals(lane, this.defaultLane) ? null : lane.Name,
                queueInKernel: decided.CanUseKernelQueue);
        }
        else if (transition.NextNode is { } waitNode)
        {
            decided.NextWait = await this.DescribeWaitAsync(tenant, run, waitNode, transition.SleepDelay, cancellationToken);
            successor = WorkflowKernel.WaitSuccessor.WaitAt(waitNode, decided.NextWait);
        }
        else
        {
            successor = transition.RunStatus switch
            {
                ServerWorkflowRunStatus.ReviewRequired when transition.Failure is { } failure => WorkflowKernel.WaitSuccessor.Review(failure),
                ServerWorkflowRunStatus.Failed => WorkflowKernel.WaitSuccessor.Finish(WorkflowKernel.RunEnd.Failed),
                ServerWorkflowRunStatus.Cancelled => WorkflowKernel.WaitSuccessor.Finish(WorkflowKernel.RunEnd.Cancelled),
                _ => WorkflowKernel.WaitSuccessor.FinishSucceeded(),
            };
        }

        decided.Proposal = new WorkflowKernel.WaitProposal(WorkflowKernel.RunRevision.From(expectedRevision), successor, transition.StateJson)
        {
            LoopsJson = transition.LoopsJson,
        };
        return decided;
    }

    /// <summary>
    /// Finishes one decision after the call of the function. For an applied input it starts the granted step, hands a
    /// step to the allocator when the pool takes no kernel queue row, or tells the waiters of a finished run. In each
    /// case it gives back a reserved place that the function did not use.
    /// </summary>
    /// <returns>True when the run now waits for a signal that can be stored already, so the caller must offer the stored signals.</returns>
    private async ValueTask<bool> CompleteDecisionAsync(
        DecidedSuccessor decided,
        WorkflowKernel.WaitApplied? applied,
        CancellationToken cancellationToken)
    {
        bool usedReservedPlace = false;
        try
        {
            if (applied is null)
            {
                return false;
            }

            var run = decided.Run;
            var transition = decided.Transition;
            if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
            {
                if (applied.Lease is { } granted)
                {
                    var payload = transition.CreatePayload(run, decided.ExpectedRevision + 1, decided.InvocationId, decided.EffectId, decided.EffectScope);
                    var lease = new AllocationLease(
                        decided.WorkId,
                        decided.LeaseId,
                        granted.ExpiresAt,
                        SerializeCarrierStubPayload(run.WorkflowName, run.WorkflowVersion));
                    var grant = new AllocatedWorkGrant(decided.Tenant, decided.InvocationId, decided.WorkId, granted.TakenAt, lease)
                    {
                        ResidentPayload = payload,
                        KernelLease = true,
                    };
                    if (decided.Reserved > 0 && decided.ReservedToken is { } token)
                    {
                        usedReservedPlace = true;
                        _ = decided.Lane.Dispatcher.TryDispatchReservedDirectGrant(token, grant);
                    }
                    else
                    {
                        this.StartRecoveredGrantTask(decided.LeaseId, grant, decided.LeaseId, this.RuntimeStopToken(), decided.Lane);
                    }
                }
                else if (!decided.CanUseKernelQueue)
                {
                    await this.EnqueueWorkflowDispatchAsync(
                        decided.Tenant,
                        run.WorkflowName,
                        run.WorkflowVersion,
                        run.Scope,
                        run.DeploymentId,
                        run.GraphDigest,
                        run.Generation,
                        decided.ExpectedRevision + 1,
                        dispatchNode,
                        decided.EffectScope,
                        decided.Continuation.NextState,
                        decided.Continuation.LoopIterations,
                        decided.Continuation.NextDispatch!,
                        cancellationToken,
                        pool: decided.Lane.Name);
                }
                else
                {
                    decided.Lane.Kernel.RecordQueuedWaiterAdded();
                    this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, decided.Lane.Name);
                }

                return false;
            }

            if (transition.IsSettled)
            {
                this.PulseAttachWaiters(decided.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
                return false;
            }

            return applied.BufferedSignal is not null || IsUntypedSignalWait(decided.NextWait);
        }
        finally
        {
            if (decided.Reserved > 0 && !usedReservedPlace && decided.ReservedToken is { } unused)
            {
                decided.Lane.Dispatcher.ReleaseReservedDirectSlots(unused, decided.Reserved);
            }
        }
    }

    /// <summary>
    /// Applies one wait input with the continuation that the worker returned for the revision that the host read.
    /// The input and the successor of the run are one commit.
    /// </summary>
    /// <returns>The result of the function, and a flag that tells if the run now waits for a signal.</returns>
    private async ValueTask<(WorkflowKernel.WaitInputResult Result, bool NextWaitsForSignal)> ApplyDecidedInputAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.WaitInput input,
        ServerTransition continuation,
        CancellationToken cancellationToken)
    {
        var decided = await this.DecideSuccessorAsync(tenant, run, expectedRevision, continuation, cancellationToken);
        WorkflowKernel.WaitInputResult? result = null;
        bool nextWaitsForSignal;
        try
        {
            for (int attempt = 0; attempt < WaitRaceLimit; attempt++)
            {
                result = (await this.kernel.ApplyWaitInputsAsync([input.WithProposal(decided.Proposal)], decided.Lane.WaitInputOptions(), cancellationToken))[0];
                if (result.Code != WorkflowKernel.WaitInputCode.Busy)
                {
                    break;
                }

                await Task.Yield();
            }
        }
        finally
        {
            nextWaitsForSignal = await this.CompleteDecisionAsync(decided, result is null ? null : AppliedOrNull(result), cancellationToken);
        }

        return (result!, nextWaitsForSignal);
    }

    private static WorkflowKernel.WaitApplied? AppliedOrNull(WorkflowKernel.WaitInputResult result) =>
        result.Match<WorkflowKernel.WaitApplied?>(
            applied: static applied => applied,
            duplicate: static _ => null,
            decidedNotAdvanced: static _ => null,
            buffered: static _ => null,
            waitingForDecision: static _ => null,
            stale: static _ => null,
            busy: static _ => null,
            conflict: static _ => null,
            forbidden: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            expired: static _ => null,
            notDue: static _ => null,
            invalid: static _ => null);

    /// <summary>
    /// Delivers one signal through the kernel. The signal is acknowledged only after the function stored it or applied
    /// it. For a run that waits for this signal the worker decides between the two exchanges, with no lock held.
    /// </summary>
    private async ValueTask<ServerWorkflowSnapshot> DeliverServerSignalAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowSignalRequest signal,
        long? requiredAwakeableGeneration,
        CancellationToken cancellationToken)
    {
        string payloadText = ToJsonElement(signal.Payload).GetRawText();
        var key = KeyOf(tenant, workflowName, workflowVersion, scope);
        var delivery = WorkflowKernel.SignalDeliveryId.From(signal.DeduplicationId);
        var input = WorkflowKernel.WaitInput.Signal(
            key,
            delivery,
            signal.SignalName,
            payloadText,
            WorkflowKernel.SignalFingerprint.From(ComputePayloadSha256Hex(payloadText)),
            expectedGeneration: requiredAwakeableGeneration is { } fenced ? WorkflowKernel.RunGeneration.From(fenced) : null);

        DecidedSuccessor? last = null;
        WorkflowKernel.WaitInputResult? delivered = null;
        bool notTaken = false;
        bool refusedForGood = false;
        bool offer = false;
        string? refusedAtDelivery = null;
        try
        {
            try
            {
                delivered = await this.kernel.DeliverSignalAsync(
                    input,
                    async (snapshot, token) =>
                    {
                        if (last is not null)
                        {
                            _ = await this.CompleteDecisionAsync(last, null, token);
                            last = null;
                        }

                        var run = new WorkflowKernel.Run(workflowName, workflowVersion, scope, snapshot.DeploymentId, snapshot.GraphDigest, snapshot.Generation.Value);
                        var (continuation, refused) = await this.EvaluateWaitInputAsync(
                            tenant,
                            run,
                            snapshot.Revision.Value,
                            snapshot.Node,
                            snapshot.StateJson ?? "{}",
                            snapshot.LoopsJson,
                            BindingEvaluateKindV1.SignalDelivered,
                            [SignalArgument(signal.SignalName, payloadText)],
                            token,
                            signal.DeduplicationId);
                        if (continuation is null)
                        {
                            notTaken = true;
                            refusedForGood = refused;
                            refusedAtDelivery = refused && ServerProgramPlanner.IsProgramDeployment(snapshot.DeploymentId)
                                ? $"The signal payload does not fit the schema that the program of '{workflowName}@{workflowVersion}/{scope}' pins, and nothing was stored."
                                : null;
                            throw new InvalidOperationException("The worker did not take the signal.");
                        }

                        last = await this.DecideSuccessorAsync(tenant, run, snapshot.Revision.Value, continuation, token);
                        return last.Proposal;
                    },
                    this.WaitInputOptions(),
                    cancellationToken,
                    proposalOptions: () => last?.Lane.WaitInputOptions());
            }
            catch (InvalidOperationException) when (notTaken)
            {
                if (refusedAtDelivery is not null)
                {
                    throw new InvalidOperationException(refusedAtDelivery);
                }

                delivered = (await this.kernel.ApplyWaitInputsAsync([input.StoreRequest()], this.WaitInputOptions(waitForLock: true), cancellationToken))[0];
            }
        }
        finally
        {
            if (last is not null)
            {
                offer = await this.CompleteDecisionAsync(
                    last,
                    delivered is null ? null : AppliedOrNull(delivered),
                    delivered is null ? CancellationToken.None : cancellationToken);
            }
        }

        var result = delivered!;

        var facts = result.Facts;
        bool stored = result.Match(
            applied: static _ => false,
            duplicate: static _ => false,
            decidedNotAdvanced: static _ => false,
            buffered: static _ => true,
            waitingForDecision: static _ => Refuse<bool>("The signal was not stored. Send it again."),
            stale: static _ => Refuse<bool>("The signal was not stored. Send it again."),
            busy: static _ => Refuse<bool>("The workflow run is busy and the signal was not stored. Send it again."),
            conflict: static _ => Refuse<bool>("The signal delivery identity already exists with a different payload or schema."),
            forbidden: static _ => Refuse<bool>("The signal was refused."),
            notFound: _ => throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist."),
            superseded: _ => Refuse<bool>(
                $"Awakeable generation {requiredAwakeableGeneration} was superseded by generation {facts.Generation?.Value} on '{scope}'."),
            terminal: _ => Refuse<bool>($"Workflow run '{workflowName}@{workflowVersion}/{scope}' is already terminal."),
            expired: static _ => Refuse<bool>("The signal was not stored. Send it again."),
            notDue: static _ => Refuse<bool>("The signal was not stored. Send it again."),
            invalid: static invalid => Refuse<bool>(invalid.Reason));
        if (stored && refusedForGood)
        {
            _ = await this.kernel.ApplyWaitInputsAsync(
                [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
        }
        else if (stored || offer)
        {
            var offered = await this.OfferBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
            if (offered is not null)
            {
                return offered;
            }
        }

        return await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
            ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");
    }

    private static JsonElement SignalArgument(string signalName, string payloadJson)
    {
        using var payload = JsonDocument.Parse(payloadJson);
        return JsonSerializer.SerializeToElement(new { signalName, payload = payload.RootElement.Clone() }, WireOptions);
    }

    /// <summary>
    /// Offers the stored signals of a waiting run to the worker, oldest first, until the run leaves its signal wait or
    /// no stored signal is taken. One run is offered by one caller of this host at a time.
    /// </summary>
    /// <returns>The newest snapshot of the run, or null when the run does not exist.</returns>
    private async ValueTask<ServerWorkflowSnapshot?> OfferBufferedSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await this.OfferStoredSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        return await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    /// <summary>Offers the stored signals of a run, as <see cref="OfferBufferedSignalsAsync"/> does, and reads no snapshot.</summary>
    private async ValueTask OfferStoredSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        SemaphoreSlim gate = this.signalDrainLocks[(HashCode.Combine(tenant, workflowName, workflowVersion, scope) & 0x7FFFFFFF) & 63];
        await gate.WaitAsync(cancellationToken);
        try
        {
            await this.OfferBufferedSignalsCoreAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        }
        finally
        {
            gate.Release();
        }
    }

    private async ValueTask OfferBufferedSignalsCoreAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(tenant, workflowName, workflowVersion, scope);
        var tried = new HashSet<string>(StringComparer.Ordinal);
        int observedRevision = -1;
        long afterSequence = 0;
        int lostRaces = 0;
        while (lostRaces < WaitRaceLimit)
        {
            var wait = await this.ReadSignalWaitAsync(tenant, workflowName, workflowVersion, scope, afterSequence, cancellationToken);
            if (wait is null)
            {
                return;
            }

            if (wait.Revision != observedRevision)
            {
                if (afterSequence > 0)
                {
                    observedRevision = wait.Revision;
                    tried.Clear();
                    afterSequence = 0;
                    continue;
                }

                observedRevision = wait.Revision;
                tried.Clear();
            }

            StoredSignal? next = null;
            foreach (var candidate in wait.Signals)
            {
                if (!tried.Contains(candidate.DeliveryId))
                {
                    next = candidate;
                    break;
                }
            }

            if (next is null)
            {
                if (wait.Signals.Count == 64)
                {
                    afterSequence = wait.Signals[^1].Sequence;
                    continue;
                }

                return;
            }

            var delivery = WorkflowKernel.SignalDeliveryId.From(next.DeliveryId);
            if (next.AwakeableGeneration is { } fenced && fenced != wait.Generation)
            {
                _ = await this.kernel.ApplyWaitInputsAsync(
                    [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
                continue;
            }

            var run = new WorkflowKernel.Run(workflowName, workflowVersion, scope, wait.DeploymentId, wait.GraphDigest, wait.Generation);
            var (continuation, refused) = await this.EvaluateWaitInputAsync(
                tenant,
                run,
                wait.Revision,
                wait.Node,
                wait.StateJson,
                wait.LoopsJson,
                BindingEvaluateKindV1.SignalDelivered,
                [SignalArgument(next.Name, next.PayloadJson)],
                cancellationToken,
                next.DeliveryId);
            if (continuation is null)
            {
                if (refused)
                {
                    _ = await this.kernel.ApplyWaitInputsAsync(
                        [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
                }
                else
                {
                    tried.Add(next.DeliveryId);
                    afterSequence = next.Sequence;
                }

                continue;
            }

            int revision = wait.Revision;
            if (string.Equals(wait.VisitSignalName, UntypedSignalWaitName, StringComparison.Ordinal))
            {
                var named = await this.kernel.RegisterWaitAsync(
                    new WorkflowKernel.WaitRegistration
                    {
                        Run = key,
                        Generation = WorkflowKernel.RunGeneration.From(wait.Generation),
                        Revision = WorkflowKernel.RunRevision.From(revision),
                        Wait = WorkflowKernel.WaitTarget.Signal(WorkflowKernel.VisitId.From(Guid.CreateVersion7()), next.Name, wakeToken: null),
                        Node = wait.Node,
                        StateJson = wait.StateJson,
                        LoopsJson = wait.LoopsJson,
                        Pool = this.options.DefaultPool,
                    },
                    cancellationToken);
                if (named.Code != WorkflowKernel.WaitInputCode.Applied)
                {
                    lostRaces++;
                    continue;
                }

                revision++;
            }

            var input = WorkflowKernel.WaitInput.Signal(
                key,
                delivery,
                next.Name,
                next.PayloadJson,
                WorkflowKernel.SignalFingerprint.From(string.IsNullOrEmpty(next.PayloadSha256) ? ComputePayloadSha256Hex(next.PayloadJson) : next.PayloadSha256),
                expectedGeneration: next.AwakeableGeneration is { } generation ? WorkflowKernel.RunGeneration.From(generation) : null);
            var (result, _) = await this.ApplyDecidedInputAsync(tenant, run, revision, input, continuation, cancellationToken);
            if (result.Code != WorkflowKernel.WaitInputCode.Applied)
            {
                lostRaces++;
                if (result.Code is WorkflowKernel.WaitInputCode.Conflict or WorkflowKernel.WaitInputCode.Invalid or WorkflowKernel.WaitInputCode.Expired)
                {
                    tried.Add(next.DeliveryId);
                    afterSequence = next.Sequence;
                }
            }
        }
    }

    /// <summary>
    /// Reads, in one statement and with no lock, the signal visit of a waiting run and the stored signals that the
    /// visit can take. A named visit takes the signals of its name. The unnamed visit takes each stored signal.
    /// </summary>
    private async ValueTask<SignalWait?> ReadSignalWaitAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long afterSequence,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.generation, wr.revision, wr.current_node, wr.deployment_id, wr.graph_digest,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                   sc.signal_name,
                   s.deduplication_id, s.signal_name, s.payload::text, COALESCE(s.payload_sha256, ''), s.awakeable_generation, s.signal_sequence
            FROM bifrost_server.workflow_run AS wr
            JOIN LATERAL (
                SELECT c.cursor_id, c.signal_name
                FROM bifrost_server.workflow_signal_cursor AS c
                WHERE c.tenant = wr.tenant AND c.workflow_name = wr.workflow_name AND c.workflow_version = wr.workflow_version
                  AND c.scope = wr.scope AND c.generation = wr.generation AND c.revision = wr.revision AND c.status = 'Pending'
                ORDER BY c.opened_at DESC
                LIMIT 1
            ) AS sc ON TRUE
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            LEFT JOIN LATERAL (
                SELECT g.deduplication_id, g.signal_name, g.payload, g.payload_sha256, g.awakeable_generation, g.signal_sequence
                FROM bifrost_server.workflow_signal AS g
                WHERE g.tenant = wr.tenant AND g.workflow_name = wr.workflow_name AND g.workflow_version = wr.workflow_version
                  AND g.scope = wr.scope AND NOT g.consumed AND g.signal_sequence > $6
                  AND (sc.signal_name = $5 OR g.signal_name = sc.signal_name)
                ORDER BY g.signal_sequence
                LIMIT 64
            ) AS s ON TRUE
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
              AND wr.status = 'Waiting' AND wr.current_node IS NOT NULL
            ORDER BY s.signal_sequence
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(UntypedSignalWaitName);
        cmd.Parameters.AddWithValue(afterSequence);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        SignalWait? wait = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            wait ??= new SignalWait(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.GetString(6),
                reader.GetString(7),
                []);
            if (!await reader.IsDBNullAsync(8, cancellationToken))
            {
                wait.Signals.Add(new StoredSignal(
                    reader.GetString(8),
                    reader.GetString(9),
                    reader.GetString(10),
                    reader.GetString(11),
                    await reader.IsDBNullAsync(12, cancellationToken) ? null : reader.GetInt64(12),
                    reader.GetInt64(13)));
            }
        }

        return wait;
    }

    /// <summary>
    /// Decides a server approval. The first exchange returns the snapshot of the waiting run and stores nothing. The
    /// worker decides with no lock held. The second exchange commits the decision and the successor of the run
    /// together, so no committed approval has a run that did not advance (defect B-5).
    /// </summary>
    private async ValueTask<WorkflowInspectedApproval?> DecideApprovalThroughKernelAsync(
        Guid approvalId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        var visit = await this.ReadApprovalVisitAsync(approvalId, cancellationToken);
        return visit is null
            ? null
            : (await this.DecideVisitThroughKernelAsync(visit, decisionId, actor, approved, grants, cancellationToken)).Approval;
    }

    /// <summary>
    /// Decides an approval for the authenticated tenant of the approval route (DR-12). The route reads the visit once.
    /// A visit of another tenant is not found, so the route does not show that it exists. A decision that the visit
    /// already holds is replayed when it has the same decision id, outcome and actor, and is a conflict otherwise
    /// (U-17). A pending visit is decided through the kernel, as <see cref="DecideServerApprovalAsync"/> does, with
    /// no second read of the visit.
    /// </summary>
    /// <param name="tenant">The tenant of the authenticated caller.</param>
    /// <param name="approvalId">The approval.</param>
    /// <param name="decisionId">The identity of the decision, chosen by the caller.</param>
    /// <param name="actor">The actor of the authenticated caller.</param>
    /// <param name="approved">True to approve, false to reject.</param>
    /// <param name="grants">The grants of the authenticated caller.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome of the decision.</returns>
    internal async ValueTask<ServerApprovalDecision> DecideTenantApprovalAsync(
        string tenant,
        Guid approvalId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentNullException.ThrowIfNull(grants);
        if (approvalId == Guid.Empty || decisionId == Guid.Empty)
        {
            return ServerApprovalDecision.NotFound();
        }

        var visit = await this.ReadApprovalVisitAsync(approvalId, cancellationToken);
        if (visit is null || !string.Equals(visit.Tenant, tenant, StringComparison.Ordinal))
        {
            return ServerApprovalDecision.NotFound();
        }

        string outcome = approved ? nameof(WorkflowKernel.ApprovalOutcome.Approved) : nameof(WorkflowKernel.ApprovalOutcome.Rejected);
        if (visit.SavedDecisionId is { } savedDecision)
        {
            var saved = visit.Saved();
            return savedDecision == decisionId && IsDecision(saved, decisionId, outcome, actor)
                ? ServerApprovalDecision.Replayed(saved)
                : ServerApprovalDecision.Conflict(saved);
        }

        VisitDecision decided;
        try
        {
            decided = await this.DecideVisitThroughKernelAsync(visit, decisionId, actor, approved, grants, cancellationToken);
        }
        catch (UnauthorizedAccessException)
        {
            return ServerApprovalDecision.Forbidden();
        }

        if (decided.Approval is not { } approval || !IsDecision(approval, decisionId, outcome, actor))
        {
            return ServerApprovalDecision.Conflict(decided.Approval);
        }

        return decided.CommittedHere ? ServerApprovalDecision.Committed(approval) : ServerApprovalDecision.Replayed(approval);
    }

    private static bool IsDecision(WorkflowInspectedApproval approval, Guid decisionId, string outcome, string actor) =>
        approval.DecisionId == decisionId
        && string.Equals(approval.Status, outcome, StringComparison.Ordinal)
        && string.Equals(approval.Actor, actor, StringComparison.Ordinal);

    /// <summary>
    /// Decides a visit that the caller has read, as <see cref="DecideApprovalThroughKernelAsync"/> describes. The result
    /// tells whether this call stored the decision. A call that finds the decision already stored, by a request that
    /// raced it, did not: its answer is the first receipt, as a duplicate (U-17).
    /// </summary>
    private async ValueTask<VisitDecision> DecideVisitThroughKernelAsync(
        ApprovalVisit visit,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        Guid approvalId = visit.ApprovalId;
        var key = KeyOf(visit.Tenant, visit.WorkflowName, visit.WorkflowVersion, visit.Scope);
        string[] held = [.. grants];
        var outcome = approved ? WorkflowKernel.ApprovalOutcome.Approved : WorkflowKernel.ApprovalOutcome.Rejected;
        var input = WorkflowKernel.WaitInput.Approval(
            key, WorkflowKernel.VisitId.From(approvalId), WorkflowKernel.DecisionId.From(decisionId), outcome, actor, expectedGeneration: null, held);
        int busy = 0;
        TimeSpan pause = TimeSpan.FromMilliseconds(1);
        for (int attempt = 0; attempt < WaitRaceLimit; attempt++)
        {
            var first = (await this.kernel.ApplyWaitInputsAsync([input], this.WaitInputOptions(), cancellationToken))[0];
            var step = first.Match<(ApprovalStep Step, WorkflowKernel.WaitSnapshot? Snapshot, WorkflowKernel.WaitSavedDecision? Saved)>(
                applied: static _ => (ApprovalStep.Done, null, null),
                duplicate: static _ => (ApprovalStep.Saved, null, null),
                decidedNotAdvanced: static saved => (ApprovalStep.ContinueSaved, saved.Snapshot, saved),
                buffered: static _ => (ApprovalStep.Gone, null, null),
                waitingForDecision: static snapshot => (ApprovalStep.Decide, snapshot, null),
                stale: static _ => (ApprovalStep.Gone, null, null),
                busy: static _ => (ApprovalStep.Again, null, null),
                conflict: static _ => (ApprovalStep.Saved, null, null),
                forbidden: static _ => throw new UnauthorizedAccessException("The actor does not have the declared approval grant."),
                notFound: static _ => (ApprovalStep.Gone, null, null),
                superseded: static _ => (ApprovalStep.Gone, null, null),
                terminal: static _ => (ApprovalStep.Gone, null, null),
                expired: static _ => (ApprovalStep.Gone, null, null),
                notDue: static _ => (ApprovalStep.Gone, null, null),
                invalid: static invalid => Refuse<(ApprovalStep, WorkflowKernel.WaitSnapshot?, WorkflowKernel.WaitSavedDecision?)>(invalid.Reason));
            if (step.Step == ApprovalStep.Gone)
            {
                return new VisitDecision(null, CommittedHere: false);
            }

            if (step.Step == ApprovalStep.Done)
            {
                return new VisitDecision(visit.Decided(approved ? "Approved" : "Rejected", decisionId, actor, first.Facts.Now), CommittedHere: true);
            }

            if (step.Step == ApprovalStep.Saved)
            {
                return new VisitDecision((await this.ReadApprovalVisitAsync(approvalId, cancellationToken))?.Saved(), CommittedHere: false);
            }

            if (step.Step == ApprovalStep.Again && busy < ApprovalBusyLimit)
            {
                busy++;
                attempt--;
                await Task.Delay(pause, cancellationToken);
                pause = pause < TimeSpan.FromMilliseconds(8) ? pause * 2 : pause;
                continue;
            }

            if (step.Step == ApprovalStep.Again || step.Snapshot is not { } snapshot)
            {
                await Task.Yield();
                continue;
            }

            var saved = step.Saved;
            string outcomeText = saved?.Outcome ?? outcome.ToString();
            Guid appliedDecision = saved?.Decision?.Value ?? decisionId;
            string appliedActor = saved?.Actor ?? actor;
            var run = new WorkflowKernel.Run(
                visit.WorkflowName, visit.WorkflowVersion, visit.Scope, snapshot.DeploymentId, snapshot.GraphDigest, snapshot.Generation.Value);
            ServerTransition? continuation = null;
            for (int evaluation = 0; evaluation < ApprovalEvaluationLimit && continuation is null; evaluation++)
            {
                (continuation, _) = await this.EvaluateWaitInputAsync(
                    visit.Tenant,
                    run,
                    snapshot.Revision.Value,
                    snapshot.Node,
                    snapshot.StateJson ?? "{}",
                    snapshot.LoopsJson,
                    BindingEvaluateKindV1.ApprovalDecided,
                    [JsonSerializer.SerializeToElement(new { outcome = outcomeText, actor = appliedActor, decisionId = appliedDecision.ToString("N") }, WireOptions)],
                    cancellationToken);
            }

            if (continuation is null)
            {
                throw new InvalidOperationException(
                    "The worker did not evaluate the approval decision, so the decision is not stored. Send it again.");
            }

            var decisionInput = saved is null
                ? input
                : WorkflowKernel.WaitInput.Approval(
                    key,
                    WorkflowKernel.VisitId.From(approvalId),
                    WorkflowKernel.DecisionId.From(appliedDecision),
                    Enum.Parse<WorkflowKernel.ApprovalOutcome>(outcomeText),
                    appliedActor,
                    expectedGeneration: null,
                    held);
            var (second, nextWaitsForSignal) = await this.ApplyDecidedInputAsync(
                visit.Tenant, run, snapshot.Revision.Value, decisionInput, continuation, cancellationToken);
            if (second.Code == WorkflowKernel.WaitInputCode.Applied)
            {
                if (nextWaitsForSignal)
                {
                    await this.OfferStoredSignalsAsync(visit.Tenant, visit.WorkflowName, visit.WorkflowVersion, visit.Scope, cancellationToken);
                }

                return new VisitDecision(visit.Decided(outcomeText, appliedDecision, appliedActor, second.Facts.Now), CommittedHere: saved is null);
            }

            if (second.Code is WorkflowKernel.WaitInputCode.Forbidden)
            {
                throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");
            }

            if (second.Code is WorkflowKernel.WaitInputCode.Conflict or WorkflowKernel.WaitInputCode.Duplicate)
            {
                return new VisitDecision((await this.ReadApprovalVisitAsync(approvalId, cancellationToken))?.Saved(), CommittedHere: false);
            }

            if (second.Code is WorkflowKernel.WaitInputCode.Expired or WorkflowKernel.WaitInputCode.Superseded
                or WorkflowKernel.WaitInputCode.NotFound or WorkflowKernel.WaitInputCode.Terminal)
            {
                return new VisitDecision(null, CommittedHere: false);
            }
        }

        throw new InvalidOperationException("The approval decision lost each race for the run and is not stored. Send it again.");
    }

    /// <summary>The approval after a decision call, and whether that call stored the decision.</summary>
    private readonly record struct VisitDecision(WorkflowInspectedApproval? Approval, bool CommittedHere);

    private async ValueTask<ApprovalVisit?> ReadApprovalVisitAsync(Guid approvalId, CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation, wr.run_id, wa.node_key, wa.opened_at,
                   wa.status, wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.approval_id = $1
              AND wa.service_schema = ''
            LIMIT 1
            """,
            conn);
        cmd.Parameters.AddWithValue(approvalId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ApprovalVisit(
            approvalId,
            reader.GetString(0),
            reader.GetString(1),
            reader.GetInt32(2),
            reader.GetString(3),
            reader.GetInt64(4),
            reader.GetGuid(5),
            reader.GetString(6),
            await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
            reader.GetString(8),
            await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9),
            await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
            await reader.IsDBNullAsync(11, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken));
    }

    /// <summary>
    /// Serves one claimed wake of a waiting run: a sleep, a signal timeout, an approval timeout or a run-ready row.
    /// The claim committed before this call, so the worker decides with no lock held, and the timer input commits
    /// with the successor of the run.
    /// </summary>
    private async ValueTask ServeDueWaitAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        if (due.QueueKind == WorkflowKernel.QueueKindRunReady)
        {
            await this.ContinueSavedDecisionAsync(due, cancellationToken);
            await this.OfferStoredSignalsAsync(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope, cancellationToken);
            return;
        }

        var (evaluateKind, timer, arguments) = due.QueueKind switch
        {
            WorkflowKernel.QueueKindSignalTimeout => (BindingEvaluateKindV1.SignalTimedOut, WorkflowKernel.TimerInput.SignalTimeout, Array.Empty<object>()),
            WorkflowKernel.QueueKindApprovalTimeout => (
                BindingEvaluateKindV1.ApprovalDecided,
                WorkflowKernel.TimerInput.ApprovalTimeout,
                new object[] { JsonSerializer.SerializeToElement(new { outcome = "TimedOut" }, WireOptions) }),
            _ => (BindingEvaluateKindV1.SleepWake, WorkflowKernel.TimerInput.Sleep, Array.Empty<object>()),
        };
        var (continuation, _) = await this.EvaluateWaitInputAsync(
            due.Tenant, due.Run, due.Revision, due.CurrentNode, due.StateJson, due.LoopsJson, evaluateKind, arguments, cancellationToken, due.CursorId.ToString("D"));
        if (continuation is null)
        {
            return;
        }

        var input = WorkflowKernel.WaitInput.Timer(
            KeyOf(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope), timer, WorkflowKernel.VisitId.From(due.CursorId), wakeToken: null);
        var (_, nextWaitsForSignal) = await this.ApplyDecidedInputAsync(due.Tenant, due.Run, due.Revision, input, continuation, cancellationToken);
        if (nextWaitsForSignal)
        {
            await this.OfferStoredSignalsAsync(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope, cancellationToken);
        }
    }

    /// <summary>
    /// Advances a run whose approval has a decision that an earlier host version saved without the successor. It
    /// evaluates the saved outcome and applies it with the saved decision id and the grant that the visit requires.
    /// </summary>
    private async ValueTask ContinueSavedDecisionAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        Guid decisionId;
        string outcome;
        string? actor;
        string requiredGrant;
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT wa.decision_id, wa.status, wa.actor, wa.required_grant
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id = $1 AND wa.generation = $2 AND wa.revision = $3
                  AND wa.status IN ('Approved', 'Rejected') AND wa.decision_id IS NOT NULL
                """,
                conn);
            cmd.Parameters.AddWithValue(due.CursorId);
            cmd.Parameters.AddWithValue(due.Run.Generation);
            cmd.Parameters.AddWithValue(due.Revision);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return;
            }

            decisionId = reader.GetGuid(0);
            outcome = reader.GetString(1);
            actor = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2);
            requiredGrant = reader.GetString(3);
        }

        var (continuation, _) = await this.EvaluateWaitInputAsync(
            due.Tenant,
            due.Run,
            due.Revision,
            due.CurrentNode,
            due.StateJson,
            due.LoopsJson,
            BindingEvaluateKindV1.ApprovalDecided,
            [JsonSerializer.SerializeToElement(new { outcome, actor, decisionId = decisionId.ToString("N") }, WireOptions)],
            cancellationToken);
        if (continuation is null)
        {
            return;
        }

        var input = WorkflowKernel.WaitInput.Approval(
            KeyOf(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope),
            WorkflowKernel.VisitId.From(due.CursorId),
            WorkflowKernel.DecisionId.From(decisionId),
            Enum.Parse<WorkflowKernel.ApprovalOutcome>(outcome),
            actor,
            expectedGeneration: null,
            requiredGrant.Length == 0 ? [] : [requiredGrant]);
        _ = await this.ApplyDecidedInputAsync(due.Tenant, due.Run, due.Revision, input, continuation, cancellationToken);
    }

    /// <summary>One legacy evaluation of a wait input, as the probe of a test sees it.</summary>
    /// <param name="Tenant">The tenant of the run.</param>
    /// <param name="WorkflowName">The workflow name.</param>
    /// <param name="WorkflowVersion">The workflow version.</param>
    /// <param name="Scope">The scope of the run.</param>
    /// <param name="Kind">The kind of the evaluation.</param>
    internal readonly record struct ServerWaitEvaluation(
        string Tenant, string WorkflowName, int WorkflowVersion, string Scope, BindingEvaluateKindV1 Kind);

    private enum ApprovalStep
    {
        Done,
        Saved,
        Gone,
        Again,
        Decide,
        ContinueSaved,
    }

    private sealed record StoredSignal(string DeliveryId, string Name, string PayloadJson, string PayloadSha256, long? AwakeableGeneration, long Sequence);

    private sealed record SignalWait(
        long Generation,
        int Revision,
        string Node,
        string DeploymentId,
        string GraphDigest,
        string StateJson,
        string LoopsJson,
        string VisitSignalName,
        List<StoredSignal> Signals);

    private sealed record ApprovalVisit(
        Guid ApprovalId,
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        long Generation,
        Guid RunId,
        string NodeKey,
        DateTimeOffset OpenedAt,
        string Status,
        Guid? SavedDecisionId,
        string? SavedActor,
        DateTimeOffset? SavedAt)
    {
        internal WorkflowInspectedApproval Saved() =>
            new(
                CursorId: this.ApprovalId,
                RunId: this.RunId,
                Workflow: new VersionedKey(this.WorkflowName, this.WorkflowVersion),
                NodeKey: this.NodeKey,
                Tenant: this.Tenant,
                Scope: this.Scope,
                Generation: this.Generation,
                OpenedAt: this.OpenedAt,
                Status: this.Status,
                DecisionId: this.SavedDecisionId,
                Actor: this.SavedActor,
                DecidedAt: this.SavedAt);

        internal WorkflowInspectedApproval Decided(string status, Guid decisionId, string actor, DateTimeOffset decidedAt) =>
            new(
                CursorId: this.ApprovalId,
                RunId: this.RunId,
                Workflow: new VersionedKey(this.WorkflowName, this.WorkflowVersion),
                NodeKey: this.NodeKey,
                Tenant: this.Tenant,
                Scope: this.Scope,
                Generation: this.Generation,
                OpenedAt: this.OpenedAt,
                Status: status,
                DecisionId: decisionId,
                Actor: actor,
                DecidedAt: decidedAt);
    }

    private sealed class DecidedSuccessor(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        ServerTransition transition,
        ServerPoolLane lane)
    {
        internal string Tenant { get; } = tenant;

        /// <summary>Gets the lane of the pool of the next dispatch: its dispatcher takes a reserved place, and its limits admit the step.</summary>
        internal ServerPoolLane Lane { get; } = lane;

        internal WorkflowKernel.Run Run { get; } = run;

        internal int ExpectedRevision { get; } = expectedRevision;

        internal SpeculativeContinuationV1 Continuation { get; } = continuation;

        internal ServerTransition Transition { get; } = transition;

        internal Guid WorkId { get; } = Guid.CreateVersion7();

        internal Guid LeaseId { get; } = Guid.CreateVersion7();

        internal Guid InvocationId { get; } = Guid.CreateVersion7();

        internal Guid EffectId { get; } = Guid.CreateVersion7();

        internal string EffectScope => this.EffectId.ToString("N");

        internal bool CanUseKernelQueue { get; set; }

        internal int Reserved { get; set; }

        internal object? ReservedToken { get; set; }

        internal WorkflowKernel.WaitTarget? NextWait { get; set; }

        internal WorkflowKernel.WaitProposal Proposal { get; set; } = null!;
    }
}

/// <summary>
/// The outcome of a decision on the approval route (DR-12, U-17). A closed type: decide with <see cref="Match{T}"/>
/// (U-19). Each case carries only the data that its answer needs.
/// </summary>
internal abstract class ServerApprovalDecision
{
    private ServerApprovalDecision()
    {
    }

    /// <summary>Makes the case for a decision that this call committed.</summary>
    /// <param name="approval">The decided approval.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Committed(WorkflowInspectedApproval approval) => new CommittedCase(approval);

    /// <summary>Makes the case for the exact repeat of a decision that is already committed.</summary>
    /// <param name="approval">The approval with the first decision.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Replayed(WorkflowInspectedApproval approval) => new ReplayedCase(approval);

    /// <summary>Makes the case for a decision that another decision, a timeout or a pause already replaced.</summary>
    /// <param name="approval">The approval as it is stored, or null when the visit is gone.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Conflict(WorkflowInspectedApproval? approval) => new ConflictCase(approval);

    /// <summary>Makes the case for an approval that does not exist for the tenant of the caller.</summary>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision NotFound() => new NotFoundCase();

    /// <summary>Makes the case for a caller that does not hold the approval grant of the node.</summary>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Forbidden() => new ForbiddenCase();

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <param name="committed">The function for a decision that this call committed.</param>
    /// <param name="replayed">The function for the exact repeat of a committed decision.</param>
    /// <param name="conflict">The function for a decision that something else replaced.</param>
    /// <param name="notFound">The function for an approval that the tenant does not have.</param>
    /// <param name="forbidden">The function for a caller without the grant.</param>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(
        Func<WorkflowInspectedApproval, T> committed,
        Func<WorkflowInspectedApproval, T> replayed,
        Func<WorkflowInspectedApproval?, T> conflict,
        Func<T> notFound,
        Func<T> forbidden);

    private sealed class CommittedCase(WorkflowInspectedApproval approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => committed(approval);
    }

    private sealed class ReplayedCase(WorkflowInspectedApproval approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => replayed(approval);
    }

    private sealed class ConflictCase(WorkflowInspectedApproval? approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => conflict(approval);
    }

    private sealed class NotFoundCase : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => notFound();
    }

    private sealed class ForbiddenCase : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => forbidden();
    }
}
