// =============================================================================
// <copyright file="DurableCoordinator.Kernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal enum KernelWaitKind : short
{
    None = 0,
    Sleep = WorkflowKernel.QueueKindSleepWake,
    Signal = WorkflowKernel.QueueKindSignalTimeout,
    Approval = WorkflowKernel.QueueKindApprovalTimeout,
    Subworkflow = 6,
    Fork = 7,
}

public sealed partial class DurableCoordinator
{
    /// <summary>An explicit shared scope can host a follow-up workflow after its predecessor succeeds.</summary>
    private static bool HasSharedScope(DurableWorkflowStartGrant grant, string deliveryKey) =>
        grant.Scope is not null && grant.Scope != deliveryKey;

    internal async Task<WorkflowStartResult?> TryStartProducerOnKernelAsync(
        EmbeddedWorkflowKernelService kernelService,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        JsonElement state,
        string deliveryKey,
        DurableWorkflowStartGrant grant,
        Guid runDocumentId,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken,
        NpgsqlTransaction? existingTransaction = null)
    {
        var currentActivation = this.ResolveStartActivation(job.Service);
        if (currentActivation is null ||
            !transactions.KernelPathEnabled ||
            !kernelService.IsReady ||
            grant.Generation < 1 ||
            !HasMatchingWorkflow(currentActivation.Coordinator.Workflows, key, stateSchema))
        {
            return null;
        }

        if (grant.Generation > 1 ||
            (existingTransaction is not null && HasSharedScope(grant, deliveryKey) && !transactions.RecoveryEnabled))
        {
            var deliveryId = DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey);
            if (existingTransaction is not null)
            {
                var stagedExisting = await this.TryStartProducerOnKernelInCallerTransactionAsync(
                    kernelService,
                    existingTransaction,
                    principal,
                    job,
                    key,
                    stateSchema,
                    state,
                    deliveryKey,
                    grant,
                    deliveryId,
                    runDocumentId,
                    run,
                    cancellationToken);
                if (stagedExisting is not { } committedExisting)
                {
                    return null;
                }

                await FencedCommit.CommitOnceAsync(existingTransaction, cancellationToken);
                await committedExisting.Commit.AfterCommitAsync();
                return committedExisting.Result;
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(transactions.DataSource, cancellationToken);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
            var staged = await this.TryStartProducerOnKernelInCallerTransactionAsync(
                kernelService,
                tx,
                principal,
                job,
                key,
                stateSchema,
                state,
                deliveryKey,
                grant,
                deliveryId,
                runDocumentId,
                run,
                cancellationToken);
            if (staged is not { } committed)
            {
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            await committed.Commit.AfterCommitAsync();
            return committed.Result;
        }

        var eligibility = kernelService.EvaluateGraphEligibility(currentActivation, key);
        if (!eligibility.Eligible)
        {
            return null;
        }

        var now = kernelService.DatabaseNow;
        var inputs = WorkflowActivationInputs.Capture(now, grant.Facts);
        var execution = this.GetExecution(currentActivation, run, inputs, ingressActor: principal.ActorId, workClass: grant.WorkClass);
        using var startBudget = BeginTransitionBudget(execution.Bindings);
        CheckIngestedInput(execution.Bindings, execution.Table.StateSchema, state);
        var cursor = ResolveCursor(execution, execution.Table.Entry, state, ImmutableDictionary<string, int>.Empty);
        DispatchIntent? firstIntent = null;
        Guid? firstCursorId = null;
        KernelWaitKind startWaitKind = KernelWaitKind.None;
        string? startWaitNode = null;
        TimeSpan? startSleepDuration = null;
        DateTimeOffset? startWaitWakeAt = null;
        string? startSignalName = null;
        string? startSignalSchema = null;
        string? startApprovalGrant = null;
        Guid? startWakeToken = null;
        string startPoolName = eligibility.Pool;
        if (cursor.Node is not null)
        {
            firstCursorId = Guid.CreateVersion7();
            var startNode = execution.Table.Nodes[cursor.Node];
            if (startNode.Kind == NodeKind.Sleep)
            {
                (TimeSpan dur, DateTimeOffset wakeAt) = ComputeSleepDurationAndWake(execution, startNode, cursor.State, now);
                startWaitKind = KernelWaitKind.Sleep;
                startWaitNode = cursor.Node;
                startSleepDuration = dur;
                startWaitWakeAt = wakeAt;
            }
            else if (startNode.Kind == NodeKind.Signal && startNode.Signal is { } sigDef)
            {
                startWaitKind = KernelWaitKind.Signal;
                startWaitNode = cursor.Node;
                startSignalName = sigDef.SignalName;
                startSignalSchema = sigDef.PayloadSchema;
                (startWaitWakeAt, startWakeToken) = StartWaitDeadline(now, startNode);
            }
            else if (startNode.Kind == NodeKind.Approval)
            {
                startWaitKind = KernelWaitKind.Approval;
                startWaitNode = cursor.Node;
                startApprovalGrant = startNode.ApprovalGrant ?? string.Empty;
                (startWaitWakeAt, startWakeToken) = StartWaitDeadline(now, startNode);
            }
            else if (startNode.Kind == NodeKind.Subworkflow)
            {
                startWaitKind = KernelWaitKind.Subworkflow;
                startWaitNode = cursor.Node;
            }
            else if (startNode.Kind == NodeKind.Fork)
            {
                startWaitKind = KernelWaitKind.Fork;
                startWaitNode = cursor.Node;
            }
            else
            {
                firstIntent = Prepare(execution, run, cursor, firstCursorId);
                if (firstIntent is null || firstIntent.AdmissionDeadline <= now)
                {
                    return null;
                }

                startPoolName = routes.Find(currentActivation.Manifest.GraphDigest, firstIntent.Job)?.Pool ?? eligibility.Pool;
            }
        }

        if (!kernelService.TryGetPoolKernel(startPoolName, out var poolKernel))
        {
            return null;
        }

        var origin = new EmbeddedKernelRunOrigin(
            inputs.CapturedAt,
            inputs.FactsJson,
            principal.ActorId,
            grant.WorkClass is { } wc ? (int)wc : null,
            stateSchema,
            job.Service,
            firstIntent?.InvocationId,
            firstCursorId,
            EmbeddedKernelStagedDispatch.CompactKey(firstIntent?.InvocationId, firstIntent?.OperationKey),
            DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, deliveryKey),
            SubmittedState: DistinctSubmittedState(state, execution.Table.Entry, cursor),
            ExecutionDeadline: inputs.ExecutionDeadline);
        string originJson = JsonSerializer.Serialize(origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

        var transition = new EmbeddedKernelTransition(
            expectedRunRevision: 0,
            run,
            inputs,
            principal.ActorId,
            grant.WorkClass,
            cursor.Node is null ? "Succeeded" : (startWaitNode is not null ? "Waiting" : "Running"),
            cursor.State,
            cursor.Iterations,
            firstCursorId,
            firstIntent,
            deterministicRunId: runDocumentId,
            originJson: originJson,
            sleepNode: startWaitNode,
            sleepDuration: startSleepDuration,
            sleepWakeAt: startWaitWakeAt,
            targetPool: firstIntent is not null ? startPoolName : null,
            waitKind: startWaitKind,
            signalName: startSignalName,
            signalPayloadSchema: startSignalSchema,
            approvalRequiredGrant: startApprovalGrant,
            wakeToken: startWakeToken,
            terminalEndNode: cursor.End,
            waitTimeout: startWaitNode is not null ? execution.Table.Nodes[startWaitNode].Timeout : null);
        var kernelRun = new WorkflowKernel.Run(
            key.Name,
            key.Version,
            run.Scope,
            currentActivation.Manifest.Identity,
            currentActivation.Manifest.GraphDigest,
            run.Generation);
        bool hasImmediateEmission = cursor.Node is null &&
            cursor.End is { } immediateEnd &&
            execution.Table.Nodes.TryGetValue(immediateEnd, out var immediateEndDef) &&
            immediateEndDef.Emit is not null;

        if (hasImmediateEmission ||
            startWaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval or KernelWaitKind.Subworkflow or KernelWaitKind.Fork)
        {
            var insertedOutcome = await EmbeddedWorkflowKernelStore.TryInsertWaitingOrComposedKernelStartAsync(
                transactions,
                activations,
                routes,
                transactions.DataSource,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                poolKernel.PoolName,
                principal.TenantId,
                kernelRun,
                deliveryKey,
                transition,
                cancellationToken,
                initialStateJsonOverride: state.GetRawText());
            if (!insertedOutcome.Applied)
            {
                return null;
            }

            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, insertedOutcome);

            return new WorkflowStartResult.Accepted(
                new WorkflowStartReceipt(
                    run.Tenant,
                    run.Scope,
                    run.Generation,
                    job.Service,
                    key.Name,
                    key.Version,
                    run.GraphDigest,
                    run.ActivationId ?? throw new InvalidOperationException("Accepted kernel run is missing ActivationId."))
                {
                    FirstInvocation = insertedOutcome.FirstIntent?.InvocationId,
                },
                false);
        }

        try
        {
            var outcome = await kernelService.StartKernelRunAsync(
                poolKernel,
                principal.TenantId,
                kernelRun,
                deliveryKey,
                transition,
                cancellationToken);
            if (!outcome.Inserted)
            {
                return null;
            }

            return new WorkflowStartResult.Accepted(
                new WorkflowStartReceipt(
                    run.Tenant,
                    run.Scope,
                    run.Generation,
                    job.Service,
                    key.Name,
                    key.Version,
                    run.GraphDigest,
                    run.ActivationId ?? throw new InvalidOperationException("Accepted kernel run is missing ActivationId."))
                {
                    FirstInvocation = outcome.FirstIntent?.InvocationId,
                },
                false);
        }
        catch (WorkflowKernel.QueueFullException)
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Full);
        }
    }

    private static (DateTimeOffset? WakeAt, Guid? Token) StartWaitDeadline(DateTimeOffset now, NodeDefinition node)
    {
        if (node.Timeout is not { } timeout)
        {
            return default;
        }

        var wakeAt = timeout < DateTimeOffset.MaxValue - now ? now + timeout : DateTimeOffset.MaxValue;
        return (wakeAt, Guid.CreateVersion7());
    }

    /// <remarks>
    /// Commit a protected ingress receipt with its run. A rejected generation advance must roll back
    /// retirement of the old run. A replay at the queue limit still returns the original intent.
    /// </remarks>
    internal async Task<(bool Handled, DispatchIntent? FirstIntent)> TryStartCoordinatorOnKernelAsync(
        EmbeddedWorkflowKernelService kernelService,
        Guid runDocumentId,
        WorkflowRunIdentity requested,
        JsonElement initialState,
        WorkflowActivationInputs inputs,
        string? ingressActor,
        WorkflowWorkClass? workClass,
        CancellationToken cancellationToken)
    {
        var currentActivation = activations.Current;
        if (!transactions.KernelPathEnabled ||
            !kernelService.IsReady ||
            requested.Generation < 1 ||
            currentActivation.Manifest.GraphDigest != requested.GraphDigest ||
            (requested.ActivationId is not null && requested.ActivationId != currentActivation.Manifest.Identity))
        {
            return (false, null);
        }

        var eligibility = kernelService.EvaluateGraphEligibility(currentActivation, requested.Workflow);
        if (!eligibility.Eligible)
        {
            return (false, null);
        }

        var run = requested with { ActivationId = currentActivation.Manifest.Identity };
        var execution = this.GetExecution(currentActivation, run, inputs, ingressActor: ingressActor, workClass: workClass);
        using var startBudget = BeginTransitionBudget(execution.Bindings);
        CheckIngestedInput(execution.Bindings, execution.Table.StateSchema, initialState);
        var cursor = ResolveCursor(execution, execution.Table.Entry, initialState, ImmutableDictionary<string, int>.Empty);
        var now = kernelService.DatabaseNow;
        DispatchIntent? firstIntent = null;
        Guid? firstCursorId = null;
        KernelWaitKind startWaitKind = KernelWaitKind.None;
        string? startWaitNode = null;
        TimeSpan? startSleepDuration = null;
        DateTimeOffset? startWaitWakeAt = null;
        string? startSignalName = null;
        string? startSignalSchema = null;
        string? startApprovalGrant = null;
        Guid? startWakeToken = null;
        string startPoolName = eligibility.Pool;
        if (cursor.Node is not null)
        {
            firstCursorId = Guid.CreateVersion7();
            var startNode = execution.Table.Nodes[cursor.Node];
            if (startNode.Kind == NodeKind.Sleep)
            {
                (TimeSpan dur, DateTimeOffset wakeAt) = ComputeSleepDurationAndWake(execution, startNode, cursor.State, now);
                startWaitKind = KernelWaitKind.Sleep;
                startWaitNode = cursor.Node;
                startSleepDuration = dur;
                startWaitWakeAt = wakeAt;
            }
            else if (startNode.Kind == NodeKind.Signal && startNode.Signal is { } sigDef)
            {
                startWaitKind = KernelWaitKind.Signal;
                startWaitNode = cursor.Node;
                startSignalName = sigDef.SignalName;
                startSignalSchema = sigDef.PayloadSchema;
                (startWaitWakeAt, startWakeToken) = StartWaitDeadline(now, startNode);
            }
            else if (startNode.Kind == NodeKind.Approval)
            {
                startWaitKind = KernelWaitKind.Approval;
                startWaitNode = cursor.Node;
                startApprovalGrant = startNode.ApprovalGrant ?? string.Empty;
                (startWaitWakeAt, startWakeToken) = StartWaitDeadline(now, startNode);
            }
            else if (startNode.Kind == NodeKind.Subworkflow)
            {
                startWaitKind = KernelWaitKind.Subworkflow;
                startWaitNode = cursor.Node;
            }
            else if (startNode.Kind == NodeKind.Fork)
            {
                startWaitKind = KernelWaitKind.Fork;
                startWaitNode = cursor.Node;
            }
            else
            {
                firstIntent = Prepare(execution, run, cursor, firstCursorId);
                if (firstIntent is null || firstIntent.AdmissionDeadline <= now)
                {
                    return (false, null);
                }

                startPoolName = routes.Find(currentActivation.Manifest.GraphDigest, firstIntent.Job)?.Pool ?? eligibility.Pool;
            }
        }

        if (!kernelService.TryGetPoolKernel(startPoolName, out var poolKernel))
        {
            return (false, null);
        }

        var origin = new EmbeddedKernelRunOrigin(
            inputs.CapturedAt,
            inputs.FactsJson,
            ingressActor,
            workClass is { } wc ? (int)wc : null,
            StateSchema: null,
            Service: currentActivation.Manifest.Service,
            firstIntent?.InvocationId,
            firstCursorId,
            EmbeddedKernelStagedDispatch.CompactKey(firstIntent?.InvocationId, firstIntent?.OperationKey),
            SubmittedState: DistinctSubmittedState(initialState, execution.Table.Entry, cursor),
            ExecutionDeadline: inputs.ExecutionDeadline);
        string originJson = JsonSerializer.Serialize(origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

        var transition = new EmbeddedKernelTransition(
            expectedRunRevision: 0,
            run,
            inputs,
            ingressActor,
            workClass,
            cursor.Node is null ? "Succeeded" : (startWaitNode is not null ? "Waiting" : "Running"),
            cursor.State,
            cursor.Iterations,
            firstCursorId,
            firstIntent,
            deterministicRunId: runDocumentId,
            originJson: originJson,
            sleepNode: startWaitNode,
            sleepDuration: startSleepDuration,
            sleepWakeAt: startWaitWakeAt,
            targetPool: firstIntent is not null ? startPoolName : null,
            waitKind: startWaitKind,
            signalName: startSignalName,
            signalPayloadSchema: startSignalSchema,
            approvalRequiredGrant: startApprovalGrant,
            wakeToken: startWakeToken,
            terminalEndNode: cursor.End,
            waitTimeout: startWaitNode is not null ? execution.Table.Nodes[startWaitNode].Timeout : null);
        var kernelRun = new WorkflowKernel.Run(
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            currentActivation.Manifest.Identity,
            currentActivation.Manifest.GraphDigest,
            run.Generation);
        bool hasImmediateCoordEmission = cursor.Node is null &&
            cursor.End is { } immediateCoordEnd &&
            execution.Table.Nodes.TryGetValue(immediateCoordEnd, out var immediateCoordEndDef) &&
            immediateCoordEndDef.Emit is not null;

        if (run.Generation > 1 || transactions.RecoveryEnabled || (ingressActor is not null && transactions.Observer is not null))
        {
            string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
            var (applied, relayWakes) = await transactions.ExecuteScopedAsync(
                ExecutionTransaction.Request, runDocumentId, null, new RecoveryScope(run.Tenant, run.Scope),
                (transactions, activations, routes, owner: this, requested, initialState, inputs, run, firstIntent, poolKernel, transition, kernelRun, serviceSchema),
                StageInitialGenerationAsync, cancellationToken);
            if (applied.Applied)
            {
                NotifyReplacedGeneration(kernelService, run);

                await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(
                    relayWakes, transactions.ReportRelayWakeFailure);
                EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, applied);
            }

            return (true, applied.FirstIntent);
        }

        if (hasImmediateCoordEmission ||
            startWaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval or KernelWaitKind.Subworkflow or KernelWaitKind.Fork)
        {
            var insertedOutcome = await EmbeddedWorkflowKernelStore.TryInsertWaitingOrComposedKernelStartAsync(
                transactions,
                activations,
                routes,
                transactions.DataSource,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                poolKernel.PoolName,
                run.Tenant,
                kernelRun,
                operationKey: null,
                transition,
                cancellationToken,
                initialStateJsonOverride: initialState.GetRawText());
            if (!insertedOutcome.Applied)
            {
                return (false, null);
            }

            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, insertedOutcome);
            return (true, insertedOutcome.FirstIntent);
        }

        try
        {
            var outcome = await kernelService.StartKernelRunAsync(
                poolKernel, run.Tenant, kernelRun, operationKey: null, transition, cancellationToken);
            return outcome.Inserted ? (true, outcome.FirstIntent) : (false, null);
        }
        catch (WorkflowKernel.QueueFullException)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(transactions.DataSource, cancellationToken);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(cancellationToken);
            var (found, previous) = await this.TryResolveExistingKernelCoordinatorStartAsync(
                conn, tx, requested, initialState, inputs, cancellationToken);
            if (!found)
            {
                throw;
            }

            return (true, previous);
        }

        static void NotifyReplacedGeneration(EmbeddedWorkflowKernelService kernelService, WorkflowRunIdentity run)
        {
            if (run.Generation > 1)
            {
                kernelService.NotifyRunCancelled(run);
            }
        }

        static async ValueTask<(EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome, IReadOnlyList<IOutboxFlushHandle>)> StageInitialGenerationAsync(
            (WorkflowTransactions transactions, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
                DurableCoordinator owner, WorkflowRunIdentity requested, JsonElement initialState, WorkflowActivationInputs inputs,
                WorkflowRunIdentity run, DispatchIntent? firstIntent, EmbeddedWorkflowKernelService.EmbeddedPoolKernel poolKernel,
                EmbeddedKernelTransition transition, WorkflowKernel.Run kernelRun, string serviceSchema) state,
            WorkflowTransactionContext context,
            CancellationToken ct)
        {
            var (transactions, activations, routes, owner, requested, initialState, inputs, run, firstIntent, poolKernel, transition, kernelRun, serviceSchema) = state;
            var tx = context.Transaction;
            var conn = tx.Connection!;
            var advancedAt = await EmbeddedWorkflowKernelStore.TryAdvanceGenerationAsync(
                transactions.DataSource, conn, tx, serviceSchema, run.Tenant, run.Scope,
                run.Workflow.Name, run.Workflow.Version, run.Generation, ct);
            if (advancedAt is not { } commitNow)
            {
                var (found, previous) = await owner.TryResolveExistingKernelCoordinatorStartAsync(
                    conn, tx, requested, initialState, inputs, ct);
                if (!found)
                {
                    throw new WorkflowStartConflictException();
                }

                return (new EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome(false, previous, null, null, false),
                    (IReadOnlyList<IOutboxFlushHandle>)Array.Empty<IOutboxFlushHandle>());
            }

            if (firstIntent is not null && !poolKernel.NeedsCarrier && !poolKernel.Supervised &&
                !await EmbeddedWorkflowKernelStore.TryReserveKernelPoolCapacityAsync(
                    conn, tx, poolKernel.PoolName, run.Tenant, poolKernel.ConfiguredPendingLimits.Pool,
                    poolKernel.ConfiguredPendingLimits.PerTenant, ct))
            {
                throw new WorkflowKernel.QueueFullException(poolKernel.PoolName, run.Tenant);
            }

            var staged = await EmbeddedWorkflowKernelStore.TryStageKernelStartOnExistingTransactionAsync(
                transactions, activations, routes, conn, tx, serviceSchema, poolKernel.PoolName, run.Tenant, kernelRun,
                operationKey: null, transition, initialState.GetRawText(), Guid.Empty, commitNow, ct);
            if (!staged.Outcome.Applied)
            {
                if (staged.Outcome.PendingOverloaded)
                {
                    throw new WorkflowKernel.QueueFullException(poolKernel.PoolName, run.Tenant);
                }

                throw new WorkflowStartConflictException();
            }

            return staged;
        }
    }

    internal async Task<(WorkflowStartResult Result, CallerTransactionCommit Commit)?> TryStartProducerOnKernelInCallerTransactionAsync(
        EmbeddedWorkflowKernelService kernelService,
        NpgsqlTransaction transaction,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        JsonElement state,
        string deliveryKey,
        DurableWorkflowStartGrant grant,
        Guid deliveryId,
        Guid runDocumentId,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken)
    {
        var currentActivation = this.ResolveStartActivation(job.Service);
        if (currentActivation is null ||
            (transactions.RecoveryEnabled && transactions.ManagedGate is null) ||
            !transactions.KernelPathEnabled ||
            !kernelService.IsReady ||
            grant.Generation < 1 ||
            !HasMatchingWorkflow(currentActivation.Coordinator.Workflows, key, stateSchema))
        {
            return null;
        }

        var eligibility = kernelService.EvaluateGraphEligibility(currentActivation, key);
        if (!eligibility.Eligible)
        {
            return null;
        }

        transactions.ValidateCallerTransaction(transaction);
        var conn = transaction.Connection!;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        if (transactions.Observer is { } observer)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Request, TransactionMoment.BeforeBegin, deliveryId.ToString("N")),
                cancellationToken);
        }

        const string callerKernelSavepoint = "bifrost_caller_kernel_start";
        await transaction.SaveAsync(callerKernelSavepoint, cancellationToken);
        try
        {
            if (transactions.ManagedGate is { } gate)
            {
                var epoch = gate.CurrentEpoch ?? throw new RecoveryGateException("The managed host has no writer epoch.");
                await using var permit = await gate.EnterStagedAsync(transaction, epoch, cancellationToken);
            }

            await EmbeddedWorkflowKernelStore.AcquireDeliveryLockAsync(conn, transaction, deliveryId, cancellationToken);

            var saved = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(conn, transaction, serviceSchema, deliveryId, cancellationToken);
            if (saved is not null)
            {
                var kernelPrior = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                    transactions.DataSource,
                    conn,
                    transaction,
                    saved.Run.Tenant,
                    saved.Run.Workflow.Name,
                    saved.Run.Workflow.Version,
                    saved.Run.Scope,
                    cancellationToken);
                bool stateMatches = saved.InitialState is { ValueKind: not JsonValueKind.Undefined } savedInitial
                    ? JsonElement.DeepEquals(savedInitial, state)
                    : (kernelPrior is not null && JsonElement.DeepEquals(ParseSingleJsonValue(System.Text.Encoding.UTF8.GetBytes(kernelPrior.InitialStateJson)), state));
                WorkflowStartReceipt? replayReceipt = saved.AdmissionVersion == 1 &&
                    saved.AdmissionReceipt is { } original &&
                    original == Receipt(saved.Run, saved.Service, original.FirstInvocation) &&
                    saved.Id == deliveryId &&
                    saved.DeliveryKey == deliveryKey &&
                    saved.StateSchema == stateSchema &&
                    saved.Run.Tenant == principal.TenantId &&
                    saved.Run.Workflow == key &&
                    saved.Run.Scope == run.Scope &&
                    saved.Run.Generation == grant.Generation &&
                    saved.Service == job.Service &&
                    (kernelPrior is null || (kernelPrior.Generation >= saved.Run.Generation && string.Equals(kernelPrior.ServiceSchema, serviceSchema, StringComparison.Ordinal))) &&
                    stateMatches ? original : null;
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                return replayReceipt is { } admitted
                    ? (new WorkflowStartResult.Accepted(admitted, true), CallerTransactionCommit.None)
                    : (new WorkflowStartResult.Rejected(JobStartFailure.Conflict), CallerTransactionCommit.None);
            }

            var existingKernelResult = await this.TryResolveExistingKernelProducerStartOnConnectionAsync(
                conn, transaction, principal, job, key, stateSchema, state, deliveryKey, grant, run.Scope, cancellationToken);
            if (existingKernelResult is not null)
            {
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                return (existingKernelResult, CallerTransactionCommit.None);
            }

            var existingByDelivery = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdOnConnectionAsync(
                transactions.DataSource,
                conn,
                transaction,
                serviceSchema,
                principal.TenantId,
                key.Name,
                key.Version,
                deliveryId,
                cancellationToken);
            if (existingByDelivery is not null)
            {
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                return (new WorkflowStartResult.Rejected(JobStartFailure.Conflict), CallerTransactionCommit.None);
            }

            var insertedNow = await EmbeddedWorkflowKernelStore.TryAdvanceGenerationAsync(
                transactions.DataSource,
                conn,
                transaction,
                serviceSchema,
                principal.TenantId,
                run.Scope,
                key.Name,
                key.Version,
                run.Generation,
                cancellationToken,
                followUpActivation: HasSharedScope(grant, deliveryKey) ? currentActivation.Manifest.Identity : null);
            if (insertedNow is not { } now)
            {
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                return (new WorkflowStartResult.Rejected(JobStartFailure.Conflict), CallerTransactionCommit.None);
            }

            var inputs = WorkflowActivationInputs.Capture(now, grant.Facts);
            var execution = this.GetExecution(currentActivation, run, inputs, ingressActor: principal.ActorId, workClass: grant.WorkClass);
            using var startBudget = BeginTransitionBudget(execution.Bindings);
            CheckIngestedInput(execution.Bindings, execution.Table.StateSchema, state);
            var cursor = ResolveCursor(execution, execution.Table.Entry, state, ImmutableDictionary<string, int>.Empty);
            DispatchIntent? firstIntent = null;
            Guid? firstCursorId = null;
            KernelWaitKind startWaitKind = KernelWaitKind.None;
            string? startWaitNode = null;
            TimeSpan? startSleepDuration = null;
            DateTimeOffset? startWaitWakeAt = null;
            string? startSignalName = null;
            string? startSignalSchema = null;
            string? startApprovalGrant = null;
            Guid? startWakeToken = null;
            string startPoolName = eligibility.Pool;

            if (cursor.Node is not null)
            {
                firstCursorId = Guid.CreateVersion7();
                var startNode = execution.Table.Nodes[cursor.Node];
                if (startNode.Kind == NodeKind.Sleep)
                {
                    (TimeSpan dur, DateTimeOffset wakeAt) = ComputeSleepDurationAndWake(execution, startNode, cursor.State, now);
                    startWaitKind = KernelWaitKind.Sleep;
                    startWaitNode = cursor.Node;
                    startSleepDuration = dur;
                    startWaitWakeAt = wakeAt;
                }
                else if (startNode.Kind == NodeKind.Signal && startNode.Signal is { } sigDef)
                {
                    startWaitKind = KernelWaitKind.Signal;
                    startWaitNode = cursor.Node;
                    startSignalName = sigDef.SignalName;
                    startSignalSchema = sigDef.PayloadSchema;
                    if (startNode.Timeout is { } sigTimeout)
                    {
                        startWaitWakeAt = sigTimeout < DateTimeOffset.MaxValue - now ? now + sigTimeout : DateTimeOffset.MaxValue;
                        startWakeToken = Guid.CreateVersion7();
                    }
                }
                else if (startNode.Kind == NodeKind.Approval)
                {
                    startWaitKind = KernelWaitKind.Approval;
                    startWaitNode = cursor.Node;
                    startApprovalGrant = startNode.ApprovalGrant ?? string.Empty;
                    if (startNode.Timeout is { } appTimeout)
                    {
                        startWaitWakeAt = appTimeout < DateTimeOffset.MaxValue - now ? now + appTimeout : DateTimeOffset.MaxValue;
                        startWakeToken = Guid.CreateVersion7();
                    }
                }
                else if (startNode.Kind == NodeKind.Subworkflow)
                {
                    startWaitKind = KernelWaitKind.Subworkflow;
                    startWaitNode = cursor.Node;
                }
                else if (startNode.Kind == NodeKind.Fork)
                {
                    startWaitKind = KernelWaitKind.Fork;
                    startWaitNode = cursor.Node;
                }
                else
                {
                    firstIntent = Prepare(execution, run, cursor, firstCursorId);
                    if (firstIntent is null || firstIntent.AdmissionDeadline <= now)
                    {
                        await transaction.RollbackAsync(callerKernelSavepoint, CancellationToken.None);
                        await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                        return null;
                    }

                    startPoolName = routes.Find(currentActivation.Manifest.GraphDigest, firstIntent.Job)?.Pool ?? eligibility.Pool;
                }
            }

            if (!kernelService.TryGetPoolKernel(startPoolName, out var poolKernel))
            {
                await transaction.RollbackAsync(callerKernelSavepoint, CancellationToken.None);
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                return null;
            }

            if (firstIntent is not null)
            {
                bool hasCapacity = await EmbeddedWorkflowKernelStore.TryReserveKernelPoolCapacityAsync(
                    conn,
                    transaction,
                    startPoolName,
                    principal.TenantId,
                    poolKernel.ConfiguredPendingLimits.Pool,
                    poolKernel.ConfiguredPendingLimits.PerTenant,
                    cancellationToken);
                if (!hasCapacity)
                {
                    await transaction.RollbackAsync(callerKernelSavepoint, CancellationToken.None);
                    await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                    return (new WorkflowStartResult.Rejected(JobStartFailure.Full), CallerTransactionCommit.None);
                }
            }

            var origin = new EmbeddedKernelRunOrigin(
                inputs.CapturedAt,
                inputs.FactsJson,
                principal.ActorId,
                grant.WorkClass is { } wc ? (int)wc : null,
                stateSchema,
                job.Service,
                firstIntent?.InvocationId,
                firstCursorId,
                EmbeddedKernelStagedDispatch.CompactKey(firstIntent?.InvocationId, firstIntent?.OperationKey),
                deliveryId,
                SubmittedState: DistinctSubmittedState(state, execution.Table.Entry, cursor),
                ExecutionDeadline: inputs.ExecutionDeadline);
            string originJson = JsonSerializer.Serialize(origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

            var transition = new EmbeddedKernelTransition(
                expectedRunRevision: 0,
                run,
                inputs,
                principal.ActorId,
                grant.WorkClass,
                cursor.Node is null ? "Succeeded" : (startWaitNode is not null ? "Waiting" : "Running"),
                cursor.State,
                cursor.Iterations,
                firstCursorId,
                firstIntent,
                deterministicRunId: runDocumentId,
                originJson: originJson,
                sleepNode: startWaitNode,
                sleepDuration: startSleepDuration,
                sleepWakeAt: startWaitWakeAt,
                targetPool: firstIntent is not null ? startPoolName : null,
                waitKind: startWaitKind,
                signalName: startSignalName,
                signalPayloadSchema: startSignalSchema,
                approvalRequiredGrant: startApprovalGrant,
                wakeToken: startWakeToken,
                terminalEndNode: cursor.End,
                waitTimeout: startWaitNode is not null ? execution.Table.Nodes[startWaitNode].Timeout : null);
            var kernelRun = new WorkflowKernel.Run(
                key.Name,
                key.Version,
                run.Scope,
                currentActivation.Manifest.Identity,
                currentActivation.Manifest.GraphDigest,
                run.Generation);

            var (applied, relayWakes) = await EmbeddedWorkflowKernelStore.TryStageKernelStartOnExistingTransactionAsync(
                transactions,
                activations,
                routes,
                conn,
                transaction,
                serviceSchema,
                poolKernel.PoolName,
                principal.TenantId,
                kernelRun,
                deliveryKey,
                transition,
                state.GetRawText(),
                deliveryId,
                now,
                cancellationToken);
            if (!applied.Applied)
            {
                await transaction.RollbackAsync(callerKernelSavepoint, CancellationToken.None);
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
                var failure = applied.PendingOverloaded ? JobStartFailure.Full : JobStartFailure.Conflict;
                return (new WorkflowStartResult.Rejected(failure), CallerTransactionCommit.None);
            }

            var receipt = Receipt(run, job.Service, applied.FirstIntent?.InvocationId);
            await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
                conn,
                transaction,
                serviceSchema,
                new WorkflowDeliveryDocument(deliveryId, run, deliveryKey, stateSchema, job.Service)
                {
                    InitialState = state.Clone(),
                    AdmissionVersion = 1,
                    AdmissionReceipt = receipt,
                },
                cancellationToken);

            if (transactions.Observer is { } obs)
            {
                await obs.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Request, TransactionMoment.AfterWrite, deliveryId.ToString("N"), "documents"),
                    cancellationToken);
                await obs.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Request, TransactionMoment.BeforeCommit, deliveryId.ToString("N")),
                    cancellationToken);
            }

            await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
            var commit = CallerTransactionCommit.Create((run, kernelService, relayWakes, transactions, applied), NotifyCommittedStartAsync);
            return (new WorkflowStartResult.Accepted(receipt, false), commit);
        }
        catch (Exception originalError) when (transaction.Connection is not null)
        {
            try
            {
                await transaction.RollbackAsync(callerKernelSavepoint, CancellationToken.None);
                await transaction.ReleaseAsync(callerKernelSavepoint, CancellationToken.None);
            }
            catch (Exception cleanupError) when (cleanupError is NpgsqlException or InvalidOperationException)
            {
                throw new AggregateException(
                    "Workflow start failed and caller transaction savepoint cleanup did not complete; roll back the outer transaction.",
                    originalError,
                    cleanupError);
            }

            throw;
        }

        static async Task NotifyCommittedStartAsync(
            (WorkflowRunIdentity run, EmbeddedWorkflowKernelService kernelService, IReadOnlyList<IOutboxFlushHandle> relayWakes,
                WorkflowTransactions transactions, EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome applied) state)
        {
            var (run, kernelService, relayWakes, transactions, applied) = state;
            if (run.Generation > 1)
            {
                kernelService.NotifyRunCancelled(run);
            }

            await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(
                relayWakes, transactions.ReportRelayWakeFailure);
            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, applied);
        }
    }

    internal ValueTask<WorkflowStartResult?> TryResolveExistingKernelProducerStartAsync(
        WorkflowTransactionContext context,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        JsonElement state,
        string deliveryKey,
        DurableWorkflowStartGrant grant,
        string scope,
        CancellationToken cancellationToken) =>
        this.TryResolveExistingKernelProducerStartOnConnectionAsync(
            context.Transaction.Connection!,
            context.Transaction,
            principal,
            job,
            key,
            stateSchema,
            state,
            deliveryKey,
            grant,
            scope,
            cancellationToken);

    internal async ValueTask<WorkflowStartResult?> TryResolveExistingKernelProducerStartOnConnectionAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        VersionedKey key,
        string stateSchema,
        JsonElement state,
        string deliveryKey,
        DurableWorkflowStartGrant grant,
        string scope,
        CancellationToken cancellationToken)
    {
        var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            transactions.DataSource,
            connection,
            transaction,
            principal.TenantId,
            key.Name,
            key.Version,
            scope,
            cancellationToken);
        if (row is not null)
        {
            if (row.Generation < grant.Generation)
            {
                return null;
            }

            string expectedSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
            if (!string.Equals(row.ServiceSchema, expectedSchema, StringComparison.Ordinal) ||
                row.Generation != grant.Generation ||
                !string.Equals(row.OperationKey, deliveryKey, StringComparison.Ordinal) ||
                !string.Equals(row.Origin?.StateSchema, stateSchema, StringComparison.Ordinal) ||
                !string.Equals(row.Origin?.Service, job.Service, StringComparison.Ordinal))
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            using var savedInitialDoc = JsonDocument.Parse(row.InitialStateJson);
            if (!JsonElement.DeepEquals(savedInitialDoc.RootElement, state))
            {
                return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
            }

            var savedRun = new WorkflowRunIdentity(
                row.Tenant,
                row.Scope,
                row.Generation,
                new VersionedKey(row.WorkflowName, row.WorkflowVersion),
                row.GraphDigest)
            {
                ActivationId = row.ActivationId,
            };
            return new WorkflowStartResult.Accepted(
                new WorkflowStartReceipt(
                    savedRun.Tenant,
                    savedRun.Scope,
                    savedRun.Generation,
                    job.Service,
                    savedRun.Workflow.Name,
                    savedRun.Workflow.Version,
                    savedRun.GraphDigest,
                    savedRun.ActivationId ?? throw new InvalidOperationException("Saved kernel run is missing ActivationId."))
                {
                    FirstInvocation = row.Origin?.FirstInvocationId,
                },
                true);
        }

        if (!HasSharedScope(grant, deliveryKey) && await EmbeddedWorkflowKernelStore.HasAnyKernelRunInScopeAsync(
            transactions.DataSource,
            connection,
            transaction,
            principal.TenantId,
            scope,
            grant.Generation,
            cancellationToken))
        {
            return new WorkflowStartResult.Rejected(JobStartFailure.Conflict);
        }

        return null;
    }

    internal async ValueTask<(bool Found, DispatchIntent? FirstIntent)> TryResolveExistingKernelCoordinatorStartAsync(
        Npgsql.NpgsqlConnection conn,
        Npgsql.NpgsqlTransaction tx,
        WorkflowRunIdentity requested,
        JsonElement initialState,
        WorkflowActivationInputs inputs,
        CancellationToken cancellationToken)
    {
        var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            transactions.DataSource,
            conn,
            tx,
            requested.Tenant,
            requested.Workflow.Name,
            requested.Workflow.Version,
            requested.Scope,
            cancellationToken);
        if (row is not null)
        {
            if (row.Generation != requested.Generation)
            {
                return (false, null);
            }

            string expectedSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
            var existingRun = new WorkflowRunIdentity(
                row.Tenant,
                row.Scope,
                row.Generation,
                new VersionedKey(row.WorkflowName, row.WorkflowVersion),
                row.GraphDigest)
            {
                ActivationId = row.ActivationId,
            };
            var existingInputs = row.Origin is { } origin
                ? origin.ToActivationInputs()
                : new WorkflowActivationInputs(row.StartedAt, "{}");

            using var savedInitialDoc = JsonDocument.Parse(row.InitialStateJson);
            if (!string.Equals(row.ServiceSchema, expectedSchema, StringComparison.Ordinal) ||
                existingRun with { ActivationId = requested.ActivationId } != requested ||
                (requested.ActivationId is not null && !string.Equals(row.ActivationId, requested.ActivationId, StringComparison.Ordinal)) ||
                !JsonElement.DeepEquals(savedInitialDoc.RootElement, initialState) ||
                existingInputs != inputs)
            {
                throw new WorkflowStartConflictException();
            }

            if (row.Origin?.FirstInvocationId is not { } firstInvId ||
                row.Origin?.FirstCursorId is not { } firstCursorId)
            {
                return (true, null);
            }

            var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(row.Tenant, row.ActivationId, row.GraphDigest);
            if (activation is null)
            {
                return (true, null);
            }

            var execution = this.GetExecution(
                activation,
                existingRun,
                existingInputs,
                ingressActor: row.Origin.IngressActor,
                workClass: row.Origin.WorkClass is { } wc ? (WorkflowWorkClass)wc : null);
            var cursor = ResolveCursor(execution, execution.Table.Entry, savedInitialDoc.RootElement, ImmutableDictionary<string, int>.Empty);
            if (cursor.Node is null)
            {
                return (true, null);
            }

            var prepared = Prepare(execution, existingRun, cursor, firstCursorId)
                ?? throw new InvalidOperationException("Resolved cursor failed to prepare first intent.");
            var reconstructed = prepared with
            {
                InvocationId = firstInvId,
                OperationKey = row.Origin.FirstOperationKey ?? prepared.OperationKey,
            };
            return (true, reconstructed);
        }

        if (await EmbeddedWorkflowKernelStore.HasAnyKernelRunInScopeAsync(
            transactions.DataSource,
            conn,
            tx,
            requested.Tenant,
            requested.Scope,
            requested.Generation,
            cancellationToken))
        {
            throw new WorkflowStartConflictException();
        }

        return (false, null);
    }

    internal DispatchIntent? TryReconstructKernelIntent(ResolvedKernelWork work) =>
        ReconstructKernelIntentStatic(activations, work);

    internal static DispatchIntent? ReconstructKernelIntentStatic(
        WorkflowActivationCatalog activations,
        ResolvedKernelWork work)
    {
        if (string.IsNullOrWhiteSpace(work.StepNode))
        {
            return null;
        }

        var row = work.RunRow;
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(row.Tenant, row.ActivationId, row.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        var runIdentity = new WorkflowRunIdentity(
            row.Tenant,
            row.Scope,
            row.Generation,
            new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            row.GraphDigest)
        {
            ActivationId = row.ActivationId,
        };
        var inputs = row.Origin is { } origin
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(row.StartedAt, "{}");
        using var stateDoc = JsonDocument.Parse(work.StepStateJson);
        Guid cursorId = work.StepStaged?.CursorId ?? work.InvocationId;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: null,
            ingressActor: row.Origin?.IngressActor);
        if (work.StepStaged is { RollbackId: { } rbId, CompensationStepOrd: { } compOrd, CompensationOriginalInvocationId: { } origInv })
        {
            var compCtx = new CompensationContext(
                origInv.ToString("N"),
                work.StepStaged.CompensationEffectId ?? string.Empty,
                rbId,
                compOrd,
                work.StepNode);
            DateTimeOffset deadline = work.StepStaged.DeadlineUtc is { } dlText &&
                DateTimeOffset.TryParse(dlText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDl)
                    ? parsedDl
                    : row.UpdatedAt.AddHours(1);
            var compPrepared = plan.Planner.PrepareCompensation(
                runIdentity,
                work.StepNode,
                cursorId,
                stateDoc.RootElement,
                compCtx,
                deadline,
                Math.Max(1, work.StepStaged.CompensationAttempt ?? (work.Attempt + 1)));
            return compPrepared with
            {
                InvocationId = work.InvocationId,
                OperationKey = work.StepStaged.OperationKey ?? compPrepared.OperationKey,
            };
        }

        if (plan.Table.Nodes.GetValueOrDefault(work.StepNode) is not { Kind: NodeKind.Dispatch })
        {
            return null;
        }

        var prepared = plan.Planner.Prepare(runIdentity, work.StepNode, cursorId, stateDoc.RootElement);
        return prepared with
        {
            InvocationId = work.InvocationId,
            OperationKey = work.StepStaged?.OperationKey ?? prepared.OperationKey,
        };
    }

    private static bool HasMatchingWorkflow(ImmutableArray<WorkflowDefinition> workflows, VersionedKey key, string stateSchema)
    {
        foreach (var flow in workflows)
        {
            if (flow.Key == key && string.Equals(flow.StateSchema, stateSchema, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Begins the budget of one transition of a format 4 program on this thread (DR-4). The walk and each expression of
    /// the transition charge it. A legacy catalog has no budget, and the result then does nothing.
    /// </summary>
    /// <summary>
    /// Finds the compiled activation for a new run of a service through the one resolver of the host, with no exchange.
    /// The embedded host starts only the current activation of its compiled service; any other service has no program here.
    /// </summary>
    /// <param name="service">The key of the service of the start.</param>
    /// <returns>The activation, or null when the host has no compiled program for the service.</returns>
    private WorkflowActivation? ResolveStartActivation(string service) =>
        WorkflowProgramResolver.For(activations).ResolveCompiledStart(service).Match<WorkflowActivation?>(
            static (program, _) => program.Match<WorkflowActivation?>(static activation => activation, static _ => null),
            static () => null,
            static () => null);

    /// <summary>
    /// Omits the submitted state from <c>workflow_run.run_origin</c> whenever it already equals revision 1's
    /// <c>workflow_checkpoint.state_envelope</c>, keeping <c>workflow_run</c> compact (3 rows per page at fillfactor 32).
    /// <see cref="EmbeddedWorkflowKernelStore"/> falls back to checkpoint revision 0/1 when <c>initial</c> is absent.
    /// </summary>
    private static JsonElement? DistinctSubmittedState(JsonElement submitted, string entryNode, Cursor cursor) =>
        string.Equals(cursor.Node, entryNode, StringComparison.Ordinal) ||
        string.Equals(submitted.GetRawText(), cursor.State.GetRawText(), StringComparison.Ordinal)
            ? null
            : submitted;

    internal static PortableBudget.Scope BeginTransitionBudget(IContinuationBindings bindings) =>
        bindings is PortableFunctions ? PortableBudget.Begin() : default;

    /// <summary>
    /// Checks an application input of a format 4 program at ingestion, in one pass: the size, repeated names, U+0000,
    /// exponents and the pinned schema. A legacy catalog keeps its own readers, so this method does nothing for it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The input has a fault. The message names its kind and its JSON pointer.</exception>
    internal static void CheckIngestedInput(IContinuationBindings bindings, string schema, JsonElement input)
    {
        if (bindings is PortableFunctions portable
            && portable.CheckIngested(schema, System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(input)) is { } fault)
        {
            throw new InvalidOperationException($"The input does not fit the schema '{schema}': {fault}.");
        }
    }

    /// <summary>
    /// Plans the continuation of a step whose job has run. When the decision fails, for example a reducer that throws or
    /// a format 4 transition that evaluates more nodes than its limit allows, the run moves to <c>ReviewRequired</c> with
    /// the evidence of the failure and the result of the job (DR-5, defect B-8). The job then ran one time: the move ends
    /// the step and gives back its slot, so no host runs the job again.
    /// </summary>
    /// <remarks>
    /// The plan is pure: it runs the functions of the program and reads no store. So every exception other than a
    /// cancellation is a fault of the program, and the same input gives the same fault on each try.
    /// </remarks>
    /// <returns>The transition, or null when the run has no pinned activation, and the outcome that the transition used.</returns>
    internal static (EmbeddedKernelTransition? Transition, AllocationOutcome Outcome) PlanEmbeddedKernelContinuationOrReview(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        EmbeddedKernelStepPayload current,
        Guid workId,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        DateTimeOffset now,
        bool resultAlreadyCloned)
    {
        try
        {
            return (PlanEmbeddedKernelContinuation(activations, routes, current, workId, outcome, result, now, resultAlreadyCloned), outcome);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            string? evidence = result is { } kept && kept.Value.ValueKind != JsonValueKind.Undefined
                ? "{\"result\":" + kept.Value.GetRawText() + "}"
                : null;
            var failure = WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Job, current.Intent.Node, current.Intent.InvocationId.ToString("D"), evidence);
            var review = ReviewEmbeddedKernelStep(current, failure);
            return (review, new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: failure.Reason));
        }
    }

    /// <summary>
    /// Makes the transition of a decision that failed at a step (DR-5). The closed outcome selects it: a move to review
    /// keeps the state of the step and ends the run in <c>ReviewRequired</c> with the evidence as its side record.
    /// </summary>
    internal static EmbeddedKernelTransition ReviewEmbeddedKernelStep(EmbeddedKernelStepPayload current, WorkflowKernel.DecisionFailure failure) =>
        WorkflowKernel.DecisionFailureOutcome.Review(failure).Match(
            review: evidence => new EmbeddedKernelTransition(
                current.ExpectedRunRevision,
                current.RunIdentity,
                current.Inputs,
                current.IngressActor,
                current.WorkClass,
                "ReviewRequired",
                current.State,
                current.LoopIterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null)
            {
                Failure = evidence,
            },
            invalidResult: static _ => throw new InvalidOperationException("A failed decision of a step moves the run to review."),
            noRun: static _ => throw new InvalidOperationException("A step has a run."));

    /// <summary>
    /// Makes the transition of a decision that failed at a wait or at a resting position (DR-5). The run keeps the state
    /// and the loop counters that it had before the input, and the input stays stored: a signal stays buffered and a
    /// decision stays saved. The run goes to <c>ReviewRequired</c> with the evidence.
    /// </summary>
    /// <param name="expectedRevision">The revision of the snapshot from which the host decided.</param>
    /// <param name="runIdentity">The run.</param>
    /// <param name="runOriginJson">The origin of the run, or null.</param>
    /// <param name="state">The state before the input.</param>
    /// <param name="loops">The loop counters before the input.</param>
    /// <param name="failure">The evidence.</param>
    /// <param name="now">The time of the snapshot, used when the run has no origin.</param>
    /// <returns>The transition.</returns>
    internal static EmbeddedKernelTransition ReviewEmbeddedKernelDecision(
        int expectedRevision,
        WorkflowRunIdentity runIdentity,
        string? runOriginJson,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        WorkflowKernel.DecisionFailure failure,
        DateTimeOffset now)
    {
        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null ? origin.ToActivationInputs() : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        return WorkflowKernel.DecisionFailureOutcome.Review(failure).Match(
            review: evidence => new EmbeddedKernelTransition(
                expectedRevision,
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                "ReviewRequired",
                state,
                loops,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null)
            {
                Failure = evidence,
            },
            invalidResult: static _ => throw new InvalidOperationException("A failed decision at a wait moves the run to review."),
            noRun: static _ => throw new InvalidOperationException("A wait has a run."));
    }

    /// <summary>Makes the move to review of a due timer or a due timeout whose plan failed (DR-5).</summary>
    private static EmbeddedKernelTransition ReviewDueKernelWait(WorkflowKernel.DueSleepCursor due, WorkflowKernel.DecisionFailure failure, DateTimeOffset now)
    {
        var runIdentity = new WorkflowRunIdentity(
            due.Tenant,
            due.Run.Scope,
            due.Run.Generation,
            new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion),
            due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };
        using var stateDoc = JsonDocument.Parse(due.StateJson);
        var loops = string.IsNullOrWhiteSpace(due.LoopsJson) || due.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(due.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        return ReviewEmbeddedKernelDecision(due.Revision, runIdentity, due.RunOriginJson, stateDoc.RootElement.Clone(), loops, failure, now);
    }

    internal static EmbeddedKernelTransition? PlanEmbeddedKernelContinuation(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        EmbeddedKernelStepPayload current,
        Guid workId,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        DateTimeOffset now,
        bool resultAlreadyCloned = false)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(current.RunIdentity.Tenant, current.RunIdentity.ActivationId, current.RunIdentity.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            current.RunIdentity,
            current.Inputs,
            recordedAt: now,
            ingressActor: current.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            current.WorkClass);

        var notice = new OutcomeNotification(current.Intent.Address, workId, 1);
        var committed = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? new CommittedDispatchOutcome(
                notice,
                EdgeKind.Success,
                current.Intent.ResultSchema,
                result is { } resultValue
                    ? (resultAlreadyCloned ? resultValue.Value : resultValue.Value.Clone())
                    : throw new InvalidOperationException("Succeeded dispatch outcome is missing result payload."))
            : new CommittedDispatchOutcome(
                notice,
                outcome.Kind switch
                {
                    AllocationOutcomeKind.Failed => EdgeKind.Failure,
                    AllocationOutcomeKind.Cancelled => EdgeKind.Cancelled,
                    AllocationOutcomeKind.Superseded => EdgeKind.Superseded,
                    AllocationOutcomeKind.ReviewRequired => EdgeKind.ReviewRequired,
                    _ => EdgeKind.Failure,
                },
                Detail: outcome.Reason);
        var visit = new DispatchVisit(current.Intent, DispatchPhase.AwaitingOutcome) { WorkId = workId };
        var decision = execution.Planner.Plan(
            notice,
            new ContinuationObservation(
                current.ExpectedRunRevision,
                current.RunIdentity.Generation,
                visit,
                current.State,
                CurrentWorkRevision: 1,
                committed));
        if (decision.Mutation is not { } mutation)
        {
            return null;
        }

        var cursor = ResolveCursor(execution, mutation.NextNode, mutation.State, current.LoopIterations, stateAlreadyCloned: true);
        if (finalIsTerminalOrNonContinuation(outcome.Kind, cursor.Node, mutation.After.Phase))
        {
            string terminalStatus = outcome.Kind switch
            {
                AllocationOutcomeKind.Succeeded => "Succeeded",
                AllocationOutcomeKind.Cancelled => "Cancelled",
                AllocationOutcomeKind.Superseded => "Superseded",
                AllocationOutcomeKind.ReviewRequired => "ReviewRequired",
                _ => "Failed",
            };
            bool emitOnEnd = cursor.Node is null && mutation.After.Phase != DispatchPhase.AwaitingReview;
            return new EmbeddedKernelTransition(
                current.ExpectedRunRevision,
                current.RunIdentity,
                current.Inputs,
                current.IngressActor,
                current.WorkClass,
                terminalStatus,
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: emitOnEnd ? cursor.End : null,
                terminalDispatch: emitOnEnd && cursor.End is not null ? notice : null);
        }

        Guid nextCursorId = mutation.NextCursorId ?? Guid.CreateVersion7();
        int? previousOutcomeCode = outcome.Kind != AllocationOutcomeKind.Succeeded ? (int)outcome.Kind : null;
        return PlanResolvedKernelCursor(
            execution,
            routes,
            current.ExpectedRunRevision,
            current.RunIdentity,
            current.Inputs,
            current.IngressActor,
            current.WorkClass,
            cursor,
            nextCursorId,
            mutation.NextIntent,
            workId,
            now,
            previousOutcomeCode);

        static bool finalIsTerminalOrNonContinuation(AllocationOutcomeKind kind, string? nextNode, DispatchPhase afterPhase) =>
            nextNode is null ||
            afterPhase == DispatchPhase.AwaitingReview ||
            kind is not (AllocationOutcomeKind.Succeeded or AllocationOutcomeKind.Failed or AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.Superseded or AllocationOutcomeKind.ReviewRequired);
    }

    /// <summary>
    /// Plans this input, and turns a plan that fails into a move to review with the evidence (DR-5). The plan is pure, so
    /// every exception other than a cancellation is a fault of the program, and the same input fails the same way on each
    /// try. The input stays stored, and no host plans it again.
    /// </summary>
    internal static EmbeddedKernelTransition? PlanEmbeddedKernelSleepWake(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowKernel.DueSleepCursor sleep,
        DateTimeOffset now)
    {
        try
        {
            return PlanEmbeddedKernelSleepWakeCore(activations, routes, sleep, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return ReviewDueKernelWait(sleep, WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Timer, sleep.CurrentNode, sleep.CursorId.ToString("D")), now);
        }
    }

    private static EmbeddedKernelTransition? PlanEmbeddedKernelSleepWakeCore(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowKernel.DueSleepCursor sleep,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(sleep.Tenant, sleep.Run.DeploymentId, sleep.Run.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        var runIdentity = new WorkflowRunIdentity(
            sleep.Tenant,
            sleep.Run.Scope,
            sleep.Run.Generation,
            new VersionedKey(sleep.Run.WorkflowName, sleep.Run.WorkflowVersion),
            sleep.Run.GraphDigest)
        {
            ActivationId = sleep.Run.DeploymentId,
        };
        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(sleep.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(sleep.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;

        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        if (!plan.Table.Nodes.TryGetValue(sleep.CurrentNode, out var node) || node.Kind != NodeKind.Sleep)
        {
            return null;
        }

        using var stateDoc = JsonDocument.Parse(sleep.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(sleep.LoopsJson) || sleep.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(sleep.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
        var edge = execution.Table.FindEdge(sleep.CurrentNode, EdgeKind.Next);
        var cursor = ResolveCursor(execution, edge?.Target, state, loops, stateAlreadyCloned: true);
        if (cursor.Node is null)
        {
            return new EmbeddedKernelTransition(
                sleep.Revision,
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                "Succeeded",
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: cursor.End);
        }

        return PlanResolvedKernelCursor(
            execution,
            routes,
            sleep.Revision,
            runIdentity,
            inputs,
            origin?.IngressActor,
            workClass,
            cursor,
            Guid.CreateVersion7(),
            projectedIntent: null,
            workId: Guid.CreateVersion7(),
            now);
    }

    /// <summary>
    /// Gives the time that a sleep waits and its wake instant, with the one planner of the workflow
    /// (<see cref="WorkflowPlanner.SleepDuration"/>). A format 4 program evaluates its duration expression there, and a
    /// legacy catalog calls its binding.
    /// </summary>
    private static (TimeSpan Duration, DateTimeOffset WakeAt) ComputeSleepDurationAndWake(
        CoordinatorExecution execution,
        NodeDefinition sleepNode,
        JsonElement state,
        DateTimeOffset now)
    {
        TimeSpan duration = execution.Walker.SleepDuration(sleepNode.Key, sleepNode, state);
        DateTimeOffset wakeAt = duration < DateTimeOffset.MaxValue - now ? now + duration : DateTimeOffset.MaxValue;
        return (duration, wakeAt);
    }

    /// <summary>
    /// Checks the parts of a signal that do not depend on the state of the run: the pinned workflow declares a signal node
    /// with this name and schema, and the payload fits the schema. The host makes this check before it sends a signal with
    /// no proposal. The check of the payload against the state of the run follows when the run waits for the signal.
    /// </summary>
    /// <returns>False when the identity names no activation that this host holds, so that no check was made.</returns>
    internal static bool TryValidateKernelSignalContract(
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity runIdentity,
        string signalName,
        string payloadSchema,
        JsonElement payload)
    {
        if (WorkflowProgramResolver.For(activations).FindPinnedActivation(runIdentity.Tenant, runIdentity.ActivationId, runIdentity.GraphDigest) is not { } activation)
        {
            return false;
        }

        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            new WorkflowActivationInputs(DateTimeOffset.UnixEpoch, "{}"),
            recordedAt: null,
            ingressActor: null);
        using var budget = BeginTransitionBudget(plan.Bindings);
        CheckIngestedInput(plan.Bindings, payloadSchema, payload);
        _ = ValidateDeclaredSignalContract(plan.Table, signalName, payloadSchema);
        return true;
    }

    internal static void ValidateKernelSignalDelivery(
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity runIdentity,
        string? runOriginJson,
        JsonElement currentState,
        string signalName,
        string payloadSchema,
        JsonElement payload,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(runIdentity.Tenant, runIdentity.ActivationId, runIdentity.GraphDigest)
            ?? throw new InvalidOperationException("The workflow activation is unavailable on this host.");
        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        CheckIngestedInput(plan.Bindings, payloadSchema, payload);
        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
        var declared = ValidateDeclaredSignalContract(execution.Table, signalName, payloadSchema);
        ValidateSignalPayload(execution, declared, currentState, signalName, payloadSchema, payload);
    }

    /// <summary>
    /// Plans this input, and turns a plan that fails into a move to review with the evidence (DR-5). The plan is pure, so
    /// every exception other than a cancellation is a fault of the program, and the same input fails the same way on each
    /// try. The input stays stored, and no host plans it again.
    /// </summary>
    internal static EmbeddedKernelTransition? PlanEmbeddedKernelSignalConsumed(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        string signalNodeKey,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        JsonElement signalPayload,
        DateTimeOffset now,
        string? inputIdentity = null)
    {
        try
        {
            return PlanEmbeddedKernelSignalConsumedCore(activations, routes, runIdentity, expectedRevision, signalNodeKey, currentState, currentLoops, runOriginJson, signalPayload, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return ReviewEmbeddedKernelDecision(
                expectedRevision,
                runIdentity,
                runOriginJson,
                currentState,
                currentLoops,
                WorkflowKernel.DecisionFailure.Of(error, WorkflowKernel.DecisionInputKind.Signal, signalNodeKey, inputIdentity ?? signalNodeKey),
                now);
        }
    }

    private static EmbeddedKernelTransition? PlanEmbeddedKernelSignalConsumedCore(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        string signalNodeKey,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        JsonElement signalPayload,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(runIdentity.Tenant, runIdentity.ActivationId, runIdentity.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        if (!plan.Table.Nodes.TryGetValue(signalNodeKey, out var node) || node.Kind != NodeKind.Signal)
        {
            return null;
        }

        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
        var signaledEdge = execution.Table.FindEdge(signalNodeKey, EdgeKind.Signaled)
            ?? throw new InvalidOperationException($"Signal node '{signalNodeKey}' has no compiled Signaled edge.");
        var signaledFunction = signaledEdge.Function
            ?? throw new InvalidOperationException($"Signal node '{signalNodeKey}' Signaled edge has no reducer function.");
        JsonElement nextState = execution.Bindings.Invoke(signaledFunction, [currentState, signalPayload]).Clone();
        var cursor = ResolveCursor(execution, signaledEdge.Target, nextState, currentLoops, stateAlreadyCloned: true);
        if (cursor.Node is null)
        {
            return new EmbeddedKernelTransition(
                expectedRevision,
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                "Succeeded",
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: cursor.End);
        }

        return PlanResolvedKernelCursor(
            execution,
            routes,
            expectedRevision,
            runIdentity,
            inputs,
            origin?.IngressActor,
            workClass,
            cursor,
            Guid.CreateVersion7(),
            projectedIntent: null,
            workId: Guid.CreateVersion7(),
            now);
    }

    /// <summary>
    /// Plans this input, and turns a plan that fails into a move to review with the evidence (DR-5). The plan is pure, so
    /// every exception other than a cancellation is a fault of the program, and the same input fails the same way on each
    /// try. The input stays stored, and no host plans it again.
    /// </summary>
    internal static EmbeddedKernelTransition? PlanEmbeddedKernelSignalTimeout(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowKernel.DueSleepCursor due,
        DateTimeOffset now)
    {
        try
        {
            return PlanEmbeddedKernelSignalTimeoutCore(activations, routes, due, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return ReviewDueKernelWait(due, WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Timer, due.CurrentNode, due.CursorId.ToString("D")), now);
        }
    }

    private static EmbeddedKernelTransition? PlanEmbeddedKernelSignalTimeoutCore(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowKernel.DueSleepCursor due,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(due.Tenant, due.Run.DeploymentId, due.Run.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        var runIdentity = new WorkflowRunIdentity(
            due.Tenant,
            due.Run.Scope,
            due.Run.Generation,
            new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion),
            due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };
        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(due.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(due.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        if (!plan.Table.Nodes.TryGetValue(due.CurrentNode, out var node) || node.Kind != NodeKind.Signal)
        {
            return null;
        }

        using var stateDoc = JsonDocument.Parse(due.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(due.LoopsJson) || due.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(due.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
        var timedOutEdge = execution.Table.FindEdge(due.CurrentNode, EdgeKind.TimedOut);
        JsonElement nextState = timedOutEdge?.Function is { } timeoutReducer
            ? execution.Bindings.Invoke(timeoutReducer, [state]).Clone()
            : state;
        var cursor = ResolveCursor(execution, timedOutEdge?.Target, nextState, loops, stateAlreadyCloned: true);
        if (cursor.Node is null)
        {
            string terminalStatus = timedOutEdge?.Target is not null ? "Succeeded" : "TimedOut";
            return new EmbeddedKernelTransition(
                due.Revision,
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                terminalStatus,
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: cursor.End);
        }

        return PlanResolvedKernelCursor(
            execution,
            routes,
            due.Revision,
            runIdentity,
            inputs,
            origin?.IngressActor,
            workClass,
            cursor,
            Guid.CreateVersion7(),
            projectedIntent: null,
            workId: Guid.CreateVersion7(),
            now);
    }

    /// <summary>
    /// Plans this input, and turns a plan that fails into a move to review with the evidence (DR-5). The plan is pure, so
    /// every exception other than a cancellation is a fault of the program, and the same input fails the same way on each
    /// try. The input stays stored, and no host plans it again.
    /// </summary>
    internal static EmbeddedKernelTransition? PlanEmbeddedKernelApprovalDecision(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        string approvalNodeKey,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        DurableApprovalOutcome outcome,
        DateTimeOffset now)
    {
        try
        {
            return PlanEmbeddedKernelApprovalDecisionCore(activations, routes, runIdentity, expectedRevision, approvalNodeKey, currentState, currentLoops, runOriginJson, outcome, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return ReviewEmbeddedKernelDecision(
                expectedRevision,
                runIdentity,
                runOriginJson,
                currentState,
                currentLoops,
                WorkflowKernel.DecisionFailure.Of(error, WorkflowKernel.DecisionInputKind.Approval, approvalNodeKey, outcome.ToString()),
                now);
        }
    }

    private static EmbeddedKernelTransition? PlanEmbeddedKernelApprovalDecisionCore(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        string approvalNodeKey,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        DurableApprovalOutcome outcome,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(runIdentity.Tenant, runIdentity.ActivationId, runIdentity.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        using var budget = BeginTransitionBudget(plan.Bindings);
        if (!plan.Table.Nodes.TryGetValue(approvalNodeKey, out var node) || node.Kind != NodeKind.Approval)
        {
            return null;
        }

        var execution = new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
        var edge = ApprovalResolution.Resolve(
            execution.Table,
            approvalNodeKey,
            outcome switch
            {
                DurableApprovalOutcome.Approved => LocalApprovalDecision.Approved,
                DurableApprovalOutcome.Rejected => LocalApprovalDecision.Rejected,
                DurableApprovalOutcome.TimedOut => LocalApprovalDecision.TimedOut,
                _ => throw new InvalidOperationException($"Unsupported approval outcome '{outcome}'."),
            });
        var cursor = ResolveCursor(execution, edge.Target, currentState, currentLoops);
        if (cursor.Node is null)
        {
            bool isChildRun = EmbeddedWorkflowKernelStore.TryExtractChildCallId(runIdentity.Scope).HasValue;
            string terminalStatus = isChildRun && edge.Kind != EdgeKind.Approved ? "Failed" : "Succeeded";
            return new EmbeddedKernelTransition(
                expectedRevision,
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                terminalStatus,
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: cursor.End,
                terminalApprovalGrant: node.ApprovalGrant);
        }

        return PlanResolvedKernelCursor(
            execution,
            routes,
            expectedRevision,
            runIdentity,
            inputs,
            origin?.IngressActor,
            workClass,
            cursor,
            Guid.CreateVersion7(),
            projectedIntent: null,
            workId: Guid.CreateVersion7(),
            now);
    }

    private static EmbeddedKernelTransition? TryPlanNonDispatchWaitTransition(
        CoordinatorExecution execution,
        int expectedRunRevision,
        WorkflowRunIdentity runIdentity,
        WorkflowActivationInputs inputs,
        string? ingressActor,
        WorkflowWorkClass? workClass,
        Cursor cursor,
        Guid nextCursorId,
        DateTimeOffset now,
        int? previousStepOutcome = null)
    {
        if (cursor.Node is null)
        {
            return null;
        }

        var targetNode = execution.Table.Nodes[cursor.Node];
        if (targetNode.Kind == NodeKind.Sleep)
        {
            (TimeSpan dur, DateTimeOffset wakeAt) = ComputeSleepDurationAndWake(execution, targetNode, cursor.State, now);
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Waiting",
                cursor.State,
                cursor.Iterations,
                nextCursorId,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                sleepNode: cursor.Node,
                sleepDuration: dur,
                sleepWakeAt: wakeAt,
                waitKind: KernelWaitKind.Sleep,
                previousStepOutcome: previousStepOutcome);
        }

        if (targetNode.Kind == NodeKind.Signal && targetNode.Signal is { } sigDef)
        {
            DateTimeOffset? timeoutAt = targetNode.Timeout is { } sigTimeout
                ? (sigTimeout < DateTimeOffset.MaxValue - now ? now + sigTimeout : DateTimeOffset.MaxValue)
                : null;
            Guid? wakeToken = timeoutAt.HasValue ? Guid.CreateVersion7() : null;
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Waiting",
                cursor.State,
                cursor.Iterations,
                nextCursorId,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                sleepNode: cursor.Node,
                sleepWakeAt: timeoutAt,
                waitKind: KernelWaitKind.Signal,
                signalName: sigDef.SignalName,
                signalPayloadSchema: sigDef.PayloadSchema,
                wakeToken: wakeToken,
                previousStepOutcome: previousStepOutcome,
                waitTimeout: targetNode.Timeout);
        }

        if (targetNode.Kind == NodeKind.Approval)
        {
            DateTimeOffset? timeoutAt = targetNode.Timeout is { } appTimeout
                ? (appTimeout < DateTimeOffset.MaxValue - now ? now + appTimeout : DateTimeOffset.MaxValue)
                : null;
            Guid? wakeToken = timeoutAt.HasValue ? Guid.CreateVersion7() : null;
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Waiting",
                cursor.State,
                cursor.Iterations,
                nextCursorId,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                sleepNode: cursor.Node,
                sleepWakeAt: timeoutAt,
                waitKind: KernelWaitKind.Approval,
                approvalRequiredGrant: targetNode.ApprovalGrant ?? string.Empty,
                wakeToken: wakeToken,
                previousStepOutcome: previousStepOutcome,
                waitTimeout: targetNode.Timeout);
        }

        if (targetNode.Kind == NodeKind.Subworkflow)
        {
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Waiting",
                cursor.State,
                cursor.Iterations,
                nextCursorId,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                sleepNode: cursor.Node,
                waitKind: KernelWaitKind.Subworkflow,
                previousStepOutcome: previousStepOutcome);
        }

        if (targetNode.Kind == NodeKind.Fork)
        {
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Waiting",
                cursor.State,
                cursor.Iterations,
                nextCursorId,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                sleepNode: cursor.Node,
                waitKind: KernelWaitKind.Fork,
                previousStepOutcome: previousStepOutcome);
        }

        if (targetNode.Kind == NodeKind.Join && runIdentity.Scope.Contains("\u001ffork:", StringComparison.Ordinal))
        {
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Succeeded",
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                previousStepOutcome: previousStepOutcome);
        }

        return null;
    }

    internal static CoordinatorExecution? CreateKernelExecutionStatic(
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity runIdentity,
        string? runOriginJson,
        DateTimeOffset now)
    {
        var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(runIdentity.Tenant, runIdentity.ActivationId, runIdentity.GraphDigest);
        if (activation is null)
        {
            return null;
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(now, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: now,
            ingressActor: origin?.IngressActor);
        return new CoordinatorExecution(
            plan.Table,
            plan.Planner,
            plan.Bindings,
            plan.Activation,
            plan.Inputs,
            plan.IngressActor,
            workClass);
    }

    internal static (string? Node, string? End, JsonElement State, ImmutableDictionary<string, int> Iterations) ResolveKernelCursorStatic(
        CoordinatorExecution execution,
        string? targetNode,
        JsonElement state,
        ImmutableDictionary<string, int> iterations,
        bool stateAlreadyCloned = false)
    {
        var resolved = ResolveCursor(execution, targetNode, state, iterations, stateAlreadyCloned);
        return (resolved.Node, resolved.End, resolved.State, resolved.Iterations);
    }

    internal static EmbeddedKernelTransition? PlanResolvedKernelCursorStatic(
        CoordinatorExecution execution,
        DurableDispatchRoutes? routes,
        int expectedRunRevision,
        WorkflowRunIdentity runIdentity,
        string? nodeKey,
        JsonElement state,
        ImmutableDictionary<string, int> iterations,
        DateTimeOffset now,
        string terminalStatusWhenNull = "Succeeded",
        string? terminalEndNode = null,
        Guid? terminalChildCall = null)
    {
        if (nodeKey is null)
        {
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                execution.Inputs,
                execution.IngressActor,
                execution.WorkClass,
                terminalStatusWhenNull,
                state,
                iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                terminalEndNode: terminalEndNode,
                terminalChildCall: terminalChildCall);
        }

        var cursor = new Cursor(nodeKey, state, iterations);
        return PlanResolvedKernelCursor(
            execution,
            routes,
            expectedRunRevision,
            runIdentity,
            execution.Inputs,
            execution.IngressActor,
            execution.WorkClass,
            cursor,
            Guid.CreateVersion7(),
            projectedIntent: null,
            workId: Guid.CreateVersion7(),
            now);
    }

    private static EmbeddedKernelTransition? PlanResolvedKernelCursor(
        CoordinatorExecution execution,
        DurableDispatchRoutes? routes,
        int expectedRunRevision,
        WorkflowRunIdentity runIdentity,
        WorkflowActivationInputs inputs,
        string? ingressActor,
        WorkflowWorkClass? workClass,
        Cursor cursor,
        Guid nextCursorId,
        DispatchIntent? projectedIntent,
        Guid workId,
        DateTimeOffset now,
        int? previousStepOutcome = null)
    {
        if (TryPlanNonDispatchWaitTransition(
            execution,
            expectedRunRevision,
            runIdentity,
            inputs,
            ingressActor,
            workClass,
            cursor,
            nextCursorId,
            now,
            previousStepOutcome) is { } waitTransition)
        {
            return waitTransition;
        }

        var nextIntent = projectedIntent ?? Prepare(execution, runIdentity, cursor, nextCursorId);
        if (nextIntent is null)
        {
            return null;
        }

        int? currentPrevOutcome = previousStepOutcome;
        int simulatedRevision = expectedRunRevision + 1;
        var portableCost = execution.Bindings is PortableFunctions pf ? pf.CostOf(execution.Table) : null;
        PortableBudget.Scope rolloverBudget = default;
        try
        {
            for (int hop = 0; hop < 64 && nextIntent.AdmissionDeadline <= now; hop++, simulatedRevision++)
            {
                ProcessTable(execution, nextIntent, portableCost, ref rolloverBudget);

                var expiredNotice = new OutcomeNotification(nextIntent.Address, workId, 1);
                var expiredVisit = new DispatchVisit(nextIntent, DispatchPhase.AwaitingOutcome) { WorkId = workId };
                var expiredOutcome = new CommittedDispatchOutcome(expiredNotice, EdgeKind.Failure, Detail: "DeadlineElapsed");
                var expiredDecision = execution.Planner.Plan(
                    expiredNotice,
                    new ContinuationObservation(
                        simulatedRevision,
                        runIdentity.Generation,
                        expiredVisit,
                        cursor.State,
                        CurrentWorkRevision: 1,
                        expiredOutcome));
                if (expiredDecision.Mutation is not { } expiredMutation)
                {
                    return new EmbeddedKernelTransition(
                        expectedRunRevision,
                        runIdentity,
                        inputs,
                        ingressActor,
                        workClass,
                        "Failed",
                        cursor.State,
                        cursor.Iterations,
                        nextCursorId: null,
                        nextIntent: null,
                        deterministicRunId: null,
                        originJson: null,
                        previousStepOutcome: currentPrevOutcome);
                }

                cursor = ResolveCursor(execution, expiredMutation.NextNode, expiredMutation.State, cursor.Iterations, stateAlreadyCloned: true);
                if (cursor.Node is null)
                {
                    return new EmbeddedKernelTransition(
                        expectedRunRevision,
                        runIdentity,
                        inputs,
                        ingressActor,
                        workClass,
                        "Failed",
                        cursor.State,
                        cursor.Iterations,
                        nextCursorId: null,
                        nextIntent: null,
                        deterministicRunId: null,
                        originJson: null,
                        terminalEndNode: cursor.End,
                        terminalDispatch: cursor.End is not null ? expiredNotice : null,
                        previousStepOutcome: currentPrevOutcome);
                }

                currentPrevOutcome = (int)AllocationOutcomeKind.Failed;
                nextCursorId = expiredMutation.NextCursorId ?? Guid.CreateVersion7();
                if (TryPlanNonDispatchWaitTransition(
                    execution,
                    expectedRunRevision,
                    runIdentity,
                    inputs,
                    ingressActor,
                    workClass,
                    cursor,
                    nextCursorId,
                    now,
                    currentPrevOutcome) is { } fallbackWaitTransition)
                {
                    return fallbackWaitTransition;
                }

                nextIntent = expiredMutation.NextIntent ?? Prepare(execution, runIdentity, cursor, nextCursorId);
                if (nextIntent is null)
                {
                    return null;
                }
            }
        }
        finally
        {
            rolloverBudget.Dispose();
        }

        if (nextIntent.AdmissionDeadline <= now)
        {
            return new EmbeddedKernelTransition(
                expectedRunRevision,
                runIdentity,
                inputs,
                ingressActor,
                workClass,
                "Failed",
                cursor.State,
                cursor.Iterations,
                nextCursorId: null,
                nextIntent: null,
                deterministicRunId: null,
                originJson: null,
                previousStepOutcome: currentPrevOutcome);
        }

        string? nextTargetPool = routes?.Find(runIdentity.GraphDigest, nextIntent.Job)?.Pool;
        return new EmbeddedKernelTransition(
            expectedRunRevision,
            runIdentity,
            inputs,
            ingressActor,
            workClass,
            "Running",
            cursor.State,
            cursor.Iterations,
            nextCursorId,
            nextIntent,
            deterministicRunId: null,
            originJson: null,
            targetPool: nextTargetPool,
            previousStepOutcome: currentPrevOutcome);

        static void ProcessTable(
            CoordinatorExecution execution,
            DispatchIntent nextIntent,
            PortableWorkflowCost? portableCost,
            ref PortableBudget.Scope rolloverBudget)
        {
            if (!(portableCost is not null
                && PortableBudget.Current is { } activeBudget
                && execution.Table.FindEdge(nextIntent.Node, EdgeKind.Failure) is not null
                && !activeBudget.Fits(portableCost.Hop(nextIntent.Node, EdgeKind.Failure))))
            {
                return;
            }

            rolloverBudget.Dispose();
            rolloverBudget = PortableBudget.Begin();
        }
    }

    internal sealed class EmbeddedKernelTransition : WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.Transition
    {
        private readonly int expectedRunRevision;
        private readonly WorkflowRunIdentity runIdentity;
        private readonly WorkflowActivationInputs inputs;
        private readonly string? ingressActor;
        private readonly WorkflowWorkClass? workClass;
        private readonly string status;
        private readonly JsonElement state;
        private readonly ImmutableDictionary<string, int> loopIterations;
        private readonly Guid? nextCursorId;
        private readonly DispatchIntent? nextIntent;
        private readonly Guid? deterministicRunId;
        private readonly string? originJson;
        private readonly string? sleepNode;
        private readonly TimeSpan? sleepDuration;
        private readonly DateTimeOffset? sleepWakeAt;
        private readonly string? targetPool;
        private readonly KernelWaitKind waitKind;
        private readonly string? signalName;
        private readonly string? signalPayloadSchema;
        private readonly string? approvalRequiredGrant;
        private readonly Guid? wakeToken;
        private readonly string? customStagedJson;
        private readonly string? terminalEndNode;
        private readonly WorkflowApprovalDocument? terminalApproval;
        private readonly string? terminalApprovalGrant;
        private readonly OutcomeNotification? terminalDispatch;
        private readonly Guid? terminalChildCall;
        private readonly int? previousStepOutcome;
        private readonly TimeSpan? waitTimeout;
        private string? cachedStateJson;
        private string? cachedLoopsJson;
        private string? cachedStagedJson;
        private IReadOnlyList<WorkflowKernel.KernelSideRecord>? carriedRecords;
        private IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords;
        private bool sideRecordsBuilt;

        public EmbeddedKernelTransition(
            int expectedRunRevision,
            WorkflowRunIdentity runIdentity,
            WorkflowActivationInputs inputs,
            string? ingressActor,
            WorkflowWorkClass? workClass,
            string status,
            JsonElement state,
            ImmutableDictionary<string, int> loopIterations,
            Guid? nextCursorId,
            DispatchIntent? nextIntent,
            Guid? deterministicRunId,
            string? originJson,
            string? sleepNode = null,
            TimeSpan? sleepDuration = null,
            DateTimeOffset? sleepWakeAt = null,
            string? targetPool = null,
            KernelWaitKind waitKind = KernelWaitKind.None,
            string? signalName = null,
            string? signalPayloadSchema = null,
            string? approvalRequiredGrant = null,
            Guid? wakeToken = null,
            string? customStagedJson = null,
            string? terminalEndNode = null,
            WorkflowApprovalDocument? terminalApproval = null,
            string? terminalApprovalGrant = null,
            OutcomeNotification? terminalDispatch = null,
            Guid? terminalChildCall = null,
            int? previousStepOutcome = null,
            TimeSpan? waitTimeout = null)
        {
            this.expectedRunRevision = expectedRunRevision;
            this.runIdentity = runIdentity;
            this.inputs = inputs;
            this.ingressActor = ingressActor;
            this.workClass = workClass;
            this.status = status;
            this.state = state;
            this.loopIterations = loopIterations;
            this.nextCursorId = nextCursorId;
            this.nextIntent = nextIntent;
            this.deterministicRunId = deterministicRunId;
            this.originJson = originJson;
            this.sleepNode = sleepNode;
            this.sleepDuration = sleepDuration;
            this.sleepWakeAt = sleepWakeAt;
            this.targetPool = targetPool;
            this.waitKind = waitKind == KernelWaitKind.None && sleepNode is not null ? KernelWaitKind.Sleep : waitKind;
            this.signalName = signalName;
            this.signalPayloadSchema = signalPayloadSchema;
            this.approvalRequiredGrant = approvalRequiredGrant;
            this.wakeToken = wakeToken;
            this.customStagedJson = customStagedJson;
            this.terminalEndNode = terminalEndNode;
            this.terminalApproval = terminalApproval;
            this.terminalApprovalGrant = terminalApprovalGrant;
            this.terminalDispatch = terminalDispatch;
            this.terminalChildCall = terminalChildCall;
            this.previousStepOutcome = previousStepOutcome;
            this.waitTimeout = waitTimeout;
        }

        /// <summary>
        /// Gets the time that a sleep waits, or the authored timeout of a signal wait or of an approval. The kernel function
        /// adds it to its own clock sample, so the clock of the host moves no due time.
        /// </summary>
        internal WorkflowWorkClass? WorkClass => this.workClass;

        internal TimeSpan? WaitDelay => this.waitKind == KernelWaitKind.Sleep ? this.sleepDuration : this.waitTimeout;

        internal string? TerminalEndNode => this.terminalEndNode;

        /// <summary>
        /// Gets the worker effect identity that the next step inherits, or null. Only a transition with its own staged
        /// dispatch (a compensation or a rollback step) names one; the planned form of a dispatch never does, so the
        /// staged text is read only for such a transition.
        /// </summary>
        internal Guid? StagedInheritedEffectId => this.customStagedJson is { Length: > 0 } custom
            ? JsonSerializer.Deserialize(custom, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)?.InheritedEffectId
            : null;

        internal WorkflowApprovalDocument? TerminalApproval => this.terminalApproval;

        internal string? TerminalApprovalGrant => this.terminalApprovalGrant;

        internal OutcomeNotification? TerminalDispatch => this.terminalDispatch;

        internal Guid? TerminalChildCall => this.terminalChildCall;

        internal EmbeddedKernelTransition WithTerminalApproval(WorkflowApprovalDocument approval, string? grant) =>
            new(
                this.expectedRunRevision,
                this.runIdentity,
                this.inputs,
                this.ingressActor,
                this.workClass,
                this.status,
                this.state,
                this.loopIterations,
                this.nextCursorId,
                this.nextIntent,
                this.deterministicRunId,
                this.originJson,
                this.sleepNode,
                this.sleepDuration,
                this.sleepWakeAt,
                this.targetPool,
                this.waitKind,
                this.signalName,
                this.signalPayloadSchema,
                this.approvalRequiredGrant,
                this.wakeToken,
                this.customStagedJson,
                this.terminalEndNode,
                approval,
                grant ?? this.terminalApprovalGrant,
                this.terminalDispatch,
                this.terminalChildCall,
                this.previousStepOutcome,
                this.waitTimeout)
            {
                Failure = this.Failure,
            };

        internal WorkflowRunIdentity RunIdentity => this.runIdentity;

        /// <summary>
        /// Gets the evidence of a decision that failed (DR-5), or null. A transition with evidence moves the run to
        /// <c>ReviewRequired</c> and keeps its input, or, with a failed outcome, records why the result of a job did not fit.
        /// The evidence commits as a side record with the transition.
        /// </summary>
        internal WorkflowKernel.DecisionFailure? Failure { get; init; }

        internal JsonElement StateElement => this.state;

        internal ImmutableDictionary<string, int> LoopIterations => this.loopIterations;

        internal DispatchIntent? NextIntent => this.nextIntent;

        internal string? TargetPool => this.targetPool;

        internal KernelWaitKind WaitKind => this.waitKind;

        internal string? SignalName => this.signalName;

        internal string? SignalPayloadSchema => this.signalPayloadSchema;

        internal string? ApprovalRequiredGrant => this.approvalRequiredGrant;

        internal Guid? WakeToken => this.wakeToken;

        internal override int ExpectedRunRevision => this.expectedRunRevision;

        /// <summary>
        /// Gets the rows that commit with this transition: the settlement of the child or the fork arm that it ends
        /// (defect B-2), and the terminal messages that a folded fork carries. Null when it has none.
        /// </summary>
        /// <remarks>
        /// Each route that commits the transition sends these rows in the same commit: the lanes, the wait-input
        /// commands, the composition command and <c>commit_transition_v1</c> through their side arrays.
        /// </remarks>
        internal override IReadOnlyList<WorkflowKernel.KernelSideRecord>? SideRecords
        {
            get
            {
                if (!this.sideRecordsBuilt)
                {
                    var settlement = this.NextNode is null
                        ? EmbeddedWorkflowKernelStore.SettlementOf(this.runIdentity.Scope, this.status)
                        : null;
                    var records = settlement is { } record
                        ? (this.carriedRecords is { Count: > 0 } carried ? [.. carried, record] : [record])
                        : this.carriedRecords;
                    this.sideRecords = this.Failure is { } failure
                        ? [.. records ?? [], WorkflowKernel.KernelSideRecord.DecisionFailed(failure)]
                        : records;
                    this.sideRecordsBuilt = true;
                }

                return this.sideRecords;
            }
        }

        /// <summary>Gets the rows that <see cref="Carry"/> added. They do not include the settlement of this end or its failure.</summary>
        internal IReadOnlyList<WorkflowKernel.KernelSideRecord>? CarriedRecords => this.carriedRecords;

        /// <summary>Adds rows that must commit with this transition: the terminal messages of fork arms that ended at entry.</summary>
        internal void Carry(IReadOnlyList<WorkflowKernel.KernelSideRecord> records)
        {
            this.carriedRecords = this.carriedRecords is { Count: > 0 } held ? [.. held, .. records] : records;
            this.sideRecordsBuilt = false;
        }

        internal override string? NextNode => this.nextIntent?.Node ?? this.sleepNode;

        internal override bool HasDispatch => this.nextIntent is not null;

        internal override bool CanDirect => this.nextIntent is not null;

        internal override string? DeadlineUtc => this.nextIntent?.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

        internal override string Status => this.status;

        internal override bool IsSettled => this.nextIntent is null && this.sleepNode is null;

        internal override DateTimeOffset? WakeAtUtc => this.sleepWakeAt;

        internal override string StateJson => this.cachedStateJson ??= this.state.GetRawText();

        internal override string LoopsJson => this.cachedLoopsJson ??= this.loopIterations.IsEmpty
            ? "{}"
            : JsonSerializer.Serialize(this.loopIterations, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32);

        internal override string VisitedJson => this.NextNode is { } visitedNode
            ? JsonSerializer.Serialize([visitedNode], DurableDefaultJsonContext.Default.StringArray)
            : "[]";

        internal override string StagedJson => this.cachedStagedJson ??= this.customStagedJson
            ?? (this.nextIntent is { } intent && this.nextCursorId is { } cid
                ? JsonSerializer.Serialize(
                    new EmbeddedKernelStagedDispatch(
                        cid,
                        intent.InvocationId,
                        EmbeddedKernelStagedDispatch.CompactKey(intent.InvocationId, intent.OperationKey),
                        intent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                        PreviousStepOutcome: this.previousStepOutcome),
                    DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)
                : (this.sleepNode is not null && this.nextCursorId is { } scid
                    ? JsonSerializer.Serialize(
                        new EmbeddedKernelStagedDispatch(
                            scid,
                            WakeAtUtc: this.sleepWakeAt?.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                            Duration: this.sleepDuration is { } sd ? sd.ToString("c", CultureInfo.InvariantCulture) : null,
                            PreviousStepOutcome: this.previousStepOutcome),
                        DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)
                    : (this.previousStepOutcome is not null
                        ? JsonSerializer.Serialize(
                            new EmbeddedKernelStagedDispatch(Guid.Empty, PreviousStepOutcome: this.previousStepOutcome),
                            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)
                        : string.Empty)));

        internal override Guid? DeterministicRunId => this.deterministicRunId;

        internal override Guid? PreparedInvocationId => this.nextIntent?.InvocationId ?? this.nextCursorId;

        internal override string? RunOriginJson => this.originJson;

        internal override EmbeddedKernelStepPayload CreatePayload(
            WorkflowKernel.Run run,
            int revision,
            Guid invocationId,
            Guid effectId,
            string effectScope)
        {
            var intent = this.nextIntent
                ?? throw new InvalidOperationException("Prepared kernel transition has no next intent.");
            if (intent.InvocationId == Guid.Empty && invocationId != Guid.Empty)
            {
                intent = intent with { InvocationId = invocationId };
            }

            return new EmbeddedKernelStepPayload(
                this.runIdentity,
                this.inputs,
                this.ingressActor,
                this.workClass,
                revision,
                this.state,
                this.loopIterations,
                intent,
                effectId,
                effectScope,
                Attempt: 1);
        }

        internal override AllocationRequest BuildAllocation(string tenant, WorkflowKernel.Run run, int revision, string effectScope) =>
            throw new NotSupportedException("Embedded workflow kernel queues denied starts in bifrost_server.workflow_queue.");

        internal override EmbeddedKernelStartOutcome Started(string tenant, WorkflowKernel.Run run, Guid runId, DateTimeOffset startedAt) =>
            new(true, runId, startedAt, this.nextIntent);
    }
}
