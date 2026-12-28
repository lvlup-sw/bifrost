// =============================================================================
// <copyright file="WorkflowTransactions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Runs workflow database writes and durable messages in a single PostgreSQL transaction.</summary>
public sealed partial class WorkflowTransactions
{
    private readonly NpgsqlDataSource dataSource;

    internal IServiceProvider Services => this.services;

    internal Hosting.DurableWorkerDrain? Drain { get; }

    internal Supervisor.FailureCodePolicy? FailureCodes { get; }

    internal ExecutionDiagnostics? Diagnostics { get; }

    internal DurableTerminalMessages TerminalMessages => this.services.GetRequiredService<DurableTerminalMessages>();

    internal DurableCapacityWakes? CapacityWakes => this.services.GetService<DurableCapacityWakes>();

    internal DurableDispatchRoutes? DispatchRoutes => this.services.GetService<DurableDispatchRoutes>();

    internal DurableCompletionBatch? CompletionBatch => this.services.GetService<DurableCompletionBatch>();

    internal bool RecordHistoryEnabled => this.recordHistory;

    internal DurableEagerCoordinatorBridge? EagerBridge => this.services.GetService<DurableEagerCoordinatorBridge>();

    internal DirectStepExecutionHub? DirectStepHub => this.services.GetService<DirectStepExecutionHub>();

    internal EmbeddedWorkflowKernelService? EmbeddedKernel
    {
        get
        {
            if (!this.embeddedKernelResolved)
            {
                this.embeddedKernel = this.services.GetService<EmbeddedWorkflowKernelService>();
                this.embeddedKernelResolved = true;
            }

            return this.embeddedKernel;
        }
    }

    internal IDurableCompensationEvidence ScopedCompensationEvidence =>
        this.scopedCompensationEvidence ??= new ScopedCompensationEvidenceProvider(this.services);

    private ScopedCompensationEvidenceProvider? scopedCompensationEvidence;
    private IDurableInboxTransaction? inboxTransaction;
    private IDurableTransactionOutbox? transactionOutbox;

    internal IDurableInboxTransaction InboxTransaction =>
        this.inboxTransaction ??= this.services.GetService<IDurableInboxTransaction>()
            ?? throw new InvalidOperationException("IDurableInboxTransaction is missing. Call AddBifrostDurableWorkflow or register IDurableInboxTransaction explicitly.");

    internal IDurableTransactionOutbox TransactionOutbox =>
        this.transactionOutbox ??= this.services.GetService<IDurableTransactionOutbox>()
            ?? throw new InvalidOperationException("IDurableTransactionOutbox is missing. Call AddBifrostDurableWorkflow or register IDurableTransactionOutbox explicitly.");

    internal ITransactionObserver? Observer => this.observer;

    internal bool CanFuseWithObserver =>
        this.recovery is null && (this.observer is null || this.EagerBridge?.Options.AllowObserverOnFusedContinuation == true);

    internal IPoolWakeNotifier? WakeNotifier =>
        this.services.GetService<IPoolWakeNotifier>()
        ?? this.services.GetService<PostgresWakeNotifier>();

    internal bool FastPathEnabled => this.observer is null && this.recovery is null;

    /// <summary>
    /// Gets whether the kernel can fence its calls on this host: the host has no recovery session, or the fence of its
    /// session is enrolled for the data source of these transactions (DR-10). Inputs to kernel runs, such as signals and
    /// approval decisions, go to the kernel then.
    /// </summary>
    /// <remarks>
    /// The kernel finds its fence by the data source that it writes through. When these transactions carry a recovery
    /// session that the kernel can fence, and the embedded kernel of the host runs, but no fence of that session is
    /// enrolled for their data source, the kernel would write with no fence. That is refused with a
    /// <see cref="RecoveryGateException"/> before any write (U-15). A host whose kernel does not run sends no kernel call,
    /// as before task 4.2.
    /// </remarks>
    internal bool KernelFenceSupported
    {
        get
        {
            if (this.recovery is null)
            {
                return true;
            }

            if (!KernelRecoveryFence.Supports(this.recovery))
            {
                return false;
            }

            if (KernelRecoveryFence.Of(this.dataSource) is { } fence && ReferenceEquals(fence.Session.Gate, this.recovery.Gate))
            {
                return true;
            }

            return this.EmbeddedKernel is { IsReady: true }
                ? throw new RecoveryGateException("The workflow kernel has no recovery fence of this session for the data source of these transactions, so it refuses to write.")
                : false;
        }
    }

    /// <summary>
    /// Gets whether workflow runs go to the embedded kernel. A host with a recovery session runs the kernel too when the
    /// kernel can fence its calls under the gate of the session (DR-10): the managed gate and the independent gate.
    /// </summary>
    internal bool KernelPathEnabled =>
        this.KernelFenceSupported &&
        this.EmbeddedKernel is { IsReady: true };

    // Batched grants enlist no per-scope recovery permit, so a host with a recovery session keeps the per-visit path. Unset,
    // the option follows supervisor polling: outcomes on a batch pool no longer refill, so only a polling host may batch.
    internal bool BatchDispatchAvailable =>
        this.recovery is null &&
        (this.EagerBridge?.Options.BatchDispatch
            ?? (this.services.GetService<Supervisor.SupervisorPollingPolicy>() is not null
                || (this.services.GetService<DirectStepExecutionActive>() is not null
                    && this.services.GetService<IStepExecutor>() is not null
                    && (this.services.GetService<StepExecutionOptions>() is not null
                        || this.services.GetService<ManualSupervisionMarker>() is null))));

    internal TimeProvider Clock => this.clock;

    internal Supervisor.SupervisorRefillSlot? RefillSlot { get; init; }

    internal NpgsqlDataSource DataSource => this.dataSource;

    internal VisitAndResultStore DocumentStore => this.documents;

    internal VisitAndResultSession OpenTransactionDocuments(NpgsqlTransaction transaction) =>
        this.documents.LightweightSession(transaction);
    private readonly VisitAndResultStore documents;
    private readonly bool recordHistory;
    private readonly IServiceProvider services;
    private readonly ILogger<WorkflowTransactions> logger;
    private readonly TimeProvider clock;
    private readonly ITransactionObserver? observer;
    private readonly RecoveryRuntimeSession? recovery;
    private EmbeddedWorkflowKernelService? embeddedKernel;
    private volatile bool embeddedKernelResolved;

    /// <summary>Initializes the workflow transaction owner for a private PostgreSQL database.</summary>
    /// <param name="dataSource">The Bifrost data source for the shared PostgreSQL database.</param>
    /// <param name="documents">The visit and result store for the service schema.</param>
    /// <param name="services">The host service provider with durable PostgreSQL storage and routes.</param>
    /// <param name="logger">The logger for post-commit recovery diagnostics.</param>
    /// <param name="clock">The clock for retaining acknowledged inbox messages.</param>
    /// <param name="observer">The optional transaction checkpoint observer.</param>
    /// <param name="recovery">The independently issued recovery epoch, when configured.</param>
    public WorkflowTransactions(
        NpgsqlDataSource dataSource,
        VisitAndResultStore documents,
        IServiceProvider services,
        ILogger<WorkflowTransactions> logger,
        TimeProvider? clock = null,
        ITransactionObserver? observer = null,
        RecoveryRuntimeSession? recovery = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(documents);
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(logger);
        this.dataSource = dataSource;
        this.documents = documents;
        this.services = services;
        this.Drain = services.GetService<Hosting.DurableWorkerDrain>();
        this.FailureCodes = services.GetService<Supervisor.FailureCodePolicy>();
        this.Diagnostics = services.GetService<ExecutionDiagnostics>();
        this.recordHistory = services.GetService<WorkflowHistoryRecorder>() is not null;
        this.logger = logger;
        this.clock = clock ?? TimeProvider.System;
        this.observer = observer;
        this.recovery = recovery;
    }

    /// <summary>Executes, commits and observes a single workflow transition.</summary>
    /// <typeparam name="T">The result type of the domain writes.</typeparam>
    /// <param name="step">The named workflow transaction.</param>
    /// <param name="invocationId">The stable invocation identity.</param>
    /// <param name="incoming">The persisted inbound durable envelope, if this transition consumes a message.</param>
    /// <param name="work">Stages immediate SQL, document operations and durable messages.</param>
    /// <param name="cancellationToken">Cancels work until the PostgreSQL commit begins.</param>
    /// <returns>The result produced by the committed transition.</returns>
    /// <remarks>
    /// The caller must retry an uncertain commit with the original identities. A post-commit interruption
    /// can leave delivery pending. Committed messages remain recoverable by the durable outbox.
    /// </remarks>
    public Task<T> ExecuteAsync<T>(
        ExecutionTransaction step,
        Guid invocationId,
        DurableMessageEnvelope? incoming,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default) =>
        this.ExecuteScopedAsync(step, invocationId, incoming, null, work, cancellationToken);

    internal bool SharesBoundary(WorkflowTransactions other) =>
        ReferenceEquals(this.dataSource, other.dataSource) && ReferenceEquals(this.documents, other.documents) &&
        ReferenceEquals(this.services, other.services) && ReferenceEquals(this.recovery, other.recovery) &&
        ReferenceEquals(this.observer, other.observer);

    internal bool RecoveryEnabled => this.recovery is not null;

    internal ManagedRecoveryRuntimeGate? ManagedGate => this.recovery?.Gate as ManagedRecoveryRuntimeGate;

    internal RecoveryEpoch? RecoveryEpoch => this.recovery?.Epoch;

    // A managed gate can hold the send back after a restore. Null releases the send.
    internal async Task<WorkflowEffectObservation?> RecordExternalEffectSendAsync(WorkflowEffectCase effect, RecoveryEpoch? prepared,
        CancellationToken cancellationToken)
    {
        switch (this.recovery)
        {
            case null:
                return null;
            case { Gate: PostgresRecoveryRuntimeGate gate } session:
                await gate.RecordExternalEffectSendAsync(session.Epoch, effect, cancellationToken);
                return null;
            case { Gate: ManagedRecoveryRuntimeGate managed } session:
                return await managed.AuthorizeSendAsync(prepared ?? session.Epoch, effect, cancellationToken);
            default:
                throw new RecoveryGateException("Protected external sends require an independent send journal.");
        }
    }

    // A request cancellation must not interrupt the caller-owned commit after it starts.
    // Durable envelope delivery can recover separately. The transaction already committed.
    /// <summary>Executes a workflow transition under the corresponding independently recoverable scope.</summary>
    public Task<T> ExecuteScopedAsync<T>(
        ExecutionTransaction step,
        Guid invocationId,
        DurableMessageEnvelope? incoming,
        RecoveryScope? scope,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default)
    {
        if (work is null)
        {
            return Task.FromException<T>(new ArgumentNullException(nameof(work)));
        }

        return this.ExecuteScopedAsync(step, invocationId, incoming, scope, work,
            static (callback, context, token) => callback(context, token), cancellationToken);
    }

    /// <summary>Executes a transition with a static callback and explicit state.</summary>
    internal Task<T> ExecuteAsync<TState, T>(
        ExecutionTransaction step,
        Guid invocationId,
        DurableMessageEnvelope? incoming,
        TState state,
        Func<TState, WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default) =>
        this.ExecuteScopedAsync(step, invocationId, incoming, null, state, work, cancellationToken);

    /// <summary>Enlists one transition without allocating a closure for its input values.</summary>
    internal async Task<T> ExecuteScopedAsync<TState, T>(
        ExecutionTransaction step,
        Guid invocationId,
        DurableMessageEnvelope? incoming,
        RecoveryScope? scope,
        TState state,
        Func<TState, WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(invocationId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(work);
        var outboxFactory = this.TransactionOutbox;
        var inbox = this.InboxTransaction;
        if (incoming is not null && !inbox.IsValidIncoming(incoming))
        {
            throw new InvalidOperationException("An inbound workflow envelope must already belong to this durable inbox.");
        }

        using var transactionActivity = new DurableTracing.QuietScope(DurableTracing.StartTransaction(step, invocationId, incoming));
        if (this.observer is not null)
        {
            await this.observer.ReachAsync(new TransactionCheckpoint(
                step, TransactionMoment.BeforeBegin, invocationId.ToString("N")), cancellationToken);
        }

        await using var permit = this.recovery is null ? null : await this.recovery.EnterWorkloadAsync(scope, step switch
        {
            ExecutionTransaction.Request => RecoveryMutation.Ingress,
            ExecutionTransaction.Admit => RecoveryMutation.Claim,
            ExecutionTransaction.Outcome or ExecutionTransaction.Resume => RecoveryMutation.WorkflowWrite,
            _ => throw new ArgumentOutOfRangeException(nameof(step)),
        }, invocationId, cancellationToken);
        T result;
        IDurableOutboxSession outbox;
        List<AdmissionResult>? stagedAdmissions;
        HashSet<string>? stagedPoolWakes;
        HashSet<string>? stagedQueuedCarrierWakes;
        List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims;
        List<IOutboxFlushHandle>? stagedFlushHandles;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        await using (var session = this.documents.LightweightSession(transaction))
        {
            var connection = connectionScope.Connection;
            outbox = await outboxFactory.EnlistAsync(transaction, cancellationToken);
            await using var context = new WorkflowTransactionContext(
                transaction, session, outbox, step, invocationId, this.observer, this.recovery, this.recordHistory)
            {
                BatchDispatch = this.BatchDispatchAvailable,
                PermitEpoch = permit is ManagedRecoveryRuntimeGate.ManagedPermit managed ? managed.Epoch : this.recovery?.Epoch,
            };

            result = await work(state, context, cancellationToken);
            await session.SaveChangesAsync(cancellationToken);
            await context.ObserveWriteAsync("documents", cancellationToken);
            if (incoming is not null)
            {
                var keepUntil = this.clock.GetUtcNow().Add(inbox.KeepAfterHandling);
                await inbox.MarkHandledAsync(connection, transaction, incoming, keepUntil, cancellationToken);
                await context.ObserveWriteAsync("inbox", cancellationToken);
            }

            await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, cancellationToken);
            await context.StageChildScopeReceiptsAsync(cancellationToken);
            await context.ObserveAsync(TransactionMoment.BeforeCommit, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                await FencedCommit.CommitOnceAsync(transaction, CancellationToken.None);
            }
            catch (NpgsqlException exception) when (exception is not PostgresException server
                || server.SqlState is PostgresErrorCodes.StatementCompletionUnknown or PostgresErrorCodes.TransactionResolutionUnknown)
            {
                throw new WorkflowCommitUncertainException(step, invocationId, exception);
            }

            if (permit is not null)
            {
                await permit.RecordCommittedAsync(CancellationToken.None);
            }

            await context.RecordChildScopesCommittedAsync();
            if (incoming is not null)
            {
                inbox.ConfirmCommitted(incoming);
            }

            await context.ObserveAsync(TransactionMoment.AfterCommit, cancellationToken);
            context.ConfirmRefills();
            stagedAdmissions = context.TakeStagedAdmissions();
            stagedPoolWakes = context.TakeStagedPoolWakes();
            stagedQueuedCarrierWakes = context.TakeStagedQueuedCarrierWakes();
            stagedDirectStepClaims = context.TakeStagedDirectStepClaims();
            stagedFlushHandles = TakePostCommitFlushHandles(context);
        }

        await this.CompleteCommittedAsync(step, invocationId, outbox, stagedAdmissions, stagedPoolWakes, stagedDirectStepClaims, stagedFlushHandles);
        if (stagedQueuedCarrierWakes is not null)
        {
            foreach (string pool in stagedQueuedCarrierWakes)
            {
                EmbeddedWorkflowKernelService.WakeQueuedCarrierPool(this.EmbeddedKernel, this.dataSource, pool);
            }
        }

        return result;
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<WorkflowTransactionContext, List<IOutboxFlushHandle>> PostCommitFlushHandles = new();

    internal static void RegisterPostCommitFlushHandle(WorkflowTransactionContext context, IOutboxFlushHandle handle)
    {
        var list = PostCommitFlushHandles.GetOrCreateValue(context);
        lock (list)
        {
            list.Add(handle);
        }
    }

    internal static List<IOutboxFlushHandle>? TakePostCommitFlushHandles(WorkflowTransactionContext context)
    {
        if (!PostCommitFlushHandles.TryGetValue(context, out var list))
        {
            return null;
        }

        PostCommitFlushHandles.Remove(context);
        lock (list)
        {
            return list.Count == 0 ? null : [.. list];
        }
    }

    private async Task CompleteCommittedAsync(ExecutionTransaction step, Guid invocationId, IDurableOutboxSession outbox,
        List<AdmissionResult>? stagedAdmissions, HashSet<string>? stagedPoolWakes,
        List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims,
        List<IOutboxFlushHandle>? stagedFlushHandles = null)
    {
        try
        {
            await outbox.FlushOutgoingMessagesAsync();
        }
        catch (Exception exception)
        {
            LogFlushFailure(this.logger, step, invocationId, exception);
        }

        if (stagedFlushHandles is not null)
        {
            await ProcessStagedFlushHandlesAsync(stagedFlushHandles, step, invocationId);
        }

        if (stagedAdmissions is not null)
        {
            for (int i = 0; i < stagedAdmissions.Count; i++)
            {
                DurableExecutionTelemetry.RecordAdmission(stagedAdmissions[i]);
            }
        }

        if (stagedDirectStepClaims is { Count: > 0 } && this.DirectStepHub is { } directHub)
        {
            for (int i = 0; i < stagedDirectStepClaims.Count; i++)
            {
                var (pool, claim) = stagedDirectStepClaims[i];
                directHub.EnqueueCommitted(pool, claim);
            }
        }

        if (!(stagedPoolWakes is not null && this.WakeNotifier is { } notifier))
        {
            return;
        }

        bool remoteNotify = this.EagerBridge?.Options.EnableRemotePoolNotify == true;
        foreach (string pool in stagedPoolWakes)
        {
            if (remoteNotify)
            {
                notifier.ScheduleNotify(pool);
            }
            else
            {
                notifier.PulseLocal(pool);
            }
        }

        async ValueTask ProcessStagedFlushHandlesAsync(
            List<IOutboxFlushHandle> stagedFlushHandles,
            ExecutionTransaction step,
            Guid invocationId)
        {
            for (int i = 0; i < stagedFlushHandles.Count; i++)
            {
                try
                {
                    await stagedFlushHandles[i].FlushAsync();
                }
                catch (Exception exception)
                {
                    LogFlushFailure(this.logger, step, invocationId, exception);
                }
            }
        }
    }

    /// <summary>Reports a relay wake failure when the commit has no single invocation.</summary>
    internal void ReportRelayWakeFailure(Exception error) =>
        this.ReportOutboxFlushFailure(ExecutionTransaction.Outcome, Guid.Empty, error);

    internal void ReportOutboxFlushFailure(ExecutionTransaction step, Guid invocationId, Exception exception) =>
        LogFlushFailure(this.logger, step, invocationId, exception);

    [LoggerMessage(EventId = 1201, Level = LogLevel.Warning,
        Message = "Delivery flush failed after {Step} committed for workflow invocation {InvocationId}")]
    private static partial void LogFlushFailure(
        ILogger logger, ExecutionTransaction step, Guid invocationId, Exception exception);
}

/// <summary>Indicates that a connection failure prevented determining the outcome of PostgreSQL commit.</summary>
public sealed class WorkflowCommitUncertainException : InvalidOperationException
{
    internal WorkflowCommitUncertainException(
        ExecutionTransaction step, Guid invocationId, Exception innerException)
        : base($"The database did not confirm {step} for workflow invocation {invocationId:N}. Reconcile using the same invocation.",
            innerException)
    {
        this.Step = step;
        this.InvocationId = invocationId;
    }

    /// <summary>Gets the transaction that may have committed.</summary>
    public ExecutionTransaction Step { get; }

    /// <summary>Gets the stable invocation to reconcile.</summary>
    public Guid InvocationId { get; }
}

internal sealed class ScopedCompensationEvidenceProvider(IServiceProvider rootServices) : IDurableCompensationEvidence
{
    public async ValueTask<string?> FindAppliedEffectAsync(
        NpgsqlTransaction transaction,
        OutcomeNotification proof,
        CancellationToken cancellationToken)
    {
        var (_, effectId) = await this.ResolveAndFindAsync(transaction, proof, cancellationToken);
        return effectId;
    }

    /// <summary>
    /// Reads the verified effect in a read transaction of its own, which holds no lock of the kernel. A host calls it
    /// before the kernel call that commits the ledger entry, so the evidence binding runs while no kernel transaction
    /// is open (DR-8). It opens no connection when no evidence is registered.
    /// </summary>
    /// <returns>Whether evidence is registered, and the verified effect id or null.</returns>
    internal async ValueTask<(bool Registered, string? EffectId)> FindOutsideKernelTransactionAsync(
        NpgsqlDataSource dataSource,
        OutcomeNotification proof,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        if (rootServices.GetService<IServiceScopeFactory>() is { } scopeFactory)
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            return scope.ServiceProvider.GetService<IDurableCompensationEvidence>() is { } scoped
                ? (true, await ReadAsync(dataSource, scoped, proof, cancellationToken))
                : (false, null);
        }

        return rootServices.GetService<IDurableCompensationEvidence>() is { } evidence
            ? (true, await ReadAsync(dataSource, evidence, proof, cancellationToken))
            : (false, null);
    }

    internal async ValueTask<(bool Registered, string? EffectId)> ResolveAndFindAsync(
        NpgsqlTransaction transaction,
        OutcomeNotification proof,
        CancellationToken cancellationToken)
    {
        if (rootServices.GetService<IServiceScopeFactory>() is { } scopeFactory)
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var scoped = scope.ServiceProvider.GetService<IDurableCompensationEvidence>();
            if (scoped is null)
            {
                return (false, null);
            }

            return (true, await scoped.FindAppliedEffectAsync(transaction, proof, cancellationToken));
        }

        var evidence = rootServices.GetService<IDurableCompensationEvidence>();
        if (evidence is null)
        {
            return (false, null);
        }

        return (true, await evidence.FindAppliedEffectAsync(transaction, proof, cancellationToken));
    }

    private static async Task<string?> ReadAsync(
        NpgsqlDataSource dataSource,
        IDurableCompensationEvidence evidence,
        OutcomeNotification proof,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        string? effect = await evidence.FindAppliedEffectAsync(tx, proof, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return effect;
    }
}
