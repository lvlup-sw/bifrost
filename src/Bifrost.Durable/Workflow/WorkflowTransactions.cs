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
using Marten;
using Marten.Services;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Workflow;

/// <summary>Runs workflow database writes and durable messages in a single PostgreSQL transaction.</summary>
public sealed partial class WorkflowTransactions
{
    private readonly NpgsqlDataSource dataSource;

    internal DurableTerminalMessages TerminalMessages => this.runtime.Services.GetRequiredService<DurableTerminalMessages>();

    internal DurableCapacityWakes? CapacityWakes => this.runtime.Services.GetService<DurableCapacityWakes>();

    internal DurableDispatchRoutes? DispatchRoutes => this.runtime.Services.GetService<DurableDispatchRoutes>();

    internal DurableCompletionBatch? CompletionBatch => this.runtime.Services.GetService<DurableCompletionBatch>();

    internal DurableStartBatch? StartBatch => this.runtime.Services.GetService<DurableStartBatch>();

    internal bool RecordHistoryEnabled => this.recordHistory;

    internal DurableEagerCoordinatorBridge? EagerBridge => this.runtime.Services.GetService<DurableEagerCoordinatorBridge>();

    internal DirectStepExecutionHub? DirectStepHub => this.runtime.Services.GetService<DirectStepExecutionHub>();

    internal EmbeddedWorkflowKernelService? EmbeddedKernel
    {
        get
        {
            if (!this.embeddedKernelResolved)
            {
                this.embeddedKernel = this.runtime.Services.GetService<EmbeddedWorkflowKernelService>();
                this.embeddedKernelResolved = true;
            }

            return this.embeddedKernel;
        }
    }

    internal IDurableCompensationEvidence ScopedCompensationEvidence =>
        this.scopedCompensationEvidence ??= new ScopedCompensationEvidenceProvider(this.runtime.Services);

    private ScopedCompensationEvidenceProvider? scopedCompensationEvidence;
    private IDurableInboxTransaction? inboxTransaction;

    internal IDurableInboxTransaction InboxTransaction =>
        this.inboxTransaction ??= this.runtime.Services.GetService<IDurableInboxTransaction>()
            ?? new LegacyWolverineDurableInboxTransaction(this.runtime);

    internal ITransactionObserver? Observer => this.observer;

    internal bool CanFuseWithObserver =>
        this.recovery is null && (this.observer is null || this.EagerBridge?.Options.AllowObserverOnFusedContinuation == true);

    internal IPoolWakeNotifier? WakeNotifier =>
        this.runtime.Services.GetService<IPoolWakeNotifier>()
        ?? this.runtime.Services.GetService<PostgresWakeNotifier>();

    internal bool FastPathEnabled => this.observer is null && this.recovery is null;

    internal bool ExplicitKernelEnabled =>
        this.runtime.Services.GetService<DurableWorkflowOptions>()?.ExplicitUseWorkflowKernel == true;

    internal bool KernelPathEnabled =>
        this.recovery is null &&
        this.EmbeddedKernel is { IsReady: true } &&
        (this.observer is null || this.ExplicitKernelEnabled);

    // Batched grants enlist no per-scope recovery permit, so a host with a recovery session keeps the per-visit path. Unset,
    // the option follows supervisor polling: outcomes on a batch pool no longer refill, so only a polling host may batch.
    internal bool BatchDispatchAvailable =>
        this.recovery is null &&
        (this.EagerBridge?.Options.BatchDispatch
            ?? (this.runtime.Services.GetService<Supervisor.SupervisorPollingPolicy>() is not null
                || (this.runtime.Services.GetService<DirectStepExecutionActive>() is not null
                    && this.runtime.Services.GetService<IStepExecutor>() is not null
                    && (this.runtime.Services.GetService<StepExecutionOptions>() is not null
                        || this.runtime.Services.GetService<ManualSupervisionMarker>() is null))));

    internal TimeProvider Clock => this.clock;

    internal Supervisor.SupervisorRefillSlot? RefillSlot { get; init; }

    internal NpgsqlDataSource DataSource => this.dataSource;

    internal IDocumentStore DocumentStore => this.documents;

    internal IDocumentSession OpenTransactionDocuments(NpgsqlTransaction transaction) =>
        this.documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
    private readonly IDocumentStore documents;
    private readonly bool recordHistory;
    private readonly IWolverineRuntime runtime;
    private readonly ILogger<WorkflowTransactions> logger;
    private readonly TimeProvider clock;
    private readonly ITransactionObserver? observer;
    private readonly RecoveryRuntimeSession? recovery;
    private EmbeddedWorkflowKernelService? embeddedKernel;
    private volatile bool embeddedKernelResolved;

    /// <summary>Initializes the workflow transaction owner for a private PostgreSQL database.</summary>
    /// <param name="dataSource">The Bifrost data source for the same database as Marten and Wolverine.</param>
    /// <param name="documents">The Marten document store with pre-provisioned schema.</param>
    /// <param name="runtime">The Wolverine runtime with durable PostgreSQL storage and routes.</param>
    /// <param name="logger">The logger for post-commit recovery diagnostics.</param>
    /// <param name="clock">The clock for retaining acknowledged inbox messages.</param>
    /// <param name="observer">The optional transaction checkpoint observer.</param>
    /// <param name="recovery">The independently issued recovery epoch, when configured.</param>
    public WorkflowTransactions(
        NpgsqlDataSource dataSource,
        IDocumentStore documents,
        IWolverineRuntime runtime,
        ILogger<WorkflowTransactions> logger,
        TimeProvider? clock = null,
        ITransactionObserver? observer = null,
        RecoveryRuntimeSession? recovery = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(documents);
        ArgumentNullException.ThrowIfNull(runtime);
        ArgumentNullException.ThrowIfNull(logger);
        this.dataSource = dataSource;
        this.documents = documents;
        this.runtime = runtime;
        this.recordHistory = runtime.Services.GetService<WorkflowHistoryRecorder>() is not null;
        this.logger = logger;
        this.clock = clock ?? TimeProvider.System;
        this.observer = observer;
        this.recovery = recovery;
    }

    /// <summary>Executes, commits and observes a single workflow transition.</summary>
    /// <typeparam name="T">The result type of the domain writes.</typeparam>
    /// <param name="step">The named workflow transaction.</param>
    /// <param name="invocationId">The stable invocation identity.</param>
    /// <param name="incoming">The persisted inbound Wolverine envelope, if this transition consumes a message.</param>
    /// <param name="work">Stages immediate SQL, document operations and durable messages.</param>
    /// <param name="cancellationToken">Cancels work until the PostgreSQL commit begins.</param>
    /// <returns>The result produced by the committed transition.</returns>
    /// <remarks>
    /// The caller must retry an uncertain commit with the original identities. A post-commit interruption
    /// can leave delivery pending. Committed envelopes remain recoverable by Wolverine.
    /// </remarks>
    public Task<T> ExecuteAsync<T>(
        ExecutionTransaction step,
        Guid invocationId,
        Envelope? incoming,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default) =>
        this.ExecuteScopedAsync(step, invocationId, incoming, null, work, cancellationToken);

    internal bool SharesBoundary(WorkflowTransactions other) =>
        ReferenceEquals(this.dataSource, other.dataSource) && ReferenceEquals(this.documents, other.documents) &&
        ReferenceEquals(this.runtime, other.runtime) && ReferenceEquals(this.recovery, other.recovery) &&
        ReferenceEquals(this.observer, other.observer);

    internal bool RecoveryEnabled => this.recovery is not null;

    internal async ValueTask<T?> ReadDocumentAsync<T>(Guid id, CancellationToken cancellationToken) where T : class
    {
        await using var query = this.documents.QuerySession();
        return await query.LoadAsync<T>(id, cancellationToken);
    }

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
    public async Task<T> ExecuteScopedAsync<T>(
        ExecutionTransaction step,
        Guid invocationId,
        Envelope? incoming,
        RecoveryScope? scope,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(invocationId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(work);
        if (this.runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        var inbox = this.InboxTransaction;
        var incomingEnvelope = incoming is null
            ? null
            : new DurableMessageEnvelope(
                incoming.Id,
                incoming.Destination,
                incoming.Body,
                incoming.WasPersistedInInbox,
                incoming.Headers,
                incoming);
        if (incomingEnvelope is not null && !inbox.IsValidIncoming(incomingEnvelope))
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
        MessageContext outbox;
        List<AdmissionResult>? stagedAdmissions;
        HashSet<string>? stagedPoolWakes;
        List<OutcomeNotification>? stagedOutcomeResumes;
        List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims;
        List<(NpgsqlDataSource DataSource, string Schema, string ActivationId)>? stagedActivations;
        List<CarrierRelease>? stagedCarrierReleases;
        List<IOutboxFlushHandle>? stagedFlushHandles;
        await using (var connection = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        await using (var session = this.documents.LightweightSession(
            SessionOptions.ForTransaction(transaction, shouldAutoCommit: false)))
        {
            outbox = new MessageContext(this.runtime);
            await outbox.EnlistInOutboxAsync(new DatabaseEnvelopeTransaction(database, transaction));
            await using var context = new WorkflowTransactionContext(
                transaction, session, outbox, step, invocationId, this.observer, this.recovery, this.recordHistory)
            {
                BatchDispatch = this.BatchDispatchAvailable,
                PermitEpoch = permit is ManagedRecoveryRuntimeGate.ManagedPermit managed ? managed.Epoch : this.recovery?.Epoch,
            };

            result = await work(context, cancellationToken);
            await context.WriteHistoryAsync(cancellationToken);
            if (this.FastPathEnabled)
            {
                await MartenBatchDocumentWriter.FlushAsync(this.documents, session, transaction, context.TakeStagedRunCursors(), cancellationToken);
            }

            await session.SaveChangesAsync(cancellationToken);
            await context.ObserveWriteAsync("documents", cancellationToken);
            if (incomingEnvelope is not null)
            {
                var keepUntil = this.clock.GetUtcNow().Add(inbox.KeepAfterHandling);
                await inbox.MarkHandledAsync(connection, transaction, incomingEnvelope, keepUntil, cancellationToken);
                await context.ObserveWriteAsync("inbox", cancellationToken);
            }

            await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, cancellationToken);
            await context.StageChildScopeReceiptsAsync(cancellationToken);
            await context.ObserveAsync(TransactionMoment.BeforeCommit, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                await transaction.CommitAsync(CancellationToken.None);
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
            if (incomingEnvelope is not null)
            {
                inbox.ConfirmCommitted(incomingEnvelope);
            }

            await context.ObserveAsync(TransactionMoment.AfterCommit, cancellationToken);
            context.ConfirmRefills();
            stagedAdmissions = context.TakeStagedAdmissions();
            stagedPoolWakes = context.TakeStagedPoolWakes();
            stagedOutcomeResumes = context.TakeStagedOutcomeResumes();
            stagedDirectStepClaims = context.TakeStagedDirectStepClaims();
            stagedActivations = context.TakeStagedActivations();
            stagedCarrierReleases = context.TakeStagedCarrierReleases();
            stagedFlushHandles = TakePostCommitFlushHandles(context);
        }

        if (stagedCarrierReleases is { Count: > 0 } && this.StartBatch is { } startBatch)
        {
            startBatch.SubmitCarrierReleases(this, stagedCarrierReleases);
        }

        await this.CompleteCommittedAsync(step, invocationId, outbox, stagedAdmissions, stagedPoolWakes, stagedOutcomeResumes, stagedDirectStepClaims, stagedActivations, stagedFlushHandles);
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

    private async Task CompleteCommittedAsync(ExecutionTransaction step, Guid invocationId, MessageContext outbox,
        List<AdmissionResult>? stagedAdmissions, HashSet<string>? stagedPoolWakes, List<OutcomeNotification>? stagedOutcomeResumes,
        List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims,
        List<(NpgsqlDataSource DataSource, string Schema, string ActivationId)>? stagedActivations = null,
        List<IOutboxFlushHandle>? stagedFlushHandles = null)
    {
        if (stagedActivations is not null)
        {
            for (int i = 0; i < stagedActivations.Count; i++)
            {
                var (ds, schema, activationId) = stagedActivations[i];
                WorkflowActivationStore.MarkConfirmed(ds, schema, activationId);
            }
        }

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

        if (stagedPoolWakes is not null && this.WakeNotifier is { } notifier)
        {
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
        }

        if (stagedOutcomeResumes is { Count: > 0 } && this.FastPathEnabled && this.EagerBridge is { } eagerBridge)
        {
            await eagerBridge.ResumeOutcomesAsync(stagedOutcomeResumes);
        }
    }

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
}
