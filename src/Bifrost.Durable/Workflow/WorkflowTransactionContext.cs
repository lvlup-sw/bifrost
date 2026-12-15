// =============================================================================
// <copyright file="WorkflowTransactionContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Marten;
using Npgsql;
using Wolverine.Runtime;

namespace Bifrost.Durable.Workflow;

/// <summary>The enlisted database operations and observation hooks within one workflow transaction.</summary>
public sealed class WorkflowTransactionContext : IAsyncDisposable
{
    private List<(Guid RunId, WorkflowHistoryEntry Entry)>? history;
    private List<(Supervisor.SupervisorRefillSlot Slot, Supervisor.SupervisedClaim Claim)>? refills;
    private List<AdmissionResult>? stagedAdmissions;
    private HashSet<string>? stagedPoolWakes;
    private List<OutcomeNotification>? stagedOutcomeResumes;
    private List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims;
    private List<(NpgsqlDataSource DataSource, string Schema, string ActivationId)>? stagedActivations;
    private Dictionary<Guid, WorkflowRunDocument>? stagedRunCursors;
    private List<CarrierRelease>? stagedCarrierReleases;
    private readonly ExecutionTransaction step;
    private readonly string invocationId;
    private readonly ITransactionObserver? observer;
    private readonly RecoveryRuntimeSession? recovery;
    private readonly List<IRecoveryMutationPermit> childScopes = [];

    internal WorkflowTransactionContext(
        NpgsqlTransaction transaction,
        IDocumentSession documents,
        MessageContext outbox,
        ExecutionTransaction step,
        Guid invocationId,
        ITransactionObserver? observer,
        RecoveryRuntimeSession? recovery, bool recordHistory = false)
    {
        this.Transaction = transaction;
        this.Documents = documents;
        this.Outbox = outbox;
        this.step = step;
        this.invocationId = invocationId.ToString("N");
        this.observer = observer;
        this.recovery = recovery;
        this.RecordHistory = recordHistory;
    }

    /// <summary>Gets the recovery epoch of the permit that this transaction holds, or null without recovery protection.</summary>
    internal RecoveryEpoch? PermitEpoch { get; init; }

    // The host grants its pools in batches: outcomes and recorded visits pulse the pool instead of granting a successor.
    internal bool BatchDispatch { get; init; }

    internal List<PendingDirectSuccessor>? BatchDirectLeaseCollector { get; set; }

    // Pools this transaction already found without pending work, so a batch probes each pool once.
    internal HashSet<string>? PoolsWithoutPending { get; set; }

    internal Dictionary<Guid, long>? ChildSequences { get; set; }

    /// <summary>The active PostgreSQL transaction for immediate Bifrost writes.</summary>
    public NpgsqlTransaction Transaction { get; }

    /// <summary>The Marten session enlisted in the same transaction. The boundary saves queued documents.</summary>
    public IDocumentSession Documents { get; }

    /// <summary>The Wolverine context for staging messages on the same database transaction.</summary>
    /// <remarks>Publish and schedule durable routes. The transaction boundary owns flushing.</remarks>
    public MessageContext Outbox { get; }

    internal ValueTask SendTracedAsync<T>(T message) =>
        this.Outbox.SendAsync(message, DurableTracing.CreateOutboxOptions());

    internal ValueTask ScheduleTracedAsync<T>(T message, DateTimeOffset executionTime)
    {
        var options = DurableTracing.CreateOutboxOptions();
        options.ScheduledTime = executionTime;
        return this.Outbox.SendAsync(message, options);
    }

    /// <summary>Lets the optional observer interrupt execution after staging a named write.</summary>
    /// <param name="name">The stable name of a staged write.</param>
    /// <param name="cancellationToken">Cancellation from the executing host.</param>
    /// <returns>A task that completes when execution can continue.</returns>
    public ValueTask ObserveWriteAsync(string name, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return this.ObserveAsync(TransactionMoment.AfterWrite, cancellationToken, name);
    }

    async ValueTask IAsyncDisposable.DisposeAsync()
    {
        foreach (var permit in this.childScopes)
        {
            await permit.DisposeAsync();
        }
    }

    internal async ValueTask<IRecoveryMutationPermit?> EnlistChildScopeAsync(RecoveryScope scope, Guid callId, CancellationToken cancellationToken,
        RecoveryMutation mutation = RecoveryMutation.WorkflowWrite)
    {
        if (this.recovery is not null)
        {
            var permit = await this.recovery.EnterWorkloadAsync(scope, mutation, callId, cancellationToken);
            this.childScopes.Add(permit);
            return permit;
        }

        return null;
    }

    internal async ValueTask ReleaseRolledBackChildScopeAsync(IRecoveryMutationPermit? permit)
    {
        if (permit is not null)
        {
            await permit.RecordNoMutationAsync(CancellationToken.None);
            this.childScopes.Remove(permit);
            await permit.DisposeAsync();
        }
    }

    internal void StageRefill(Supervisor.SupervisorRefillSlot slot, Supervisor.SupervisedClaim claim) =>
        (this.refills ??= []).Add((slot, claim));

    internal void ConfirmRefills()
    {
        if (this.refills is null) return;
        foreach (var (slot, claim) in this.refills) slot.Replacement = claim;
    }

    internal void StageCommittedAdmission(AdmissionResult result) =>
        (this.stagedAdmissions ??= []).Add(result);

    internal void StagePoolWake(string pool) =>
        (this.stagedPoolWakes ??= new HashSet<string>(StringComparer.Ordinal)).Add(pool);

    internal void StageEagerOutcomeResume(OutcomeNotification notice) =>
        (this.stagedOutcomeResumes ??= []).Add(notice);

    // A settled run's carrier row, released by the start lane after this transaction commits so this one never writes pool counters.
    internal void StageCarrierRelease(CarrierRelease release) =>
        (this.stagedCarrierReleases ??= []).Add(release);

    internal List<CarrierRelease>? TakeStagedCarrierReleases()
    {
        var items = this.stagedCarrierReleases;
        this.stagedCarrierReleases = null;
        return items;
    }

    internal void StageDirectStepClaim(string pool, ClaimedStepVisit claim) =>
        (this.stagedDirectStepClaims ??= []).Add((pool, claim));

    internal void StageActivationConfirmed(NpgsqlDataSource dataSource, string schema, string activationId) =>
        (this.stagedActivations ??= []).Add((dataSource, schema, activationId));

    internal void StageRunCursorUpdate(WorkflowRunDocument advanced) =>
        (this.stagedRunCursors ??= [])[advanced.Id] = advanced;

    internal Dictionary<Guid, WorkflowRunDocument>? TakeStagedRunCursors()
    {
        var items = this.stagedRunCursors;
        this.stagedRunCursors = null;
        return items;
    }

    internal List<AdmissionResult>? TakeStagedAdmissions()
    {
        var items = this.stagedAdmissions;
        this.stagedAdmissions = null;
        return items;
    }

    internal HashSet<string>? TakeStagedPoolWakes()
    {
        var items = this.stagedPoolWakes;
        this.stagedPoolWakes = null;
        return items;
    }

    internal List<OutcomeNotification>? TakeStagedOutcomeResumes()
    {
        var items = this.stagedOutcomeResumes;
        this.stagedOutcomeResumes = null;
        return items;
    }

    internal List<(string Pool, ClaimedStepVisit Claim)>? TakeStagedDirectStepClaims()
    {
        var items = this.stagedDirectStepClaims;
        this.stagedDirectStepClaims = null;
        return items;
    }

    internal List<(NpgsqlDataSource DataSource, string Schema, string ActivationId)>? TakeStagedActivations()
    {
        var items = this.stagedActivations;
        this.stagedActivations = null;
        return items;
    }

    internal async Task StageChildScopeReceiptsAsync(CancellationToken cancellationToken)
    {
        foreach (var permit in this.childScopes)
        {
            await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(this.Transaction, permit, cancellationToken);
        }
    }

    internal async Task RecordChildScopesCommittedAsync()
    {
        foreach (var permit in this.childScopes)
        {
            await permit.RecordCommittedAsync(CancellationToken.None);
        }
    }

    internal bool RecordHistory { get; }

    // Set by a typed start so an overloaded first visit refuses the start instead of opening a review case.
    internal bool RefuseOverloadedVisits { get; set; }

    // Set while one transaction stages several producer starts. A refused start then fails the whole transaction, so the
    // batch splits and retries each start alone, instead of discarding work that other starts staged.
    internal bool SharesStagedWork { get; set; }

    // Drops what a refused start staged after its savepoint, so nothing of it runs when the transaction commits.
    internal void DiscardStagedWork()
    {
        this.Documents.EjectAllPendingChanges();
        this.history = null;
        this.refills = null;
        this.stagedAdmissions = null;
        this.stagedPoolWakes = null;
        this.stagedOutcomeResumes = null;
        this.stagedDirectStepClaims = null;
        this.stagedActivations = null;
        this.stagedRunCursors = null;
        this.stagedCarrierReleases = null;
    }

    internal void Record(WorkflowRunIdentity run, string kind, string node, DateTimeOffset at, Guid occurrenceId,
        int? attempt = null, string? detail = null)
    {
        if (this.RecordHistory)
        {
            (this.history ??= []).Add((WorkflowRunDocument.Key(run), new(0, kind, node, at, occurrenceId, attempt, detail)));
        }
    }

    internal Task WriteHistoryAsync(CancellationToken cancellationToken) => this.history is null
        ? Task.CompletedTask : WorkflowHistoryRecorder.WriteAsync(this, this.history, cancellationToken);

    internal ValueTask ObserveAsync(
        TransactionMoment moment, CancellationToken cancellationToken, string? write = null) =>
        this.observer?.ReachAsync(new TransactionCheckpoint(this.step, moment, this.invocationId, write), cancellationToken)
        ?? ValueTask.CompletedTask;
}
