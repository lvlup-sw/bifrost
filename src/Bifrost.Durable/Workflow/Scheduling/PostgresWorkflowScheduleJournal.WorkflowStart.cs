using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private static readonly JsonElement NoStartFacts = DetachedJson.ParseElement("{}"u8);

    /// <summary>Resolves the scoped coordinator that stages scheduled workflow starts.</summary>
    internal IServiceScopeFactory? Scopes { get; init; }

    // A scheduled workflow start is staged in the same PostgreSQL transaction that settles the occurrence,
    // so a committed Delivered row always names a committed run and a redelivery replays the same start.
    // The schedule is the grant: the host's start policy is not consulted, and the run starts under the
    // schedule's own principal with no start facts. A run with no first invocation still has a stable identity: the
    // start's delivery record.
    internal async Task StartScheduledWorkflowAsync(ScheduleDeliveryClaim claim, PostgresScheduleBindings.Binding binding, JsonElement state,
        DateTimeOffset now, TimeSpan retryDelay, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay.Ticks, TimeSpan.TicksPerMicrosecond, nameof(retryDelay));
        var occurrence = claim.Occurrence;
        if (binding.Route is not null || binding.Schedule.Target != ScheduleTargetKind.Workflow)
        {
            throw new ArgumentException("The binding does not start a workflow.", nameof(binding));
        }

        if (this.Scopes is null || this.RecoveryEnabled)
        {
            await this.SettleWorkflowStartAsync(claim, ScheduleSettlement.Reconcile, now,
                this.Scopes is null ? "NoCoordinator" : "RecoveryProtected", cancellationToken);
            return;
        }

        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var id = OperationId(occurrence.Id);
        await using var scope = this.Scopes.CreateAsyncScope();
        if (scope.ServiceProvider.GetService<DurableCoordinator>() is not { } coordinator)
        {
            await this.SettleWorkflowStartAsync(claim, ScheduleSettlement.Reconcile, now, "NoCoordinator", cancellationToken);
            return;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken, lockDelivery: false) ||
            !await IsLeaseLiveAsync(transaction, claim, cancellationToken))
        {
            return;
        }

        var principal = new RemoteJobPrincipal { TenantId = occurrence.Scope.Tenant, ActorId = $"schedule:{occurrence.Scope.Key}" };
        var job = new JobKeyV1(occurrence.Scope.Service, occurrence.Job.Name, occurrence.Job.Version);
        var grant = new DurableWorkflowStartGrant(JobStartAccess.Allowed, NoStartFacts,
            $"schedule-{occurrence.Scope.Key}-{occurrence.Id}", 1);
        var (result, commit) = await coordinator.StartProducerInCallerTransactionAsync(
            transaction, principal, job, occurrence.Job, binding.Projection.Output, state, occurrence.Id, grant, cancellationToken);
        await this.ObserveAsync(ExecutionTransaction.Request, id.ToString("N"), "scheduled-workflow-start", cancellationToken);

        var disposition = result switch
        {
            WorkflowStartResult.Accepted => ScheduleSettlement.Delivered,
            WorkflowStartResult.Rejected { Reason: JobStartFailure.Full } when occurrence.RejectOnFull => ScheduleSettlement.Rejected,
            WorkflowStartResult.Rejected { Reason: JobStartFailure.Full } => ScheduleSettlement.Deferred,
            _ => ScheduleSettlement.Reconcile,
        };
        var retry = disposition == ScheduleSettlement.Deferred ? ScheduleDeliveryRules.ExpireAt(now, retryDelay) : (DateTimeOffset?)null;
        string? reason = result switch
        {
            WorkflowStartResult.Rejected { Reason: JobStartFailure.Full } when disposition == ScheduleSettlement.Deferred => null,
            WorkflowStartResult.Rejected rejected => rejected.Reason.ToString(),
            _ => null,
        };

        Guid? workId = result is WorkflowStartResult.Accepted accepted
            ? accepted.Receipt.FirstInvocation ?? DurableStandaloneJobStore.DeliveryId(principal.TenantId, "workflow", job, occurrence.Id)
            : null;
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken) ||
            !await IsLeaseLiveAsync(transaction, claim, cancellationToken))
        {
            await transaction.RollbackAsync(CancellationToken.None);
            return;
        }

        var status = await SettleRowAsync(connection, transaction, claim, disposition, retry, workId, reason, cancellationToken);
        await this.ObserveAsync(ExecutionTransaction.Request, id.ToString("N"), "scheduled-settlement", cancellationToken);
        await CommitProtectedAsync(transaction, permit: null, cancellationToken);
        ObserveSettlement(status, occurrence, now);
        await commit.AfterCommitAsync();
    }

    /// <summary>
    /// Settles an occurrence whose input failed before a run exists (DR-5). The closed outcome selects the settlement: a
    /// fault before a run settles the occurrence as rejected, with the reason of the evidence. The claim must still be
    /// live, or the call writes nothing.
    /// </summary>
    internal Task SettleFailedInputAsync(
        ScheduleDeliveryClaim claim, WorkflowKernel.DecisionFailureOutcome failure, DateTimeOffset now, CancellationToken cancellationToken) =>
        this.SettleWorkflowStartAsync(claim, ScheduleSettlement.Rejected, now, FailedInputReason(failure), cancellationToken);

    private static string FailedInputReason(WorkflowKernel.DecisionFailureOutcome failure) =>
        failure.Match(
            review: static _ => throw new InvalidOperationException("An occurrence has no run to review."),
            invalidResult: static _ => throw new InvalidOperationException("An occurrence has no job result."),
            noRun: static evidence => evidence.Reason);

    private async Task SettleWorkflowStartAsync(ScheduleDeliveryClaim claim, ScheduleSettlement settlement, DateTimeOffset now,
        string reason, CancellationToken cancellationToken)
    {
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(claim.Occurrence.Scope), RecoveryMutation.WorkflowWrite,
            OperationId(claim.Occurrence.Id), cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (!await CheckClaimAsync(connection, transaction, claim, now, cancellationToken))
        {
            await RecordNoMutationAsync(permit);
            return;
        }

        var occurrence = claim.Occurrence;
        await CloseScheduledPendingAsync(transaction, occurrence.Scope, occurrence.Generation, occurrence.Id, cancellationToken);
        var status = await SettleRowAsync(connection, transaction, claim, settlement, null, null, reason, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        ObserveSettlement(status, occurrence, now);
    }
}
