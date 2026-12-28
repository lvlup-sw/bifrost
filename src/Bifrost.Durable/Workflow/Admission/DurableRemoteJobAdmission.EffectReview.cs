using System.Text;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks a live operator grant using the transaction that reads the audit or commits the decision.</summary>
public interface IWorkflowEffectReviewAccess
{
    /// <summary>Authorizes the exact effect decision. Lock or otherwise serialize a mutable grant until the transaction ends.</summary>
    ValueTask<bool> AllowsDecisionAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
        WorkflowEffectCase effect, Guid decisionId, EffectReviewCommandV1 command, CancellationToken cancellationToken);

    /// <summary>Independently authorizes the actor to read this case's original decision and evidence.</summary>
    ValueTask<bool> AllowsAuditAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
        WorkflowEffectCase effect, Guid decisionId, CancellationToken cancellationToken);
}

/// <summary>Installs the admitted-work effect review command and audit reader.</summary>
public static class DurableEffectReviewRegistration
{
    /// <summary>Binds the live application grant and uses the existing effect journal registrations.</summary>
    public static IServiceCollection AddBifrostEffectReview<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowEffectReviewAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IWorkflowEffectReviewAccess, TAccess>();
        services.TryAddScoped<IRemoteEffectReview, DurableEffectReview>();
        return services;
    }
}

internal sealed class DurableEffectReview(DurableRemoteJobAdmission admissions, WorkflowEffectJournal journal,
    IWorkflowEffectReviewAccess access) : IRemoteEffectReview
{
    public ValueTask<EffectReviewResult> DecideAsync(RemoteJobPrincipal principal, EffectReviewTarget target,
        EffectReviewCommandV1 command, CancellationToken cancellationToken = default) =>
        admissions.DecideEffectAsync(journal, access, principal, target, command, cancellationToken);

    public ValueTask<EffectReviewAuditV1?> ReadAuditAsync(RemoteJobPrincipal principal, EffectReviewTarget target,
        CancellationToken cancellationToken = default) => admissions.ReadEffectAuditAsync(access, principal, target, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<EffectReviewResult> DecideEffectAsync(WorkflowEffectJournal journal, IWorkflowEffectReviewAccess access,
        RemoteJobPrincipal principal, EffectReviewTarget target, EffectReviewCommandV1 command, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (!EffectReviewCommand.IsValid(command))
        {
            throw new ArgumentException("Invalid effect review command.", nameof(command));
        }

        if (!this.CanAddressReview(principal, target) ||
            await this.ResolveWorkAsync(principal, target.Job, target.WorkId, cancellationToken) is not { } initial)
        {
            return new(EffectReviewStatus.NotFound);
        }

        WorkflowEffectObservation observation = command.Observation.Kind switch
        {
            EffectObservationKindV1.Applied => new WorkflowEffectObservation.Applied(command.Observation.Evidence),
            EffectObservationKindV1.ProvenNotApplied => new WorkflowEffectObservation.ProvenNotApplied(
                command.Observation.Evidence,
                command.Observation.SendRevision ?? throw new InvalidOperationException("ProvenNotApplied observation requires SendRevision.")),
            EffectObservationKindV1.Unknown => new WorkflowEffectObservation.Unknown(command.Observation.Evidence),
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        var decision = new WorkflowEffectDecision(target.DecisionId, command.ExpectedCaseRevision, principal.ActorId, command.Reason, observation);
        WorkflowEffectCompletion? completion = command.Completion switch
        {
            null => null,
            { Resolution: EffectReviewResolutionV1.ConfirmNotApplied } absent =>
                new(target.WorkId, absent.ExpectedWorkRevision, WorkflowEffectResolution.ConfirmNotApplied),
            { } applied => new(target.WorkId, applied.ExpectedWorkRevision, WorkflowEffectResolution.ConfirmResult,
                new(applied.ResultSchema ?? throw new InvalidOperationException("ConfirmResult completion requires ResultSchema."), applied.Result)),
        };

        var review = new ReviewAuthorization(this, access, principal, target, command);
        var receipt = await journal.DecideCoreAsync(initial.Visit.Intent.Address, target.CaseId, decision, completion, null,
            cancellationToken, review.AllowsAsync);
        return receipt is { Disposition: WorkflowEffectDisposition.Recorded, CaseRevision: { } revision }
            ? new(EffectReviewStatus.Recorded, ToEffectReceipt(principal, target, revision, receipt.WorkRevision))
            : new(review.Authorized ? EffectReviewStatus.Conflict : EffectReviewStatus.NotFound);
    }

    /// <summary>Rechecks the exact lineage and actor inside each decision transaction.</summary>
    private sealed class ReviewAuthorization(
        DurableRemoteJobAdmission store, IWorkflowEffectReviewAccess access, RemoteJobPrincipal principal,
        EffectReviewTarget target, EffectReviewCommandV1 command)
    {
        internal bool Authorized { get; private set; }

        internal async ValueTask<bool> AllowsAsync(
            WorkflowTransactionContext context, WorkflowEffectCase effect, CancellationToken token)
        {
            var visit = await store.ReadLineageVisitAsync(context.Transaction, context.Documents, principal, target.Job,
                target.WorkId, token);
            this.Authorized = visit is not null && effect.WorkId == target.WorkId &&
                effect.Address == visit.Document.Visit.Intent.Address &&
                await access.AllowsDecisionAsync(context.Transaction, principal, visit.Document.Visit.Intent, effect,
                    target.DecisionId, command, token);
            return this.Authorized;
        }
    }

    internal async ValueTask<EffectReviewAuditV1?> ReadEffectAuditAsync(IWorkflowEffectReviewAccess access,
        RemoteJobPrincipal principal, EffectReviewTarget target, CancellationToken cancellationToken)
    {
        if (!this.CanAddressReview(principal, target))
        {
            return null;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await VisitAndResultStore.BeginReadOnlySnapshotAsync(connection, cancellationToken);
        await using var session = documents.LightweightSession(tx);
        var visit = await this.ReadLineageVisitAsync(tx, session, principal, target.Job, target.WorkId, cancellationToken);
        if (visit is null)
        {
            return null;
        }

        var intent = visit.Document.Visit.Intent;
        var effect = await WorkflowEffectJournal.ReadAdmittedCaseAsync(tx, intent.Address, target.CaseId, target.WorkId, cancellationToken);
        if (effect is null || !await access.AllowsAuditAsync(tx, principal, intent, effect, target.DecisionId, cancellationToken))
        {
            return null;
        }

        var audit = await WorkflowEffectJournal.ReadDecisionAuditAsync(connection, tx, intent.Address, target.CaseId, target.DecisionId, cancellationToken);
        if (audit?.Receipt.CaseRevision is not { } revision)
        {
            return null;
        }

        EffectObservationV1 evidence = audit.Observation switch
        {
            WorkflowEffectObservation.Applied applied => new(EffectObservationKindV1.Applied, applied.Receipt),
            WorkflowEffectObservation.ProvenNotApplied proof => new(EffectObservationKindV1.ProvenNotApplied, proof.Evidence, proof.SendRevision),
            WorkflowEffectObservation.Unknown unknown => new(EffectObservationKindV1.Unknown, unknown.Reason),
            _ => throw new InvalidOperationException("The committed effect decision has an unknown observation."),
        };
        return new(1, ToEffectReceipt(principal, target, revision, audit.Receipt.WorkRevision), audit.Actor, audit.Reason,
            evidence, audit.RecordedAt);
    }

    private static EffectReviewReceiptV1 ToEffectReceipt(RemoteJobPrincipal principal, EffectReviewTarget target, long caseRevision, long? workRevision) =>
        new(1, principal.TenantId, target.Job, target.WorkId.ToString("D"), target.CaseId.ToString("D"), target.DecisionId.ToString("D"),
            caseRevision, workRevision);

    private bool CanAddressReview(RemoteJobPrincipal principal, EffectReviewTarget target)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(target);
        return target.IsValid && target.Job.Service == activations.Current.Manifest.Service && !string.IsNullOrWhiteSpace(principal.TenantId) &&
        !string.IsNullOrWhiteSpace(principal.ActorId) && !principal.ActorId.Contains('\0') && Encoding.UTF8.GetByteCount(principal.ActorId) <= 128;
    }
}
