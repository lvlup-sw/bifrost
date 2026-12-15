using System.Text;
using System.Text.Json;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>One exact operator decision to replace a reviewed effect-free allocation.</summary>
public sealed record WorkflowWorkRerun(
    DispatchAddress Parent, Guid ParentWorkId, Guid DecisionId, long ExpectedWorkRevision, string Reason)
{
    /// <summary>The exact operator-reviewed external case and revision for a single-effect transfer.</summary>
    public ReviewedExternalEffect? ExternalEffect { get; init; }
}

/// <summary>Identifies a retained proof that excludes the previous external send.</summary>
public sealed record ReviewedExternalEffect(Guid CaseId, long Revision);

/// <summary>The original journal authority retained by a reviewed replacement worker.</summary>
public sealed record WorkflowEffectTransfer(DispatchAddress Original, Guid OriginalWorkId, Guid CaseId, WorkflowEffectIntent Intent);

/// <summary>The original work lineage of an issued replacement.</summary>
public sealed record WorkflowWorkLineage(Guid ParentWorkId, Guid RootWorkId);

/// <summary>The committed child allocation and preserved ancestry.</summary>
public sealed record WorkflowWorkRerunReceipt(
    WorkflowWorkLineage Lineage, DispatchAddress Child, AllocationReceipt Allocation, long ParentRevision);

/// <summary>The disposition of a replacement work request.</summary>
public enum WorkflowWorkRerunStatus
{
    /// <summary>The replacement committed atomically.</summary>
    Issued,

    /// <summary>The exact operator decision already owns a committed receipt.</summary>
    Existing,

    /// <summary>The original work is unavailable to the current operator.</summary>
    NotFound,

    /// <summary>The expected review revision or decision identity differs.</summary>
    Conflict,

    /// <summary>The original visit cannot be replaced under this policy.</summary>
    Ineligible,

    /// <summary>The original pinned admission window has closed.</summary>
    DeadlineElapsed,

    /// <summary>The existing admission policy could not grant the replacement.</summary>
    Full,
}

/// <summary>The exact disposition and original receipt, when committed.</summary>
public sealed record WorkflowWorkRerunResult(WorkflowWorkRerunStatus Status, WorkflowWorkRerunReceipt? Receipt = null);

/// <summary>Authorizes a replacement decision against the persisted original visit.</summary>
public interface IWorkflowWorkRerunAccess
{
    /// <summary>Checks the actor's current scoped operator grant.</summary>
    ValueTask<bool> AllowsAsync(
        RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken cancellationToken);
}

/// <summary>Issues distinct work only for a proven effect-free isolated visit under review.</summary>
public sealed class DurableWorkReruns(
    DurableCoordinator coordinator, IWorkflowWorkRerunAccess access, IWorkerEffectPlan? effects = null, WorkflowEffectJournal? journal = null)
{
    /// <summary>Runs the exact scoped replacement or returns its existing committed receipt.</summary>
    public Task<WorkflowWorkRerunResult> IssueAsync(
        RemoteJobPrincipal principal, WorkflowWorkRerun rerun, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rerun);
        return rerun.ExternalEffect is null
            ? coordinator.IssueEffectFreeRerunAsync(principal, rerun, access, effects, journal, cancellationToken)
            : Task.FromResult(new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible));
    }
}

/// <summary>Authorizes the operator to transfer the specified reviewed external send.</summary>
public interface IExternalWorkRerunAccess : IWorkflowWorkRerunAccess
{
}

/// <summary>Authorizes replacement only when the original external send has been conclusively excluded.</summary>
public sealed class DurableExternalWorkReruns(DurableCoordinator coordinator, IExternalWorkRerunAccess access,
    IWorkerEffectPlan effects, WorkflowEffectJournal journal)
{
    /// <summary>Issues a replacement against the exact work and verified external case revisions.</summary>
    public Task<WorkflowWorkRerunResult> IssueAsync(RemoteJobPrincipal principal, WorkflowWorkRerun rerun, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rerun);
        return rerun.ExternalEffect is { CaseId: var id, Revision: > 0 } && id != Guid.Empty
            ? coordinator.IssueReviewedRerunAsync(principal, rerun, access, effects, journal, cancellationToken)
            : Task.FromResult(new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible));
    }
}

/// <summary>Registers scoped replacement issuers.</summary>
public static class DurableWorkRerunRegistration
{
    /// <summary>Opts into single-effect transfers under an explicit operator grant and a verified exclusion proof.</summary>
    public static IServiceCollection AddBifrostExternalWorkReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IExternalWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<DurableExternalWorkReruns>();
        services.TryAddScoped<IExternalWorkRerunAccess, TAccess>();
        return services;
    }

    /// <summary>Binds the issuer to the application's operator policy and registered pinned effect plan.</summary>
    /// <remarks>
    /// The host refuses to start unless <see cref="IWorkerEffectPlan"/> and <see cref="WorkflowEffectJournal"/> are registered,
    /// because without them only cancelled work that never launched could be replaced. Register
    /// <see cref="AddBifrostCancelledWorkReruns{TAccess}(IServiceCollection)"/> when that is all the application wants.
    /// </remarks>
    public static IServiceCollection AddBifrostEffectFreeWorkReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowWorkRerunAccess
    {
        services.AddBifrostCancelledWorkReruns<TAccess>();
        services.TryAddSingleton<EffectFreeRerunPolicy>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EffectFreeRerunPreflight>());
        return services;
    }

    /// <summary>Binds the issuer to the application's operator policy for replacing cancelled work that never launched.</summary>
    /// <remarks>
    /// Needs no effect plan: work that never launched has no effects. Every other rerun answers ineligible, even when the host also
    /// registers <see cref="IWorkerEffectPlan"/> and <see cref="WorkflowEffectJournal"/>; only
    /// <see cref="AddBifrostEffectFreeWorkReruns{TAccess}(IServiceCollection)"/> lets launched work be replaced.
    /// </remarks>
    public static IServiceCollection AddBifrostCancelledWorkReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IWorkflowWorkRerunAccess, TAccess>();
        services.TryAddScoped(provider =>
        {
            var (effects, journal) = LaunchedWorkEvidence(provider);
            return new DurableWorkReruns(
                provider.GetRequiredService<DurableCoordinator>(), provider.GetRequiredService<IWorkflowWorkRerunAccess>(), effects, journal);
        });
        return services;
    }

    // The effect plan and journal that let launched work be replaced, handed over only when the host chose the effect-free
    // registration. Under the cancelled-only registration both stay null whatever else is registered, so the issuer replaces only
    // cancelled work that never launched.
    internal static (IWorkerEffectPlan? Effects, WorkflowEffectJournal? Journal) LaunchedWorkEvidence(IServiceProvider services) =>
        services.GetService<EffectFreeRerunPolicy>() is null
            ? (null, null)
            : (services.GetService<IWorkerEffectPlan>(), services.GetService<WorkflowEffectJournal>());

    // Registered only by the effect-free registration, in either order with the cancelled-only one: its presence is the host's choice
    // to let reviewed, closed effect-free launches be replaced.
    private sealed class EffectFreeRerunPolicy;

    // Without a pinned effect plan and its journal only unlaunched cancelled work can be replaced, so the host refuses to start.
    private sealed class EffectFreeRerunPreflight(IServiceProviderIsService registered) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var required in (Type[])[typeof(IWorkerEffectPlan), typeof(WorkflowEffectJournal)])
            {
                if (!registered.IsService(required))
                {
                    throw new InvalidOperationException(
                        $"Effect-free work reruns are registered but {required.Name} is not, so every rerun of launched work would be ineligible. " +
                        $"Register {required.Name}, or register AddBifrostCancelledWorkReruns to replace only cancelled work that never launched.");
                }
            }

            return Task.CompletedTask;
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

/// <summary>The stored decision whose replay returns the original child receipt.</summary>
public sealed record WorkflowWorkRerunDecision(WorkflowWorkRerun Request, string Actor, WorkflowWorkRerunReceipt Receipt);

public sealed partial class DurableCoordinator
{
    internal Task<WorkflowWorkRerunResult> IssueEffectFreeRerunAsync(
        RemoteJobPrincipal principal, WorkflowWorkRerun rerun, IWorkflowWorkRerunAccess access,
        IWorkerEffectPlan? effects, WorkflowEffectJournal? journal, CancellationToken cancellationToken)
        => rerun.ExternalEffect is null
            ? this.IssueReviewedRerunAsync(principal, rerun, access, effects, journal, cancellationToken)
            : Task.FromResult(new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible));

    internal Task<WorkflowWorkRerunResult> IssueReviewedRerunAsync(
        RemoteJobPrincipal principal, WorkflowWorkRerun rerun, IWorkflowWorkRerunAccess access,
        IWorkerEffectPlan? effects, WorkflowEffectJournal? journal, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(rerun);
        ArgumentNullException.ThrowIfNull(rerun.Parent);
        ArgumentException.ThrowIfNullOrWhiteSpace(rerun.Reason);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        if (rerun.Parent.Tenant != principal.TenantId)
        {
            return Task.FromResult(new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound));
        }

        if (rerun.ParentWorkId == Guid.Empty || rerun.DecisionId == Guid.Empty || rerun.Parent.InvocationId == Guid.Empty ||
            rerun.ExpectedWorkRevision is < 1 or long.MaxValue || rerun.Reason.Contains('\0') ||
            Encoding.UTF8.GetByteCount(rerun.Reason) > 1024 || principal.ActorId.Contains('\0') ||
            Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            throw new ArgumentException("A work rerun needs a bounded reason and exact decision, visit, work and revision.", nameof(rerun));
        }

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, rerun.Parent.InvocationId, null,
            new RecoveryScope(rerun.Parent.Tenant, rerun.Parent.Scope),
            (context, cancellationToken) => this.IssueRerunCoreAsync(context, principal, rerun, access, effects, journal, cancellationToken), cancellationToken);
    }

    private async Task<WorkflowWorkRerunResult> IssueRerunCoreAsync(
        WorkflowTransactionContext context, RemoteJobPrincipal principal, WorkflowWorkRerun request, IWorkflowWorkRerunAccess access,
        IWorkerEffectPlan? effects, WorkflowEffectJournal? journal, CancellationToken cancellationToken)
    {
        var address = request.Parent;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (observed?.VisitGeneration != address.Generation || observed.WorkId != request.ParentWorkId)
        {
            if (await EmbeddedWorkflowKernelStore.HasKernelRunForServiceScopeAsync(
                transactions.DataSource,
                context.Transaction.Connection!,
                context.Transaction,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                address.Tenant,
                address.Scope,
                address.Generation,
                cancellationToken))
            {
                var kernelWork = await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByWorkIdAsync(
                    transactions.DataSource,
                    transactions.DocumentStore.Options.DatabaseSchemaName,
                    address.Tenant,
                    request.ParentWorkId,
                    cancellationToken);
                if (kernelWork is not null &&
                    kernelWork.RunRow.Scope == address.Scope &&
                    kernelWork.RunRow.Generation == address.Generation &&
                    this.TryReconstructKernelIntent(kernelWork) is { } kIntent &&
                    await access.AllowsAsync(principal, kIntent, request, cancellationToken))
                {
                    return new(WorkflowWorkRerunStatus.Ineligible);
                }
            }

            return new(WorkflowWorkRerunStatus.NotFound);
        }

        var parent = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (parent?.Visit.Intent.Address != address || parent.Visit.WorkId != request.ParentWorkId ||
            !await access.AllowsAsync(principal, parent.Visit.Intent, request, cancellationToken))
        {
            return new(WorkflowWorkRerunStatus.NotFound);
        }

        if (parent.IssuedRerun is { } prior)
        {
            return prior.Request == request && prior.Actor == principal.ActorId
                ? new(WorkflowWorkRerunStatus.Existing, prior.Receipt) : new(WorkflowWorkRerunStatus.Conflict);
        }

        if (observed.ActiveGeneration != address.Generation || observed.CurrentOutcome?.Revision != request.ExpectedWorkRevision)
        {
            return new(WorkflowWorkRerunStatus.Conflict);
        }

        var original = parent.Visit.Intent;
        var run = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(original.Run), cancellationToken);
        parent = WorkflowActivationStore.ReconcileVisit(parent, observed, run);
        var origin = parent.Origin;
        string? expectedManifest = origin?.ActivationManifest ?? (run is null || string.IsNullOrEmpty(run.ActivationManifest) ? null : run.ActivationManifest);
        if ((origin is null ? run?.Run != original.Run : run is not null) || original.Executable is null ||
            original.Run.ActivationId is not { } activationId || activations.Find(activationId) is not { } activation ||
            (expectedManifest is not null && activation.Manifest.CanonicalJson != expectedManifest) ||
            !activation.Manifest.Workers.Contains(original.Executable))
        {
            return new(WorkflowWorkRerunStatus.Ineligible);
        }

        var frame = parent.ForkArm is { } arm ? await FindCurrentArmAsync(context, run, original, arm, cancellationToken) : null;
        bool current = parent.ForkArm is not null
            ? frame is not null
            : origin is not null || run!.CurrentInvocation == original.InvocationId && run.CursorId == original.CursorId && run.NextNode == original.Node;
        var latestLaunch = await context.Documents.Query<WorkflowSupervisorLaunch>().Where(launch => launch.WorkId == request.ParentWorkId)
            .OrderByDescending(launch => launch.Number).FirstOrDefaultAsync(cancellationToken);
        if (observed.CurrentOutcome.Outcome.Kind == AllocationOutcomeKind.Cancelled)
        {
            if (run is null || parent.ForkArm is not null || request.ExternalEffect is not null || latestLaunch is not null || parent.StopDecisionId is null ||
                parent.EffectTransfer is not null || !parent.Visit.CancellationRequested || parent.StoppedCursor is null ||
                await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken, unclaimed: true))
            {
                return new(WorkflowWorkRerunStatus.Ineligible);
            }

            bool terminal = run is { TerminalOutcome: EdgeKind.Cancelled, CurrentInvocation: null, NextNode: null, ParentCallId: null } &&
                run.LastTerminalInvocation == original.InvocationId && parent.Visit.Phase == DispatchPhase.Completed;
            var execution = this.RestoreExecution(run, observed.CurrentOutcome.RecordedAt);
            if (execution.Table.FindEdge(original.Node, EdgeKind.Cancelled)?.Target is not null ||
                (!(current && parent.Visit.Phase == DispatchPhase.AwaitingOutcome) && !terminal))
            {
                return new(WorkflowWorkRerunStatus.Ineligible);
            }

            return await this.StageRerunAsync(context, principal, request, parent, run, parent.InheritedEffectId ?? original.InvocationId,
                null, cancellationToken, cancelled: true, forkRun: terminal);
        }

        var approved = origin is not null && parent.RepeatApproval is { } approval &&
            approval.Revision == request.ExpectedWorkRevision && observed.CurrentOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
            parent.Visit.Phase == DispatchPhase.Completed && request.ExternalEffect is null;
        bool awaitingReview = observed.CurrentOutcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired &&
            parent.Visit.Phase == DispatchPhase.AwaitingReview && (origin is null || request.ExternalEffect is not null);
        if (!current || (!approved && !awaitingReview) || (parent.Visit.CancellationRequested && !(awaitingReview && parent.StopDecisionId is not null)) ||
            effects is null || journal is null)
        {
            return new(WorkflowWorkRerunStatus.Ineligible);
        }

        if (latestLaunch is not { Phase: SupervisorLaunchPhase.Closed } ||
            latestLaunch.CompensableEffect is not null || latestLaunch.RequiresInferenceEvidence || latestLaunch.Request.Address != address ||
            latestLaunch.Request.ActivationId != activationId || latestLaunch.Request.Executable != original.Executable ||
            latestLaunch.Request.InputSchema != original.InputSchema || latestLaunch.Request.ResultSchema != original.ResultSchema ||
            !MatchesRerunInput(original, latestLaunch.Request.Input))
        {
            return new(WorkflowWorkRerunStatus.Ineligible);
        }

        var manifest = effects.Describe(latestLaunch.Request);
        WorkflowEffectTransfer? transfer = null;
        if (request.ExternalEffect is { } reviewed)
        {
            if (manifest is not { Count: 1 } || manifest.Single().Key.OccurrenceId != latestLaunch.Request.EffectId ||
                latestLaunch.PinnedExternalEffect != manifest.Single())
            {
                return new(WorkflowWorkRerunStatus.Ineligible);
            }

            transfer = await journal.VerifyTransferAsync(context, parent, reviewed, manifest.Single(), cancellationToken);
            if (transfer is null)
            {
                return new(WorkflowWorkRerunStatus.Ineligible);
            }
        }
        else if (parent.EffectTransfer is not null || !latestLaunch.EffectFreePlan || manifest is not { Count: 0 } ||
            await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken))
        {
            return new(WorkflowWorkRerunStatus.Ineligible);
        }

        return await this.StageRerunAsync(context, principal, request, parent, run, latestLaunch.Request.EffectId, transfer, cancellationToken, frame: frame);
    }

    private static async Task<WorkflowForkDocument?> FindCurrentArmAsync(
        WorkflowTransactionContext context, WorkflowRunDocument? run, DispatchIntent original, WorkflowForkArmAddress address,
        CancellationToken cancellationToken)
    {
        if (run is null || run.CursorId != address.Fork || run.Rollback is not null)
        {
            return null;
        }

        var frame = await context.Documents.LoadAsync<WorkflowForkDocument>(address.Fork, cancellationToken);
        return frame is { Joined: false } && frame.Run == run.Run && address.Index >= 0 && address.Index < frame.Arms.Length &&
            frame.Arms[address.Index] is { Terminal: null } state && state.Invocation == original.InvocationId &&
            state.Cursor == original.CursorId && state.Node == original.Node
            ? frame : null;
    }

    private static bool MatchesRerunInput(DispatchIntent original, JsonElement input)
    {
        using var saved = JsonDocument.Parse(original.InputBytes.AsMemory());
        return JsonElement.DeepEquals(saved.RootElement, input);
    }

    private async Task<WorkflowWorkRerunResult> StageRerunAsync(
        WorkflowTransactionContext context, RemoteJobPrincipal principal, WorkflowWorkRerun request,
        WorkflowVisitDocument parent, WorkflowRunDocument? run, Guid effectId, WorkflowEffectTransfer? transfer, CancellationToken cancellationToken,
        bool cancelled = false, bool forkRun = false, WorkflowForkDocument? frame = null)
    {
        var original = parent.Visit.Intent;
        var invocation = Guid.NewGuid();
        var target = forkRun ? original.Run with { Scope = $"{ChildScopePrefix}rerun:{invocation:N}", Generation = 1 } : original.Run;
        var replacement = original with { Run = target, InvocationId = invocation, CursorId = Guid.NewGuid(), OperationKey = invocation.ToString("N") };
        if (routes.Find(original.Run.GraphDigest, original.Job) is null) return new(WorkflowWorkRerunStatus.Ineligible);
        var child = routes.CreateVisit(replacement, parent.ForkArm, replay: parent) with { Origin = parent.Origin };
        if (child.Route != parent.Route || child.FairnessKey != parent.FairnessKey)
        {
            return new(WorkflowWorkRerunStatus.Ineligible);
        }

        var tx = context.Transaction;
        const string savepoint = "bifrost_distinct_work_rerun";
        await tx.SaveAsync(savepoint, cancellationToken);
        IRecoveryMutationPermit? scopePermit = null;
        if (forkRun)
        {
            scopePermit = await context.EnlistChildScopeAsync(new RecoveryScope(target.Tenant, target.Scope), invocation, cancellationToken);
            if (!await allocator.SetGenerationAsync(tx, target.Tenant, target.Scope, target.Generation, cancellationToken))
            {
                throw new InvalidOperationException("The replacement scope has an unexpected generation.");
            }
        }

        var allocation = DurableDispatchRoutes.Request(child);
        var recorded = await allocator.RecordWorkflowIntentAsync(tx, allocation, child.Route.Pending, child.Route.Priority, child.Route.Limits, cancellationToken);
        var admission = recorded == IntentStatus.Recorded
            ? await allocator.AdmitWorkflowAsync(tx, allocation, child.Route.Limits, cancellationToken)
            : new AdmissionResult(recorded == IntentStatus.PendingOverloaded ? AdmissionStatus.Full : AdmissionStatus.Conflict);
        if (admission is not { Status: AdmissionStatus.Accepted, Receipt: { } receipt })
        {
            await tx.RollbackAsync(savepoint, cancellationToken);
            await tx.ReleaseAsync(savepoint, cancellationToken);
            await context.ReleaseRolledBackChildScopeAsync(scopePermit);
            return new(admission.Status switch
            {
                AdmissionStatus.Full => WorkflowWorkRerunStatus.Full,
                AdmissionStatus.Expired => WorkflowWorkRerunStatus.DeadlineElapsed,
                _ => WorkflowWorkRerunStatus.Conflict,
            });
        }

        var outcome = cancelled ? new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: "The unclaimed work was replaced.")
            : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "The reviewed work was replaced.");
        var decision = new AllocationDecision(request.DecisionId, request.ExpectedWorkRevision, principal.ActorId, request.Reason, outcome);
        var stopped = cancelled
            ? await allocator.RecordUnstartedReplacementAsync(tx, request.Parent.Tenant, request.ParentWorkId, decision, launchFree: true, cancellationToken)
            : parent.RepeatApproval is { } review
            ? await allocator.RecordReviewedReplacementAsync(tx, request.Parent.Tenant, request.ParentWorkId, decision, review.Decision.DecisionId, cancellationToken)
            : await allocator.DecideAsync(tx, request.Parent.Tenant, request.ParentWorkId, decision, cancellationToken);
        if (stopped is not { Status: OutcomeStatus.Applied, Receipt: { } parentReceipt })
        {
            await tx.RollbackAsync(savepoint, cancellationToken);
            await tx.ReleaseAsync(savepoint, cancellationToken);
            await context.ReleaseRolledBackChildScopeAsync(scopePermit);
            return new(WorkflowWorkRerunStatus.Conflict);
        }

        await tx.ReleaseAsync(savepoint, cancellationToken);
        var ancestry = new WorkflowWorkLineage(request.ParentWorkId, parent.RerunLineage?.RootWorkId ?? request.ParentWorkId);
        var issued = new WorkflowWorkRerunReceipt(ancestry, replacement.Address, receipt, parentReceipt.Revision);
        context.Documents.Store(parent with
        {
            Visit = parent.Visit with { Phase = DispatchPhase.Completed, LastOutcomeRevision = parentReceipt.Revision },
            IssuedRerun = new(request, principal.ActorId, issued),
        });
        context.Documents.Insert(child.LinkReceipt(receipt, transfer is null ? null : parent.ExternalDeadline) with
        {
            RerunLineage = ancestry,
            RerunDecisionId = request.DecisionId,
            InheritedEffectId = effectId,
            EffectTransfer = transfer,
        });
        if (forkRun && run is not null)
        {
            var cursor = parent.StoppedCursor!;
            Guid forkRunId = WorkflowRunDocument.Key(target);
            context.Documents.Insert(new WorkflowRunSeedDocument(forkRunId, target, cursor.State.Clone()));
            context.Documents.Insert(new WorkflowRunDocument(forkRunId, target, run.Inputs, run.ActivationManifest,
                string.Empty, cursor.State, 1, invocation, invocation, original.Node, replacement.CursorId, cursor.LoopIterations)
            {
                IngressActor = run.IngressActor,
            });
        }
        else if (frame is not null && parent.ForkArm is { Index: var index } && run is not null)
        {
            context.Documents.Store(frame with
            {
                Arms = frame.Arms.SetItem(index, frame.Arms[index] with { Invocation = invocation, Cursor = replacement.CursorId }),
            });
            context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
        }
        else if (run is not null)
        {
            context.Documents.Store(run with { Revision = checked(run.Revision + 1), CurrentInvocation = invocation, CursorId = replacement.CursorId });
        }

        await context.ObserveWriteAsync("workflow-rerun-issued", cancellationToken);
        return new(WorkflowWorkRerunStatus.Issued, issued);
    }
}
