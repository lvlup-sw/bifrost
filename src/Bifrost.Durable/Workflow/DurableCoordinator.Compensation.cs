using System.Buffers;
using System.Buffers.Text;
using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Certifies the exact application effect occurrence for a committed success.</summary>
public interface IDurableCompensationEvidence
{
    /// <summary>Reads the verified applied occurrence ID through the caller's active transaction.</summary>
    /// <remarks>Return null for ambiguous evidence or unrelated receipts. Do not call an external provider.</remarks>
    ValueTask<string?> FindAppliedEffectAsync(NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken);
}

/// <summary>Receipt for a separately identified workflow compensation.</summary>
public sealed record WorkflowCompensationDocument(
    Guid Id, Guid DecisionId, WorkflowRunIdentity Run, OutcomeNotification Proof, string Effect,
    string Compensation, string Actor, JsonElement State, DateTimeOffset RecordedAt);

/// <summary>The compensation to which a tenant's decision identity was committed.</summary>
public sealed record WorkflowCompensationDecisionDocument(Guid Id, Guid CompensationId);

/// <summary>An authenticated and repeatable request to cancel and compensate a verified occurrence.</summary>
public sealed record DurableCompensationRequest(Guid DecisionId, string Actor, IReadOnlySet<string> Grants, OutcomeNotification Proof);

/// <summary>The disposition and saved evidence for a compensation attempt.</summary>
public sealed record DurableCompensationResult(bool Applied, WorkflowCompensationDocument? Receipt = null, string? Reason = null);

/// <summary>An authenticated request to cancel an active or completed multi-visit workflow run and unwind its compensations in reverse order.</summary>
public sealed record DurableRollbackRequest(Guid DecisionId, string Actor, IReadOnlySet<string> Grants, string Reason);

/// <summary>The disposition and current rollback state of an explicit workflow rollback request.</summary>
public sealed record DurableRollbackResult(
    bool Accepted,
    WorkflowRollbackState? Rollback = null,
    DispatchIntent? NextCompensationIntent = null,
    string? Reason = null);

public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to apply a workflow compensation.</summary>
    public const string CompensationGrant = "workflow.compensate";

    /// <summary>Applies the separately identified pure compensation of the currently eligible verified effect.</summary>
    public async Task<DurableCompensationResult> CancelAndCompensateAsync(
        WorkflowRunIdentity run, DurableCompensationRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentNullException.ThrowIfNull(request.Proof);
        ArgumentOutOfRangeException.ThrowIfEqual(request.DecisionId, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        if (!request.Grants.Contains(CompensationGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the workflow compensation grant.");
        }

        var notice = request.Proof;
        var address = notice.Address;
        if (address is null || address.Tenant != run.Tenant || address.Scope != run.Scope || address.Generation != run.Generation ||
            address.InvocationId == Guid.Empty || notice.WorkId == Guid.Empty || notice.Revision <= 0)
        {
            return new DurableCompensationResult(false, Reason: "The proof does not identify this workflow generation.");
        }

        if (transactions.KernelPathEnabled)
        {
            var kernelComp = await EmbeddedWorkflowKernelStore.TryCancelAndCompensateKernelRunAsync(
                transactions,
                activations,
                compensationEvidence,
                run,
                request,
                cancellationToken);
            if (kernelComp is not null)
            {
                return kernelComp;
            }
        }

        return await transactions.ExecuteScopedAsync<DurableCompensationResult>(ExecutionTransaction.Resume, request.DecisionId, null,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
        {
            var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct);
            Guid id = CompensationIdentity("visit", address.Tenant, address.InvocationId);
            Guid decision = CompensationIdentity("decision", address.Tenant, request.DecisionId);
            var owner = await context.Documents.LoadAsync<WorkflowCompensationDecisionDocument>(decision, ct);
            if (owner is not null && owner.CompensationId != id)
            {
                return new(false, Reason: "The decision already names another compensation.");
            }

            var current = await context.Documents.LoadAsync<WorkflowCompensationDocument>(id, ct);
            if (current is not null)
            {
                return current.Run == run && current.Proof == notice &&
                    (current.DecisionId != request.DecisionId || current.Actor == request.Actor)
                    ? new(false, current)
                    : new(false, Reason: "The saved compensation has different evidence.");
            }

            if (observed is null || observed.ActiveGeneration != run.Generation || observed.VisitGeneration != run.Generation ||
                observed.WorkId != notice.WorkId || observed.CurrentOutcome is not { Outcome.Kind: AllocationOutcomeKind.Succeeded } receipt ||
                receipt.Revision != notice.Revision || compensationEvidence is null)
            {
                return new(false, Reason: "The original committed effect could not be established.");
            }

            var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
            var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct);
            if (document is null || document.Run != run || document.ParentCallId is not null || visit is null || visit.ForkArm is not null ||
                visit.Visit.Intent.Run != run || visit.Visit.Intent.Address != address || visit.Visit.WorkId != notice.WorkId)
            {
                return new(false, Reason: "The visit does not own a compensable workflow cursor.");
            }

            bool awaiting = visit.Visit.Phase == DispatchPhase.AwaitingOutcome && visit.Visit.LastOutcomeRevision < notice.Revision &&
                document.CurrentInvocation == address.InvocationId && document.CursorId == visit.Visit.Intent.CursorId &&
                document.NextNode == visit.Visit.Intent.Node;
            bool terminal = document.TerminalOutcome == EdgeKind.Success && document.LastTerminalInvocation == address.InvocationId;
            if (!awaiting && !terminal)
            {
                return new(false, Reason: "The effect is no longer the workflow's eligible visit.");
            }

            var original = await ReadOutcomeAsync(context, visit.Visit.Intent, notice, receipt, ct);
            var effect = await compensationEvidence.FindAppliedEffectAsync(context.Transaction, notice, ct);
            var execution = this.RestoreExecution(document, receipt.RecordedAt);
            if (original is null || string.IsNullOrWhiteSpace(effect) ||
                execution.Table.FindCompensation(visit.Visit.Intent.Node, new CompensationContext(address.InvocationId.ToString("N"), effect))
                    is not { Function: { } compFunction } compensation)
            {
                return new(false, Reason: "No authored compensation has verified applied effect evidence.");
            }

            JsonElement state = document.State;
            if (awaiting)
            {
                var selected = execution.Planner.Plan(notice,
                    new ContinuationObservation(document.Revision, observed.ActiveGeneration, visit.Visit, state, receipt.Revision, original));
                if (selected is not { Disposition: ContinuationDisposition.Selected, Mutation: { } mutation })
                {
                    return new(false, Reason: "The committed success does not match the pinned workflow transition.");
                }

                state = mutation.State;
            }

            var input = JsonSerializer.SerializeToElement(
                new CompensationContext(compensation.Invocation, compensation.Effect),
                DurableWebJsonContext.Default.CompensationContext);
            var result = execution.Bindings.Invoke(compFunction, [state, input]).Clone();
            if (result.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation requires a valid workflow state result.");
            }

            var recordedAt = await DatabaseNowAsync(context, ct);
            var saved = new WorkflowCompensationDocument(id, request.DecisionId, run, notice, effect, compensation.Compensation,
                request.Actor, result, recordedAt);
            context.Documents.Insert(saved);
            context.Documents.Insert(new WorkflowCompensationDecisionDocument(decision, id));
            context.Documents.Store(visit with
            {
                Visit = visit.Visit with { LastOutcomeRevision = notice.Revision, Phase = DispatchPhase.Completed, CancellationRequested = true },
            });
            var advanced = document with
            {
                State = result,
                Revision = checked(document.Revision + 1),
                NextNode = null,
                CursorId = null,
                CurrentInvocation = null,
                TerminalOutcome = EdgeKind.Cancelled,
                LastTerminalInvocation = address.InvocationId,
            };
            context.Documents.Store(advanced);
            await context.ObserveWriteAsync("workflow-compensation", ct);
            return new(true, saved);
        }, cancellationToken);
    }

    /// <summary>Cancels an active or completed multi-visit workflow generation and unwinds its completed visits in reverse sequence order.</summary>
    public async Task<DurableRollbackResult> RollbackWorkflowAsync(
        WorkflowRunIdentity run, DurableRollbackRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentOutOfRangeException.ThrowIfEqual(request.DecisionId, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Reason);
        if (!request.Grants.Contains(CompensationGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the workflow compensation grant.");
        }

        if (transactions.KernelPathEnabled)
        {
            var kernelRollback = await EmbeddedWorkflowKernelStore.TryRollbackKernelWorkflowAsync(
                transactions,
                activations,
                routes,
                run,
                request,
                cancellationToken);
            if (kernelRollback is not null)
            {
                return kernelRollback;
            }
        }

        return await transactions.ExecuteScopedAsync<DurableRollbackResult>(
            ExecutionTransaction.Resume,
            request.DecisionId,
            null,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var activeGen = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (activeGen is null || activeGen < run.Generation)
                {
                    return new(false, Reason: "The workflow generation was not found.");
                }

                if (activeGen > run.Generation)
                {
                    return new(false, Reason: "A newer generation has superseded this workflow.");
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (document is null || document.Run with { ActivationId = run.ActivationId } != run ||
                    (run.ActivationId is not null && document.Run.ActivationId != run.ActivationId))
                {
                    return new(false, Reason: "The workflow generation was not found.");
                }

                if (document.ParentCallId is not null)
                {
                    return new(false, Reason: "Child workflow generations are owned by their parent run.");
                }

                if (document.Rollback is { } existing)
                {
                    return existing.RollbackId == request.DecisionId && existing.Actor == request.Actor && existing.Reason == request.Reason
                        ? new(false, existing)
                        : new(false, existing, Reason: "A rollback is already recorded for this workflow generation.");
                }

                if (!HasPendingCompensations(document))
                {
                    return new(false, Reason: "The workflow has no completed compensable visits to roll back.");
                }

                var recordedAt = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, recordedAt);

                if (document.NextNode is { } waiting && execution.Table.Nodes[waiting].Subworkflow?.MaxOutstanding is not null)
                {
                    var draining = await DrainChildWaitAsync(context, document,
                        new(request.DecisionId, request.Reason, request.Actor, EdgeKind.Cancelled), recordedAt, ct);
                    return new(true, draining.Rollback);
                }

                if (document.NextNode is { } currentNode &&
                    execution.Table.Nodes.TryGetValue(currentNode, out var currentDef) &&
                    currentDef.Kind == NodeKind.Fork &&
                    document.CursorId is { } forkId)
                {
                    var frame = await context.Documents.LoadAsync<WorkflowForkDocument>(forkId, ct);
                    if (frame is not null && !frame.Joined)
                    {
                        var updatedArms = frame.Arms.ToBuilder();
                        for (int i = 0; i < updatedArms.Count; i++)
                        {
                            var arm = updatedArms[i];
                            if (arm.Terminal is not null || arm.Invocation is not { } armInvId)
                            {
                                continue;
                            }

                            var armVisit = await context.Documents.LoadAsync<WorkflowVisitDocument>(armInvId, ct);
                            if (armVisit is null)
                            {
                                continue;
                            }

                            if (armVisit.Visit.WorkId is null && armVisit.Visit.Phase == DispatchPhase.AwaitingAdmission)
                            {
                                context.Documents.Store(armVisit with
                                {
                                    Visit = armVisit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true },
                                    WakeAt = null,
                                });
                                updatedArms[i] = arm with { Node = null, Cursor = null, Invocation = null, Terminal = "cancelled" };
                            }
                            else if (armVisit.Visit.WorkId is { } armWorkId && armVisit.Visit.Phase == DispatchPhase.AwaitingOutcome)
                            {
                                var stop = await allocator.RequestStopAsync(
                                    context.Transaction, run.Tenant, armWorkId,
                                    CompensationIdentity("fork-stop", run.Tenant, armInvId), request.Actor, request.Reason, ct);
                                if (stop is { Status: OutcomeStatus.Applied, Receipt: { Outcome.Kind: AllocationOutcomeKind.Cancelled } stopReceipt })
                                {
                                    context.Documents.Store(armVisit with
                                    {
                                        Visit = armVisit.Visit with
                                        {
                                            Phase = DispatchPhase.Completed,
                                            CancellationRequested = true,
                                            LastOutcomeRevision = stopReceipt.Revision,
                                        },
                                    });
                                    updatedArms[i] = arm with { Node = null, Cursor = null, Invocation = null, Terminal = "cancelled" };
                                }
                                else if (stop is { Status: OutcomeStatus.Applied })
                                {
                                    context.Documents.Store(armVisit with
                                    {
                                        Visit = armVisit.Visit with { CancellationRequested = true },
                                    });
                                }
                            }
                        }

                        var nextArms = updatedArms.ToImmutable();
                        bool stillPending = HasPendingArm(nextArms);
                        context.Documents.Store(frame with { Arms = nextArms, Joined = !stillPending });
                        var forkRollback = new WorkflowRollbackState(
                            request.DecisionId,
                            request.Reason,
                            request.Actor,
                            EdgeKind.Cancelled,
                            QuiescingForkId: stillPending ? forkId : null);
                        if (stillPending)
                        {
                            var quiescingRun = document with
                            {
                                Revision = checked(document.Revision + 1),
                                Rollback = forkRollback,
                            };
                            context.Documents.Store(quiescingRun);
                            await context.ObserveWriteAsync("workflow-rollback-quiesce", ct);
                            return new(true, forkRollback);
                        }

                        var (unwoundFork, nextForkComp) = await this.AdvanceRollbackAsync(
                            context,
                            document with { Revision = checked(document.Revision + 1), Rollback = forkRollback },
                            execution,
                            recordedAt,
                            ct,
                            lastTerminalInvocation: document.LastTerminalInvocation);
                        return new(true, unwoundFork.Rollback, nextForkComp);
                    }
                }

                if (document.CurrentInvocation is { } currentInvId)
                {
                    var activeVisit = await context.Documents.LoadAsync<WorkflowVisitDocument>(currentInvId, ct);
                    if (activeVisit is not null && activeVisit.Visit.Phase != DispatchPhase.Completed)
                    {
                        if (activeVisit.Visit.WorkId is null && activeVisit.Visit.Phase == DispatchPhase.AwaitingAdmission)
                        {
                            context.Documents.Store(activeVisit with
                            {
                                Visit = activeVisit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true },
                                WakeAt = null,
                            });
                        }
                        else if (activeVisit.Visit.WorkId is { } activeWorkId && activeVisit.Visit.Phase == DispatchPhase.AwaitingOutcome)
                        {
                            var stop = await allocator.RequestStopAsync(
                                context.Transaction, run.Tenant, activeWorkId, request.DecisionId, request.Actor, request.Reason, ct);
                            if (stop is not { Status: OutcomeStatus.Applied, Receipt: { Outcome.Kind: AllocationOutcomeKind.Cancelled } stopReceipt })
                            {
                                return new(false, Reason: "The active forward visit is claimed and has not yet reached a terminal boundary.");
                            }

                            context.Documents.Store(activeVisit with
                            {
                                Visit = activeVisit.Visit with
                                {
                                    Phase = DispatchPhase.Completed,
                                    CancellationRequested = true,
                                    LastOutcomeRevision = stopReceipt.Revision,
                                },
                            });
                        }
                        else
                        {
                            return new(false, Reason: "The active forward visit cannot be rolled back while awaiting operator review.");
                        }
                    }
                }

                if (RunPosition.Classify(document, activeGen, false) is WorkflowRunStatus.Terminal)
                {
                    context.Record(document.Run, "OperatorRollbackStarted", document.Run.Workflow.Name, recordedAt, request.DecisionId);
                }

                var rollback = new WorkflowRollbackState(
                    request.DecisionId,
                    request.Reason,
                    request.Actor,
                    EdgeKind.Cancelled);
                var (unwound, nextIntent) = await this.AdvanceRollbackAsync(
                    context,
                    document with { Revision = checked(document.Revision + 1), Rollback = rollback },
                    execution,
                    recordedAt,
                    ct,
                    lastTerminalInvocation: document.CurrentInvocation ?? document.LastTerminalInvocation);
                return new(true, unwound.Rollback, nextIntent);
            },
            cancellationToken);
    }

    internal static ImmutableArray<CompletedVisitEntry> CompletedVisitsOrEmpty(WorkflowRunDocument run) =>
        run.CompletedVisits.IsDefault ? [] : run.CompletedVisits;

    internal static bool HasPendingCompensations(WorkflowRunDocument run)
    {
        var visits = CompletedVisitsOrEmpty(run);
        for (int i = 0; i < visits.Length; i++)
        {
            if (!visits[i].RolledBack)
            {
                return true;
            }
        }

        return false;
    }

    internal static bool HasOtherInFlightCompensableArm(
        WorkflowTransitionTable table,
        ImmutableArray<WorkflowForkArmState> arms,
        int currentArmIndex)
    {
        for (int i = 0; i < arms.Length; i++)
        {
            if (i == currentArmIndex)
            {
                continue;
            }

            var arm = arms[i];
            if (arm.Terminal is null &&
                arm.Node is { } armNode &&
                table.Nodes.TryGetValue(armNode, out var nodeDef) &&
                nodeDef.Compensation is not null)
            {
                return true;
            }
        }

        return false;
    }

    private async Task<WorkflowRunDocument> TryRecordCompletedVisitAsync(
        WorkflowTransactionContext context,
        WorkflowRunDocument run,
        WorkflowVisitDocument document,
        CoordinatorExecution execution,
        CommittedDispatchOutcome outcome,
        long outcomeRevision,
        CancellationToken cancellationToken,
        WorkflowForkArmAddress? forkArm = null)
    {
        if (outcome.Kind != EdgeKind.Success || document.Visit.WorkId is not { } workId)
        {
            return run;
        }

        if (!execution.Table.Nodes.TryGetValue(document.Visit.Intent.Node, out var nodeDef) ||
            nodeDef.Compensation is null)
        {
            return run;
        }

        string effectId = string.Empty;
        if (compensationEvidence is ScopedCompensationEvidenceProvider scopedEvidence)
        {
            var (registered, verified) = await scopedEvidence.ResolveAndFindAsync(context.Transaction, outcome.Notification, cancellationToken);
            if (registered)
            {
                if (string.IsNullOrWhiteSpace(verified))
                {
                    return run;
                }

                effectId = verified;
            }
        }
        else if (compensationEvidence is not null)
        {
            var verified = await compensationEvidence.FindAppliedEffectAsync(context.Transaction, outcome.Notification, cancellationToken);
            if (string.IsNullOrWhiteSpace(verified))
            {
                return run;
            }

            effectId = verified;
        }

        var existing = CompletedVisitsOrEmpty(run);
        for (int i = 0; i < existing.Length; i++)
        {
            if (existing[i].InvocationId == document.Id)
            {
                return run;
            }
        }

        long nextSequence = existing.Length == 0 ? 1L : existing[^1].Sequence + 1L;
        var entry = new CompletedVisitEntry(
            nextSequence,
            document.Visit.Intent.Node,
            document.Id,
            workId,
            outcomeRevision,
            effectId,
            forkArm?.Fork,
            forkArm?.Index);
        return run with { CompletedVisits = existing.Add(entry) };
    }

    private async Task<(WorkflowRunDocument Run, DispatchIntent? NextIntent)> AdvanceRollbackAsync(
        WorkflowTransactionContext context,
        WorkflowRunDocument run,
        CoordinatorExecution execution,
        DateTimeOffset recordedAt,
        CancellationToken cancellationToken,
        Guid? lastTerminalInvocation = null,
        int nextAttemptOverride = 1,
        TimeSpan? retryDelayOverride = null)
    {
        var rollback = run.Rollback ?? throw new InvalidOperationException("Rollback state is required to unwind completed visits.");
        var visits = CompletedVisitsOrEmpty(run).ToBuilder();
        var state = run.State;

        for (int i = visits.Count - 1; i >= 0; i--)
        {
            var entry = visits[i];
            if (entry.RolledBack)
            {
                continue;
            }

            var compContext = new CompensationContext(
                entry.InvocationId.ToString("N"),
                entry.EffectId,
                rollback.RollbackId,
                entry.Sequence,
                entry.Node);
            var transition = execution.Table.FindCompensation(entry.Node, compContext)
                ?? throw new InvalidOperationException($"Node '{entry.Node}' no longer declares its recorded compensation.");

            if (transition.Dispatch is not null)
            {
                int attempt = nextAttemptOverride;
                Guid cursorId = Guid.NewGuid();
                var compIntent = execution.Planner.PrepareCompensation(
                    run.Run,
                    entry.Node,
                    cursorId,
                    state,
                    compContext,
                    recordedAt.AddHours(1),
                    attempt);
                var target = new WorkflowCompensationTarget(
                    rollback.RollbackId,
                    entry.Sequence,
                    entry.InvocationId,
                    entry.Node,
                    transition.Compensation,
                    attempt);
                await this.StoreCompensationIntentAsync(
                    context,
                    compIntent,
                    target,
                    recordedAt,
                    retryDelayOverride,
                    cancellationToken);

                var pendingRun = run with
                {
                    State = state,
                    CompletedVisits = visits.ToImmutable(),
                    CurrentInvocation = compIntent.InvocationId,
                    NextNode = entry.Node,
                    CursorId = cursorId,
                    TerminalOutcome = null,
                    LastTerminalInvocation = lastTerminalInvocation ?? run.LastTerminalInvocation,
                    Rollback = rollback with
                    {
                        ActiveSequence = entry.Sequence,
                        ActiveCompensationInvocationId = compIntent.InvocationId,
                        ActiveAttempt = attempt,
                    },
                };
                context.Documents.Store(pendingRun);
                await context.ObserveWriteAsync("workflow-rollback-step", cancellationToken);
                return (pendingRun, compIntent);
            }

            var fn = transition.Function
                ?? throw new InvalidOperationException($"Node '{entry.Node}' declares neither a synchronous nor an asynchronous compensation.");
            var contextJson = JsonSerializer.SerializeToElement(compContext, DurableWebJsonContext.Default.CompensationContext);
            var nextState = execution.Bindings.Invoke(fn, [state, contextJson]).Clone();
            if (nextState.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation binding did not return a valid workflow state.");
            }

            state = nextState;
            visits[i] = entry with { RolledBack = true };
            nextAttemptOverride = 1;
            retryDelayOverride = null;
        }

        var completedRun = run with
        {
            State = state,
            CompletedVisits = visits.ToImmutable(),
            CurrentInvocation = null,
            NextNode = null,
            CursorId = null,
            TerminalOutcome = rollback.FinalOutcome,
            LastTerminalInvocation = lastTerminalInvocation ?? run.LastTerminalInvocation,
            Rollback = rollback with
            {
                ActiveSequence = null,
                ActiveCompensationInvocationId = null,
                ActiveAttempt = 0,
                Completed = true,
            },
        };
        context.Documents.Store(completedRun);
        await StoreTerminalChildAsync(context, completedRun, recordedAt, cancellationToken);
        await context.ObserveWriteAsync("workflow-rollback-complete", cancellationToken);
        return (completedRun, null);
    }

    private async Task StoreCompensationIntentAsync(
        WorkflowTransactionContext context,
        DispatchIntent intent,
        WorkflowCompensationTarget target,
        DateTimeOffset recordedAt,
        TimeSpan? retryDelay,
        CancellationToken cancellationToken)
    {
        var visit = routes.CreateVisit(intent) with
        {
            CompensationOf = target,
            Submission = retryDelay is { } delay && delay > TimeSpan.Zero
                ? new StandaloneSubmissionPolicy(null, recordedAt.Add(delay), WorkflowWorkClass.Default)
                : null,
        };
        var route = visit.Route;
        var outcome = await allocator.RecordWorkflowIntentAsync(
            context.Transaction,
            DurableDispatchRoutes.Request(visit),
            route.Pending,
            route.Priority,
            route.Limits,
            cancellationToken);
        await this.StageWorkflowVisitAsync(context, visit, outcome, recordedAt, cancellationToken);
    }

    private async Task<ContinuationDecision> ResumeCompensationVisitAsync(
        WorkflowTransactionContext context,
        WorkflowRunDocument run,
        WorkflowVisitDocument document,
        CoordinatorExecution execution,
        WorkflowCompensationTarget target,
        CommittedDispatchOutcome outcome,
        AllocationOutcomeReceipt receipt,
        CancellationToken cancellationToken)
    {
        if (run.Rollback is not { Completed: false } rollback ||
            rollback.RollbackId != target.RollbackId ||
            rollback.ActiveSequence != target.Sequence ||
            rollback.ActiveCompensationInvocationId != document.Id ||
            run.CurrentInvocation != document.Id)
        {
            return new(ContinuationDisposition.Ignored);
        }

        var visits = CompletedVisitsOrEmpty(run);
        int entryIndex = -1;
        for (int i = 0; i < visits.Length; i++)
        {
            if (visits[i].Sequence == target.Sequence)
            {
                entryIndex = i;
                break;
            }
        }

        if (entryIndex < 0 || visits[entryIndex].RolledBack)
        {
            return new(ContinuationDisposition.Ignored);
        }

        if (!execution.Table.Nodes.TryGetValue(target.Node, out var nodeDef) ||
            nodeDef.Compensation?.Dispatch is not { } compDispatch)
        {
            return Reconcile("The persisted compensation target no longer matches a compiled compensating job.");
        }

        if (outcome.Kind == EdgeKind.Superseded)
        {
            var supersededVisit = document.Visit with { Phase = DispatchPhase.Superseded, LastOutcomeRevision = receipt.Revision };
            context.Documents.Store(document with { Visit = supersededVisit });
            await context.ObserveWriteAsync("workflow-compensation-superseded", cancellationToken);
            return new(ContinuationDisposition.Superseded);
        }

        if (outcome.Kind == EdgeKind.ReviewRequired)
        {
            var reviewVisit = document.Visit with { Phase = DispatchPhase.AwaitingReview, LastOutcomeRevision = receipt.Revision };
            context.Documents.Store(document with { Visit = reviewVisit });
            context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
            await context.ObserveWriteAsync("workflow-compensation-review", cancellationToken);
            return new(
                ContinuationDisposition.Selected,
                new(document.Visit, reviewVisit, run.State, run.NextNode, run.CursorId, null));
        }

        var completedVisit = document.Visit with { Phase = DispatchPhase.Completed, LastOutcomeRevision = receipt.Revision };
        context.Documents.Store(document with { Visit = completedVisit });

        if (outcome.Kind == EdgeKind.Success)
        {
            if (outcome.ResultSchema != document.Visit.Intent.ResultSchema || outcome.Result.ValueKind == JsonValueKind.Undefined)
            {
                return Reconcile("The committed compensation result does not match the job result schema.");
            }

            var nextState = compDispatch.OnSuccess is { } reducer
                ? execution.Bindings.Invoke(reducer, [run.State, outcome.Result]).Clone()
                : run.State.Clone();
            if (nextState.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation success reducer did not return a valid workflow state.");
            }

            var updatedVisits = visits.SetItem(entryIndex, visits[entryIndex] with { RolledBack = true });
            var (unwound, nextIntent) = await this.AdvanceRollbackAsync(
                context,
                run with
                {
                    State = nextState,
                    CompletedVisits = updatedVisits,
                    Revision = checked(run.Revision + 1),
                },
                execution,
                receipt.RecordedAt,
                cancellationToken,
                lastTerminalInvocation: document.Id);
            return new(
                ContinuationDisposition.Selected,
                new(document.Visit, completedVisit, unwound.State, unwound.NextNode, unwound.CursorId, nextIntent));
        }

        int maxAttempts = compDispatch.Retry?.MaxAttempts ?? 1;
        if (outcome.Kind == EdgeKind.Failure && target.Attempt < maxAttempts)
        {
            int nextAttempt = checked(target.Attempt + 1);
            var (retriedRun, retryIntent) = await this.AdvanceRollbackAsync(
                context,
                run with { Revision = checked(run.Revision + 1) },
                execution,
                receipt.RecordedAt,
                cancellationToken,
                lastTerminalInvocation: document.Id,
                nextAttemptOverride: nextAttempt,
                retryDelayOverride: compDispatch.Retry?.Delay);
            return new(
                ContinuationDisposition.Selected,
                new(document.Visit, completedVisit, retriedRun.State, retriedRun.NextNode, retriedRun.CursorId, retryIntent));
        }

        await DurableWorkflowDocuments.OpenCaseAsync(
            context,
            document.Visit.Intent.Address,
            receipt.Revision,
            "compensation-job-failed",
            receipt.RecordedAt,
            cancellationToken);
        var failedRun = run with
        {
            Revision = checked(run.Revision + 1),
            CurrentInvocation = null,
            NextNode = null,
            CursorId = null,
            TerminalOutcome = EdgeKind.Failure,
            LastTerminalInvocation = document.Id,
            Rollback = rollback with
            {
                ActiveSequence = null,
                ActiveCompensationInvocationId = null,
            },
        };
        context.Documents.Store(failedRun);
        await StoreTerminalChildAsync(context, failedRun, receipt.RecordedAt, cancellationToken);
        await context.ObserveWriteAsync("workflow-compensation-failed", cancellationToken);
        return new(
            ContinuationDisposition.Selected,
            new(document.Visit, completedVisit, failedRun.State, null, null, null));
    }

    internal static Guid CompensationIdentity(string kind, string tenant, Guid identity)
    {
        const string prefix = "bifrost-compensation:";
        int maxBytes = prefix.Length + Encoding.UTF8.GetMaxByteCount(kind.Length) + 1 + 11 + 1
            + Encoding.UTF8.GetMaxByteCount(tenant.Length) + 1 + 32;
        byte[]? rented = null;
        Span<byte> buffer = maxBytes <= 512
            ? stackalloc byte[512]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));
        try
        {
            int offset = 0;
            "bifrost-compensation:"u8.CopyTo(buffer);
            offset += prefix.Length;
            offset += Encoding.UTF8.GetBytes(kind.AsSpan(), buffer[offset..]);
            buffer[offset++] = (byte)':';
            _ = Utf8Formatter.TryFormat(tenant.Length, buffer[offset..], out int lengthWritten);
            offset += lengthWritten;
            buffer[offset++] = (byte)':';
            offset += Encoding.UTF8.GetBytes(tenant.AsSpan(), buffer[offset..]);
            buffer[offset++] = (byte)':';
            _ = Utf8Formatter.TryFormat(identity, buffer[offset..], out int guidWritten, new StandardFormat('N'));
            offset += guidWritten;

            Span<byte> hash = stackalloc byte[32];
            SHA256.HashData(buffer[..offset], hash);
            return new Guid(hash[..16]);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }
}
