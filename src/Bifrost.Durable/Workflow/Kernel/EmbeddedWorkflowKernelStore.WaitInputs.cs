// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.WaitInputs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// The inputs of waiting kernel runs on the embedded host: a signal, a signal timeout, an approval decision, an approval
/// timeout, a sleep that is due, and a run-ready row. Each one reads a snapshot, decides with no transaction open, and
/// applies the decision with <c>apply_wait_inputs_v1</c>.
/// </summary>
internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>The largest number of waiting parents whose snapshots one read gives and whose wakes one commit applies.</summary>
    internal const int ParentWakePageSize = 8;

    /// <summary>Delivers a signal in the transaction of a caller. The caller owns the commit.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run. If not, the result and the work after the commit of the caller.</returns>
    /// <remarks>
    /// The snapshot read takes no lock, and the decision runs before the kernel call. The call itself runs in a
    /// savepoint of the caller, passes no reserved slot, and so locks no pool row: an open caller transaction delays no
    /// start in the pool. Its run lock lasts until the caller commits. A deadlock comes back as SQLSTATE 40P01, which
    /// means: roll back and retry the transaction.
    /// </remarks>
    internal static async Task<(DurableSignalDeliveryResult Result, CallerTransactionCommit Commit)?> TryDeliverKernelSignalInCallerTransactionAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, transaction.Connection!, transaction, cancellationToken))
        {
            return null;
        }

        var delivered = await DeliverKernelSignalCoreAsync(
            transactions, activations, routes, transaction, run, signal, payload, actor, callbackCursor: null, cancellationToken);
        if (delivered is not { } done)
        {
            return null;
        }

        var commit = done.Applied is { Commit: not null } applied
            ? CallerTransactionCommit.Create((done.Host, run.Tenant, done.Run, applied),
                static state => CompleteKernelWaitCommitAsync(state.Host, state.Tenant, state.Run, state.applied, CancellationToken.None))
            : CallerTransactionCommit.None;
        return (done.Result, commit);
    }

    /// <summary>Reads the unexpired signal wait of a kernel-owned run from a snapshot. The read takes no lock.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run. Otherwise the open cursor, if any.</returns>
    internal static async Task<KernelCallbackCursor?> TryFindKernelCallbackCursorAsync(
        WorkflowTransactions transactions,
        WorkflowRunIdentity run,
        string signalName,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(KeyOf(run), null, cancellationToken);
        if (view is null)
        {
            return null;
        }

        bool open = view.Generation.Value == run.Generation
            && view.Status == "Waiting"
            && view.VisitKind == WorkflowKernel.WaitKindSignal
            && view.VisitStatus == "Pending"
            && StringComparer.Ordinal.Equals(view.VisitName, signalName)
            && StringComparer.Ordinal.Equals(view.GraphDigest, run.GraphDigest)
            && (run.ActivationId is null || StringComparer.Ordinal.Equals(run.ActivationId, view.DeploymentId))
            && (view.VisitDeadline is not { } deadline || view.Now < deadline);
        return new KernelCallbackCursor(open ? view.Visit : null);
    }

    internal sealed record KernelCallbackCursor(Guid? Cursor);

    /// <summary>Delivers a signal to a kernel-owned run in two exchanges: the snapshot read and the kernel call.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run.</returns>
    internal static async Task<DurableSignalDeliveryResult?> TryDeliverKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken,
        Guid? callbackCursor = null)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var delivered = await DeliverKernelSignalCoreAsync(
            transactions, activations, routes, null, run, signal, payload, actor, callbackCursor, cancellationToken);
        if (delivered is not { } done)
        {
            return null;
        }

        if (done.Applied is { } applied)
        {
            await CompleteKernelWaitCommitAsync(done.Host, run.Tenant, done.Run, applied, cancellationToken);
        }

        return done.Result;
    }

    /// <summary>
    /// The signal protocol of DR-7 for one delivery. A signal is sent first with no proposal, because the host does not
    /// know if the run waits: a run that does not wait buffers it in that one exchange, and a run that waits answers
    /// <c>WaitingForDecision</c> with a snapshot. The host checks the payload against the pinned workflow, decides from that
    /// snapshot, and applies the decision with the revision of the snapshot.
    /// </summary>
    /// <remarks>
    /// The first send needs the pinned program on this host, so that the host can check the declared signal and its schema
    /// before anything is stored. When the identity names no activation that the host holds, the host reads a snapshot
    /// first, as a callback does. A <c>Stale</c> answer is a lost race: the host decides again from the snapshot of the
    /// answer. After three lost races it asks the function to store the signal with its wake in one commit. A callback
    /// names one wait: it never buffers, and it never reaches a replaced or expired cursor. A repeated identity with other
    /// content is a conflict.
    /// </remarks>
    private static async Task<(DurableSignalDeliveryResult Result, KernelInputOutcome? Applied, WorkflowKernel.Run Run, KernelWaitHost Host)?> DeliverKernelSignalCoreAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction? callerTransaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        Guid? callbackCursor,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(run);
        string payloadJson = payload.GetRawText();
        string fingerprintHex = CanonicalJsonDigest.ComputeHex(payload);
        var input = WorkflowKernel.WaitInput.Signal(
            key,
            WorkflowKernel.SignalDeliveryId.From(signal.DeliveryKey),
            signal.Name,
            payloadJson,
            WorkflowKernel.SignalFingerprint.From(fingerprintHex),
            WorkflowKernel.RunGeneration.From(run.Generation),
            signal.PayloadSchema,
            actor,
            adapterDigest: null,
            expectedDeployment: run.ActivationId,
            expectedGraphDigest: run.GraphDigest);
        WorkflowKernel.RunSnapshot? view;
        if (callbackCursor is null
            && DurableCoordinator.TryValidateKernelSignalContract(activations, run, signal.Name, signal.PayloadSchema, payload))
        {
            var early = await SendEarlyKernelSignalAsync(transactions, activations, routes, callerTransaction, run, signal, input, actor, cancellationToken);
            if (early.Done is { } finished)
            {
                return finished;
            }

            if (early.Waiting is null)
            {
                return null;
            }

            view = early.Waiting;
        }
        else
        {
            view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, callerTransaction, cancellationToken);
        }

        if (view is null)
        {
            return null;
        }

        var pinnedRun = run with { ActivationId = view.DeploymentId };
        var host = KernelWaitHost.For(transactions, activations, routes, pinnedRun, callerTransaction);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
        var ignored = (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), (KernelInputOutcome?)null, kernelRun, host);
        if ((run.ActivationId is not null && !StringComparer.Ordinal.Equals(run.ActivationId, view.DeploymentId))
            || !StringComparer.Ordinal.Equals(run.GraphDigest, view.GraphDigest))
        {
            return ignored;
        }

        bool validated = false;
        bool readView = true;
        int lostRaces = 0;
        for (int attempt = 0; attempt < WaitInputAttemptLimit; attempt++)
        {
            bool live = view.Generation.Value == run.Generation
                && view.Status is "Running" or "Waiting"
                && view.Node is not null
                && view.StateJson is not null;
            JsonElement state = live ? ParseState(view.StateJson) : default;
            if (live && !validated)
            {
                DurableCoordinator.ValidateKernelSignalDelivery(
                    host.Activations, pinnedRun, view.OriginJson, state, signal.Name, signal.PayloadSchema, payload, view.Now);
                validated = true;
            }

            bool waits = live
                && view.Status == "Waiting"
                && view.VisitKind == WorkflowKernel.WaitKindSignal
                && view.Visit is not null
                && StringComparer.Ordinal.Equals(view.VisitName, signal.Name)
                && (view.NextSignal is null || view.NextSignal.Delivery.Value == signal.DeliveryKey)
                && (view.VisitDeadline is not { } deadline || view.Now < deadline);
            if (callbackCursor is { } named && (!waits || view.Visit != named))
            {
                return await FindCallbackDuplicateAsync(host, named, signal, fingerprintHex, actor, cancellationToken) is { } repeated
                    ? (repeated, null, kernelRun, host)
                    : ignored;
            }

            KernelInputOutcome outcome;
            if (waits && lostRaces < WorkflowKernel.SignalLostRaceLimit)
            {
                var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                    host.Activations, host.Routes, pinnedRun, view.Revision, view.Node!, state, ParseLoops(view.LoopsJson), view.OriginJson, payload, view.Now,
                    signal.DeliveryKey);
                if (transition is null)
                {
                    return ignored;
                }

                outcome = await ApplyKernelInputAsync(host, run.Tenant, kernelRun, input, view.Revision, view.OriginJson, transition, cancellationToken);
            }
            else
            {
                var send = lostRaces >= WorkflowKernel.SignalLostRaceLimit ? input.StoreRequest() : input;
                var result = (await host.Kernel.ApplyWaitInputsAsync([send], host.Options(host.Pool), cancellationToken))[0];
                outcome = new KernelInputOutcome(result.Code, result, null, null, null);
            }

            switch (outcome.Code)
            {
                case WorkflowKernel.WaitInputCode.Applied when outcome.Transition?.Failure is not null:
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), outcome, kernelRun, host);

                case WorkflowKernel.WaitInputCode.Applied:
                {
                    Guid cursorId = view.Visit!.Value;
                    DateTimeOffset at = outcome.AppliedAt ?? view.Now;
                    var receipt = readView
                        ? new WorkflowSignalCursorDocument(
                            cursorId, pinnedRun, view.Node!, signal.Name, signal.PayloadSchema, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken,
                            DurableSignalOutcome.Signaled, signal.DeliveryKey, actor, at)
                        {
                            SuccessorInvocation = outcome.Transition?.NextIntent?.InvocationId,
                        }
                        : await LoadKernelSignalCursorAsync(host, cursorId, cancellationToken);
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Consumed, receipt, outcome.Transition?.NextIntent), outcome, kernelRun, host);
                }

                case WorkflowKernel.WaitInputCode.Buffered:
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), null, kernelRun, host);

                case WorkflowKernel.WaitInputCode.Duplicate:
                {
                    var receipt = outcome.Result!.Facts.Visit is { } consumedBy
                        ? await LoadKernelSignalCursorAsync(host, consumedBy.Value, cancellationToken)
                        : null;
                    var intent = receipt?.SuccessorInvocation is { } successor
                        ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                        : null;
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent), null, kernelRun, host);
                }

                case WorkflowKernel.WaitInputCode.Conflict:
                    throw new InvalidOperationException(SignalPayloadConflictMessage);

                case WorkflowKernel.WaitInputCode.Stale:
                case WorkflowKernel.WaitInputCode.WaitingForDecision:
                case WorkflowKernel.WaitInputCode.Expired:
                {
                    var refreshed = await TryRefreshSignalSnapshotAsync(host, key, outcome, view.UpdatedAt, signal.Name, lostRaces, cancellationToken);
                    if (refreshed.Snapshot is null)
                    {
                        return ignored;
                    }

                    view = refreshed.Snapshot;
                    readView = refreshed.ReadView;
                    lostRaces = refreshed.LostRaces;
                    continue;
                }

                case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                case WorkflowKernel.WaitInputCode.Busy:
                case WorkflowKernel.WaitInputCode.Forbidden:
                case WorkflowKernel.WaitInputCode.NotFound:
                case WorkflowKernel.WaitInputCode.Superseded:
                case WorkflowKernel.WaitInputCode.Terminal:
                case WorkflowKernel.WaitInputCode.NotDue:
                case WorkflowKernel.WaitInputCode.Invalid:
                    return ignored;

                default:
                    throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
            }
        }

        return ignored;
    }

    private static WorkflowKernel.WaitSnapshot? ExtractWaitSnapshot(WorkflowKernel.WaitInputResult result) =>
        result.Match<WorkflowKernel.WaitSnapshot?>(
            applied: static _ => null,
            duplicate: static _ => null,
            decidedNotAdvanced: static _ => null,
            buffered: static _ => null,
            waitingForDecision: static snapshot => snapshot,
            stale: static snapshot => snapshot,
            busy: static _ => null,
            conflict: static _ => null,
            forbidden: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            expired: static _ => null,
            notDue: static _ => null,
            invalid: static _ => null);

    private static async Task<(WorkflowKernel.RunSnapshot? Snapshot, bool ReadView, int LostRaces)> TryRefreshSignalSnapshotAsync(
        KernelWaitHost host,
        WorkflowKernel.RunKey key,
        KernelInputOutcome outcome,
        DateTimeOffset previousUpdatedAt,
        string signalName,
        int lostRaces,
        CancellationToken cancellationToken)
    {
        if (outcome.Code != WorkflowKernel.WaitInputCode.WaitingForDecision)
        {
            lostRaces = outcome.Code == WorkflowKernel.WaitInputCode.Expired ? WorkflowKernel.SignalLostRaceLimit : lostRaces + 1;
        }

        var outcomeResult = outcome.Result ?? throw new InvalidOperationException("Missing wait input result on refresh.");
        var fresh = ExtractWaitSnapshot(outcomeResult);
        if (fresh is not null)
        {
            return (SignalViewOf(previousUpdatedAt, fresh, signalName), fresh.VisitOpenedAt is not null, lostRaces);
        }

        var again = await host.Kernel.ReadRunSnapshotAsync(key, host.CallerTransaction, cancellationToken);
        return (again, true, lostRaces);
    }

    /// <summary>
    /// Sends a signal with no proposal, the first exchange of DR-7 when the host holds the pinned program. A run that does
    /// not wait for the signal stores it, and the delivery ends in this exchange. A run that waits for it returns a
    /// snapshot, and the caller decides from that snapshot. The send goes through the reader kernel of the snapshot read
    /// that it replaces, on the data source of the caller.
    /// </summary>
    /// <returns>
    /// <c>Done</c> when the delivery has its result. <c>Waiting</c> when the run waits for the signal. Both null when the
    /// PostgreSQL kernel does not own the run.
    /// </returns>
    private static async Task<((DurableSignalDeliveryResult Result, KernelInputOutcome? Applied, WorkflowKernel.Run Run, KernelWaitHost Host)? Done, WorkflowKernel.RunSnapshot? Waiting)> SendEarlyKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction? callerTransaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        WorkflowKernel.WaitInput input,
        string? actor,
        CancellationToken cancellationToken)
    {
        var host = KernelWaitHost.For(transactions, activations, routes, run, callerTransaction);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, run.ActivationId ?? string.Empty, run.GraphDigest, run.Generation);
        var ignored = (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), (KernelInputOutcome?)null, kernelRun, host);
        var result = (await ReaderKernelFor(transactions).ApplyWaitInputsAsync([input], host.Options(host.Pool), cancellationToken))[0];
        switch (result.Code)
        {
            case WorkflowKernel.WaitInputCode.NotFound:
                return (null, null);

            case WorkflowKernel.WaitInputCode.Buffered:
                return ((new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), null, kernelRun, host), null);

            case WorkflowKernel.WaitInputCode.Duplicate:
            {
                var receipt = result.Facts.Visit is { } consumedBy
                    ? await LoadKernelSignalCursorAsync(host, consumedBy.Value, cancellationToken)
                    : null;
                var intent = receipt?.SuccessorInvocation is { } successor
                    ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                    : null;
                return ((new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent), null, kernelRun, host), null);
            }

            case WorkflowKernel.WaitInputCode.Conflict:
                throw new InvalidOperationException(SignalPayloadConflictMessage);

            case WorkflowKernel.WaitInputCode.WaitingForDecision:
            {
                var fresh = ExtractWaitSnapshot(result);
                return fresh is null
                    ? (ignored, null)
                    : (null, SignalViewOf(fresh.VisitOpenedAt ?? fresh.Now, fresh, signal.Name));
            }

            case WorkflowKernel.WaitInputCode.Applied:
            case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
            case WorkflowKernel.WaitInputCode.Stale:
            case WorkflowKernel.WaitInputCode.Busy:
            case WorkflowKernel.WaitInputCode.Forbidden:
            case WorkflowKernel.WaitInputCode.Superseded:
            case WorkflowKernel.WaitInputCode.Terminal:
            case WorkflowKernel.WaitInputCode.Expired:
            case WorkflowKernel.WaitInputCode.NotDue:
            case WorkflowKernel.WaitInputCode.Invalid:
                return (ignored, null);

            default:
                throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
        }
    }

    /// <summary>
    /// Makes the view of a run from the snapshot that a signal call returned. The visit opens when the run enters the
    /// wait, so its open time stands for the time of the run row that a snapshot read gives.
    /// </summary>
    private static WorkflowKernel.RunSnapshot SignalViewOf(DateTimeOffset updatedAt, WorkflowKernel.WaitSnapshot fresh, string signalName) =>
        new(
            fresh.Generation,
            fresh.Revision.Value,
            fresh.Status,
            fresh.Node,
            fresh.OriginJson,
            fresh.DeploymentId,
            fresh.GraphDigest,
            fresh.Format,
            fresh.StateJson,
            fresh.LoopsJson,
            fresh.StagedJson,
            fresh.Visit is null ? (short)0 : WorkflowKernel.WaitKindSignal,
            fresh.Visit?.Value,
            fresh.Visit is null ? null : "Pending",
            fresh.VisitDeadline,
            fresh.VisitWakeToken?.Value,
            fresh.Visit is null ? null : signalName,
            fresh.NextSignal,
            null,
            fresh.Now,
            fresh.VisitOpenedAt ?? updatedAt);

    /// <summary>
    /// Answers a callback that does not name the open wait. A redelivery of the callback that resolved the cursor is a
    /// duplicate. Any other callback is ignored and stores nothing.
    /// </summary>
    private static async Task<DurableSignalDeliveryResult?> FindCallbackDuplicateAsync(
        KernelWaitHost host, Guid cursor, WorkflowSignal signal, string fingerprintHex, string? actor, CancellationToken cancellationToken)
    {
        var (receipt, storedSchema, storedSha256) = await LoadKernelSignalCursorWithFingerprintAsync(host, cursor, cancellationToken);
        if (receipt is null
            || receipt.Outcome != DurableSignalOutcome.Signaled
            || !StringComparer.Ordinal.Equals(receipt.DeliveryId, signal.DeliveryKey)
            || !StringComparer.Ordinal.Equals(receipt.SignalName, signal.Name)
            || !StringComparer.Ordinal.Equals(receipt.Actor, actor))
        {
            return null;
        }

        if ((!string.IsNullOrEmpty(storedSchema) && !string.IsNullOrEmpty(signal.PayloadSchema) && !StringComparer.Ordinal.Equals(storedSchema, signal.PayloadSchema))
            || (!string.IsNullOrEmpty(storedSha256) && !string.IsNullOrEmpty(fingerprintHex) && !StringComparer.Ordinal.Equals(storedSha256, fingerprintHex)))
        {
            throw new InvalidOperationException(SignalPayloadConflictMessage);
        }

        var intent = receipt.SuccessorInvocation is { } successor
            ? await ReconstructKernelIntentAsync(host, receipt.Run.Tenant, successor, cancellationToken)
            : null;
        return new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent);
    }

    private static async Task<(WorkflowSignalCursorDocument? Cursor, string? StoredSchema, string? StoredSha256)> LoadKernelSignalCursorWithFingerprintAsync(
        KernelWaitHost host, Guid cursorId, CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            return await TryLoadKernelSignalCursorWithFingerprintAsync(callerConnection, caller, cursorId, cancellationToken);
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(host.DataSource, cancellationToken);
        return await TryLoadKernelSignalCursorWithFingerprintAsync(scope.Connection, null, cursorId, cancellationToken);
    }

    private static async Task<WorkflowSignalCursorDocument?> LoadKernelSignalCursorAsync(KernelWaitHost host, Guid cursorId, CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            return await TryLoadKernelSignalCursorDocumentAsync(callerConnection, caller, cursorId, cancellationToken);
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(host.DataSource, cancellationToken);
        return await TryLoadKernelSignalCursorDocumentAsync(scope.Connection, null, cursorId, cancellationToken);
    }

    private static async Task<DispatchIntent?> ReconstructKernelIntentAsync(KernelWaitHost host, string tenant, Guid invocationId, CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            return await TryReconstructKernelIntentByInvocationOnConnectionAsync(
                host.DataSource, callerConnection, caller, host.Activations, host.ServiceSchema, tenant, invocationId, cancellationToken);
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(host.DataSource, cancellationToken);
        return await TryReconstructKernelIntentByInvocationOnConnectionAsync(
            host.DataSource, scope.Connection, null, host.Activations, host.ServiceSchema, tenant, invocationId, cancellationToken);
    }

    /// <summary>
    /// Consumes the buffered signal that a registration or an applied input returned, and each further one of the chain.
    /// The host holds the new state already, so each signal costs one exchange: no claim and no read.
    /// </summary>
    /// <remarks>
    /// The run-ready row of the run stays as the wake until the signal is consumed. When this method stops early, for a
    /// lost race or a failed decision, the next sweep of the pool reads the run and decides again.
    /// </remarks>
    internal static async Task ConsumeBufferedKernelSignalsAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity runIdentity,
        int revision,
        string node,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        string? runOriginJson,
        WorkflowKernel.BufferedSignal? buffered,
        DateTimeOffset now,
        CancellationToken cancellationToken,
        bool waitForLock = true)
    {
        var key = KeyOf(tenant, run);
        while ((buffered = await Registry.EmbeddedSignalAdmission.DiscardUnfitAsync(host, runIdentity, node, buffered, cancellationToken, waitForLock)) is not null)
        {
            JsonElement payload = ParseState(buffered.PayloadJson);
            var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                host.Activations, host.Routes, runIdentity, revision, node, state, loops, runOriginJson, payload, now, buffered.Delivery.Value);
            if (transition is null)
            {
                return;
            }

            var input = WorkflowKernel.WaitInput.Signal(
                key,
                buffered.Delivery,
                buffered.Name,
                buffered.PayloadJson,
                WorkflowKernel.SignalFingerprint.From(CanonicalJsonDigest.ComputeHex(payload)),
                expectedGeneration: null,
                payloadSchema: null,
                actor: buffered.Actor);
            var outcome = await ApplyKernelInputAsync(host, tenant, run, input, revision, runOriginJson, transition, cancellationToken, waitForLock: waitForLock);
            if (!outcome.Applied)
            {
                return;
            }

            await CompleteKernelWaitCommitAsync(host, tenant, run, outcome, cancellationToken);
            var applied = AppliedOf(outcome.Result);
            buffered = applied?.BufferedSignal;
            if (buffered is null || transition.NextNode is null || applied is null)
            {
                return;
            }

            revision = applied.Revision.Value;
            node = transition.NextNode;
            state = transition.StateElement;
            loops = transition.LoopIterations;
            now = applied.Now;
        }
    }

    private static WorkflowKernel.WaitApplied? AppliedOf(WorkflowKernel.WaitInputResult? result) =>
        result?.Match<WorkflowKernel.WaitApplied?>(
            applied: static value => value,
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

    /// <summary>Decides an approval of a kernel-owned run, or fires its timeout, in two exchanges.</summary>
    /// <returns>Null when the PostgreSQL kernel has no such approval for the run.</returns>
    /// <remarks>
    /// <para>
    /// The decision and the advance of the run are one commit: the function saves the decision and moves the run in the
    /// same call, under the lock of the run. The function checks the required grant and the deadline against its own
    /// clock sample. A repeated decision id returns the saved receipt, and another outcome for a decided approval is a
    /// conflict.
    /// </para>
    /// <para>
    /// The observer gets the staged writes before the call, because a kernel call has no point between its writes and
    /// its commit. A fault at one of these points therefore commits nothing.
    /// </para>
    /// </remarks>
    internal static async Task<DurableApprovalResult?> TryResolveKernelApprovalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        Guid cursorId,
        DurableApprovalOutcome outcome,
        WorkflowApprovalDecision? decision,
        Guid? wakeToken,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var key = KeyOf(run);
        string invocationHex = cursorId.ToString("N");
        var none = new DurableApprovalResult(null);
        bool announced = false;
        for (int attempt = 0; attempt < WaitInputAttemptLimit; attempt++)
        {
            var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, null, cancellationToken);
            if (view is null)
            {
                return null;
            }

            var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
            var pinnedRun = run with { ActivationId = view.DeploymentId };
            var host = KernelWaitHost.For(transactions, activations, routes, pinnedRun);
            bool atVisit = view.Generation.Value == run.Generation
                && view.Status == "Waiting"
                && view.VisitKind == WorkflowKernel.WaitKindApproval
                && view.Visit == cursorId
                && view.Node is not null
                && view.StateJson is not null;
            if (atVisit && view.VisitStatus != "Pending")
            {
                if (!await ApplySavedKernelApprovalAsync(host, run.Tenant, kernelRun, pinnedRun, view, cancellationToken))
                {
                    return none;
                }

                continue;
            }

            var visit = WorkflowKernel.VisitId.From(cursorId);
            WorkflowKernel.WaitInput input = BuildApprovalWaitInput(key, visit, outcome, decision, wakeToken, run.Generation);
            var (applied, staged, aborted) = atVisit
                ? await ExecuteAtVisitApprovalAttemptAsync(
                    activations, routes, host, run.Tenant, kernelRun, pinnedRun, view, cursorId, outcome, decision, input, invocationHex, announced, cancellationToken)
                : (await ApplyUnplannedWaitInputAsync(host, input, cancellationToken), null, false);
            if (atVisit)
            {
                announced = true;
            }

            if (aborted)
            {
                return none;
            }

            var (finished, resolved) = await EvaluateApprovalAttemptOutcomeAsync(
                host, run.Tenant, kernelRun, view, cursorId, decision, wakeToken, invocationHex, applied, staged, none, cancellationToken);
            if (finished)
            {
                return resolved;
            }
        }

        return none;
    }

    private static WorkflowKernel.WaitInput BuildApprovalWaitInput(
        WorkflowKernel.RunKey key,
        WorkflowKernel.VisitId visit,
        DurableApprovalOutcome outcome,
        WorkflowApprovalDecision? decision,
        Guid? wakeToken,
        long generation)
    {
        if (outcome == DurableApprovalOutcome.TimedOut || decision is null)
        {
            WorkflowKernel.WakeToken? wake = wakeToken is { } token ? WorkflowKernel.WakeToken.From(token) : null;
            return WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.ApprovalTimeout, visit, wake);
        }

        var approvalOutcome = outcome == DurableApprovalOutcome.Approved
            ? WorkflowKernel.ApprovalOutcome.Approved
            : WorkflowKernel.ApprovalOutcome.Rejected;
        return WorkflowKernel.WaitInput.Approval(
            key,
            visit,
            WorkflowKernel.DecisionId.From(decision.Id),
            approvalOutcome,
            decision.Actor,
            WorkflowKernel.RunGeneration.From(generation),
            [.. decision.Grants]);
    }

    private static async Task<KernelInputOutcome> ApplyUnplannedWaitInputAsync(
        KernelWaitHost host,
        WorkflowKernel.WaitInput input,
        CancellationToken cancellationToken)
    {
        var result = (await host.Kernel.ApplyWaitInputsAsync([input], host.Options(host.Pool), cancellationToken))[0];
        return new KernelInputOutcome(result.Code, result, null, null, null);
    }

    private static async Task<(KernelInputOutcome Applied, WorkflowApprovalDocument? Staged, bool Aborted)> ExecuteAtVisitApprovalAttemptAsync(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run kernelRun,
        WorkflowRunIdentity pinnedRun,
        WorkflowKernel.RunSnapshot view,
        Guid cursorId,
        DurableApprovalOutcome outcome,
        WorkflowApprovalDecision? decision,
        WorkflowKernel.WaitInput input,
        string invocationHex,
        bool announced,
        CancellationToken cancellationToken)
    {
        if (!announced && host.Observer is { } begin)
        {
            await begin.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex), cancellationToken);
        }

        var viewNode = view.Node ?? throw new InvalidOperationException("Approval visit snapshot is missing its node.");
        var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
            activations, routes, pinnedRun, view.Revision, viewNode, ParseState(view.StateJson), ParseLoops(view.LoopsJson), view.OriginJson, outcome, view.Now);
        if (transition is null)
        {
            return (new KernelInputOutcome(WorkflowKernel.WaitInputCode.Invalid, null, null, null, null), null, true);
        }

        var staged = BuildApprovalDocument(
            cursorId,
            pinnedRun,
            viewNode,
            view.UpdatedAt,
            view.VisitDeadline,
            view.VisitWakeToken,
            outcome.ToString(),
            decision?.Id ?? view.VisitWakeToken,
            decision?.Actor,
            view.Now,
            null);
        transition = transition.WithTerminalApproval(staged, transition.TerminalApprovalGrant);
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            var applied = await ApplyKernelInputAsync(
                host,
                tenant,
                kernelRun,
                input,
                view.Revision,
                view.OriginJson,
                transition,
                cancellationToken,
                observedInvocation: invocationHex);
            return (applied, staged, false);
        }
        catch (NpgsqlException exception) when (exception is not PostgresException server
            || server.SqlState is PostgresErrorCodes.StatementCompletionUnknown or PostgresErrorCodes.TransactionResolutionUnknown)
        {
            throw new WorkflowCommitUncertainException(ExecutionTransaction.Resume, cursorId, exception);
        }
    }

    private static async Task<(bool Finished, DurableApprovalResult? Result)> EvaluateApprovalAttemptOutcomeAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run kernelRun,
        WorkflowKernel.RunSnapshot view,
        Guid cursorId,
        WorkflowApprovalDecision? decision,
        Guid? wakeToken,
        string invocationHex,
        KernelInputOutcome applied,
        WorkflowApprovalDocument? staged,
        DurableApprovalResult none,
        CancellationToken cancellationToken)
    {
        switch (applied.Code)
        {
            case WorkflowKernel.WaitInputCode.Applied:
            {
                DateTimeOffset at = applied.AppliedAt ?? view.Now;
                if (host.Observer is { } committed)
                {
                    await committed.ReachAsync(
                        new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, invocationHex), cancellationToken);
                }

                await CompleteKernelWaitCommitAsync(host, tenant, kernelRun, applied, cancellationToken);
                var stagedDoc = staged ?? throw new InvalidOperationException("Applied approval outcome is missing staged approval metadata.");
                var receipt = stagedDoc with
                {
                    DecidedAt = at,
                    SuccessorInvocation = applied.Transition?.NextIntent?.InvocationId,
                };
                return (true, new DurableApprovalResult(receipt, applied.Transition?.NextIntent));
            }

            case WorkflowKernel.WaitInputCode.Forbidden:
                throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");

            case WorkflowKernel.WaitInputCode.Conflict:
                throw new InvalidOperationException("The approval decision identity already has different evidence.");

            case WorkflowKernel.WaitInputCode.NotFound:
                return (true, null);

            case WorkflowKernel.WaitInputCode.Duplicate:
            {
                var saved = await FindKernelApprovalAsync(host, cursorId, cancellationToken);
                if (saved is null)
                {
                    return (true, none);
                }

                Guid? expectedId = decision?.Id ?? wakeToken;
                var replayed = saved.DecisionId == expectedId && saved.SuccessorInvocation is { } successor
                    ? await ReconstructKernelIntentAsync(host, tenant, successor, cancellationToken)
                    : null;
                return (true, new DurableApprovalResult(saved, replayed));
            }

            case WorkflowKernel.WaitInputCode.Stale:
            case WorkflowKernel.WaitInputCode.WaitingForDecision:
            case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                return (false, null);

            case WorkflowKernel.WaitInputCode.Buffered:
            case WorkflowKernel.WaitInputCode.Busy:
            case WorkflowKernel.WaitInputCode.Superseded:
            case WorkflowKernel.WaitInputCode.Terminal:
            case WorkflowKernel.WaitInputCode.Expired:
            case WorkflowKernel.WaitInputCode.NotDue:
            case WorkflowKernel.WaitInputCode.Invalid:
                return (true, none);

            default:
                throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
        }
    }

    private static async Task<WorkflowApprovalDocument?> FindKernelApprovalAsync(KernelWaitHost host, Guid approvalId, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(host.DataSource, cancellationToken);
        return await TryFindKernelApprovalDocumentOnConnectionAsync(scope.Connection, null, host.ServiceSchema, approvalId, cancellationToken);
    }

    /// <summary>
    /// Advances a run whose approval has a saved decision and that still waits (DR-7, rule 6). The host evaluates the
    /// saved outcome and calls again with the saved decision id, and the function applies it with no deadline test.
    /// </summary>
    /// <returns>False when the saved decision could not be applied.</returns>
    private static async Task<bool> ApplySavedKernelApprovalAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity pinnedRun,
        WorkflowKernel.RunSnapshot view,
        CancellationToken cancellationToken,
        bool waitForLock = true)
    {
        DurableApprovalOutcome? savedOutcome = view.VisitStatus switch
        {
            "Approved" => DurableApprovalOutcome.Approved,
            "Rejected" => DurableApprovalOutcome.Rejected,
            "TimedOut" => DurableApprovalOutcome.TimedOut,
            _ => null,
        };
        if (savedOutcome is not { } outcome || view.Visit is not { } approvalId || view.Node is null)
        {
            return false;
        }

        var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
            host.Activations, host.Routes, pinnedRun, view.Revision, view.Node, ParseState(view.StateJson), ParseLoops(view.LoopsJson), view.OriginJson, outcome,
            view.SavedDecision?.DecidedAt ?? view.Now);
        if (transition is null)
        {
            return false;
        }

        var document = BuildApprovalDocument(
            approvalId, pinnedRun, view.Node, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken, view.VisitStatus,
            view.SavedDecision?.Decision.Value, view.SavedDecision?.Actor, view.SavedDecision?.DecidedAt ?? view.Now, null);
        transition = transition.WithTerminalApproval(document, transition.TerminalApprovalGrant);
        var key = KeyOf(tenant, run);
        var visit = WorkflowKernel.VisitId.From(approvalId);
        WorkflowKernel.WaitInput input = BuildSavedApprovalWaitInput(key, visit, outcome, view.SavedDecision, view.VisitName);
        var applied = await ApplyKernelInputAsync(host, tenant, run, input, view.Revision, view.OriginJson, transition, cancellationToken, waitForLock: waitForLock);
        if (!applied.Applied)
        {
            return false;
        }

        await CompleteKernelWaitCommitAsync(host, tenant, run, applied, cancellationToken);
        return true;
    }

    private static WorkflowKernel.WaitInput BuildSavedApprovalWaitInput(
        WorkflowKernel.RunKey key,
        WorkflowKernel.VisitId visit,
        DurableApprovalOutcome outcome,
        WorkflowKernel.WaitSavedDecisionFacts? savedDecision,
        string? visitName)
    {
        if (outcome == DurableApprovalOutcome.TimedOut || savedDecision is null)
        {
            return WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.ApprovalTimeout, visit, wakeToken: null);
        }

        var approvalOutcome = outcome == DurableApprovalOutcome.Approved
            ? WorkflowKernel.ApprovalOutcome.Approved
            : WorkflowKernel.ApprovalOutcome.Rejected;
        IReadOnlyList<string> grants = string.IsNullOrEmpty(visitName) ? [] : [visitName];
        return WorkflowKernel.WaitInput.Approval(
            key,
            visit,
            savedDecision.Decision,
            approvalOutcome,
            savedDecision.Actor,
            expectedGeneration: null,
            grants: grants);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct PlannedInputBatchSlotScope(List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)> items) : IDisposable
    {
        public void Dispose()
        {
            foreach (var (_, plan) in items)
            {
                plan.ReleaseSlot();
            }
        }
    }

    /// <summary>
    /// Serves one claimed page of due rows of a pool: sleeps, timeouts of a signal wait or of an approval, and run-ready
    /// rows. The claim returned the state of each run, so the timers cost no read. The host plans them with no transaction
    /// open, and then each successor pool gets one call for all of its timers.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The call of a pool never waits for a locked run, and one item never changes the result of another. When a call
    /// fails for a reason that is not one item, the kernel sends its items one at a time. A successor that starts children
    /// or a rollback needs more than one exchange, so it is served alone, after the timers. In each pool the
    /// granted steps start, and the unused places are free, before a hint can start a sweep that needs the places.
    /// </para>
    /// <para>
    /// The run-ready rows come last, in pages of at most <see cref="ParentWakePageSize"/>. One read gives the snapshots of a
    /// page, and the parents that go on after their children or their join share one commit. A row that waits for another
    /// input, a parent that needs more than one input, and a parent that another session holds are served alone.
    /// </para>
    /// <para>
    /// This is also the recovery of a host that stopped between a registration and the input that was ready for it: the
    /// function wrote the run-ready row in the commit of the registration, and any host of the pool claims it.
    /// </para>
    /// </remarks>
    /// <param name="host">The services of the calls. It has no caller transaction.</param>
    /// <param name="page">The claimed rows.</param>
    /// <param name="clock">The clock of the host for the plans. The function decides with its own clock.</param>
    /// <param name="reportFailure">The report of an item or of a call that failed. The other items continue.</param>
    /// <param name="cancellationToken">A token that stops the page. Committed items are still finished.</param>
    /// <returns>A task that completes when each item is served and each local place has one owner.</returns>
    internal static async Task ApplyDueKernelWaitsAsync(
        KernelWaitHost host,
        IReadOnlyList<WorkflowKernel.DueSleepCursor> page,
        TimeProvider clock,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        var timers = new List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)>(page.Count);
        using var timerSlots = new PlannedInputBatchSlotScope(timers);
        foreach (var due in page)
        {
            if (due.QueueKind != WorkflowKernel.QueueKindRunReady)
            {
                await TryAddPlannedDueTimerAsync(host, due, clock, timers, reportFailure, cancellationToken);
            }
        }

        foreach (var group in timers.Where(static timer => !timer.Plan.FollowsInput).GroupBy(static timer => timer.Plan.Pool, StringComparer.Ordinal))
        {
            _ = await ApplyDueInputGroupAsync(host, [.. group], group.Key, reportFailure, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
        }

        foreach (var (due, plan) in timers)
        {
            if (plan.FollowsInput)
            {
                await ServeFollowUpTimerAloneAsync(host, due, plan, reportFailure, cancellationToken);
            }
        }

        foreach (var ready in page.Where(static due => due.QueueKind == WorkflowKernel.QueueKindRunReady).Chunk(ParentWakePageSize))
        {
            var soloItems = ready.Length > 1
                ? await ApplyParentWakesBatchAsync(host, ready, reportFailure, cancellationToken)
                : ready;
            await ServeRunReadyItemsAloneAsync(host, soloItems, reportFailure, cancellationToken);
        }
    }

    private static bool IsDueWaitItemFailure(Exception error, CancellationToken cancellationToken) =>
        error is not OperationCanceledException || !cancellationToken.IsCancellationRequested;

    private static async Task TryAddPlannedDueTimerAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        TimeProvider clock,
        List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)> timers,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            host.Service?.BeforeDueWaitItemProbe?.Invoke(due);
            if (PlanDueKernelTimer(host, due, clock.GetUtcNow()) is { } plan)
            {
                timers.Add((due, await PlanRollbackAfterInputAsync(host, plan, due.RunOriginJson, cancellationToken)));
            }
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
            await TryRecordDueWaitNoProgressFaultAsync(host, due, error, cancellationToken);
        }
    }

    private static async Task ServeFollowUpTimerAloneAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        KernelInputPlan plan,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            var outcome = await ApplyInputThenFollowAsync(host, plan, waitForLock: false, cancellationToken);
            await CompleteKernelWaitCommitAsync(host, due.Tenant, due.Run, outcome, cancellationToken);
            await ConsumeBufferedAfterTimerAsync(host, due, outcome, cancellationToken);
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
            await TryRecordDueWaitNoProgressFaultAsync(host, due, error, cancellationToken);
        }
    }

    private static async Task ServeRunReadyItemsAloneAsync(
        KernelWaitHost host,
        IReadOnlyList<WorkflowKernel.DueSleepCursor> items,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        foreach (var due in items)
        {
            await ServeSingleRunReadyAloneAsync(host, due, reportFailure, cancellationToken);
        }
    }

    private static async Task ServeSingleRunReadyAloneAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            host.Service?.BeforeDueWaitItemProbe?.Invoke(due);
            await ApplyKernelRunReadyAsync(host, due, cancellationToken);
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
            await TryRecordDueWaitNoProgressFaultAsync(host, due, error, cancellationToken);
        }
    }

    private static async ValueTask TryRecordDueWaitNoProgressFaultAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        Exception error,
        CancellationToken cancellationToken)
    {
        if (!WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(error, cancellationToken))
        {
            return;
        }

        var claimKind = due.QueueKind == WorkflowKernel.QueueKindRunReady
            ? WorkflowKernel.NoProgressClaimKind.ParentWake
            : WorkflowKernel.NoProgressClaimKind.DueTimer;
        int limit = host.Service?.MaxNoProgressTurns ?? WorkflowHostFaultClassifier.DefaultMaxNoProgressTurns;
        try
        {
            _ = await host.Kernel.RecordNoProgressFaultAsync(
                due.Tenant,
                due.Run,
                due.Revision,
                claimKind,
                workId: null,
                leaseId: null,
                queueKind: due.QueueKind,
                WorkflowHostFaultClassifier.FormatError(error),
                due.CurrentNode,
                due.CursorId.ToString("D"),
                limit,
                CancellationToken.None);
        }
        catch (Exception recordError) when (recordError is not OperationCanceledException)
        {
            host.ReportWakeFailure?.Invoke(recordError);
        }
    }

    private static async Task<IReadOnlyList<WorkflowKernel.DueSleepCursor>> ApplyParentWakesBatchAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor[] ready,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        WorkflowKernel.RunSnapshot?[] views;
        try
        {
            views = await host.Kernel.ReadRunSnapshotsAsync([.. ready.Select(static due => KeyOf(due.Tenant, due.Run))], null, cancellationToken);
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
            return ready;
        }

        var alone = new List<WorkflowKernel.DueSleepCursor>(ready.Length);
        var wakes = new List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)>(ready.Length);
        using var wakeSlots = new PlannedInputBatchSlotScope(wakes);
        for (int index = 0; index < ready.Length; index++)
        {
            ClassifyPageableParentWake(host, ready[index], views[index], wakes, alone, reportFailure, cancellationToken);
        }

        foreach (var group in wakes.GroupBy(static wake => wake.Plan.Pool, StringComparer.Ordinal))
        {
            alone.AddRange(await ApplyDueInputGroupAsync(host, [.. group], group.Key, reportFailure, cancellationToken));
            cancellationToken.ThrowIfCancellationRequested();
        }

        return alone;
    }

    private static void ClassifyPageableParentWake(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        WorkflowKernel.RunSnapshot? snapshot,
        List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)> wakes,
        List<WorkflowKernel.DueSleepCursor> alone,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            if (snapshot is { } view && PlanPageableParentWake(host, due, view) is { } plan)
            {
                wakes.Add((due with { RunOriginJson = view.OriginJson, Run = due.Run.PinnedAs(view) }, plan));
                return;
            }
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
        }

        alone.Add(due);
    }

    private static async Task<IReadOnlyList<WorkflowKernel.DueSleepCursor>> ApplyDueInputGroupAsync(
        KernelWaitHost host,
        List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)> group,
        string pool,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        var applied = new List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan, KernelInputOutcome Outcome)>(group.Count);
        var results = await host.Kernel.ApplyWaitInputPageAsync(
            group.ConvertAll(static timer => timer.Plan.Input),
            host.Options(pool, waitForLock: false),
            reportFailure,
            cancellationToken,
            (group, applied, reportFailure),
            static (state, index, result) => RecordGrantedGroupResult(state.group, index, result, state.applied, state.reportFailure));
        foreach (var (_, plan) in group)
        {
            plan.ReleaseSlot();
        }

        foreach (var (due, plan, outcome) in applied)
        {
            await CompleteGroupAppliedWaitSafeAsync(host, due, plan, outcome, reportFailure, cancellationToken);
        }

        foreach (var (due, _, outcome) in applied)
        {
            await ConsumeGroupBufferedSignalsSafeAsync(host, due, outcome, reportFailure, cancellationToken);
        }

        var busy = new List<WorkflowKernel.DueSleepCursor>();
        for (int index = 0; index < group.Count; index++)
        {
            if (results[index] is { Code: WorkflowKernel.WaitInputCode.Busy })
            {
                busy.Add(group[index].Due);
            }
        }

        return busy;
    }

    private static void RecordGrantedGroupResult(
        List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan)> group,
        int index,
        WorkflowKernel.WaitInputResult result,
        List<(WorkflowKernel.DueSleepCursor Due, KernelInputPlan Plan, KernelInputOutcome Outcome)> applied,
        Action<Exception> reportFailure)
    {
        var (due, plan) = group[index];
        try
        {
            if (StartGrantedKernelStep(plan, result) is { Applied: true } outcome)
            {
                applied.Add((due, plan, outcome));
            }
        }
        catch (Exception error)
        {
            reportFailure(error);
        }
    }

    private static async Task CompleteGroupAppliedWaitSafeAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        KernelInputPlan plan,
        KernelInputOutcome outcome,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            await FlushRelayWakesAsync(plan.CarriedWakes, host.ReportWakeFailure);
            await CompleteKernelWaitCommitAsync(host, due.Tenant, due.Run, outcome, cancellationToken);
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
        }
    }

    private static async Task ConsumeGroupBufferedSignalsSafeAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        KernelInputOutcome outcome,
        Action<Exception> reportFailure,
        CancellationToken cancellationToken)
    {
        try
        {
            await ConsumeBufferedAfterTimerAsync(host, due, outcome, cancellationToken);
        }
        catch (Exception error) when (IsDueWaitItemFailure(error, cancellationToken))
        {
            reportFailure(error);
        }
    }

    private static Task ConsumeBufferedAfterTimerAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        KernelInputOutcome outcome,
        CancellationToken cancellationToken) =>
        AppliedOf(outcome.Result) is { BufferedSignal: { } next } applied && outcome.Transition is { NextNode: { } nextNode } transition
            ? ConsumeBufferedKernelSignalsAsync(
                host,
                due.Tenant,
                due.Run,
                IdentityOf(due),
                applied.Revision.Value,
                nextNode,
                transition.StateElement,
                transition.LoopIterations,
                due.RunOriginJson,
                next,
                applied.Now,
                cancellationToken,
                waitForLock: false)
            : Task.CompletedTask;

    /// <summary>
    /// Plans the wake of a parent that can share a commit with the wakes of other parents: one wait input that carries its
    /// successor. A rollback, a refill, a review, a probe and a successor that starts children need their own path, and so
    /// does an end as failed, which can start a rollback.
    /// </summary>
    /// <returns>The plan, or null for a row that <see cref="ApplyKernelRunReadyAsync"/> must serve alone.</returns>
    private static KernelInputPlan? PlanPageableParentWake(KernelWaitHost host, WorkflowKernel.DueSleepCursor due, WorkflowKernel.RunSnapshot view)
    {
        due = due with { Run = due.Run.PinnedAs(view) };
        if (view is not { Status: "Waiting", Node: not null, StateJson: not null, VisitKind: WorkflowKernel.WaitKindChildren or WorkflowKernel.WaitKindFork }
            || PlanKernelParentWakeOrReview(host, IdentityOf(due), view) is not KernelParentWake.Input wake
            || wake.Transition is { Failure: null, NextNode: null, Status: "Failed" }
            || PlanKernelInput(host, due.Tenant, due.Run, wake.Wake, view.Revision, view.OriginJson, wake.Transition) is not { } plan)
        {
            return null;
        }

        if (!plan.FollowsInput && plan.Transition is not { Failure: null, NextNode: null, Status: "Failed" })
        {
            return plan;
        }

        plan.ReleaseSlot();
        return null;
    }

    private static WorkflowRunIdentity IdentityOf(WorkflowKernel.DueSleepCursor due) =>
        new(due.Tenant, due.Run.Scope, due.Run.Generation, new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion), due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };

    /// <summary>Plans the timer input of one claimed sleep, signal timeout or approval timeout from the state that the claim returned.</summary>
    /// <returns>The plan, or null when the run has no transition from this wait.</returns>
    private static KernelInputPlan? PlanDueKernelTimer(KernelWaitHost host, WorkflowKernel.DueSleepCursor due, DateTimeOffset now)
    {
        DurableCoordinator.EmbeddedKernelTransition? transition;
        WorkflowKernel.TimerInput timer;
        if (due.QueueKind == WorkflowKernel.QueueKindSignalTimeout)
        {
            transition = DurableCoordinator.PlanEmbeddedKernelSignalTimeout(host.Activations, host.Routes, due, now);
            timer = WorkflowKernel.TimerInput.SignalTimeout;
        }
        else if (due.QueueKind == WorkflowKernel.QueueKindApprovalTimeout)
        {
            var runIdentity = IdentityOf(due);
            transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
                host.Activations, host.Routes, runIdentity, due.Revision, due.CurrentNode, ParseState(due.StateJson), ParseLoops(due.LoopsJson),
                due.RunOriginJson, DurableApprovalOutcome.TimedOut, now);
            transition = transition?.WithTerminalApproval(
                BuildApprovalDocument(due.CursorId, runIdentity, due.CurrentNode, now, now, null, "TimedOut", due.CursorId, null, now, null),
                transition.TerminalApprovalGrant);
            timer = WorkflowKernel.TimerInput.ApprovalTimeout;
        }
        else
        {
            transition = DurableCoordinator.PlanEmbeddedKernelSleepWake(host.Activations, host.Routes, due, now);
            timer = WorkflowKernel.TimerInput.Sleep;
        }

        return transition is null
            ? null
            : PlanKernelInput(
                host,
                due.Tenant,
                due.Run,
                WorkflowKernel.WaitInput.Timer(KeyOf(due.Tenant, due.Run), timer, WorkflowKernel.VisitId.From(due.CursorId), wakeToken: null),
                due.Revision,
                due.RunOriginJson,
                transition);
    }

    /// <summary>
    /// Serves one run-ready row. Such a row means that an input waits for the run: the host reads the snapshot and applies
    /// that input. For a parent, the input is a settled child or a barrier with no arm left: one snapshot gives the
    /// children or the arms, and the fold or the join costs two exchanges.
    /// </summary>
    private static async Task ApplyKernelRunReadyAsync(KernelWaitHost host, WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        var view = await host.Kernel.ReadRunSnapshotAsync(KeyOf(due.Tenant, due.Run), null, cancellationToken);
        if (view is null || view.Status != "Waiting" || view.Node is null || view.StateJson is null)
        {
            return;
        }

        due = due with { Run = due.Run.PinnedAs(view) };
        var runIdentity = IdentityOf(due);

        if (view.VisitKind == WorkflowKernel.WaitKindSignal && view.NextSignal is { } buffered)
        {
            await ConsumeBufferedKernelSignalsAsync(
                host, due.Tenant, due.Run, runIdentity, view.Revision, view.Node, ParseState(view.StateJson), ParseLoops(view.LoopsJson),
                view.OriginJson, buffered, view.Now, cancellationToken, waitForLock: false);
        }
        else if (view.VisitKind == WorkflowKernel.WaitKindApproval && view.VisitStatus != "Pending")
        {
            _ = await ApplySavedKernelApprovalAsync(host, due.Tenant, due.Run, runIdentity, view, cancellationToken, waitForLock: false);
        }
        else if (view.VisitKind is WorkflowKernel.WaitKindChildren or WorkflowKernel.WaitKindFork)
        {
            await ApplyKernelParentWakeAsync(host, due.Tenant, due.Run, runIdentity, view, cancellationToken);
        }
    }
}
