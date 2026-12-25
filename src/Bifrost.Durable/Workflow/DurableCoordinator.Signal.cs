// =============================================================================
// <copyright file="DurableCoordinator.Signal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed terminal disposition for a durable signal wait cursor.</summary>
public enum DurableSignalOutcome
{
    /// <summary>An external signal matching the declared name and payload schema arrived before expiration.</summary>
    Signaled,

    /// <summary>The signal wait deadline elapsed before a matching external signal arrived.</summary>
    TimedOut,
}

/// <summary>Authoritative outcome of delivering an external signal to a durable workflow run.</summary>
public enum DurableSignalDeliveryStatus
{
    /// <summary>The workflow was actively suspended at a matching signal node and immediately advanced.</summary>
    Consumed,

    /// <summary>The workflow run is active at an earlier node; the signal was buffered in FIFO order.</summary>
    Buffered,

    /// <summary>The same delivery identity and payload were already recorded for this workflow run and signal name.</summary>
    Duplicate,

    /// <summary>The target workflow generation is not active or has already reached a terminal state.</summary>
    Ignored,
}

/// <summary>The persisted wait window and resolution receipt for one signal cursor.</summary>
public sealed record WorkflowSignalCursorDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    string Node,
    string SignalName,
    string PayloadSchema,
    DateTimeOffset OpenedAt,
    DateTimeOffset? Deadline,
    Guid? WakeToken,
    DurableSignalOutcome? Outcome = null,
    string? DeliveryId = null,
    string? Actor = null,
    DateTimeOffset? ResolvedAt = null)
{
    /// <summary>The original first successor intent issued when this signal cursor resolved.</summary>
    public Guid? SuccessorInvocation { get; init; }
}

/// <summary>A deduplicated external signal delivery persisted for a workflow generation.</summary>
public sealed record WorkflowBufferedSignalDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    string SignalName,
    string DeliveryId,
    string PayloadSchema,
    string PayloadJson,
    long Sequence,
    DateTimeOffset BufferedAt,
    string? Actor = null,
    Guid? ConsumedByCursorId = null,
    DateTimeOffset? ConsumedAt = null)
{
    /// <summary>Computes the deterministic document key for one workflow signal delivery.</summary>
    public static Guid Key(WorkflowRunIdentity run, string signalName, string deliveryId)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        var raw = FormattableString.Invariant(
            $"bifrost-sig-v1:{run.Tenant.Length}:{run.Tenant}{run.Scope.Length}:{run.Scope}{run.Generation}:{run.Workflow.Version}:{run.Workflow.Name}:{signalName.Length}:{signalName}:{deliveryId.Length}:{deliveryId}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(raw)).AsSpan(0, 16));
    }
}

/// <summary>Ordered FIFO queue index of unconsumed early signals for one workflow generation and signal contract (name and payload schema).</summary>
public sealed record WorkflowSignalMailboxDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    string SignalName,
    long NextSequence,
    ImmutableArray<Guid> PendingIds)
{
    /// <summary>Computes the deterministic document key for the mailbox of one signal contract: its name and payload schema.</summary>
    public static Guid Key(WorkflowRunIdentity run, string signalName, string payloadSchema)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName);
        ArgumentException.ThrowIfNullOrWhiteSpace(payloadSchema);
        var raw = FormattableString.Invariant(
            $"bifrost-sigbox-v2:{run.Tenant.Length}:{run.Tenant}{run.Scope.Length}:{run.Scope}{run.Generation}:{run.Workflow.Version}:{run.Workflow.Name}:{signalName.Length}:{signalName}:{payloadSchema.Length}:{payloadSchema}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(raw)).AsSpan(0, 16));
    }
}

/// <summary>The delivery status, resolved cursor receipt when consumed, and first dispatch issued by a signal delivery.</summary>
public sealed record DurableSignalDeliveryResult(
    DurableSignalDeliveryStatus Status,
    WorkflowSignalCursorDocument? CursorReceipt = null,
    DispatchIntent? NextIntent = null);

/// <summary>The saved signal timeout receipt and first dispatch issued by it.</summary>
public sealed record DurableSignalTimeoutResult(
    WorkflowSignalCursorDocument? Receipt,
    DispatchIntent? NextIntent = null);

/// <summary>A durable scheduled timeout wake for a specific signal wait cursor.</summary>
public sealed record DurableSignalTimeout(WorkflowRunIdentity Run, Guid CursorId, Guid WakeToken);

public sealed partial class DurableCoordinator
{
    /// <summary>Delivers an external signal to a workflow run under the generation lock, consuming an active signal cursor or buffering early arrivals in FIFO order.</summary>
    internal async Task<(DurableSignalDeliveryResult Result, CallerTransactionCommit Commit)> DeliverSignalInCallerTransactionAsync(
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(signal);
        var (signalName, deliveryId, payloadSchema) = (signal.Name, signal.DeliveryKey, signal.PayloadSchema);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(payloadSchema, nameof(signal));
        if (payload.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Signal payload must be a defined JSON value.", nameof(payload));
        }

        transactions.ValidateCallerTransaction(transaction);
        if (!transactions.RecoveryEnabled)
        {
            var kernelDelivered = await EmbeddedWorkflowKernelStore.TryDeliverKernelSignalInCallerTransactionAsync(
                transactions,
                activations,
                routes,
                transaction,
                run,
                signal,
                payload,
                actor,
                cancellationToken);
            if (kernelDelivered is { } stagedOnKernel)
            {
                return stagedOnKernel;
            }
        }

        Guid deliveryDocId = WorkflowBufferedSignalDocument.Key(run, signalName, deliveryId);
        return await transactions.ExecuteInCallerTransactionAsync<DurableSignalDeliveryResult>(
            ExecutionTransaction.Resume,
            deliveryDocId,
            transaction,
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                var existingDelivery = await context.Documents.LoadAsync<WorkflowBufferedSignalDocument>(deliveryDocId, ct);
                if (existingDelivery is not null)
                {
                    var storedElement = ParseSingleJsonValue(Encoding.UTF8.GetBytes(existingDelivery.PayloadJson));
                    if (!StringComparer.Ordinal.Equals(existingDelivery.PayloadSchema, payloadSchema)
                        || !JsonElement.DeepEquals(storedElement, payload))
                    {
                        throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                    }

                    if (existingDelivery.ConsumedByCursorId is { } consumedCursorId)
                    {
                        var priorReceipt = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(consumedCursorId, ct);
                        var priorIntent = priorReceipt?.SuccessorInvocation is { } invocation
                            ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct))?.Visit.Intent
                            : null;
                        return new(DurableSignalDeliveryStatus.Duplicate, priorReceipt, priorIntent);
                    }

                    return new(DurableSignalDeliveryStatus.Duplicate);
                }

                if (active != run.Generation)
                {
                    return new(DurableSignalDeliveryStatus.Ignored);
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (document is null || document.Run != run || document.TerminalOutcome is not null || document.NextNode is null)
                {
                    return new(DurableSignalDeliveryStatus.Ignored);
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                var declared = ValidateDeclaredSignalContract(execution.Table, signalName, payloadSchema);
                ValidateSignalPayload(execution, declared, document.State, signalName, payloadSchema, payload);
                string rawPayloadJson = payload.GetRawText();

                if (document.CursorId is { } activeCursorId
                    && execution.Table.Nodes.TryGetValue(document.NextNode, out var currentNode)
                    && currentNode.Kind == NodeKind.Signal
                    && currentNode.Signal is { } activeSignal
                    && StringComparer.Ordinal.Equals(activeSignal.SignalName, signalName)
                    && StringComparer.Ordinal.Equals(activeSignal.PayloadSchema, payloadSchema))
                {
                    var ticket = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(activeCursorId, ct);
                    bool notExpired = ticket is null || ticket.Deadline is not { } expires || now < expires;
                    if (notExpired && (ticket is null || ticket.Outcome is null))
                    {
                        ticket ??= new WorkflowSignalCursorDocument(
                            activeCursorId,
                            run,
                            currentNode.Key,
                            activeSignal.SignalName,
                            activeSignal.PayloadSchema,
                            now,
                            Deadline: null,
                            WakeToken: null);

                        context.Documents.Insert(new WorkflowBufferedSignalDocument(
                            deliveryDocId,
                            run,
                            signalName,
                            deliveryId,
                            payloadSchema,
                            rawPayloadJson,
                            Sequence: 0,
                            BufferedAt: now,
                            Actor: actor,
                            ConsumedByCursorId: activeCursorId,
                            ConsumedAt: now));

                        context.Record(run, "SignalConsumed", currentNode.Key, now, activeCursorId, detail: signalName);
                        var signaledEdge = execution.Table.FindEdge(currentNode.Key, EdgeKind.Signaled)
                            ?? throw new InvalidOperationException($"Signal node '{currentNode.Key}' has no compiled Signaled edge.");
                        JsonElement nextState = execution.Bindings.Invoke(signaledEdge.Function!, [document.State, payload]).Clone();
                        var cursor = ResolveCursor(execution, signaledEdge.Target, nextState, document.LoopIterations, stateAlreadyCloned: true);
                        var entry = await this.EnterCursorAsync(
                            context,
                            execution,
                            run,
                            checked(document.Revision + 1),
                            cursor,
                            null,
                            null,
                            now,
                            ct);
                        ticket = ticket with
                        {
                            Outcome = DurableSignalOutcome.Signaled,
                            DeliveryId = deliveryId,
                            Actor = actor,
                            ResolvedAt = now,
                            SuccessorInvocation = entry.FirstIntent?.InvocationId,
                        };
                        context.Documents.Store(ticket);
                        var advanced = document with
                        {
                            State = entry.Cursor.State,
                            NextNode = entry.Cursor.Node,
                            CursorId = entry.CursorId,
                            FirstInvocation = document.FirstInvocation ?? entry.FirstIntent?.InvocationId,
                            CurrentInvocation = entry.SingleIntent?.InvocationId,
                            LoopIterations = entry.Cursor.Iterations,
                            Revision = checked(document.Revision + 1),
                            TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
                        };
                        context.Documents.Store(advanced);
                        await StoreTerminalChildAsync(context, advanced, now, ct);
                        await context.ObserveWriteAsync("signal-delivery", ct);
                        await this.StageTerminalAsync(context, execution, entry, advanced, ct);
                        return new(DurableSignalDeliveryStatus.Consumed, ticket, entry.FirstIntent);
                    }
                }

                Guid mailboxId = WorkflowSignalMailboxDocument.Key(run, signalName, payloadSchema);
                var mailbox = await context.Documents.LoadAsync<WorkflowSignalMailboxDocument>(mailboxId, ct)
                    ?? new WorkflowSignalMailboxDocument(mailboxId, run, signalName, NextSequence: 1, PendingIds: []);
                long sequence = mailbox.NextSequence;
                context.Documents.Insert(new WorkflowBufferedSignalDocument(
                    deliveryDocId,
                    run,
                    signalName,
                    deliveryId,
                    payloadSchema,
                    rawPayloadJson,
                    sequence,
                    now,
                    actor));
                context.Documents.Store(mailbox with
                {
                    NextSequence = checked(sequence + 1),
                    PendingIds = mailbox.PendingIds.Add(deliveryDocId),
                });
                context.Record(run, "SignalBuffered", document.NextNode, now, deliveryDocId, detail: signalName);
                await context.ObserveWriteAsync("signal-buffer", ct);
                return new(DurableSignalDeliveryStatus.Buffered);
            },
            cancellationToken);
    }

    /// <summary>Delivers an external signal to a workflow run under the generation lock, consuming an active signal cursor or buffering early arrivals in FIFO order.</summary>
    public Task<DurableSignalDeliveryResult> DeliverSignalAsync(
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor = null,
        CancellationToken cancellationToken = default) =>
        this.DeliverSignalCoreAsync(run, null, signal, payload, actor, cancellationToken);

    /// <summary>Reads the current unexpired signal wait under the generation lock. The cursor identifies one wait, not an authorization grant.</summary>
    public async Task<Guid?> FindCallbackCursorAsync(WorkflowRunIdentity run, string signalName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName);
        if (transactions.KernelFenceSupported &&
            await EmbeddedWorkflowKernelStore.TryFindKernelCallbackCursorAsync(transactions, run, signalName, cancellationToken) is { } kernel)
        {
            return kernel.Cursor;
        }

        return await transactions.ExecuteScopedAsync<Guid?>(
            ExecutionTransaction.Resume, WorkflowRunDocument.Key(run), null, new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (active != run.Generation) return null;
                var state = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (state?.Run != run || state.TerminalOutcome is not null || state.CursorId is not { } cursor ||
                    state.NextNode is not { } node) return null;
                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(state, now);
                if (!execution.Table.Nodes.TryGetValue(node, out var current) || current.Kind != NodeKind.Signal ||
                    current.Signal?.SignalName != signalName) return null;
                var ticket = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(cursor, ct);
                return ticket?.Outcome is not null || (ticket?.Deadline is { } until && until <= now) ? null : cursor;
            }, cancellationToken);
    }

    /// <summary>Delivers to exactly one wait. Rejects expired and replaced cursors without buffering. The host authenticates and authorizes the actor.</summary>
    public Task<DurableSignalDeliveryResult> DeliverCallbackAsync(
        WorkflowRunIdentity run, Guid cursor, WorkflowSignal signal, JsonElement payload, string actor,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(cursor, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        return this.DeliverSignalCoreAsync(run, cursor, signal, payload, actor, cancellationToken);
    }

    private async Task<DurableSignalDeliveryResult> DeliverSignalCoreAsync(
        WorkflowRunIdentity run, Guid? cursor, WorkflowSignal signal, JsonElement payload, string? actor,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(signal);
        var (signalName, deliveryId, payloadSchema) = (signal.Name, signal.DeliveryKey, signal.PayloadSchema);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId, nameof(signal));
        ArgumentException.ThrowIfNullOrWhiteSpace(payloadSchema, nameof(signal));
        if (payload.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Signal payload must be a defined JSON value.", nameof(payload));
        }

        if (transactions.KernelFenceSupported)
        {
            var kernelDelivered = await EmbeddedWorkflowKernelStore.TryDeliverKernelSignalAsync(
                transactions,
                activations,
                routes,
                run,
                signal,
                payload,
                actor,
                cancellationToken,
                cursor);
            if (kernelDelivered is not null)
            {
                return kernelDelivered;
            }
        }

        Guid deliveryDocId = WorkflowBufferedSignalDocument.Key(run, signalName, deliveryId);
        return await transactions.ExecuteScopedAsync<DurableSignalDeliveryResult>(
            ExecutionTransaction.Resume,
            deliveryDocId,
            null,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                var existingDelivery = await context.Documents.LoadAsync<WorkflowBufferedSignalDocument>(deliveryDocId, ct);
                if (existingDelivery is not null)
                {
                    if (cursor is not null && (active != run.Generation || existingDelivery.Run != run ||
                        existingDelivery.ConsumedByCursorId != cursor || existingDelivery.Actor != actor))
                    {
                        return new(DurableSignalDeliveryStatus.Ignored);
                    }

                    var storedElement = ParseSingleJsonValue(Encoding.UTF8.GetBytes(existingDelivery.PayloadJson));
                    if (!StringComparer.Ordinal.Equals(existingDelivery.PayloadSchema, payloadSchema)
                        || !JsonElement.DeepEquals(storedElement, payload))
                    {
                        throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                    }

                    if (existingDelivery.ConsumedByCursorId is { } consumedCursorId)
                    {
                        var priorReceipt = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(consumedCursorId, ct);
                        var priorIntent = priorReceipt?.SuccessorInvocation is { } invocation
                            ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct))?.Visit.Intent
                            : null;
                        return new(DurableSignalDeliveryStatus.Duplicate, priorReceipt, priorIntent);
                    }

                    return new(DurableSignalDeliveryStatus.Duplicate);
                }

                if (active != run.Generation)
                {
                    return new(DurableSignalDeliveryStatus.Ignored);
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (document is null || document.Run != run || document.TerminalOutcome is not null || document.NextNode is null ||
                    (cursor is not null && cursor != document.CursorId))
                {
                    return new(DurableSignalDeliveryStatus.Ignored);
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                var declared = ValidateDeclaredSignalContract(execution.Table, signalName, payloadSchema);
                ValidateSignalPayload(execution, declared, document.State, signalName, payloadSchema, payload);
                string rawPayloadJson = payload.GetRawText();

                if (document.CursorId is { } activeCursorId
                    && execution.Table.Nodes.TryGetValue(document.NextNode, out var currentNode)
                    && currentNode.Kind == NodeKind.Signal
                    && currentNode.Signal is { } activeSignal
                    && StringComparer.Ordinal.Equals(activeSignal.SignalName, signalName)
                    && StringComparer.Ordinal.Equals(activeSignal.PayloadSchema, payloadSchema))
                {
                    var ticket = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(activeCursorId, ct);
                    bool notExpired = ticket is null || ticket.Deadline is not { } expires || now < expires;
                    if (notExpired && (ticket is null || ticket.Outcome is null))
                    {
                        ticket ??= new WorkflowSignalCursorDocument(
                            activeCursorId,
                            run,
                            currentNode.Key,
                            activeSignal.SignalName,
                            activeSignal.PayloadSchema,
                            now,
                            Deadline: null,
                            WakeToken: null);

                        context.Documents.Insert(new WorkflowBufferedSignalDocument(
                            deliveryDocId,
                            run,
                            signalName,
                            deliveryId,
                            payloadSchema,
                            rawPayloadJson,
                            Sequence: 0,
                            BufferedAt: now,
                            Actor: actor,
                            ConsumedByCursorId: activeCursorId,
                            ConsumedAt: now));

                        context.Record(run, "SignalConsumed", currentNode.Key, now, activeCursorId, detail: signalName);
                        var signaledEdge = execution.Table.FindEdge(currentNode.Key, EdgeKind.Signaled)
                            ?? throw new InvalidOperationException($"Signal node '{currentNode.Key}' has no compiled Signaled edge.");
                        JsonElement nextState = execution.Bindings.Invoke(signaledEdge.Function!, [document.State, payload]).Clone();
                        var cursor = ResolveCursor(execution, signaledEdge.Target, nextState, document.LoopIterations, stateAlreadyCloned: true);
                        var entry = await this.EnterCursorAsync(
                            context,
                            execution,
                            run,
                            checked(document.Revision + 1),
                            cursor,
                            null,
                            null,
                            now,
                            ct);
                        ticket = ticket with
                        {
                            Outcome = DurableSignalOutcome.Signaled,
                            DeliveryId = deliveryId,
                            Actor = actor,
                            ResolvedAt = now,
                            SuccessorInvocation = entry.FirstIntent?.InvocationId,
                        };
                        context.Documents.Store(ticket);
                        var advanced = document with
                        {
                            State = entry.Cursor.State,
                            NextNode = entry.Cursor.Node,
                            CursorId = entry.CursorId,
                            FirstInvocation = document.FirstInvocation ?? entry.FirstIntent?.InvocationId,
                            CurrentInvocation = entry.SingleIntent?.InvocationId,
                            LoopIterations = entry.Cursor.Iterations,
                            Revision = checked(document.Revision + 1),
                            TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
                        };
                        context.Documents.Store(advanced);
                        await StoreTerminalChildAsync(context, advanced, now, ct);
                        await context.ObserveWriteAsync("signal-delivery", ct);
                        await this.StageTerminalAsync(context, execution, entry, advanced, ct);
                        return new(DurableSignalDeliveryStatus.Consumed, ticket, entry.FirstIntent);
                    }
                }

                if (cursor is not null)
                {
                    return new(DurableSignalDeliveryStatus.Ignored);
                }

                Guid mailboxId = WorkflowSignalMailboxDocument.Key(run, signalName, payloadSchema);
                var mailbox = await context.Documents.LoadAsync<WorkflowSignalMailboxDocument>(mailboxId, ct)
                    ?? new WorkflowSignalMailboxDocument(mailboxId, run, signalName, NextSequence: 1, PendingIds: []);
                long sequence = mailbox.NextSequence;
                context.Documents.Insert(new WorkflowBufferedSignalDocument(
                    deliveryDocId,
                    run,
                    signalName,
                    deliveryId,
                    payloadSchema,
                    rawPayloadJson,
                    sequence,
                    now,
                    actor));
                context.Documents.Store(mailbox with
                {
                    NextSequence = checked(sequence + 1),
                    PendingIds = mailbox.PendingIds.Add(deliveryDocId),
                });
                context.Record(run, "SignalBuffered", document.NextNode, now, deliveryDocId, detail: signalName);
                await context.ObserveWriteAsync("signal-buffer", ct);
                return new(DurableSignalDeliveryStatus.Buffered);
            },
            cancellationToken);
    }

    /// <summary>Expires an active signal wait cursor once its recorded PostgreSQL deadline is reached.</summary>
    public async Task<DurableSignalTimeoutResult> ExpireSignalAsync(
        DurableSignalTimeout message,
        DurableMessageEnvelope? incoming = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Run);
        ArgumentOutOfRangeException.ThrowIfEqual(message.CursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(message.WakeToken, Guid.Empty);

        var run = message.Run;
        var cursorId = message.CursorId;
        var wakeToken = message.WakeToken;
        if (incoming is null && transactions.KernelPathEnabled)
        {
            var kernelExpired = await EmbeddedWorkflowKernelStore.TryExpireKernelSignalAsync(
                transactions,
                activations,
                routes,
                run,
                cursorId,
                wakeToken,
                cancellationToken);
            if (kernelExpired is not null)
            {
                return kernelExpired;
            }
        }

        return await transactions.ExecuteScopedAsync<DurableSignalTimeoutResult>(
            ExecutionTransaction.Resume,
            cursorId,
            incoming,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                var ticket = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(cursorId, ct);
                if (ticket is null || ticket.Run != run)
                {
                    return new(null);
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (document is null || document.Run != run)
                {
                    return new(null);
                }

                if (ticket.Outcome is not null)
                {
                    var replayedIntent = ticket.Outcome == DurableSignalOutcome.TimedOut
                        && ticket.WakeToken == wakeToken
                        && ticket.SuccessorInvocation is { } invocation
                        ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct))?.Visit.Intent
                        : null;
                    return new(ticket, replayedIntent);
                }

                bool isCurrent = active == run.Generation && document.CursorId == cursorId && document.NextNode == ticket.Node;
                if (!isCurrent || ticket.Deadline is not { } due || ticket.WakeToken != wakeToken)
                {
                    return new(null);
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                if (!execution.Table.Nodes.TryGetValue(ticket.Node, out var node) || node.Kind != NodeKind.Signal)
                {
                    throw new InvalidOperationException("The signal cursor is missing from the pinned graph.");
                }

                if (now < due)
                {
                    await ScheduleReplacementSignalTimeoutAsync(context, ticket, due, ct);
                    return new(null);
                }

                context.Record(run, "SignalTimedOut", ticket.Node, now, cursorId, detail: ticket.SignalName);
                var timedOutEdge = execution.Table.FindEdge(ticket.Node, EdgeKind.TimedOut);
                JsonElement nextState = timedOutEdge?.Function is { } timeoutReducer
                    ? execution.Bindings.Invoke(timeoutReducer, [document.State]).Clone()
                    : document.State;
                var cursor = ResolveCursor(
                    execution,
                    timedOutEdge?.Target,
                    nextState,
                    document.LoopIterations,
                    stateAlreadyCloned: timedOutEdge?.Function is not null);
                var entry = await this.EnterCursorAsync(
                    context,
                    execution,
                    run,
                    checked(document.Revision + 1),
                    cursor,
                    null,
                    null,
                    now,
                    ct);
                ticket = ticket with
                {
                    Outcome = DurableSignalOutcome.TimedOut,
                    ResolvedAt = now,
                    SuccessorInvocation = entry.FirstIntent?.InvocationId,
                };
                context.Documents.Store(ticket);
                var terminalOutcome = entry.Cursor.Node is not null
                    ? (EdgeKind?)null
                    : timedOutEdge?.Target is not null
                        ? EdgeKind.Success
                        : (document.ParentCallId.HasValue ? EdgeKind.Failure : EdgeKind.TimedOut);
                var advanced = document with
                {
                    State = entry.Cursor.State,
                    NextNode = entry.Cursor.Node,
                    CursorId = entry.CursorId,
                    FirstInvocation = document.FirstInvocation ?? entry.FirstIntent?.InvocationId,
                    CurrentInvocation = entry.SingleIntent?.InvocationId,
                    LoopIterations = entry.Cursor.Iterations,
                    Revision = checked(document.Revision + 1),
                    TerminalOutcome = terminalOutcome,
                };
                context.Documents.Store(advanced);
                await StoreTerminalChildAsync(context, advanced, now, ct);
                await context.ObserveWriteAsync("signal-timeout", ct);
                await this.StageTerminalAsync(context, execution, entry, advanced, ct);
                return new(ticket, entry.FirstIntent);
            },
            cancellationToken);
    }

    /// <summary>Replaces one observed durable signal timeout wake through an authorized recovery session.</summary>
    public Task<bool> RecoverSignalTimeoutAsync(
        WorkflowRunIdentity run,
        Guid cursorId,
        Guid expectedWakeToken,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(expectedWakeToken, Guid.Empty);
        if (!transactions.RecoveryEnabled)
        {
            throw new RecoveryGateException("Signal timeout recovery requires an independent recovery session.");
        }

        return transactions.ExecuteScopedAsync(
            ExecutionTransaction.Resume,
            expectedWakeToken,
            null,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (active != run.Generation)
                {
                    return false;
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                var ticket = await context.Documents.LoadAsync<WorkflowSignalCursorDocument>(cursorId, ct);
                if (document is null
                    || document.Run != run
                    || document.CursorId != cursorId
                    || ticket is not { Outcome: null, Deadline: { } due }
                    || ticket.Id != cursorId
                    || ticket.Run != document.Run
                    || ticket.Node != document.NextNode
                    || ticket.WakeToken != expectedWakeToken)
                {
                    return false;
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                if (!execution.Table.Nodes.TryGetValue(ticket.Node, out var node) || node is not { Kind: NodeKind.Signal, Timeout: not null })
                {
                    return false;
                }

                await ScheduleReplacementSignalTimeoutAsync(context, ticket, due, ct);
                return true;
            },
            cancellationToken);
    }

    private static async Task ScheduleReplacementSignalTimeoutAsync(
        WorkflowTransactionContext context,
        WorkflowSignalCursorDocument ticket,
        DateTimeOffset due,
        CancellationToken cancellationToken)
    {
        var replacement = Guid.NewGuid();
        context.Documents.Store(ticket with { WakeToken = replacement });
        await context.ScheduleTracedAsync(new DurableSignalTimeout(ticket.Run, ticket.Id, replacement), due);
        await context.ObserveWriteAsync("signal-retry", cancellationToken);
    }

    private static async Task<Cursor?> TryConsumeBufferedOrStageSignalAsync(
        WorkflowTransactionContext context,
        CoordinatorExecution execution,
        WorkflowRunIdentity run,
        Guid cursorId,
        NodeDefinition node,
        Cursor cursor,
        SignalEntryScope entryScope,
        CancellationToken cancellationToken)
    {
        var signal = node.Signal
            ?? throw new InvalidOperationException($"Signal node '{node.Key}' is missing a compiled signal contract.");
        var now = await DatabaseNowAsync(context, cancellationToken);
        Guid mailboxId = WorkflowSignalMailboxDocument.Key(run, signal.SignalName, signal.PayloadSchema);

        var mailbox = entryScope.Mailboxes.TryGetValue(mailboxId, out var pending)
            ? pending
            : await context.Documents.LoadAsync<WorkflowSignalMailboxDocument>(mailboxId, cancellationToken);
        if (mailbox is { PendingIds.IsEmpty: false })
        {
            Guid bufferedId = mailbox.PendingIds[0];
            var buffered = await context.Documents.LoadAsync<WorkflowBufferedSignalDocument>(bufferedId, cancellationToken)
                ?? throw new InvalidOperationException("The signal mailbox referenced a missing buffered signal document.");
            if (!StringComparer.Ordinal.Equals(buffered.PayloadSchema, signal.PayloadSchema))
            {
                throw new InvalidOperationException(
                    $"Buffered signal payload schema '{buffered.PayloadSchema}' does not match awaited schema '{signal.PayloadSchema}'.");
            }

            JsonElement payload = ParseSingleJsonValue(Encoding.UTF8.GetBytes(buffered.PayloadJson));
            var remaining = mailbox with { PendingIds = mailbox.PendingIds.RemoveAt(0) };
            entryScope.Mailboxes[mailboxId] = remaining;
            context.Documents.Store(remaining);
            context.Documents.Store(buffered with { ConsumedByCursorId = cursorId, ConsumedAt = now });

            entryScope.Receipts.Add(new WorkflowSignalCursorDocument(
                cursorId,
                run,
                node.Key,
                signal.SignalName,
                signal.PayloadSchema,
                OpenedAt: now,
                Deadline: null,
                WakeToken: null,
                Outcome: DurableSignalOutcome.Signaled,
                DeliveryId: buffered.DeliveryId,
                Actor: buffered.Actor,
                ResolvedAt: now));
            context.Record(run, "SignalConsumed", node.Key, now, cursorId, detail: signal.SignalName);
            var signaledEdge = execution.Table.FindEdge(node.Key, EdgeKind.Signaled)
                ?? throw new InvalidOperationException($"Signal node '{node.Key}' has no compiled Signaled edge.");
            JsonElement nextState = execution.Bindings.Invoke(signaledEdge.Function!, [cursor.State, payload]).Clone();
            await context.ObserveWriteAsync("workflow-signal-buffered-consume", cancellationToken);
            return ResolveCursor(execution, signaledEdge.Target, nextState, cursor.Iterations, stateAlreadyCloned: true);
        }

        DateTimeOffset? deadline = node.Timeout is { } timeout
            ? timeout < DateTimeOffset.MaxValue - now ? now + timeout : DateTimeOffset.MaxValue
            : null;
        Guid? wakeToken = deadline.HasValue ? Guid.NewGuid() : null;
        context.Record(run, "SignalWaiting", node.Key, now, cursorId, detail: signal.SignalName);
        context.Documents.Insert(new WorkflowSignalCursorDocument(
            cursorId,
            run,
            node.Key,
            signal.SignalName,
            signal.PayloadSchema,
            now,
            deadline,
            wakeToken));
        if (deadline is { } due && wakeToken is { } token)
        {
            await context.ScheduleTracedAsync(new DurableSignalTimeout(run, cursorId, token), due);
        }

        await context.ObserveWriteAsync("workflow-signal", cancellationToken);
        return null;
    }

    // Runs the declared signaled reducer against the current state, so a payload its pinned binding cannot read
    // is rejected before it is recorded or buffered, instead of failing the run later at the head of the mailbox.
    private static void ValidateSignalPayload(
        CoordinatorExecution execution,
        NodeDefinition declared,
        JsonElement state,
        string signalName,
        string payloadSchema,
        JsonElement payload)
    {
        var signaledEdge = execution.Table.FindEdge(declared.Key, EdgeKind.Signaled)
            ?? throw new InvalidOperationException($"Signal node '{declared.Key}' has no compiled Signaled edge.");
        try
        {
            _ = execution.Bindings.Invoke(signaledEdge.Function!, [state, payload]);
        }
        catch (Exception failure) when (failure is not OperationCanceledException)
        {
            throw new InvalidOperationException(
                $"Signal '{signalName}' payload is not a valid '{payloadSchema}' value.", failure);
        }
    }

    private static NodeDefinition ValidateDeclaredSignalContract(
        Services.Compilation.WorkflowTransitionTable table,
        string signalName,
        string payloadSchema)
    {
        bool foundSignalName = false;
        foreach (var candidate in table.Nodes.Values)
        {
            if (candidate.Kind == NodeKind.Signal
                && candidate.Signal is { } sig
                && StringComparer.Ordinal.Equals(sig.SignalName, signalName))
            {
                foundSignalName = true;
                if (StringComparer.Ordinal.Equals(sig.PayloadSchema, payloadSchema))
                {
                    return candidate;
                }
            }
        }

        if (!foundSignalName)
        {
            throw new InvalidOperationException(
                $"Workflow '{table.Key.Name}@{table.Key.Version}' does not declare a signal node named '{signalName}'.");
        }

        throw new InvalidOperationException(
            $"Signal '{signalName}' payload schema '{payloadSchema}' does not match the compiled schema in workflow '{table.Key.Name}@{table.Key.Version}'.");
    }

    // Carries signal-wait state across one cursor entry: mailboxes changed but not yet saved, and buffered
    // receipts that wait for the first successor the entry stages.
    private sealed class SignalEntryScope
    {
        public Dictionary<Guid, WorkflowSignalMailboxDocument> Mailboxes { get; } = [];

        public List<WorkflowSignalCursorDocument> Receipts { get; } = [];
    }
}
