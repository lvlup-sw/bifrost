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

        return (new(DurableSignalDeliveryStatus.Ignored), CallerTransactionCommit.None);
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

        return null;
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

        return new(DurableSignalDeliveryStatus.Ignored);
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
        if (transactions.KernelPathEnabled)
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

        return new(null);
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

        return EmbeddedWorkflowKernelStore.ReplaceWakeAsync(
            transactions, run, cursorId, expectedWakeToken, "signal", cancellationToken);
    }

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
}
