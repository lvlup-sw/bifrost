// =============================================================================
// <copyright file="DurableCoordinator.Sleep.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed terminal disposition for a durable sleep cursor.</summary>
public enum DurableSleepOutcome
{
    /// <summary>The scheduled wake deadline elapsed and advanced the workflow.</summary>
    Completed,

    /// <summary>The inherited execution deadline passed before the coordinator could resume.</summary>
    Expired,
}

/// <summary>The persisted wake deadline and completion receipt for one durable sleep cursor.</summary>
public sealed record WorkflowSleepDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    string Node,
    DateTimeOffset OpenedAt,
    TimeSpan Duration,
    DateTimeOffset WakeAt,
    Guid WakeToken,
    DurableSleepOutcome? Outcome = null,
    DateTimeOffset? CompletedAt = null)
{
    /// <summary>The original first successor intent issued when this sleep completed.</summary>
    public Guid? SuccessorInvocation { get; init; }
}

/// <summary>The saved sleep completion receipt and first dispatch issued by it.</summary>
public sealed record DurableSleepResult(WorkflowSleepDocument? Receipt, DispatchIntent? NextIntent = null);

/// <summary>A durable scheduled wake for a specific sleep cursor and wake token.</summary>
public sealed record DurableSleepWake(WorkflowRunIdentity Run, Guid CursorId, Guid WakeToken);

public sealed partial class DurableCoordinator
{
    /// <summary>Advances a sleep cursor once its recorded PostgreSQL wake timestamp is reached.</summary>
    public Task<DurableSleepResult> CompleteSleepAsync(
        DurableSleepWake message,
        DurableMessageEnvelope? incoming = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Run);
        ArgumentOutOfRangeException.ThrowIfEqual(message.CursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(message.WakeToken, Guid.Empty);

        return EmbeddedWorkflowKernelStore.WakeSleepAsync(transactions, activations, routes, message, cancellationToken);
    }

    /// <summary>Replaces one observed durable sleep wake through an authorized recovery session.</summary>
    public Task<bool> RecoverSleepWakeAsync(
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
            throw new RecoveryGateException("Sleep wake recovery requires an independent recovery session.");
        }

        return EmbeddedWorkflowKernelStore.ReplaceWakeAsync(
            transactions, run, cursorId, expectedWakeToken, "sleep", cancellationToken);
    }

    private static TimeSpan ParseSleepDuration(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String
            || value.GetString() is not { } text
            || !TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var duration))
        {
            throw new InvalidOperationException("The sleep duration binding did not return a valid invariant TimeSpan string.");
        }

        return duration;
    }
}
