// =============================================================================
// <copyright file="WorkflowHostFaultClassifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net.Sockets;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// Canonical fault classifier for the stored turns-without-progress limit (#708, U-12).
/// Distinguishes repeatable host/logic/serialization faults that should count toward moving
/// a stuck run to <c>ReviewRequired</c> from host shutdown cancellation and transient database
/// or network outages that must never spend the budget.
/// </summary>
internal static class WorkflowHostFaultClassifier
{
    /// <summary>Default number of consecutive non-database host faults on one run revision before moving to <c>ReviewRequired</c>.</summary>
    internal const int DefaultMaxNoProgressTurns = 5;

    /// <summary>Maximum persisted length of the recorded last fault summary.</summary>
    private const int MaxErrorTextLength = 512;

    /// <summary>Returns true when <paramref name="error"/> should count against the stored turns-without-progress budget.</summary>
    /// <param name="error">The caught exception.</param>
    /// <param name="shutdownToken">The host shutdown token.</param>
    /// <returns><see langword="true"/> for non-cancellation, non-database host faults; otherwise <see langword="false"/>.</returns>
    internal static bool ShouldCountAsNoProgressFault(Exception error, CancellationToken shutdownToken)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (shutdownToken.IsCancellationRequested || error is OperationCanceledException)
        {
            return false;
        }

        return !IsDatabaseOrConnectivityFault(error);
    }

    /// <summary>Formats a bounded diagnostic string for <c>last_no_progress_error</c> and review evidence.</summary>
    /// <param name="error">The caught exception.</param>
    /// <returns>A bounded type-and-message summary.</returns>
    internal static string FormatError(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        string raw = error.GetType().Name + ": " + error.Message;
        return raw.Length <= MaxErrorTextLength ? raw : raw[..MaxErrorTextLength];
    }

    private static bool IsDatabaseOrConnectivityFault(Exception error)
    {
        for (Exception? current = error; current is not null; current = current.InnerException)
        {
            if (current is NpgsqlException or TimeoutException or IOException or SocketException)
            {
                return true;
            }
        }

        return false;
    }
}
