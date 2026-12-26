// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.Admission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>Reads the authoritative PostgreSQL database clock inside the active workflow transaction.</summary>
    internal static Task<DateTimeOffset> DatabaseNowAsync(
        WorkflowTransactionContext context,
        CancellationToken cancellationToken) =>
        DatabaseNowAsync(context.Transaction, cancellationToken);

    /// <summary>Reads the authoritative PostgreSQL database clock inside an open PostgreSQL transaction.</summary>
    internal static async Task<DateTimeOffset> DatabaseNowAsync(
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        await using var query = new NpgsqlCommand("SELECT clock_timestamp()", transaction.Connection, transaction);
        var timestamp = (DateTime)(await query.ExecuteScalarAsync(cancellationToken))!;
        return new DateTimeOffset(timestamp);
    }
}
