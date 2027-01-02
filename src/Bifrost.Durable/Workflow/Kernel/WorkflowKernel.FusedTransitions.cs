// =============================================================================
// <copyright file="WorkflowKernel.FusedTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private static bool IsBatchIsolatableFault(Exception exception) =>
        exception is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException;

    /// <summary>Parameters for lock-free caller-transaction run admission (<c>PG010</c>).</summary>
    internal sealed record CallerTxRunRequest(
        string Pool,
        RunKey Run,
        Guid RunId,
        string DeploymentId,
        string GraphDigest,
        short Format,
        string Status,
        string? NextNode,
        string? OperationKey,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        string? OriginJson,
        Guid InvocationId,
        KernelSideRecord? Emission = null,
        string? InitialStateJson = null);

    /// <summary>Result of lock-free caller-transaction run admission.</summary>
    internal readonly record struct CallerTxRunResult(bool Admitted, Guid? RunId, DateTimeOffset StartedAt);

    /// <summary>
    /// Enqueues a new workflow run inside a caller-owned <see cref="NpgsqlTransaction"/> without locking
    /// shared allocator pool or pending-count rows (<c>PG010</c>).
    /// </summary>
    internal async Task<CallerTxRunResult> EnqueueCallerTxRunAsync(
        NpgsqlTransaction callerTransaction,
        CallerTxRunRequest request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(callerTransaction);
        await using var cmd = new NpgsqlCommand(EnqueueCallerTxRunCallSql, callerTransaction.Connection, callerTransaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(request.Pool)
            .Text(request.Run.Tenant)
            .Text(request.Run.WorkflowName)
            .Int(request.Run.WorkflowVersion)
            .Text(request.Run.Scope)
            .Uuid(request.RunId)
            .Text(request.DeploymentId)
            .Text(request.GraphDigest)
            .SmallInt(request.Format)
            .Text(request.Status)
            .Text(request.NextNode)
            .Text(request.OperationKey)
            .Text(request.EffectScope)
            .Text(request.StateJson)
            .Text(request.LoopsJson)
            .Text(request.StagedJson)
            .Text(request.OriginJson)
            .Uuid(request.InvocationId)
            .Bool(this.PrefixGenerationScope)
            .Uuid(request.Emission?.Uuid1)
            .Text(request.Emission?.Text1)
            .Text(request.Emission?.Text2)
            .Int(request.Emission?.Int)
            .Text(request.Emission?.Text3)
            .Text(request.Emission?.Text4)
            .Text(request.Emission?.Text5)
            .Text(request.InitialStateJson);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CallerTxRunResult(false, null, DateTimeOffset.MinValue);
        }

        var row = PgRowReader.Over(reader);
        return new CallerTxRunResult(row.Boolean(0), row.GuidOrNull(1), row.DateTimeOffset(2));
    }
}
