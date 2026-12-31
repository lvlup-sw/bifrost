// =============================================================================
// <copyright file="WorkflowKernel.FusedTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private static bool IsBatchIsolatableFault(Exception exception) =>
        exception is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException;

    /// <summary>
    /// The host that committed the last arm can plan this exact parent visit before a sweep.
    /// A lost reply leaves a deadline on the barrier. A later host can then recover it.
    /// </summary>
    internal sealed record InlineJoin(string Tenant, Run Parent, Guid Barrier, int Revision, DateTimeOffset Until)
    {
        /// <summary>Decode the optional trailing columns of a fork settlement.</summary>
        internal static InlineJoin? Read(PgRowReader row) => row.IsNull(4)
            ? null
            : new InlineJoin(
                row.String(5),
                new Run(row.String(6), row.Int32(7), row.String(8), row.String(9), row.String(10), row.Int64(11)),
                row.Guid(4),
                row.Int32(12),
                row.DateTimeOffset(13));

        /// <summary>Refuse a parent that moved while the host was resuming it.</summary>
        internal bool Matches(RunSnapshot stored) =>
            stored.VisitKind == WaitKindFork && stored.Visit == this.Barrier &&
            stored.Generation.Value == this.Parent.Generation && stored.Revision == this.Revision &&
            stored.DeploymentId == this.Parent.DeploymentId && stored.GraphDigest == this.Parent.GraphDigest;
    }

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
        string? InitialStateJson = null,
        WorkflowPendingLimits? Limits = null);

    /// <summary>Result of lock-free caller-transaction run admission.</summary>
    internal readonly record struct CallerTxRunResult(bool Admitted, Guid? RunId, DateTimeOffset StartedAt, bool Full = false);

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
            .Text(request.InitialStateJson)
            .Int(request.Limits?.Pool ?? int.MaxValue)
            .Int(request.Limits?.PerTenant ?? int.MaxValue);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CallerTxRunResult(false, null, DateTimeOffset.MinValue);
        }

        var row = PgRowReader.Over(reader);
        return new CallerTxRunResult(row.Boolean(0), row.GuidOrNull(1), row.DateTimeOffset(2), row.Boolean(3));
    }
}
