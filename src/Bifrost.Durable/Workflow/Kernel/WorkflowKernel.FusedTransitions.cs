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
    /// <summary>Result of a fused late-signal or approval wake-and-claim transaction (#770 PR 4.2).</summary>
    internal readonly record struct FusedWaitClaimResult(
        WaitInputCode Code,
        int Revision,
        DateTimeOffset Now,
        DateTimeOffset? LeaseExpiresAt,
        bool Admitted);

    /// <summary>Result of completing a parallel arm with optional inline same-pool parent join folding (#770 PR 4.2).</summary>
    internal sealed record FoldedParallelArmResult(
        bool ArmApplied,
        bool JoinFolded,
        Guid? ParentRunId,
        string? ParentTenant,
        string? ParentWorkflowName,
        int? ParentWorkflowVersion,
        string? ParentScope,
        long? ParentGeneration,
        int? ParentRevision,
        string? ParentNode,
        string? ParentStateJson,
        string? ParentLoopsJson,
        DateTimeOffset? ParentLeaseExpiresAt,
        string? ArmOutcomesJson);

    /// <summary>Parameters for <see cref="DeliverSignalAndClaimAsync"/>.</summary>
    internal sealed record FusedSignalClaimRequest(
        string Pool,
        RunKey Run,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid CursorId,
        string DeduplicationId,
        string SignalName,
        string PayloadSchema,
        string PayloadSha256,
        string PayloadJson,
        string? Actor,
        string NextStatus,
        string? NextNode,
        string? NextEffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        Guid? NextInvocationId,
        Guid? NextWorkId,
        Guid? NextLeaseId,
        bool GrantLease,
        int PoolCap = 0,
        int PerTenantCap = 0);

    /// <summary>Parameters for <see cref="RecordApprovalAndClaimAsync"/>.</summary>
    internal sealed record FusedApprovalClaimRequest(
        string Pool,
        RunKey Run,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid ApprovalId,
        Guid DecisionId,
        string DecisionStatus,
        string? Actor,
        string? Reason,
        string NextStatus,
        string? NextNode,
        string? NextEffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        Guid? NextInvocationId,
        Guid? NextWorkId,
        Guid? NextLeaseId,
        bool GrantLease,
        int PoolCap = 0,
        int PerTenantCap = 0);

    /// <summary>Parameters for <see cref="FinishParallelArmAndFoldJoinAsync"/>.</summary>
    internal sealed record FinishParallelArmRequest(
        string Pool,
        RunKey ArmRun,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid ArmWorkId,
        Guid ArmLeaseId,
        string ArmStatus,
        string ArmStateJson,
        string ArmLoopsJson,
        Guid BarrierId,
        int ArmIndex,
        Guid ParentWorkId,
        Guid ParentLeaseId);

    /// <summary>Gets the default allocation limits for this kernel when a pool has no explicit registered override.</summary>
    protected virtual AllocationLimits? DefaultAllocationLimits => null;

    /// <summary>Delivers a late signal and grants the post-wait step lease in one SQL commit.</summary>
    internal async Task<FusedWaitClaimResult> DeliverSignalAndClaimAsync(
        FusedSignalClaimRequest request,
        CancellationToken cancellationToken)
    {
        var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(request.Pool, request.PoolCap, request.PerTenantCap);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(DeliverSignalAndClaimCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(request.Pool)
            .Text(request.Run.Tenant)
            .Text(request.Run.WorkflowName)
            .Int(request.Run.WorkflowVersion)
            .Text(request.Run.Scope)
            .BigInt(request.ExpectedGeneration)
            .Int(request.ExpectedRevision)
            .Uuid(request.CursorId)
            .Text(request.DeduplicationId)
            .Text(request.SignalName)
            .Text(request.PayloadSchema)
            .Text(request.PayloadSha256)
            .Text(request.PayloadJson)
            .Text(request.Actor)
            .Text(request.NextStatus)
            .Text(request.NextNode)
            .Text(request.NextEffectScope)
            .Text(request.StateJson)
            .Text(request.LoopsJson)
            .Text(request.StagedJson)
            .Uuid(request.NextInvocationId)
            .Uuid(request.NextWorkId)
            .Uuid(request.NextLeaseId)
            .Bool(request.GrantLease)
            .Interval(this.StepLeaseDuration)
            .Int(poolCap)
            .Int(tenantCap);

        await using var call = await this.EnterFenceAsync(cancellationToken, request.Run.Tenant, request.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return new FusedWaitClaimResult(WaitInputCode.NotFound, 0, DateTimeOffset.MinValue, null, false);
        }

        var row = PgRowReader.Over(fenced.Reader);
        DateTimeOffset now = row.DateTimeOffset(2);
        this.ObserveDatabaseTime(now);
        return new FusedWaitClaimResult(
            (WaitInputCode)row.Int16(0),
            row.Int32(1),
            now,
            row.DateTimeOffsetOrNull(3),
            row.Boolean(4));
    }

    /// <summary>Records an approval decision and grants the post-wait step lease in one SQL commit.</summary>
    internal async Task<FusedWaitClaimResult> RecordApprovalAndClaimAsync(
        FusedApprovalClaimRequest request,
        CancellationToken cancellationToken)
    {
        var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(request.Pool, request.PoolCap, request.PerTenantCap);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(RecordApprovalAndClaimCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(request.Pool)
            .Text(request.Run.Tenant)
            .Text(request.Run.WorkflowName)
            .Int(request.Run.WorkflowVersion)
            .Text(request.Run.Scope)
            .BigInt(request.ExpectedGeneration)
            .Int(request.ExpectedRevision)
            .Uuid(request.ApprovalId)
            .Uuid(request.DecisionId)
            .Text(request.DecisionStatus)
            .Text(request.Actor)
            .Text(request.Reason)
            .Text(request.NextStatus)
            .Text(request.NextNode)
            .Text(request.NextEffectScope)
            .Text(request.StateJson)
            .Text(request.LoopsJson)
            .Text(request.StagedJson)
            .Uuid(request.NextInvocationId)
            .Uuid(request.NextWorkId)
            .Uuid(request.NextLeaseId)
            .Bool(request.GrantLease)
            .Interval(this.StepLeaseDuration)
            .Int(poolCap)
            .Int(tenantCap);

        await using var call = await this.EnterFenceAsync(cancellationToken, request.Run.Tenant, request.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return new FusedWaitClaimResult(WaitInputCode.NotFound, 0, DateTimeOffset.MinValue, null, false);
        }

        var row = PgRowReader.Over(fenced.Reader);
        DateTimeOffset now = row.DateTimeOffset(2);
        this.ObserveDatabaseTime(now);
        return new FusedWaitClaimResult(
            (WaitInputCode)row.Int16(0),
            row.Int32(1),
            now,
            row.DateTimeOffsetOrNull(3),
            row.Boolean(4));
    }

    /// <summary>
    /// Completes a parallel arm and, when it is the final arm on the same pool, transfers its pool slot
    /// directly to the parent join lease in the same transaction with zero <c>QueueKindRunReady</c> rows.
    /// </summary>
    internal async Task<FoldedParallelArmResult> FinishParallelArmAndFoldJoinAsync(
        FinishParallelArmRequest request,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(FinishParallelArmAndFoldJoinCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(request.Pool)
            .Text(request.ArmRun.Tenant)
            .Text(request.ArmRun.WorkflowName)
            .Int(request.ArmRun.WorkflowVersion)
            .Text(request.ArmRun.Scope)
            .BigInt(request.ExpectedGeneration)
            .Int(request.ExpectedRevision)
            .Uuid(request.ArmWorkId)
            .Uuid(request.ArmLeaseId)
            .Text(request.ArmStatus)
            .Text(request.ArmStateJson)
            .Text(request.ArmLoopsJson)
            .Uuid(request.BarrierId)
            .Int(request.ArmIndex)
            .Uuid(request.ParentWorkId)
            .Uuid(request.ParentLeaseId)
            .Interval(this.StepLeaseDuration);

        await using var call = await this.EnterFenceAsync(cancellationToken, request.ArmRun.Tenant, request.ArmRun.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return new FoldedParallelArmResult(false, false, null, null, null, null, null, null, null, null, null, null, null, null);
        }

        var row = PgRowReader.Over(fenced.Reader);
        return new FoldedParallelArmResult(
            row.Boolean(0),
            row.Boolean(1),
            row.GuidOrNull(2),
            row.StringOrNull(3),
            row.StringOrNull(4),
            row.Int32OrNull(5),
            row.StringOrNull(6),
            row.Int64OrNull(7),
            row.Int32OrNull(8),
            row.StringOrNull(9),
            row.StringOrNull(10),
            row.StringOrNull(11),
            row.DateTimeOffsetOrNull(12),
            row.StringOrNull(13));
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

    private (int PoolCap, int TenantCap) ResolveFusedAllocationCaps(string pool, int requestedPoolCap, int requestedTenantCap)
    {
        if (requestedPoolCap > 0 && requestedTenantCap > 0)
        {
            return (requestedPoolCap, requestedTenantCap);
        }

        if (this.TryGetRegisteredPoolLimits(pool, out _, out var registered))
        {
            return (registered.Pool, registered.PerTenant);
        }

        if (this.DefaultAllocationLimits is { } defaults)
        {
            return (defaults.Pool, defaults.PerTenant);
        }

        return (int.MaxValue, int.MaxValue);
    }
}
