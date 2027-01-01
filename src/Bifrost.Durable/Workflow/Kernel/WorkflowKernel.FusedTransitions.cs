// =============================================================================
// <copyright file="WorkflowKernel.FusedTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Buffers;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private const short FoldedParallelRowKindHeader = 1;
    private const short FoldedParallelRowKindArm = 2;

    /// <summary>One settled arm outcome returned tabularly by <c>finish_parallel_arms_and_fold_joins_batch_v1</c>.</summary>
    internal readonly record struct FoldedParallelArmOutcome(
        int ArmIndex,
        string Outcome,
        int FinalRevision,
        string StateJson);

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
        IReadOnlyList<FoldedParallelArmOutcome>? ArmOutcomes);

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

    /// <summary>Gets the optional host-owned group-commit lane for parallel arm finish and inline join fold.</summary>
    protected virtual GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult>? ParallelArmFoldLane => null;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>finish_parallel_arms_and_fold_joins_batch_v1</c>.</summary>
    internal GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> CreateParallelArmFoldLane() =>
        new(
            this.ExecuteFinishParallelArmBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteSingleFinishParallelArmAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>
    /// Completes a parallel arm and, when it is the final arm on the same pool, transfers its pool slot
    /// directly to the parent join lease in the same transaction with zero <c>QueueKindRunReady</c> rows.
    /// </summary>
    internal ValueTask<FoldedParallelArmResult> FinishParallelArmAndFoldJoinAsync(
        FinishParallelArmRequest request,
        CancellationToken cancellationToken) =>
        this.ParallelArmFoldLane is { } lane
            ? lane.EnqueueAsync(request, cancellationToken)
            : this.ExecuteSingleFinishParallelArmAsync(request, cancellationToken);

    private static bool IsBatchIsolatableFault(Exception exception) =>
        exception is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException;

    private async ValueTask<FoldedParallelArmResult> ExecuteSingleFinishParallelArmAsync(
        FinishParallelArmRequest request,
        CancellationToken cancellationToken)
    {
        using var input = PooledArrayLease<FinishParallelArmRequest>.Rent(1);
        using var output = PooledArrayLease<FoldedParallelArmResult>.Rent(1);
        input.Span[0] = request;
        await this.ExecuteFinishParallelArmSubBatchAsync(request.Pool, input.Memory[..1], output.Memory[..1], cancellationToken);
        return output.Span[0];
    }

    private async ValueTask ExecuteFinishParallelArmBatchAsync(
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        if (inputs.IsEmpty)
        {
            return;
        }

        if (AllSameParallelPool(inputs.Span, out string pool))
        {
            await this.ExecuteFinishParallelArmSubBatchAsync(pool, inputs, outputs, cancellationToken);
            return;
        }

        await this.ExecuteGroupedParallelSubBatchesAsync(inputs, outputs, cancellationToken);
    }

    private static bool AllSameParallelPool(ReadOnlySpan<FinishParallelArmRequest> items, out string pool)
    {
        pool = items[0].Pool;
        for (int i = 1; i < items.Length; i++)
        {
            if (!string.Equals(items[i].Pool, pool, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask ExecuteGroupedParallelSubBatchesAsync(
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        var groups = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        for (int i = 0; i < inputs.Length; i++)
        {
            AddGroupIndex(groups, inputs.Span[i].Pool, i);
        }

        ulong committed = 0;
        try
        {
            foreach (var pair in groups)
            {
                await this.ExecuteIndexedParallelGroupAsync(pair.Key, pair.Value, inputs, outputs, cancellationToken);
                committed |= CommittedSlots(pair.Value);
            }
        }
        catch (Exception error) when (committed != 0 && error is not OutOfMemoryException)
        {
            throw new PartialBatchException(committed, error);
        }
    }

    private async ValueTask ExecuteIndexedParallelGroupAsync(
        string pool,
        List<int> indexes,
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        using var subIn = PooledArrayLease<FinishParallelArmRequest>.Rent(indexes.Count);
        using var subOut = PooledArrayLease<FoldedParallelArmResult>.Rent(indexes.Count);
        CopyIndexed(inputs.Span, indexes, subIn.Span);
        await this.ExecuteFinishParallelArmSubBatchAsync(pool, subIn.Memory[..indexes.Count], subOut.Memory[..indexes.Count], cancellationToken);
        ScatterIndexed(subOut.Span[..indexes.Count], indexes, outputs.Span);
    }

    private async ValueTask ExecuteFinishParallelArmSubBatchAsync(
        string pool,
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var armWorkIds = columns.Rent<Guid>(count);
        using var armLeaseIds = columns.Rent<Guid>(count);
        using var armStatuses = columns.Rent<string>(count);
        using var armStates = columns.Rent<string>(count);
        using var armLoops = columns.Rent<string>(count);
        using var barrierIds = columns.Rent<Guid>(count);
        using var armIndexes = columns.Rent<int>(count);
        using var parentWorkIds = columns.Rent<Guid>(count);
        using var parentLeaseIds = columns.Rent<Guid>(count);

        PopulateFinishParallelColumns(
            inputs.Span, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            armWorkIds.Span, armLeaseIds.Span, armStatuses.Span, armStates.Span, armLoops.Span,
            barrierIds.Span, armIndexes.Span, parentWorkIds.Span, parentLeaseIds.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(FinishParallelArmsAndFoldJoinsBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, armWorkIds)
            .Array(NpgsqlDbType.Uuid, armLeaseIds)
            .Array(NpgsqlDbType.Text, armStatuses)
            .Array(NpgsqlDbType.Text, armStates)
            .Array(NpgsqlDbType.Text, armLoops)
            .Array(NpgsqlDbType.Uuid, barrierIds)
            .Array(NpgsqlDbType.Integer, armIndexes)
            .Array(NpgsqlDbType.Uuid, parentWorkIds)
            .Array(NpgsqlDbType.Uuid, parentLeaseIds)
            .Interval(this.StepLeaseDuration)
            .Text(null)
            .BigInt(null);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await ReadFinishParallelBatchAsync(fenced.Reader, outputs, cancellationToken);
    }

    private static void PopulateFinishParallelColumns(
        ReadOnlySpan<FinishParallelArmRequest> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid> armWorkIds,
        Span<Guid> armLeaseIds,
        Span<string> armStatuses,
        Span<string> armStates,
        Span<string> armLoops,
        Span<Guid> barrierIds,
        Span<int> armIndexes,
        Span<Guid> parentWorkIds,
        Span<Guid> parentLeaseIds)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var r = items[i];
            ords[i] = i;
            tenants[i] = r.ArmRun.Tenant;
            wfNames[i] = r.ArmRun.WorkflowName;
            wfVers[i] = r.ArmRun.WorkflowVersion;
            scopes[i] = r.ArmRun.Scope;
            gens[i] = r.ExpectedGeneration;
            revs[i] = r.ExpectedRevision;
            armWorkIds[i] = r.ArmWorkId;
            armLeaseIds[i] = r.ArmLeaseId;
            armStatuses[i] = r.ArmStatus;
            armStates[i] = r.ArmStateJson;
            armLoops[i] = r.ArmLoopsJson;
            barrierIds[i] = r.BarrierId;
            armIndexes[i] = r.ArmIndex;
            parentWorkIds[i] = r.ParentWorkId;
            parentLeaseIds[i] = r.ParentLeaseId;
        }
    }

    private static async ValueTask ReadFinishParallelBatchAsync(
        NpgsqlDataReader reader,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = outputs.Length;
        var emptyResult = new FoldedParallelArmResult(false, false, null, null, null, null, null, null, null, null, null, null, null, null);
        outputs.Span.Fill(emptyResult);
        List<FoldedParallelArmOutcome>?[]? armsByOrd = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            short kind = row.Int16(0);
            int ord = row.Int32(1);
            if (kind == FoldedParallelRowKindHeader)
            {
                outputs.Span[ord] = ReadFoldedParallelHeader(row);
                continue;
            }

            if (kind != FoldedParallelRowKindArm)
            {
                continue;
            }

            armsByOrd ??= new List<FoldedParallelArmOutcome>?[count];
            var list = armsByOrd[ord] ??= [];
            list.Add(new FoldedParallelArmOutcome(
                row.Int32(15),
                row.String(16),
                row.Int32(17),
                row.String(18)));
        }

        AttachFoldedParallelArms(outputs.Span, armsByOrd);
    }

    private static FoldedParallelArmResult ReadFoldedParallelHeader(PgRowReader row) =>
        new(
            row.Boolean(2),
            row.Boolean(3),
            row.GuidOrNull(4),
            row.StringOrNull(5),
            row.StringOrNull(6),
            row.Int32OrNull(7),
            row.StringOrNull(8),
            row.Int64OrNull(9),
            row.Int32OrNull(10),
            row.StringOrNull(11),
            row.StringOrNull(12),
            row.StringOrNull(13),
            row.DateTimeOffsetOrNull(14),
            null);

    private static void AttachFoldedParallelArms(
        Span<FoldedParallelArmResult> outputs,
        List<FoldedParallelArmOutcome>?[]? armsByOrd)
    {
        if (armsByOrd is null)
        {
            return;
        }

        for (int i = 0; i < armsByOrd.Length; i++)
        {
            if (armsByOrd[i] is { } arms)
            {
                outputs[i] = outputs[i] with { ArmOutcomes = arms };
            }
        }
    }

    private static ulong CommittedSlots(List<int> indexes)
    {
        ulong mask = 0;
        foreach (int index in indexes)
        {
            mask |= 1UL << index;
        }

        return mask;
    }

    private static void AddGroupIndex<TKey>(Dictionary<TKey, List<int>> groups, TKey key, int index)
        where TKey : notnull
    {
        if (!groups.TryGetValue(key, out var list))
        {
            list = [];
            groups[key] = list;
        }

        list.Add(index);
    }

    private static void CopyIndexed<T>(ReadOnlySpan<T> source, List<int> indexes, Span<T> destination)
    {
        for (int i = 0; i < indexes.Count; i++)
        {
            destination[i] = source[indexes[i]];
        }
    }

    private static void ScatterIndexed<T>(ReadOnlySpan<T> source, List<int> indexes, Span<T> destination)
    {
        for (int i = 0; i < indexes.Count; i++)
        {
            destination[indexes[i]] = source[i];
        }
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
}
