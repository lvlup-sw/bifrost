// =============================================================================
// <copyright file="ServerMemoWriteLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Host-owned <see cref="GroupCommitLane{TIn, TOut}"/> that coalesces concurrent
/// <see cref="ServerStepStore.WriteFencedMemoAsync"/> calls into <c>O(1/B)</c> batched commits of
/// <c>bifrost_server.write_attempt_step_memos_batch_v1</c> (#770 PR 3.3).
/// </summary>
internal sealed class ServerMemoWriteLane : IAsyncDisposable
{
    private readonly NpgsqlDataSource dataSource;
    private readonly GroupCommitLane<MemoWriteBatchItem, MemoWriteBatchOutcome> lane;

    /// <summary>Initializes a new instance of the <see cref="ServerMemoWriteLane"/> class.</summary>
    /// <param name="dataSource">The workload PostgreSQL data source.</param>
    /// <param name="clock">Optional clock for adaptive linger pacing.</param>
    internal ServerMemoWriteLane(NpgsqlDataSource dataSource, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        this.lane = new GroupCommitLane<MemoWriteBatchItem, MemoWriteBatchOutcome>(
            this.ExecuteBatchAsync,
            clock: clock,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500));
    }

    /// <summary>Gets the number of coalesced memo-write SQL batches executed.</summary>
    internal long BatchCount => this.lane.BatchCount;

    /// <summary>Gets the total number of memo writes submitted to this lane.</summary>
    internal long SubmittedCount => this.lane.SubmittedCount;

    /// <summary>Enqueues one validated memo write into the group-commit lane.</summary>
    internal ValueTask<MemoWriteBatchOutcome> EnqueueAsync(MemoWriteBatchItem item, CancellationToken cancellationToken) =>
        this.lane.EnqueueAsync(item, cancellationToken);

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => this.lane.DisposeAsync();

    private ValueTask ExecuteBatchAsync(
        ReadOnlyMemory<MemoWriteBatchItem> inputs,
        Memory<MemoWriteBatchOutcome> outputs,
        CancellationToken cancellationToken) =>
        ServerStepStore.ExecuteMemoWriteBatchAsync(this.dataSource, inputs, outputs, cancellationToken);

    internal readonly record struct MemoWriteBatchItem(
        string Tenant,
        Guid InvocationId,
        long Generation,
        Guid WorkId,
        Guid LeaseId,
        string EffectScope,
        string StepKey,
        string? SchemaId,
        string RawValueJson,
        bool ParseStoredValue = true);

    internal readonly record struct MemoWriteBatchOutcome(
        LeaseFenceStatus Status,
        JsonElement? StoredValue,
        string? StoredSchemaId,
        Exception? Fault = null);
}
