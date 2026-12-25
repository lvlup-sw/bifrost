// =============================================================================
// <copyright file="WorkflowKernel.AdaptiveLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>The work class of a lane operation: ordinary tenant intake or recovery repair.</summary>
internal enum LaneWorkClass : short
{
    /// <summary>Ordinary workflow start or transition work.</summary>
    Ordinary = 0,

    /// <summary>Recovery repair (expired lease reclamation, orphan repair, timeout wake).</summary>
    Recovery = 1,
}

/// <summary>The outcome of a single operation inside an atomic durable lane batch commit.</summary>
internal enum LaneReceiptStatus : short
{
    /// <summary>Freshly accepted and persisted in this batch commit.</summary>
    Applied = 0,

    /// <summary>Reconciled against an already-committed receipt with matching <c>(op_id, attempt, input_digest)</c>.</summary>
    Replayed = 1,

    /// <summary>Rejected because a committed receipt for <c>(op_id, attempt)</c> has a different <c>input_digest</c>.</summary>
    DigestConflict = 2,

    /// <summary>Rejected because the caller's expected <c>lane_version</c> was stale.</summary>
    StaleLaneVersion = 3,
}

/// <summary>
/// Revision 14 adaptive lane filling and recovery-floor policy (Issue #652 Items 4 &amp; 5).
/// </summary>
internal sealed record AdaptiveLanePolicy(
    int HardCap = 128,
    int LowTarget = 1,
    int QuietMicroseconds = 50,
    int HorizonMicroseconds = 1000,
    int OrdinaryAgeCutoffMicroseconds = 1000,
    int RecoveryAgeCutoffMicroseconds = 250,
    int TotalAdmissionCapacity = 256,
    int RecoveryAdmissionReserve = 32,
    int RecoverySelectionFloor = 8)
{
    internal AdaptiveLanePolicy Validated()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(this.HardCap, 2, nameof(this.HardCap));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.LowTarget, 1, nameof(this.LowTarget));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.LowTarget, this.HardCap, nameof(this.LowTarget));
        ArgumentOutOfRangeException.ThrowIfNegative(this.QuietMicroseconds, nameof(this.QuietMicroseconds));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.HorizonMicroseconds, 1, nameof(this.HorizonMicroseconds));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.OrdinaryAgeCutoffMicroseconds, 1, nameof(this.OrdinaryAgeCutoffMicroseconds));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.RecoveryAgeCutoffMicroseconds, 1, nameof(this.RecoveryAgeCutoffMicroseconds));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.TotalAdmissionCapacity, 2, nameof(this.TotalAdmissionCapacity));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.RecoveryAdmissionReserve, 1, nameof(this.RecoveryAdmissionReserve));
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(this.RecoveryAdmissionReserve, this.TotalAdmissionCapacity, nameof(this.RecoveryAdmissionReserve));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.RecoverySelectionFloor, 1, nameof(this.RecoverySelectionFloor));
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(this.RecoverySelectionFloor, this.HardCap, nameof(this.RecoverySelectionFloor));
        return this;
    }

    /// <summary>Computes the Revision 14 adaptive fill target <c>min(cap, max(low, 2 * previous))</c>.</summary>
    internal static int ComputeTarget(int hardCap, int lowTarget, int previousBatchCount)
    {
        long doubled = (long)Math.Max(0, previousBatchCount) * 2L;
        long floored = Math.Max(lowTarget, doubled);
        return (int)Math.Min(hardCap, floored);
    }

    /// <summary>Computes the Revision 14 adaptive fill target for this policy.</summary>
    internal int ComputeTarget(int previousBatchCount) =>
        ComputeTarget(this.HardCap, this.LowTarget, previousBatchCount);

    /// <summary>
    /// Evaluates whether the lane should keep waiting for additional arrivals or flush immediately.
    /// Matches <c>Bifrost.Adaptive.Wait</c> exactly: waits only while strictly below every applicable cutoff.
    /// </summary>
    internal bool ShouldWait(int previousBatchCount, in AdaptiveLaneSample sample)
    {
        int target = this.ComputeTarget(previousBatchCount);
        return sample.Depth < target
            && sample.ElapsedMicroseconds < this.HorizonMicroseconds
            && sample.QuietMicroseconds < this.QuietMicroseconds
            && sample.OrdinaryHeadAgeMicroseconds < this.OrdinaryAgeCutoffMicroseconds
            && sample.RecoveryHeadAgeMicroseconds < this.RecoveryAgeCutoffMicroseconds;
    }

    /// <summary>
    /// Computes the guaranteed per-class selection split for a batch of size <paramref name="batchCap"/>
    /// with recovery floor <paramref name="recoveryFloor"/> (<c>0 &lt; F &lt; B</c>):
    /// <c>ordinary = min(n, B - min(F, r))</c>, <c>recovery = min(r, B - ordinary)</c>.
    /// Unused slots in either class are lent to the other class while keeping <c>recovery &gt;= min(F, r)</c>.
    /// </summary>
    internal static (int OrdinaryCount, int RecoveryCount) ComputeSelectionSplit(
        int batchCap,
        int recoveryFloor,
        int availableOrdinary,
        int availableRecovery)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(recoveryFloor, 1, nameof(recoveryFloor));
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(recoveryFloor, batchCap, nameof(recoveryFloor));
        int n = Math.Max(0, availableOrdinary);
        int r = Math.Max(0, availableRecovery);
        int ordinary = Math.Min(n, batchCap - Math.Min(recoveryFloor, r));
        int recovery = Math.Min(r, batchCap - ordinary);
        return (ordinary, recovery);
    }

    /// <summary>Computes the maximum qualifying drains for a recovery item with <paramref name="predecessors"/> items ahead of it.</summary>
    internal int MaxQualifyingDrainsForRecovery(int predecessors) =>
        (Math.Max(0, predecessors) / this.RecoverySelectionFloor) + 1;
}

/// <summary>Point-in-time lane fill sample in microseconds since batch open and head arrival.</summary>
internal readonly record struct AdaptiveLaneSample(
    int Depth,
    long ElapsedMicroseconds,
    long QuietMicroseconds,
    long OrdinaryHeadAgeMicroseconds,
    long RecoveryHeadAgeMicroseconds);

/// <summary>
/// Dual-class FIFO lane queue with separate admission budgets for ordinary and recovery work,
/// guaranteed recovery selection floor <c>0 &lt; F &lt; B</c>, mutual slot lending, and head-age tracking.
/// </summary>
/// <typeparam name="TItem">Queued item type.</typeparam>
internal sealed class AdaptiveLaneAdmissionQueue<TItem>
{
    private readonly AdaptiveLanePolicy policy;
    private readonly Lock gate = new();
    private readonly Queue<(TItem Item, long EnqueuedAtUs)> ordinaryQueue = new();
    private readonly Queue<(TItem Item, long EnqueuedAtUs)> recoveryQueue = new();
    private int ordinaryInFlight;
    private int recoveryInFlight;

    internal AdaptiveLaneAdmissionQueue(AdaptiveLanePolicy policy)
    {
        this.policy = policy.Validated();
    }

    internal AdaptiveLanePolicy Policy => this.policy;

    internal int OrdinaryBudget => this.policy.TotalAdmissionCapacity - this.policy.RecoveryAdmissionReserve;

    internal int RecoveryBudget => this.policy.RecoveryAdmissionReserve;

    internal (int OrdinaryQueued, int RecoveryQueued, int OrdinaryInFlight, int RecoveryInFlight) SnapshotCounts()
    {
        lock (this.gate)
        {
            return (this.ordinaryQueue.Count, this.recoveryQueue.Count, this.ordinaryInFlight, this.recoveryInFlight);
        }
    }

    /// <summary>
    /// Attempts to admit an item into its class queue, enforcing <c>ordinary &lt;= total - reserved</c>
    /// and <c>recovery &lt;= reserved</c> across queued + in-flight work.
    /// </summary>
    internal bool TryAdmit(LaneWorkClass workClass, TItem item, long nowMicroseconds)
    {
        lock (this.gate)
        {
            if (workClass == LaneWorkClass.Ordinary)
            {
                if (this.ordinaryQueue.Count + this.ordinaryInFlight >= this.OrdinaryBudget)
                {
                    return false;
                }

                this.ordinaryQueue.Enqueue((item, nowMicroseconds));
                return true;
            }

            if (this.recoveryQueue.Count + this.recoveryInFlight >= this.RecoveryBudget)
            {
                return false;
            }

            this.recoveryQueue.Enqueue((item, nowMicroseconds));
            return true;
        }
    }

    /// <summary>Samples current depth and per-class head ages at <paramref name="nowMicroseconds"/>.</summary>
    internal AdaptiveLaneSample Sample(long batchStartedAtUs, long lastArrivalAtUs, long nowMicroseconds)
    {
        lock (this.gate)
        {
            long ordinaryAge = this.ordinaryQueue.TryPeek(out var ordHead)
                ? Math.Max(0, nowMicroseconds - ordHead.EnqueuedAtUs)
                : 0;
            long recoveryAge = this.recoveryQueue.TryPeek(out var recHead)
                ? Math.Max(0, nowMicroseconds - recHead.EnqueuedAtUs)
                : 0;
            return new AdaptiveLaneSample(
                Depth: this.ordinaryQueue.Count + this.recoveryQueue.Count,
                ElapsedMicroseconds: Math.Max(0, nowMicroseconds - batchStartedAtUs),
                QuietMicroseconds: Math.Max(0, nowMicroseconds - lastArrivalAtUs),
                OrdinaryHeadAgeMicroseconds: ordinaryAge,
                RecoveryHeadAgeMicroseconds: recoveryAge);
        }
    }

    /// <summary>
    /// Selects up to <paramref name="batchCap"/> items honoring the recovery selection floor <c>F</c>,
    /// FIFO within each class, and slot lending across classes.
    /// </summary>
    internal (List<TItem> Ordinary, List<TItem> Recovery) TakeBatch(int? batchCap = null)
    {
        int cap = batchCap ?? this.policy.HardCap;
        var ordinary = new List<TItem>();
        var recovery = new List<TItem>();
        lock (this.gate)
        {
            var (ordTake, recTake) = AdaptiveLanePolicy.ComputeSelectionSplit(
                cap,
                this.policy.RecoverySelectionFloor,
                this.ordinaryQueue.Count,
                this.recoveryQueue.Count);

            for (int i = 0; i < ordTake; i++)
            {
                ordinary.Add(this.ordinaryQueue.Dequeue().Item);
            }

            for (int i = 0; i < recTake; i++)
            {
                recovery.Add(this.recoveryQueue.Dequeue().Item);
            }

            this.ordinaryInFlight += ordTake;
            this.recoveryInFlight += recTake;
        }

        return (ordinary, recovery);
    }

    /// <summary>Releases confirmed in-flight admission slots after durable commit confirmation.</summary>
    internal void ConfirmDrained(int ordinaryCount, int recoveryCount)
    {
        lock (this.gate)
        {
            this.ordinaryInFlight = Math.Max(0, this.ordinaryInFlight - Math.Max(0, ordinaryCount));
            this.recoveryInFlight = Math.Max(0, this.recoveryInFlight - Math.Max(0, recoveryCount));
        }
    }
}

/// <summary>One durable operation submitted to <see cref="DurableLaneBatchCommitter"/>.</summary>
internal sealed record DurableLaneOperation(
    Guid OperationId,
    int Attempt,
    byte[] InputDigest,
    LaneWorkClass WorkClass,
    string? Tenant,
    string ResultJson)
{
    internal static byte[] ComputeInputDigest(string canonicalPayload) =>
        SHA256.HashData(Encoding.UTF8.GetBytes(canonicalPayload));
}

/// <summary>Per-operation outcome returned by <see cref="DurableLaneBatchCommitter"/>.</summary>
internal sealed record DurableLaneOperationOutcome(
    int Ordinal,
    Guid OperationId,
    int Attempt,
    LaneReceiptStatus Status,
    long LaneVersion,
    string? OrdinaryCursor,
    string? ResultJson);

/// <summary>Durable lane state snapshot for a pool.</summary>
internal readonly record struct DurableLaneState(long LaneVersion, string? OrdinaryCursor);

internal abstract partial class WorkflowKernel
{
    private DurableLaneBatchCommitter? laneBatchCommitter;
    private string? ordinaryTenantCursor;
    private long observedLaneVersion;

    /// <summary>Gets or sets the guaranteed recovery selection floor <c>0 &lt; F &lt; B</c> per 128-item lane drain.</summary>
    internal static int LaneRecoverySelectionFloor { get; set; } = 16;

    /// <summary>Gets or sets the dedicated recovery admission reserve <c>R</c> per lane.</summary>
    internal static int LaneRecoveryAdmissionReserve { get; set; } = 32;

    /// <summary>Gets the durable receipt and cursor committer for this kernel's store.</summary>
    internal DurableLaneBatchCommitter LaneBatchCommitter =>
        this.laneBatchCommitter ??= new DurableLaneBatchCommitter(this.DataSource);

    /// <summary>Gets or sets the active ordinary tenant rotation cursor for contended multi-tenant intake.</summary>
    internal string? OrdinaryTenantCursor
    {
        get => Volatile.Read(ref this.ordinaryTenantCursor);
        set => Volatile.Write(ref this.ordinaryTenantCursor, value);
    }

    /// <summary>Gets the latest durable <c>lane_version</c> observed or committed by this kernel.</summary>
    internal long ObservedLaneVersion => Volatile.Read(ref this.observedLaneVersion);

    internal static async Task<DurableLaneState> ReadLaneStateOnConnectionAsync(
        NpgsqlConnection conn,
        string pool,
        CancellationToken cancellationToken = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT lane_version, ordinary_cursor FROM bifrost_server.workflow_lane_state WHERE pool = $1",
            conn);
        cmd.Parameters.AddWithValue(pool);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new DurableLaneState(
                reader.GetInt64(0),
                await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1));
        }

        return new DurableLaneState(0, null);
    }

    internal static async Task<DurableLaneState> ReadLaneStateAsync(
        NpgsqlDataSource dataSource,
        string pool,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await ReadLaneStateOnConnectionAsync(conn, pool, cancellationToken);
    }

    internal async Task<DurableLaneState> HydrateLaneStateAsync(CancellationToken cancellationToken = default)
    {
        var state = await ReadLaneStateAsync(this.DataSource, this.DefaultPool, cancellationToken);
        this.ApplyObservedLaneState(state);
        return state;
    }

    internal async Task TryHydrateLaneStateAsync(NpgsqlConnection conn, CancellationToken cancellationToken = default)
    {
        try
        {
            var state = await ReadLaneStateOnConnectionAsync(conn, this.DefaultPool, cancellationToken);
            this.ApplyObservedLaneState(state);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
        }
    }

    internal async Task<IReadOnlyList<DurableLaneOperationOutcome>> CommitDurableLaneOperationsAsync(
        IReadOnlyList<DurableLaneOperation> operations,
        string? nextOrdinaryCursor = null,
        CancellationToken cancellationToken = default)
    {
        string effectiveCursor = nextOrdinaryCursor ?? this.OrdinaryTenantCursor ?? string.Empty;
        string? cursorArg = effectiveCursor.Length > 0 ? effectiveCursor : null;
        long expected = this.ObservedLaneVersion;
        var outcomes = await this.LaneBatchCommitter.CommitBatchAsync(
            this.DefaultPool,
            expected,
            operations,
            cursorArg,
            afterCommitBeforeAck: null,
            cancellationToken);
        if (outcomes.Count > 0 && outcomes[0].Status == LaneReceiptStatus.StaleLaneVersion)
        {
            outcomes = await this.LaneBatchCommitter.ReconcileAndRetryAsync(
                this.DefaultPool,
                operations,
                cursorArg,
                cancellationToken);
        }

        if (outcomes.Count > 0)
        {
            this.ApplyObservedLaneState(new DurableLaneState(outcomes[0].LaneVersion, outcomes[0].OrdinaryCursor));
        }

        return outcomes;
    }

    private void ApplyObservedLaneState(DurableLaneState state)
    {
        Volatile.Write(ref this.observedLaneVersion, state.LaneVersion);
        if (state.OrdinaryCursor is not null)
        {
            Volatile.Write(ref this.ordinaryTenantCursor, state.OrdinaryCursor);
        }
    }

    internal static async Task<IReadOnlyList<DurableLaneOperationOutcome>> CommitLaneBatchAsync(
        NpgsqlDataSource dataSource,
        string pool,
        long expectedLaneVersion,
        IReadOnlyList<DurableLaneOperation> operations,
        string? nextOrdinaryCursor,
        Action? afterCommitBeforeAck = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(operations);
        if (operations.Count == 0)
        {
            return [];
        }

        int n = operations.Count;
        var opIds = new Guid[n];
        var attempts = new int[n];
        var digests = new byte[n][];
        var classes = new short[n];
        var tenants = new string?[n];
        var results = new string[n];
        for (int i = 0; i < n; i++)
        {
            var op = operations[i];
            opIds[i] = op.OperationId;
            attempts[i] = op.Attempt;
            digests[i] = op.InputDigest;
            classes[i] = (short)op.WorkClass;
            tenants[i] = op.Tenant;
            results[i] = op.ResultJson;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT o_ord, o_status, o_lane_version, o_ordinary_cursor, o_result::text " +
            "FROM bifrost_server.commit_lane_batch_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            conn,
            tx);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = expectedLaneVersion });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = opIds });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = attempts });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = digests });
        cmd.Parameters.Add(new NpgsqlParameter<short[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint, TypedValue = classes });
        cmd.Parameters.Add(new NpgsqlParameter<string?[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Jsonb, TypedValue = results });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextOrdinaryCursor ?? DBNull.Value });

        var outcomes = new List<DurableLaneOperationOutcome>(n);
        await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                int ord = reader.GetInt32(0) - 1;
                outcomes.Add(new DurableLaneOperationOutcome(
                    ord,
                    operations[ord].OperationId,
                    operations[ord].Attempt,
                    (LaneReceiptStatus)reader.GetInt16(1),
                    reader.GetInt64(2),
                    await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3),
                    await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4)));
            }
        }

        await tx.CommitAsync(cancellationToken);
        afterCommitBeforeAck?.Invoke();
        return outcomes;
    }

    internal static async Task<IReadOnlyList<DurableLaneOperationOutcome>> ReconcileAndRetryLaneBatchAsync(
        NpgsqlDataSource dataSource,
        string pool,
        IReadOnlyList<DurableLaneOperation> operations,
        string? nextOrdinaryCursor,
        CancellationToken cancellationToken = default)
    {
        var currentState = await ReadLaneStateAsync(dataSource, pool, cancellationToken);
        return await CommitLaneBatchAsync(
            dataSource,
            pool,
            expectedLaneVersion: currentState.LaneVersion,
            operations,
            nextOrdinaryCursor,
            afterCommitBeforeAck: null,
            cancellationToken);
    }
}

/// <summary>
/// Persists accepted lane receipts, monotonic <c>lane_version</c>, and <c>ordinary_cursor</c> atomically via
/// <see cref="WorkflowKernel.CommitLaneBatchAsync"/>, and reconciles ambiguous commits by stable <c>(op_id, attempt, input_digest)</c>.
/// </summary>
internal sealed class DurableLaneBatchCommitter(NpgsqlDataSource dataSource)
{
    internal Task<DurableLaneState> ReadLaneStateAsync(string pool, CancellationToken cancellationToken = default) =>
        WorkflowKernel.ReadLaneStateAsync(dataSource, pool, cancellationToken);

    internal Task<IReadOnlyList<DurableLaneOperationOutcome>> CommitBatchAsync(
        string pool,
        long expectedLaneVersion,
        IReadOnlyList<DurableLaneOperation> operations,
        string? nextOrdinaryCursor,
        Action? afterCommitBeforeAck = null,
        CancellationToken cancellationToken = default) =>
        WorkflowKernel.CommitLaneBatchAsync(
            dataSource,
            pool,
            expectedLaneVersion,
            operations,
            nextOrdinaryCursor,
            afterCommitBeforeAck,
            cancellationToken);

    internal Task<IReadOnlyList<DurableLaneOperationOutcome>> ReconcileAndRetryAsync(
        string pool,
        IReadOnlyList<DurableLaneOperation> operations,
        string? nextOrdinaryCursor,
        CancellationToken cancellationToken = default) =>
        WorkflowKernel.ReconcileAndRetryLaneBatchAsync(
            dataSource,
            pool,
            operations,
            nextOrdinaryCursor,
            cancellationToken);
}
