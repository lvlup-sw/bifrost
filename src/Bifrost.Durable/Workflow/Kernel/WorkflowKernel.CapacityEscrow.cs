// =============================================================================
// <copyright file="WorkflowKernel.CapacityEscrow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal enum EscrowDebitStatus : short
{
    Debited = 1,
    IdempotentReplay = 2,
    Conflict = 3,
    Frozen = 4,
    Unavailable = 5,
}

internal enum EscrowCreditStatus : short
{
    Credited = 1,
    IdempotentReplay = 2,
    Conflict = 3,
}

internal sealed record EscrowTransferCertificate(
    Guid TransferId,
    string Pool,
    string UnitId,
    string SourceCell,
    string TargetCell,
    long PolicyRevision,
    byte[] AuthMac);

internal sealed record EscrowResizeOutcome(
    bool Applied,
    long PolicyRevision,
    string? RefusalReason);

internal sealed record EscrowConservationSnapshot(
    int TotalUnits,
    int OwnedFree,
    int OwnedGranted,
    int InTransit,
    int BudgetViolations,
    int ProtectedFloorViolations,
    int ConservationViolations);

/// <summary>
/// Multi-cell capacity escrow coordinator enforcing Revision 14 Item 3 conservation,
/// authenticated replay-first credits open during freeze, exact transfer retries with zero
/// timeout refund, and coordinated online resize (Issue #652).
/// </summary>
internal sealed class CapacityEscrowCoordinator
{
    private readonly byte[] authKey;

    internal CapacityEscrowCoordinator(byte[] authKey)
    {
        ArgumentNullException.ThrowIfNull(authKey);
        if (authKey.Length < 16)
        {
            throw new ArgumentException("Escrow auth key must be at least 16 bytes.", nameof(authKey));
        }

        this.authKey = authKey;
    }

    internal byte[] SignCertificate(
        Guid transferId,
        string pool,
        string unitId,
        string sourceCell,
        string targetCell,
        long policyRevision)
    {
        string canonical = $"{transferId:N}|{pool}|{unitId}|{sourceCell}|{targetCell}|{policyRevision}";
        return HMACSHA256.HashData(this.authKey, Encoding.UTF8.GetBytes(canonical));
    }

    internal bool VerifyCertificate(EscrowTransferCertificate cert)
    {
        byte[] expected = this.SignCertificate(
            cert.TransferId,
            cert.Pool,
            cert.UnitId,
            cert.SourceCell,
            cert.TargetCell,
            cert.PolicyRevision);
        return CryptographicOperations.FixedTimeEquals(expected, cert.AuthMac);
    }

    internal byte[] SignBorrowRequest(Guid transferId, string pool, string requestingCell)
    {
        string canonical = $"borrow|{transferId:N}|{pool}|{requestingCell}";
        return HMACSHA256.HashData(this.authKey, Encoding.UTF8.GetBytes(canonical));
    }

    internal bool VerifyBorrowRequest(Guid transferId, string pool, string requestingCell, byte[] authMac)
    {
        byte[] expected = this.SignBorrowRequest(transferId, pool, requestingCell);
        return CryptographicOperations.FixedTimeEquals(expected, authMac);
    }

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, SemaphoreSlim> ResizeGates =
        new(StringComparer.Ordinal);

    internal async Task<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> TryDebitSpareUnitForPeerAsync(
        NpgsqlDataSource sourceCellDb,
        string pool,
        Guid transferId,
        string sourceCell,
        string targetCell,
        int localReserveFloor = 0,
        CancellationToken ct = default)
    {
        await using var conn = await sourceCellDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await WorkflowKernel.LockEscrowTransferKeyAsync(tx, transferId, ct);
        EscrowTransferCertificate? existing = await WorkflowKernel.ReadEscrowOutboxByTransferIdAsync(tx, transferId, ct);
        if (existing is not null)
        {
            await tx.CommitAsync(ct);
            return string.Equals(existing.Pool, pool, StringComparison.Ordinal) &&
                string.Equals(existing.SourceCell, sourceCell, StringComparison.Ordinal) &&
                string.Equals(existing.TargetCell, targetCell, StringComparison.Ordinal)
                ? (EscrowDebitStatus.IdempotentReplay, existing)
                : (EscrowDebitStatus.Conflict, null);
        }

        var (found, frozen, rev, protFloor, _, freeUnits, protGranted) =
            await WorkflowKernel.ReadEscrowLendingCandidateAsync(tx, pool, ct);
        if (!found)
        {
            await tx.CommitAsync(ct);
            return (EscrowDebitStatus.Unavailable, null);
        }

        if (frozen)
        {
            await tx.CommitAsync(ct);
            return (EscrowDebitStatus.Frozen, null);
        }

        int remainingFree = freeUnits.Count - 1;
        if (remainingFree < Math.Max(0, localReserveFloor) || remainingFree + protGranted < protFloor)
        {
            await tx.CommitAsync(ct);
            return (EscrowDebitStatus.Unavailable, null);
        }

        string unitId = freeUnits[0];
        byte[] mac = this.SignCertificate(transferId, pool, unitId, sourceCell, targetCell, rev);
        (EscrowDebitStatus status, long committedRev) = await WorkflowKernel.EscrowDebitTransferAsync(
            tx,
            pool,
            transferId,
            sourceCell,
            targetCell,
            unitId,
            mac,
            ct);
        if (status is EscrowDebitStatus.Debited && committedRev != rev)
        {
            throw new InvalidOperationException("Escrow policy revision changed while policy lock was held.");
        }

        await tx.CommitAsync(ct);

        if (status is EscrowDebitStatus.Debited or EscrowDebitStatus.IdempotentReplay)
        {
            return (status, new EscrowTransferCertificate(transferId, pool, unitId, sourceCell, targetCell, committedRev, mac));
        }

        return (status, null);
    }

    internal async Task<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> DebitAsync(
        NpgsqlDataSource sourceCellDb,
        string pool,
        Guid transferId,
        string sourceCell,
        string targetCell,
        string unitId,
        CancellationToken ct = default)
    {
        await using var conn = await sourceCellDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await WorkflowKernel.LockEscrowTransferKeyAsync(tx, transferId, ct);
        EscrowTransferCertificate? existing = await WorkflowKernel.ReadEscrowOutboxByTransferIdAsync(tx, transferId, ct);
        if (existing is not null)
        {
            await tx.CommitAsync(ct);
            return string.Equals(existing.Pool, pool, StringComparison.Ordinal) &&
                string.Equals(existing.UnitId, unitId, StringComparison.Ordinal) &&
                string.Equals(existing.SourceCell, sourceCell, StringComparison.Ordinal) &&
                string.Equals(existing.TargetCell, targetCell, StringComparison.Ordinal)
                ? (EscrowDebitStatus.IdempotentReplay, existing)
                : (EscrowDebitStatus.Conflict, null);
        }

        long rev = await WorkflowKernel.ReadEscrowPolicyRevisionAsync(tx, pool, ct);
        byte[] mac = this.SignCertificate(transferId, pool, unitId, sourceCell, targetCell, rev);
        (EscrowDebitStatus status, long committedRev) = await WorkflowKernel.EscrowDebitTransferAsync(
            tx,
            pool,
            transferId,
            sourceCell,
            targetCell,
            unitId,
            mac,
            ct);
        if (status is EscrowDebitStatus.Debited && committedRev != rev)
        {
            throw new InvalidOperationException("Escrow policy revision changed while policy share lock was held.");
        }

        await tx.CommitAsync(ct);

        if (status is EscrowDebitStatus.Debited or EscrowDebitStatus.IdempotentReplay)
        {
            return (status, new EscrowTransferCertificate(transferId, pool, unitId, sourceCell, targetCell, committedRev, mac));
        }

        return (status, null);
    }

    internal async Task<EscrowCreditStatus> CreditAsync(
        NpgsqlDataSource targetCellDb,
        EscrowTransferCertificate certificate,
        CancellationToken ct = default)
    {
        if (!this.VerifyCertificate(certificate))
        {
            return EscrowCreditStatus.Conflict;
        }

        await using var conn = await targetCellDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        EscrowCreditStatus status = await WorkflowKernel.EscrowCreditTransferAsync(tx, certificate, ct);
        await tx.CommitAsync(ct);
        return status;
    }

    /// <summary>
    /// Replays all unacked outbox transfers from <paramref name="sourceCellDb"/> to their destination cell
    /// with exact transfer IDs (never refunding on timeout) and marks acked only after durable credit.
    /// </summary>
    internal async Task<int> DrainOutboxAsync(
        NpgsqlDataSource sourceCellDb,
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        CancellationToken ct = default)
    {
        IReadOnlyList<EscrowTransferCertificate> pending;
        await using (var conn = await sourceCellDb.OpenConnectionAsync(ct))
        await using (var tx = await conn.BeginTransactionAsync(ct))
        {
            pending = await WorkflowKernel.ReadPendingEscrowOutboxAsync(tx, pool, ct);
            await tx.CommitAsync(ct);
        }

        int drained = 0;
        foreach (EscrowTransferCertificate cert in pending)
        {
            if (!cellsByName.TryGetValue(cert.TargetCell, out NpgsqlDataSource? targetDb))
            {
                continue;
            }

            EscrowCreditStatus creditStatus = await this.CreditAsync(targetDb, cert, ct);
            if (creditStatus is EscrowCreditStatus.Credited or EscrowCreditStatus.IdempotentReplay)
            {
                await using var conn = await sourceCellDb.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.EscrowAckTransferAsync(tx, cert.TransferId, ct);
                await tx.CommitAsync(ct);
                drained++;
            }
        }

        return drained;
    }

    /// <summary>
    /// Coordinated online resize across all cells: Freeze -> drain in-flight credits (credits stay open during freeze!) ->
    /// validate global budget &amp; protected tenant floor -> retire/add free units &amp; bump policy_revision -> Unfreeze.
    /// Refuses unsafe shrinks cleanly and unfreezes without violating conservation or protected floors.
    /// </summary>
    internal async Task<EscrowResizeOutcome> CoordinatedOnlineResizeAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        int newTotalBudget,
        int newProtectedFloor,
        string targetCellForDelta,
        IReadOnlyList<string> unitsToAdd,
        CancellationToken ct = default)
    {
        SemaphoreSlim gate = ResizeGates.GetOrAdd(pool, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct);
        var frozenCells = new List<(string CellName, NpgsqlDataSource DataSource)>();
        Exception? primaryError = null;
        try
        {
            foreach ((string cellName, NpgsqlDataSource cellDb) in cellsByName.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
            {
                await using var conn = await cellDb.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                (bool acquired, long observedRevision) = await WorkflowKernel.EscrowTryAcquireFreezeAsync(tx, pool, ct);
                await tx.CommitAsync(ct);
                if (!acquired)
                {
                    return new EscrowResizeOutcome(
                        false,
                        observedRevision,
                        $"Pool '{pool}' on cell '{cellName}' is missing or already frozen by another resize.");
                }

                frozenCells.Add((cellName, cellDb));
            }

            foreach (NpgsqlDataSource cellDb in cellsByName.Values)
            {
                await this.DrainOutboxAsync(cellDb, cellsByName, pool, ct);
            }

            var freeByCell = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            var revisionsByCell = new Dictionary<string, long>(StringComparer.Ordinal);
            int totalUnits = 0;
            int totalGranted = 0;
            int protectedGranted = 0;
            long currentRevision = 1;
            string? protectedTenant = null;

            foreach ((string cellName, NpgsqlDataSource cellDb) in cellsByName)
            {
                await using var conn = await cellDb.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                (long rev, string? protTenant, int pendingOutbox, List<string> freeUnits, int granted, int protGr) =
                    await WorkflowKernel.ReadEscrowCellStateAsync(tx, pool, ct);
                await tx.CommitAsync(ct);

                if (pendingOutbox > 0)
                {
                    return new EscrowResizeOutcome(false, rev, "Pending in-transit transfers remain.");
                }

                revisionsByCell[cellName] = rev;
                currentRevision = Math.Max(currentRevision, rev);
                protectedTenant ??= protTenant;
                freeByCell[cellName] = freeUnits;
                totalUnits += freeUnits.Count + granted;
                totalGranted += granted;
                protectedGranted += protGr;
            }

            if (newProtectedFloor < 0 || newTotalBudget < newProtectedFloor)
            {
                return new EscrowResizeOutcome(false, currentRevision, "New budget cannot be smaller than protected tenant floor.");
            }

            if (newTotalBudget < totalGranted)
            {
                return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: active granted capacity exceeds target budget.");
            }

            int nonProtectedGranted = totalGranted - protectedGranted;
            if (nonProtectedGranted > newTotalBudget - newProtectedFloor)
            {
                return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: would violate protected tenant floor given active grants.");
            }

            var retirementsByCell = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            if (newTotalBudget < totalUnits)
            {
                int needToRetire = totalUnits - newTotalBudget;
                foreach ((string cellName, List<string> freeUnits) in freeByCell.OrderBy(k => k.Key, StringComparer.Ordinal))
                {
                    if (needToRetire == 0)
                    {
                        break;
                    }

                    int take = Math.Min(needToRetire, freeUnits.Count);
                    if (take > 0)
                    {
                        retirementsByCell[cellName] = freeUnits.Take(take).ToList();
                        needToRetire -= take;
                    }
                }

                if (needToRetire > 0)
                {
                    return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: insufficient free units available to retire.");
                }
            }

            int expectedAdditions = Math.Max(0, newTotalBudget - totalUnits);
            if (unitsToAdd.Count != expectedAdditions)
            {
                return new EscrowResizeOutcome(false, currentRevision, "Resize requires exact count of new unit IDs.");
            }

            long nextRevision = currentRevision + 1;
            var openedApply = new List<(string CellName, NpgsqlConnection Connection, NpgsqlTransaction Transaction)>(cellsByName.Count);
            try
            {
                foreach ((string cellName, NpgsqlDataSource cellDb) in cellsByName.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
                {
                    IReadOnlyList<string> retire = retirementsByCell.TryGetValue(cellName, out List<string>? list)
                        ? list
                        : Array.Empty<string>();
                    IReadOnlyList<string> add = string.Equals(cellName, targetCellForDelta, StringComparison.Ordinal)
                        ? unitsToAdd
                        : Array.Empty<string>();

                    NpgsqlConnection conn = await cellDb.OpenConnectionAsync(ct);
                    NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct);
                    openedApply.Add((cellName, conn, tx));
                    await WorkflowKernel.EscrowApplyResizeCellAsync(
                        tx,
                        pool,
                        revisionsByCell[cellName],
                        nextRevision,
                        newTotalBudget,
                        newProtectedFloor,
                        retire,
                        add,
                        ct);
                }

                foreach ((string cellName, _, NpgsqlTransaction tx) in openedApply)
                {
                    await tx.CommitAsync(ct);
                    frozenCells.RemoveAll(item => string.Equals(item.CellName, cellName, StringComparison.Ordinal));
                }
            }
            finally
            {
                for (int i = openedApply.Count - 1; i >= 0; i--)
                {
                    await openedApply[i].Transaction.DisposeAsync();
                    await openedApply[i].Connection.DisposeAsync();
                }
            }

            return new EscrowResizeOutcome(true, nextRevision, null);
        }
        catch (Exception ex)
        {
            primaryError = ex;
            throw;
        }
        finally
        {
            var cleanupErrors = new List<Exception>();
            if (frozenCells.Count > 0)
            {
                using var cleanupCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                foreach ((string cellName, NpgsqlDataSource cellDb) in frozenCells)
                {
                    try
                    {
                        await using var conn = await cellDb.OpenConnectionAsync(cleanupCts.Token);
                        await using var tx = await conn.BeginTransactionAsync(cleanupCts.Token);
                        await WorkflowKernel.EscrowSetFreezeAsync(tx, pool, frozen: false, cleanupCts.Token);
                        await tx.CommitAsync(cleanupCts.Token);
                    }
                    catch (Exception cleanupEx)
                    {
                        cleanupErrors.Add(new InvalidOperationException(
                            $"Failed to unfreeze pool '{pool}' on cell '{cellName}'; manual unfreeze recovery may be required.",
                            cleanupEx));
                    }
                }
            }

            gate.Release();
            if (cleanupErrors.Count > 0)
            {
                if (primaryError is not null)
                {
                    throw new AggregateException(
                        $"Resize of pool '{pool}' failed and one or more frozen cells could not be unfrozen.",
                        [primaryError, .. cleanupErrors]);
                }

                throw new AggregateException(
                    $"Resize of pool '{pool}' completed with unfreeze cleanup failures.",
                    cleanupErrors);
            }
        }
    }

    internal static async Task<EscrowConservationSnapshot> AuditConservationAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        IReadOnlyCollection<string> allExpectedUnitIds,
        CancellationToken ct = default)
    {
        var ownedLocations = new Dictionary<string, int>(StringComparer.Ordinal);
        var inTransitLocations = new Dictionary<string, int>(StringComparer.Ordinal);
        var receiptsByTransfer = new HashSet<Guid>();
        var outboxRows = new List<(Guid TransferId, string UnitId, bool Acked)>();
        int ownedFree = 0;
        int ownedGranted = 0;
        int budget = 0;
        int protectedFloor = 0;
        int protectedGranted = 0;

        foreach (NpgsqlDataSource cellDb in cellsByName.Values)
        {
            await using var conn = await cellDb.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            (int cellBudget, int cellProtFloor, string? protTenant, List<(string UnitId, short State, string? Tenant)> units, List<(Guid TransferId, string UnitId, bool Acked)> outbox, List<Guid> receipts) =
                await WorkflowKernel.ReadEscrowAuditDataAsync(tx, pool, ct);
            await tx.CommitAsync(ct);

            budget = cellBudget;
            protectedFloor = cellProtFloor;
            foreach ((string unitId, short state, string? tenant) in units)
            {
                if (state is 0 or 1)
                {
                    ownedLocations[unitId] = ownedLocations.GetValueOrDefault(unitId) + 1;
                    if (state == 0)
                    {
                        ownedFree++;
                    }
                    else
                    {
                        ownedGranted++;
                        if (protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
                        {
                            protectedGranted++;
                        }
                    }
                }
            }

            outboxRows.AddRange(outbox);
            foreach (Guid r in receipts)
            {
                receiptsByTransfer.Add(r);
            }
        }

        int inTransit = 0;
        foreach ((Guid transferId, string unitId, _) in outboxRows)
        {
            if (!receiptsByTransfer.Contains(transferId))
            {
                inTransitLocations[unitId] = inTransitLocations.GetValueOrDefault(unitId) + 1;
                inTransit++;
            }
        }

        int conservationViolations = 0;
        foreach (string unitId in allExpectedUnitIds)
        {
            int owned = ownedLocations.GetValueOrDefault(unitId);
            int transit = inTransitLocations.GetValueOrDefault(unitId);
            if (owned + transit != 1)
            {
                conservationViolations++;
            }
        }

        int budgetViolations = ownedGranted > budget ? 1 : 0;
        int nonProtectedGranted = ownedGranted - protectedGranted;
        int protectedFloorViolations = nonProtectedGranted > budget - protectedFloor ? 1 : 0;

        return new EscrowConservationSnapshot(
            allExpectedUnitIds.Count,
            ownedFree,
            ownedGranted,
            inTransit,
            budgetViolations,
            protectedFloorViolations,
            conservationViolations);
    }
}

internal abstract partial class WorkflowKernel
{
    internal static async Task LockEscrowTransferKeyAsync(
        NpgsqlTransaction tx,
        Guid transferId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 709481203))",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(transferId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task EscrowSeedPoolAsync(
        NpgsqlTransaction tx,
        string pool,
        int totalBudget,
        string? protectedTenant,
        int protectedFloor,
        IReadOnlyList<string> localUnits,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await using (var pol = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.capacity_policy (pool, policy_revision, total_budget, protected_tenant, protected_floor, frozen)
            VALUES ($1, 1, $2, $3, $4, false)
            ON CONFLICT (pool) DO UPDATE
                SET total_budget = EXCLUDED.total_budget,
                    protected_tenant = EXCLUDED.protected_tenant,
                    protected_floor = EXCLUDED.protected_floor,
                    frozen = false,
                    updated_at = clock_timestamp()
            """,
            conn,
            tx))
        {
            pol.Parameters.AddWithValue(pool);
            pol.Parameters.AddWithValue(totalBudget);
            pol.Parameters.AddWithValue((object?)protectedTenant ?? DBNull.Value);
            pol.Parameters.AddWithValue(protectedFloor);
            await pol.ExecuteNonQueryAsync(ct);
        }

        foreach (string unitId in localUnits)
        {
            await using var ins = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.capacity_unit (pool, unit_id, state, tenant, holder_id)
                VALUES ($1, $2, 0, NULL, NULL)
                ON CONFLICT (pool, unit_id) DO NOTHING
                """,
                conn,
                tx);
            ins.Parameters.AddWithValue(pool);
            ins.Parameters.AddWithValue(unitId);
            await ins.ExecuteNonQueryAsync(ct);
        }
    }

    internal static async Task<IReadOnlyList<string>> EscrowGrantLocalAsync(
        NpgsqlTransaction tx,
        string pool,
        string tenant,
        Guid holderId,
        int count,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_unit_id FROM bifrost_allocation.escrow_grant_local($1, $2, $3, $4)",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(holderId);
        cmd.Parameters.AddWithValue(count);

        var granted = new List<string>(count);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            granted.Add(reader.GetString(0));
        }

        return granted;
    }

    internal static async Task<int> EscrowReleaseLocalAsync(
        NpgsqlTransaction tx,
        string pool,
        Guid holderId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_unit
            SET state = 0, tenant = NULL, holder_id = NULL, updated_at = clock_timestamp()
            WHERE pool = $1 AND holder_id = $2 AND state = 1
            """,
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(holderId);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<long> ReadEscrowPolicyRevisionAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT policy_revision FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR SHARE",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);
        object? scalar = await cmd.ExecuteScalarAsync(ct);
        return scalar is long rev ? rev : 1L;
    }

    internal static async Task<(EscrowDebitStatus Status, long PolicyRevision)> EscrowDebitTransferAsync(
        NpgsqlTransaction tx,
        string pool,
        Guid transferId,
        string sourceCell,
        string targetCell,
        string unitId,
        byte[] authMac,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_status, o_policy_revision FROM bifrost_allocation.escrow_debit_transfer($1, $2, $3, $4, $5, $6)",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(transferId);
        cmd.Parameters.AddWithValue(sourceCell);
        cmd.Parameters.AddWithValue(targetCell);
        cmd.Parameters.AddWithValue(unitId);
        cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = authMac });

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return ((EscrowDebitStatus)reader.GetInt16(0), reader.GetInt64(1));
    }

    internal static async Task<EscrowCreditStatus> EscrowCreditTransferAsync(
        NpgsqlTransaction tx,
        EscrowTransferCertificate cert,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT bifrost_allocation.escrow_credit_transfer($1, $2, $3, $4, $5, $6, $7)",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(cert.Pool);
        cmd.Parameters.AddWithValue(cert.TransferId);
        cmd.Parameters.AddWithValue(cert.SourceCell);
        cmd.Parameters.AddWithValue(cert.TargetCell);
        cmd.Parameters.AddWithValue(cert.UnitId);
        cmd.Parameters.AddWithValue(cert.PolicyRevision);
        cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = cert.AuthMac });

        object? scalar = await cmd.ExecuteScalarAsync(ct);
        return (EscrowCreditStatus)Convert.ToInt16(scalar, System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task EscrowAckTransferAsync(
        NpgsqlTransaction tx,
        Guid transferId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_allocation.capacity_transfer_outbox SET acked_at = COALESCE(acked_at, clock_timestamp()) WHERE transfer_id = $1",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(transferId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<IReadOnlyList<EscrowTransferCertificate>> ReadPendingEscrowOutboxAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT transfer_id, pool, unit_id, source_cell, target_cell, policy_revision, auth_mac
            FROM bifrost_allocation.capacity_transfer_outbox
            WHERE pool = $1 AND acked_at IS NULL
            ORDER BY created_at ASC
            """,
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);

        var rows = new List<EscrowTransferCertificate>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new EscrowTransferCertificate(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                await reader.GetFieldValueAsync<byte[]>(6, ct)));
        }

        return rows;
    }

    internal static async Task<IReadOnlyList<EscrowTransferCertificate>> ReadAllPendingEscrowOutboxAsync(
        NpgsqlTransaction tx,
        int limit,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT transfer_id, pool, unit_id, source_cell, target_cell, policy_revision, auth_mac
            FROM bifrost_allocation.capacity_transfer_outbox
            WHERE acked_at IS NULL
            ORDER BY created_at ASC
            LIMIT $1
            """,
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(Math.Max(1, limit));

        var rows = new List<EscrowTransferCertificate>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new EscrowTransferCertificate(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                await reader.GetFieldValueAsync<byte[]>(6, ct)));
        }

        return rows;
    }

    internal static async Task<(bool Acquired, long PolicyRevision)> EscrowTryAcquireFreezeAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await using (var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_policy
            SET frozen = true, updated_at = clock_timestamp()
            WHERE pool = $1 AND NOT frozen
            RETURNING policy_revision
            """,
            conn,
            tx))
        {
            cmd.Parameters.AddWithValue(pool);
            object? scalar = await cmd.ExecuteScalarAsync(ct);
            if (scalar is long acquiredRev)
            {
                return (true, acquiredRev);
            }
        }

        await using var read = new NpgsqlCommand(
            "SELECT policy_revision FROM bifrost_allocation.capacity_policy WHERE pool = $1",
            conn,
            tx);
        read.Parameters.AddWithValue(pool);
        object? existing = await read.ExecuteScalarAsync(ct);
        return (false, existing is long rev ? rev : 0L);
    }

    internal static async Task EscrowSetFreezeAsync(
        NpgsqlTransaction tx,
        string pool,
        bool frozen,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_allocation.capacity_policy SET frozen = $2, updated_at = clock_timestamp() WHERE pool = $1",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(frozen);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<(long Rev, string? ProtTenant, int PendingOutbox, List<string> FreeUnits, int Granted, int ProtGranted)> ReadEscrowCellStateAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        long rev = 1;
        string? protTenant = null;
        await using (var pcmd = new NpgsqlCommand(
            "SELECT policy_revision, protected_tenant FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR UPDATE",
            conn,
            tx))
        {
            pcmd.Parameters.AddWithValue(pool);
            await using var r = await pcmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                rev = r.GetInt64(0);
                protTenant = await r.IsDBNullAsync(1, ct) ? null : r.GetString(1);
            }
        }

        int pendingOutbox;
        await using (var ocmd = new NpgsqlCommand(
            "SELECT count(*)::integer FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = $1 AND acked_at IS NULL",
            conn,
            tx))
        {
            ocmd.Parameters.AddWithValue(pool);
            pendingOutbox = Convert.ToInt32(await ocmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        var freeUnits = new List<string>();
        int granted = 0;
        int protGranted = 0;
        await using (var ucmd = new NpgsqlCommand(
            "SELECT unit_id, state, tenant FROM bifrost_allocation.capacity_unit WHERE pool = $1 ORDER BY unit_id ASC",
            conn,
            tx))
        {
            ucmd.Parameters.AddWithValue(pool);
            await using var r = await ucmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                string uid = r.GetString(0);
                short state = r.GetInt16(1);
                string? tenant = await r.IsDBNullAsync(2, ct) ? null : r.GetString(2);
                if (state == 0)
                {
                    freeUnits.Add(uid);
                }
                else if (state == 1)
                {
                    granted++;
                    if (protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
                    {
                        protGranted++;
                    }
                }
            }
        }

        return (rev, protTenant, pendingOutbox, freeUnits, granted, protGranted);
    }

    internal static async Task EscrowApplyResizeCellAsync(
        NpgsqlTransaction tx,
        string pool,
        long expectedRevision,
        long nextRevision,
        int newTotalBudget,
        int newProtectedFloor,
        IReadOnlyList<string> retireUnits,
        IReadOnlyList<string> addUnits,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await using (var upd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_policy
            SET policy_revision = $2,
                total_budget = $3,
                protected_floor = $4,
                frozen = false,
                updated_at = clock_timestamp()
            WHERE pool = $1 AND policy_revision = $5 AND frozen
            """,
            conn,
            tx))
        {
            upd.Parameters.AddWithValue(pool);
            upd.Parameters.AddWithValue(nextRevision);
            upd.Parameters.AddWithValue(newTotalBudget);
            upd.Parameters.AddWithValue(newProtectedFloor);
            upd.Parameters.AddWithValue(expectedRevision);
            if (await upd.ExecuteNonQueryAsync(ct) != 1)
            {
                throw new InvalidOperationException(
                    $"Stale capacity snapshot or lost freeze for pool '{pool}' (expected revision {expectedRevision}).");
            }
        }

        foreach (string uid in retireUnits)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.capacity_unit WHERE pool = $1 AND unit_id = $2 AND state = 0",
                conn,
                tx);
            del.Parameters.AddWithValue(pool);
            del.Parameters.AddWithValue(uid);
            int affected = await del.ExecuteNonQueryAsync(ct);
            if (affected != 1)
            {
                throw new InvalidOperationException($"Refusing to retire non-free escrow unit '{uid}'.");
            }
        }

        foreach (string uid in addUnits)
        {
            await using var ins = new NpgsqlCommand(
                "INSERT INTO bifrost_allocation.capacity_unit (pool, unit_id, state) VALUES ($1, $2, 0)",
                conn,
                tx);
            ins.Parameters.AddWithValue(pool);
            ins.Parameters.AddWithValue(uid);
            await ins.ExecuteNonQueryAsync(ct);
        }
    }

    internal static async Task<(int Budget, int ProtFloor, string? ProtTenant, List<(string UnitId, short State, string? Tenant)> Units, List<(Guid TransferId, string UnitId, bool Acked)> Outbox, List<Guid> Receipts)> ReadEscrowAuditDataAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        int budget = 0;
        int protFloor = 0;
        string? protTenant = null;
        await using (var pcmd = new NpgsqlCommand(
            "SELECT total_budget, protected_floor, protected_tenant FROM bifrost_allocation.capacity_policy WHERE pool = $1",
            conn,
            tx))
        {
            pcmd.Parameters.AddWithValue(pool);
            await using var r = await pcmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                budget = r.GetInt32(0);
                protFloor = r.GetInt32(1);
                protTenant = await r.IsDBNullAsync(2, ct) ? null : r.GetString(2);
            }
        }

        var units = new List<(string, short, string?)>();
        await using (var ucmd = new NpgsqlCommand(
            "SELECT unit_id, state, tenant FROM bifrost_allocation.capacity_unit WHERE pool = $1",
            conn,
            tx))
        {
            ucmd.Parameters.AddWithValue(pool);
            await using var r = await ucmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                units.Add((r.GetString(0), r.GetInt16(1), await r.IsDBNullAsync(2, ct) ? null : r.GetString(2)));
            }
        }

        var outbox = new List<(Guid, string, bool)>();
        await using (var ocmd = new NpgsqlCommand(
            "SELECT transfer_id, unit_id, acked_at IS NOT NULL FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = $1",
            conn,
            tx))
        {
            ocmd.Parameters.AddWithValue(pool);
            await using var r = await ocmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                outbox.Add((r.GetGuid(0), r.GetString(1), r.GetBoolean(2)));
            }
        }

        var receipts = new List<Guid>();
        await using (var rcmd = new NpgsqlCommand(
            "SELECT transfer_id FROM bifrost_allocation.capacity_transfer_receipt WHERE pool = $1",
            conn,
            tx))
        {
            rcmd.Parameters.AddWithValue(pool);
            await using var r = await rcmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                receipts.Add(r.GetGuid(0));
            }
        }

        return (budget, protFloor, protTenant, units, outbox, receipts);
    }

    internal static async Task<EscrowTransferCertificate?> ReadEscrowOutboxByTransferIdAsync(
        NpgsqlTransaction tx,
        Guid transferId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT transfer_id, pool, unit_id, source_cell, target_cell, policy_revision, auth_mac
            FROM bifrost_allocation.capacity_transfer_outbox
            WHERE transfer_id = $1
            """,
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(transferId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            return new EscrowTransferCertificate(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                await reader.GetFieldValueAsync<byte[]>(6, ct));
        }

        return null;
    }

    internal static async Task<(bool Found, bool Frozen, long Rev, int ProtFloor, string? ProtTenant, List<string> FreeUnits, int ProtGranted)> ReadEscrowLendingCandidateAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        bool found = false;
        bool frozen = false;
        long rev = 0;
        int protFloor = 0;
        string? protTenant = null;
        await using (var pcmd = new NpgsqlCommand(
            """
            SELECT frozen, policy_revision, protected_floor, protected_tenant
            FROM bifrost_allocation.capacity_policy
            WHERE pool = $1
            FOR UPDATE
            """,
            conn,
            tx))
        {
            pcmd.Parameters.AddWithValue(pool);
            await using var r = await pcmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                found = true;
                frozen = r.GetBoolean(0);
                rev = r.GetInt64(1);
                protFloor = r.GetInt32(2);
                protTenant = await r.IsDBNullAsync(3, ct) ? null : r.GetString(3);
            }
        }

        if (!found || frozen)
        {
            return (found, frozen, rev, protFloor, protTenant, [], 0);
        }

        var freeUnits = new List<string>();
        int protGranted = 0;
        await using (var ucmd = new NpgsqlCommand(
            """
            SELECT unit_id, state, tenant
            FROM bifrost_allocation.capacity_unit
            WHERE pool = $1
            ORDER BY unit_id ASC
            FOR UPDATE
            """,
            conn,
            tx))
        {
            ucmd.Parameters.AddWithValue(pool);
            await using var r = await ucmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                string uid = r.GetString(0);
                short state = r.GetInt16(1);
                string? tenant = await r.IsDBNullAsync(2, ct) ? null : r.GetString(2);
                if (state == 0)
                {
                    freeUnits.Add(uid);
                }
                else if (state == 1 && protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
                {
                    protGranted++;
                }
            }
        }

        return (true, false, rev, protFloor, protTenant, freeUnits, protGranted);
    }

    internal static async Task<IReadOnlyList<string>> ReadSaturatedEscrowPoolsAsync(
        NpgsqlTransaction tx,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        bool hasWorkflowQueue;
        await using (var probe = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_queue') IS NOT NULL",
            conn,
            tx))
        {
            hasWorkflowQueue = await probe.ExecuteScalarAsync(ct) is true;
        }

        string sql = hasWorkflowQueue
            ? """
              SELECT cp.pool
              FROM bifrost_allocation.capacity_policy AS cp
              WHERE NOT cp.frozen
                AND NOT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.capacity_unit AS cu
                    WHERE cu.pool = cp.pool AND cu.state = 0)
                AND (
                    EXISTS (
                        SELECT 1
                        FROM bifrost_allocation.workflow_pending AS wp
                        WHERE wp.pool = cp.pool)
                    OR EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_queue AS wq
                        WHERE wq.pool = cp.pool))
              ORDER BY cp.pool ASC
              """
            : """
              SELECT cp.pool
              FROM bifrost_allocation.capacity_policy AS cp
              WHERE NOT cp.frozen
                AND NOT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.capacity_unit AS cu
                    WHERE cu.pool = cp.pool AND cu.state = 0)
                AND EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.workflow_pending AS wp
                    WHERE wp.pool = cp.pool)
              ORDER BY cp.pool ASC
              """;

        var pools = new List<string>();
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            pools.Add(reader.GetString(0));
        }

        return pools;
    }
}
