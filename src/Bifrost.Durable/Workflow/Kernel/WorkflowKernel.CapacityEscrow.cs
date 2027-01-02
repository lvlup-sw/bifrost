// =============================================================================
// <copyright file="WorkflowKernel.CapacityEscrow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;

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
    private static readonly KeyedAsyncMutex<string> ResizeGates =
        ProcessLifetime.Own(new KeyedAsyncMutex<string>(StringComparer.Ordinal)).Value;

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
        var sb = new StringBuilder(128);
        sb.Append("cert|").Append(transferId.ToString("N")).Append('|');
        AppendLengthPrefixed(sb, pool);
        AppendLengthPrefixed(sb, unitId);
        AppendLengthPrefixed(sb, sourceCell);
        AppendLengthPrefixed(sb, targetCell);
        sb.Append(policyRevision);
        return this.ComputeHmacUtf8(sb.ToString());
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
        var sb = new StringBuilder(96);
        sb.Append("borrow|").Append(transferId.ToString("N")).Append('|');
        AppendLengthPrefixed(sb, pool);
        AppendLengthPrefixed(sb, requestingCell);
        return this.ComputeHmacUtf8(sb.ToString());
    }

    internal bool VerifyBorrowRequest(Guid transferId, string pool, string requestingCell, byte[] authMac)
    {
        byte[] expected = this.SignBorrowRequest(transferId, pool, requestingCell);
        return CryptographicOperations.FixedTimeEquals(expected, authMac);
    }

    internal byte[] SignCrossDomainReply(CrossDomainReplyEnvelope reply)
    {
        ArgumentNullException.ThrowIfNull(reply);
        var sb = new StringBuilder(256);
        sb.Append("xd-reply|")
            .Append(reply.InvocationId.ToString("N")).Append('|')
            .Append(reply.SourceRunId.ToString("N")).Append('|')
            .Append(reply.SourceVisitId.ToString("N")).Append('|');
        AppendLengthPrefixed(sb, reply.SourceDomain);
        AppendLengthPrefixed(sb, reply.TargetDomain);
        AppendLengthPrefixed(sb, reply.ContractDigest);
        sb.Append(Convert.ToHexStringLower(reply.ReplyFingerprint));
        return this.ComputeHmacUtf8(sb.ToString());
    }

    internal bool VerifyCrossDomainReply(CrossDomainReplyEnvelope reply, byte[] authMac)
    {
        ArgumentNullException.ThrowIfNull(reply);
        ArgumentNullException.ThrowIfNull(authMac);
        byte[] expected = this.SignCrossDomainReply(reply);
        return CryptographicOperations.FixedTimeEquals(expected, authMac);
    }

    internal byte[] SignCrossDomainInvocation(
        Guid invocationId,
        string sourceDomain,
        string targetDomain,
        Guid sourceRunId,
        Guid sourceVisitId,
        long sourceEpoch,
        string contractDigest,
        ReadOnlySpan<byte> requestFingerprint)
    {
        var sb = new StringBuilder(256);
        sb.Append("xdom-invoke-v1|")
            .Append(invocationId.ToString("N")).Append('|');
        AppendLengthPrefixed(sb, sourceDomain);
        AppendLengthPrefixed(sb, targetDomain);
        sb.Append(sourceRunId.ToString("N")).Append('|')
            .Append(sourceVisitId.ToString("N")).Append('|')
            .Append(sourceEpoch).Append('|');
        AppendLengthPrefixed(sb, contractDigest);
        sb.Append(Convert.ToHexStringLower(requestFingerprint));
        return this.ComputeHmacUtf8(sb.ToString());
    }

    internal bool VerifyCrossDomainInvocation(
        Guid invocationId,
        string sourceDomain,
        string targetDomain,
        Guid sourceRunId,
        Guid sourceVisitId,
        long sourceEpoch,
        string contractDigest,
        ReadOnlySpan<byte> requestFingerprint,
        ReadOnlySpan<byte> authMac)
    {
        byte[] expected = this.SignCrossDomainInvocation(
            invocationId,
            sourceDomain,
            targetDomain,
            sourceRunId,
            sourceVisitId,
            sourceEpoch,
            contractDigest,
            requestFingerprint);
        return CryptographicOperations.FixedTimeEquals(expected, authMac);
    }

    private static void AppendLengthPrefixed(StringBuilder builder, string value)
    {
        builder.Append(Encoding.UTF8.GetByteCount(value))
            .Append(':')
            .Append(value)
            .Append('|');
    }

    private byte[] ComputeHmacUtf8(ReadOnlySpan<char> text)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(text.Length);
        Span<byte> scratch = stackalloc byte[512];
        using var buffer = ValueByteBuffer.Acquire(scratch, maxBytes);
        int written = Encoding.UTF8.GetBytes(text, buffer.RawSpan);
        return HMACSHA256.HashData(this.authKey, buffer.RawSpan.Slice(0, written));
    }

    internal async Task<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> TryDebitSpareUnitForPeerAsync(
        NpgsqlDataSource sourceCellDb,
        string pool,
        Guid transferId,
        string sourceCell,
        string targetCell,
        int localReserveFloor = 0,
        CancellationToken ct = default)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(sourceCellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        await WorkflowKernel.LockEscrowTransferKeyAsync(tx, transferId, ct);
        var reply = await this.DebitLockedAsync(tx, pool, transferId, sourceCell, targetCell, localReserveFloor, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return reply;
    }

    /// <summary>Plans and writes one debit after its owner has locked the transfer identity.</summary>
    internal async Task<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> DebitLockedAsync(
        NpgsqlTransaction tx, string pool, Guid transferId, string sourceCell, string targetCell,
        int localReserveFloor, CancellationToken ct)
    {
        EscrowTransferCertificate? existing = await WorkflowKernel.ReadEscrowOutboxByTransferIdAsync(tx, transferId, ct);
        if (existing is not null)
        {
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
            return (EscrowDebitStatus.Unavailable, null);
        }

        if (frozen)
        {
            return (EscrowDebitStatus.Frozen, null);
        }

        int remainingFree = freeUnits.Count - 1;
        if (remainingFree < Math.Max(0, localReserveFloor) || remainingFree + protGranted < protFloor)
        {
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(sourceCellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        await WorkflowKernel.LockEscrowTransferKeyAsync(tx, transferId, ct);
        EscrowTransferCertificate? existing = await WorkflowKernel.ReadEscrowOutboxByTransferIdAsync(tx, transferId, ct);
        if (existing is not null)
        {
            await FencedCommit.CommitOnceAsync(tx, ct);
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

        await FencedCommit.CommitOnceAsync(tx, ct);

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
        if (!this.TryAuthorizeCertificate(certificate, out var authorized))
        {
            return EscrowCreditStatus.Conflict;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(targetCellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        EscrowCreditStatus status = await WorkflowKernel.EscrowCreditTransferAsync(tx, authorized, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return status;
    }

    internal bool TryAuthorizeCertificate(
        EscrowTransferCertificate certificate,
        out AuthorizedEscrowCertificate authorized)
    {
        if (this.VerifyCertificate(certificate))
        {
            authorized = new AuthorizedEscrowCertificate(certificate);
            return true;
        }

        authorized = default;
        return false;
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
        IReadOnlyList<EscrowTransferCertificate> pending = await ReadPendingOutboxFromSourceAsync(sourceCellDb, pool, ct);

        int drained = 0;
        foreach (EscrowTransferCertificate cert in pending)
        {
            if (!cellsByName.TryGetValue(cert.TargetCell, out NpgsqlDataSource? targetDb))
            {
                continue;
            }

            EscrowCreditStatus creditStatus = await this.CreditAsync(targetDb, cert, ct);
            if (creditStatus is not (EscrowCreditStatus.Credited or EscrowCreditStatus.IdempotentReplay))
            {
                continue;
            }

            await AckTransferOnSourceAsync(sourceCellDb, cert.TransferId, ct);
            drained++;
        }

        return drained;
    }

    private static async Task<IReadOnlyList<EscrowTransferCertificate>> ReadPendingOutboxFromSourceAsync(
        NpgsqlDataSource sourceCellDb,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(sourceCellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        IReadOnlyList<EscrowTransferCertificate> pending = await WorkflowKernel.ReadPendingEscrowOutboxAsync(tx, pool, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return pending;
    }

    private static async Task AckTransferOnSourceAsync(
        NpgsqlDataSource sourceCellDb,
        Guid transferId,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(sourceCellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        await WorkflowKernel.EscrowAckTransferAsync(tx, transferId, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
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
        if (cellsByName.Count == 0)
        {
            return new EscrowResizeOutcome(false, 0, "At least one cell is required for online resize.");
        }

        using var resizeLease = await ResizeGates.AcquireAsync(pool, ct);
        var orderedCells = cellsByName.OrderBy(static kv => kv.Key, StringComparer.Ordinal).ToList();
        await using var cleanupScope = new ResizeFreezeCleanupScope(orderedCells, pool);
        try
        {
            return await this.ExecuteCoordinatedResizeCoreAsync(
                cellsByName,
                orderedCells,
                cleanupScope,
                pool,
                newTotalBudget,
                newProtectedFloor,
                targetCellForDelta,
                unitsToAdd,
                ct);
        }
        catch (Exception ex)
        {
            cleanupScope.RecordPrimaryError(ex);
            throw;
        }
    }

    private async Task<EscrowResizeOutcome> ExecuteCoordinatedResizeCoreAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        List<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        ResizeFreezeCleanupScope cleanupScope,
        string pool,
        int newTotalBudget,
        int newProtectedFloor,
        string targetCellForDelta,
        IReadOnlyList<string> unitsToAdd,
        CancellationToken ct)
    {
        EscrowRecoveredDecision? recovered = await RollForwardDecidedResizeCoreAsync(orderedCells, pool, ct);
        if (recovered is not null
            && recovered.Decision.NewTotalBudget == newTotalBudget
            && recovered.Decision.NewProtectedFloor == newProtectedFloor
            && unitsToAdd.SequenceEqual(recovered.AddedUnits, StringComparer.Ordinal))
        {
            return new EscrowResizeOutcome(true, recovered.Decision.TargetRevision, null);
        }

        EscrowResizeOutcome? freezeRefusal = await TryFreezeAllCellsForResizeAsync(orderedCells, cleanupScope, pool, ct);
        if (freezeRefusal is not null)
        {
            return freezeRefusal;
        }

        foreach ((_, NpgsqlDataSource cellDb) in orderedCells)
        {
            await this.DrainOutboxAsync(cellDb, cellsByName, pool, ct);
        }

        var (inspectionRefusal, inspection) = await InspectFrozenCellsForResizeAsync(orderedCells, pool, ct);
        if (inspectionRefusal is not null)
        {
            return inspectionRefusal;
        }

        EscrowResizeOutcome? planRefusal = ValidateResizePlan(
            cellsByName,
            pool,
            newTotalBudget,
            newProtectedFloor,
            targetCellForDelta,
            unitsToAdd,
            inspection,
            out var retirementsByCell);
        if (planRefusal is not null)
        {
            return planRefusal;
        }

        long nextRevision = inspection.CurrentRevision + 1;
        await StageResizeDecisionsAcrossCellsAsync(
            orderedCells,
            pool,
            nextRevision,
            newTotalBudget,
            newProtectedFloor,
            targetCellForDelta,
            unitsToAdd,
            retirementsByCell,
            ct);

        cleanupScope.MarkResizeDecided();
        await ApplyAndUnfreezeDecidedResizeAsync(orderedCells, pool, nextRevision, ct);
        cleanupScope.ClearFrozenCells();
        return new EscrowResizeOutcome(true, nextRevision, null);
    }

    private static async Task<EscrowResizeOutcome?> TryFreezeAllCellsForResizeAsync(
        List<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        ResizeFreezeCleanupScope cleanupScope,
        string pool,
        CancellationToken ct)
    {
        foreach ((string cellName, NpgsqlDataSource cellDb) in orderedCells)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            (bool acquired, long observedRevision) = await WorkflowKernel.EscrowTryAcquireFreezeAsync(tx, pool, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (!acquired)
            {
                return new EscrowResizeOutcome(
                    false,
                    observedRevision,
                    $"Pool '{pool}' on cell '{cellName}' is missing or already frozen by another resize.");
            }

            cleanupScope.AddFrozenCell(cellName, cellDb);
        }

        return null;
    }

    private static async Task<(EscrowResizeOutcome? Refusal, FrozenClusterInspection Inspection)> InspectFrozenCellsForResizeAsync(
        List<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool,
        CancellationToken ct)
    {
        var freeByCell = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        var distinctRevisions = new HashSet<long>();
        var existingUnits = new HashSet<string>(StringComparer.Ordinal);
        int totalUnits = 0;
        int totalGranted = 0;
        int protectedGranted = 0;
        long currentRevision = 1;

        foreach ((string cellName, NpgsqlDataSource cellDb) in orderedCells)
        {
            var (rev, pendingOutbox, freeUnits, allUnits, granted, protGr) = await ReadSingleFrozenCellStateAsync(cellDb, pool, ct);
            if (pendingOutbox > 0)
            {
                return (new EscrowResizeOutcome(false, rev, "Pending in-transit transfers remain."), default);
            }

            distinctRevisions.Add(rev);
            currentRevision = Math.Max(currentRevision, rev);
            freeByCell[cellName] = freeUnits;
            existingUnits.UnionWith(allUnits);
            totalUnits += freeUnits.Count + granted;
            totalGranted += granted;
            protectedGranted += protGr;
        }

        var inspection = new FrozenClusterInspection(
            freeByCell,
            existingUnits,
            distinctRevisions.Count,
            totalUnits,
            totalGranted,
            protectedGranted,
            currentRevision);
        return (null, inspection);
    }

    private static async Task<(long Rev, int PendingOutbox, List<string> FreeUnits, List<string> AllUnits, int Granted, int ProtGranted)> ReadSingleFrozenCellStateAsync(
        NpgsqlDataSource cellDb,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        (long rev, _, int pendingOutbox, List<string> freeUnits, List<string> allUnits, int granted, int protGr) =
            await WorkflowKernel.ReadEscrowCellStateAsync(tx, pool, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return (rev, pendingOutbox, freeUnits, allUnits, granted, protGr);
    }

    private static EscrowResizeOutcome? ValidateResizePlan(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        int newTotalBudget,
        int newProtectedFloor,
        string targetCellForDelta,
        IReadOnlyList<string> unitsToAdd,
        FrozenClusterInspection inspection,
        out Dictionary<string, List<string>> retirementsByCell)
    {
        retirementsByCell = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        long currentRevision = inspection.CurrentRevision;

        if (inspection.DistinctRevisionCount > 1)
        {
            return new EscrowResizeOutcome(false, currentRevision, "Cells hold mismatched policy revisions; recover pending resize first.");
        }

        if (newProtectedFloor < 0 || newTotalBudget < newProtectedFloor)
        {
            return new EscrowResizeOutcome(false, currentRevision, "New budget cannot be smaller than protected tenant floor.");
        }

        if (newTotalBudget < inspection.TotalGranted)
        {
            return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: active granted capacity exceeds target budget.");
        }

        int nonProtectedGranted = inspection.TotalGranted - inspection.ProtectedGranted;
        if (nonProtectedGranted > newTotalBudget - newProtectedFloor)
        {
            return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: would violate protected tenant floor given active grants.");
        }

        if (newTotalBudget < inspection.TotalUnits
            && !TryPlanUnitRetirements(inspection.FreeByCell, inspection.TotalUnits - newTotalBudget, retirementsByCell))
        {
            return new EscrowResizeOutcome(false, currentRevision, "Unsafe shrink: insufficient free units available to retire.");
        }

        return ValidateResizeAdditions(
            cellsByName,
            pool,
            newTotalBudget,
            targetCellForDelta,
            unitsToAdd,
            inspection.TotalUnits,
            currentRevision,
            inspection.ExistingUnits);
    }

    private static bool TryPlanUnitRetirements(
        Dictionary<string, List<string>> freeByCell,
        int needToRetire,
        Dictionary<string, List<string>> retirementsByCell)
    {
        var orderedNames = new List<string>(freeByCell.Keys);
        orderedNames.Sort(StringComparer.Ordinal);
        foreach (string cellName in orderedNames)
        {
            if (needToRetire == 0)
            {
                break;
            }

            List<string> freeUnits = freeByCell[cellName];
            int take = Math.Min(needToRetire, freeUnits.Count);
            if (take <= 0)
            {
                continue;
            }

            retirementsByCell[cellName] = freeUnits.GetRange(0, take);
            needToRetire -= take;
        }

        return needToRetire == 0;
    }

    private static EscrowResizeOutcome? ValidateResizeAdditions(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        int newTotalBudget,
        string targetCellForDelta,
        IReadOnlyList<string> unitsToAdd,
        int totalUnits,
        long currentRevision,
        HashSet<string> existingUnits)
    {
        int expectedAdditions = Math.Max(0, newTotalBudget - totalUnits);
        if (unitsToAdd.Count != expectedAdditions)
        {
            return new EscrowResizeOutcome(false, currentRevision, "Resize requires exact count of new unit IDs.");
        }

        if (unitsToAdd.Count > 0 && (string.IsNullOrEmpty(targetCellForDelta) || !cellsByName.ContainsKey(targetCellForDelta)))
        {
            return new EscrowResizeOutcome(
                false,
                currentRevision,
                $"Target cell '{targetCellForDelta}' does not exist in pool '{pool}' for unit additions.");
        }

        var seenAdditions = new HashSet<string>(StringComparer.Ordinal);
        foreach (string uid in unitsToAdd)
        {
            if (string.IsNullOrWhiteSpace(uid))
            {
                return new EscrowResizeOutcome(false, currentRevision, "Added unit IDs must be non-empty.");
            }

            if (!seenAdditions.Add(uid))
            {
                return new EscrowResizeOutcome(false, currentRevision, $"Duplicate unit ID '{uid}' in resize additions.");
            }

            if (existingUnits.Contains(uid))
            {
                return new EscrowResizeOutcome(false, currentRevision, $"Unit ID '{uid}' already exists in pool '{pool}'.");
            }
        }

        return null;
    }

    private static async Task StageResizeDecisionsAcrossCellsAsync(
        List<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool,
        long nextRevision,
        int newTotalBudget,
        int newProtectedFloor,
        string targetCellForDelta,
        IReadOnlyList<string> unitsToAdd,
        Dictionary<string, List<string>> retirementsByCell,
        CancellationToken ct)
    {
        string[] globalAdditions = [.. unitsToAdd];
        for (int index = orderedCells.Count - 1; index >= 0; index--)
        {
            (string cellName, NpgsqlDataSource cellDb) = orderedCells[index];
            string[] retire = retirementsByCell.TryGetValue(cellName, out List<string>? list)
                ? [.. list]
                : [];
            string[] add = string.Equals(cellName, targetCellForDelta, StringComparison.Ordinal)
                ? globalAdditions
                : [];
            var decision = new WorkflowKernel.EscrowResizeDecisionRow(
                nextRevision,
                newTotalBudget,
                newProtectedFloor,
                retire,
                add,
                index == 0 ? globalAdditions : []);
            await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            await WorkflowKernel.EscrowUpsertResizeDecisionAsync(tx, pool, decision, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }
    }

    private readonly record struct FrozenClusterInspection(
        Dictionary<string, List<string>> FreeByCell,
        HashSet<string> ExistingUnits,
        int DistinctRevisionCount,
        int TotalUnits,
        int TotalGranted,
        int ProtectedGranted,
        long CurrentRevision);

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class ResizeFreezeCleanupScope(
        List<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool) : IAsyncDisposable
    {
        private readonly List<(string CellName, NpgsqlDataSource DataSource)> frozenCells = new(orderedCells.Count);
        private bool resizeDecided;
        private Exception? primaryError;

        public void AddFrozenCell(string cellName, NpgsqlDataSource cellDb) =>
            this.frozenCells.Add((cellName, cellDb));

        public void MarkResizeDecided() => this.resizeDecided = true;

        public void ClearFrozenCells() => this.frozenCells.Clear();

        public void RecordPrimaryError(Exception error) => this.primaryError = error;

        public async ValueTask DisposeAsync()
        {
            if (this.frozenCells.Count == 0)
            {
                return;
            }

            var cleanupErrors = new List<Exception>();
            using var cleanupDeadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(10));
            if (this.resizeDecided)
            {
                await this.TryRollForwardDecidedDuringCleanupAsync(cleanupDeadline, cleanupErrors);
            }
            else
            {
                await this.UnfreezeUndecidedCellsAsync(cleanupDeadline, cleanupErrors);
            }

            if (cleanupErrors.Count == 0)
            {
                return;
            }

            if (this.primaryError is not null)
            {
                throw new AggregateException(
                    $"Resize of pool '{pool}' failed and one or more frozen cells could not be unfrozen.",
                    [this.primaryError, .. cleanupErrors]);
            }

            throw new AggregateException(
                $"Resize of pool '{pool}' completed with unfreeze cleanup failures.",
                cleanupErrors);
        }

        private async Task TryRollForwardDecidedDuringCleanupAsync(
            DeadlineScope cleanupDeadline,
            List<Exception> cleanupErrors)
        {
            try
            {
                _ = await RollForwardDecidedResizeCoreAsync(orderedCells, pool, cleanupDeadline.Token);
            }
            catch (OperationCanceledException oce)
            {
                cleanupErrors.Add(cleanupDeadline.Translate(oce));
            }
            catch (Exception cleanupEx)
            {
                cleanupErrors.Add(cleanupEx);
            }
        }

        private async Task UnfreezeUndecidedCellsAsync(
            DeadlineScope cleanupDeadline,
            List<Exception> cleanupErrors)
        {
            foreach ((string cellName, NpgsqlDataSource cellDb) in this.frozenCells)
            {
                await UnfreezeSingleCellDuringCleanupAsync(cellName, cellDb, pool, cleanupDeadline, cleanupErrors);
            }
        }

        private static async Task UnfreezeSingleCellDuringCleanupAsync(
            string cellName,
            NpgsqlDataSource cellDb,
            string poolName,
            DeadlineScope cleanupDeadline,
            List<Exception> cleanupErrors)
        {
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, cleanupDeadline.Token);
                await using var tx = await connScope.Connection.BeginTransactionAsync(cleanupDeadline.Token);
                await WorkflowKernel.EscrowClearResizeDecisionAndUnfreezeAsync(tx, poolName, cleanupDeadline.Token);
                await FencedCommit.CommitOnceAsync(tx, cleanupDeadline.Token);
            }
            catch (OperationCanceledException oce)
            {
                cleanupErrors.Add(new InvalidOperationException(
                    $"Failed to unfreeze pool '{poolName}' on cell '{cellName}'; manual unfreeze recovery may be required.",
                    cleanupDeadline.Translate(oce)));
            }
            catch (Exception cleanupEx)
            {
                cleanupErrors.Add(new InvalidOperationException(
                    $"Failed to unfreeze pool '{poolName}' on cell '{cellName}'; manual unfreeze recovery may be required.",
                    cleanupEx));
            }
        }
    }

    internal async Task<bool> RecoverPendingResizeAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cellsByName,
        string pool,
        CancellationToken ct = default)
    {
        if (cellsByName.Count == 0)
        {
            return false;
        }

        using var resizeLease = await ResizeGates.AcquireAsync(pool, ct);
        var orderedCells = cellsByName.OrderBy(static kv => kv.Key, StringComparer.Ordinal).ToList();
        EscrowRecoveredDecision? recovered = await RollForwardDecidedResizeCoreAsync(orderedCells, pool, ct);
        return recovered is not null;
    }

    private static async Task<EscrowRecoveredDecision?> RollForwardDecidedResizeCoreAsync(
        IReadOnlyList<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool,
        CancellationToken ct)
    {
        WorkflowKernel.EscrowResizeDecisionRow? coordinatorDecision =
            await ReadResizeDecisionFromCellAsync(orderedCells[0].Value, pool, ct);

        if (coordinatorDecision is null)
        {
            for (int index = 0; index < orderedCells.Count; index++)
            {
                await ClearResizeDecisionAndUnfreezeIfFrozenOnCellAsync(orderedCells[index].Value, pool, ct);
            }

            return null;
        }

        IReadOnlyList<string> addedUnits = coordinatorDecision.GlobalAddUnits is { Length: > 0 } globalAdded
            ? globalAdded
            : await CollectAddedUnitsAcrossCellsAsync(orderedCells, pool, coordinatorDecision.TargetRevision, ct);

        await ApplyAndUnfreezeDecidedResizeAsync(orderedCells, pool, coordinatorDecision.TargetRevision, ct);
        return new EscrowRecoveredDecision(coordinatorDecision, addedUnits);
    }

    private static async Task<WorkflowKernel.EscrowResizeDecisionRow?> ReadResizeDecisionFromCellAsync(
        NpgsqlDataSource cellDb,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        WorkflowKernel.EscrowResizeDecisionRow? decision = await WorkflowKernel.EscrowReadResizeDecisionAsync(tx, pool, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return decision;
    }

    private static async Task ClearResizeDecisionAndUnfreezeIfFrozenOnCellAsync(
        NpgsqlDataSource cellDb,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        await WorkflowKernel.EscrowClearResizeDecisionAndUnfreezeIfFrozenAsync(tx, pool, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }

    private static async Task<List<string>> CollectAddedUnitsAcrossCellsAsync(
        IReadOnlyList<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool,
        long targetRevision,
        CancellationToken ct)
    {
        var collected = new List<string>();
        foreach ((_, NpgsqlDataSource cellDb) in orderedCells)
        {
            WorkflowKernel.EscrowResizeDecisionRow? cellDecision = await ReadResizeDecisionFromCellAsync(cellDb, pool, ct);
            if (cellDecision is not null && cellDecision.TargetRevision == targetRevision)
            {
                collected.AddRange(cellDecision.AddUnits);
            }
        }

        return collected;
    }

    private static async Task ApplyAndUnfreezeDecidedResizeAsync(
        IReadOnlyList<KeyValuePair<string, NpgsqlDataSource>> orderedCells,
        string pool,
        long targetRevision,
        CancellationToken ct)
    {
        foreach ((string cellName, NpgsqlDataSource cellDb) in orderedCells)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            await WorkflowKernel.EscrowApplyDecidedResizeCellAsync(tx, pool, cellName, targetRevision, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        for (int index = orderedCells.Count - 1; index >= 0; index--)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(orderedCells[index].Value, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            await WorkflowKernel.EscrowFinalizeResizeDecisionCellAsync(tx, pool, targetRevision, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }
    }

    private sealed record EscrowRecoveredDecision(WorkflowKernel.EscrowResizeDecisionRow Decision, IReadOnlyList<string> AddedUnits);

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
            var (cellBudget, cellProtFloor, protTenant, units, outbox, receipts) =
                await ReadEscrowAuditSnapshotFromCellAsync(cellDb, pool, ct);

            budget = cellBudget;
            protectedFloor = cellProtFloor;
            AccumulateCellAuditUnits(units, protTenant, ownedLocations, ref ownedFree, ref ownedGranted, ref protectedGranted);
            outboxRows.AddRange(outbox);
            receiptsByTransfer.UnionWith(receipts);
        }

        int inTransit = 0;
        foreach ((Guid transferId, string unitId, _) in outboxRows)
        {
            if (receiptsByTransfer.Contains(transferId))
            {
                continue;
            }

            inTransitLocations[unitId] = inTransitLocations.GetValueOrDefault(unitId) + 1;
            inTransit++;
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

    private static async Task<(
        int Budget,
        int ProtFloor,
        string? ProtTenant,
        List<(string UnitId, short State, string? Tenant)> Units,
        List<(Guid TransferId, string UnitId, bool Acked)> Outbox,
        List<Guid> Receipts)> ReadEscrowAuditSnapshotFromCellAsync(
        NpgsqlDataSource cellDb,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        var snapshot = await WorkflowKernel.ReadEscrowAuditDataAsync(tx, pool, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return snapshot;
    }

    private static void AccumulateCellAuditUnits(
        List<(string UnitId, short State, string? Tenant)> units,
        string? protTenant,
        Dictionary<string, int> ownedLocations,
        ref int ownedFree,
        ref int ownedGranted,
        ref int protectedGranted)
    {
        foreach ((string unitId, short state, string? tenant) in units)
        {
            if (state is not (0 or 1))
            {
                continue;
            }

            ownedLocations[unitId] = ownedLocations.GetValueOrDefault(unitId) + 1;
            if (state == 0)
            {
                ownedFree++;
                continue;
            }

            ownedGranted++;
            if (protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
            {
                protectedGranted++;
            }
        }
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
        PgParamBuilder.For(cmd.Parameters).Uuid(transferId);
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
        await UpsertEscrowCapacityPolicyAsync(conn, tx, pool, totalBudget, protectedTenant, protectedFloor, ct);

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
            PgParamBuilder.For(ins.Parameters).Text(pool).Text(unitId);
            await ins.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task UpsertEscrowCapacityPolicyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        int totalBudget,
        string? protectedTenant,
        int protectedFloor,
        CancellationToken ct)
    {
        await using var pol = new NpgsqlCommand(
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
            tx);
        PgParamBuilder.For(pol.Parameters)
            .Text(pool)
            .Int(totalBudget)
            .Text(protectedTenant)
            .Int(protectedFloor);
        await pol.ExecuteNonQueryAsync(ct);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(tenant)
            .Uuid(holderId)
            .Int(count);

        var granted = new List<string>(count);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            granted.Add(PgRowReader.Over(reader).String(0));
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
        PgParamBuilder.For(cmd.Parameters).Text(pool).Uuid(holderId);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<long> ReadEscrowPolicyRevisionAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT policy_revision FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR UPDATE",
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Uuid(transferId)
            .Text(sourceCell)
            .Text(targetCell)
            .Text(unitId)
            .Bytea(authMac);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        var row = PgRowReader.Over(reader);
        return ((EscrowDebitStatus)row.Int16(0), row.Int64(1));
    }

    internal static async Task<EscrowCreditStatus> EscrowCreditTransferAsync(
        NpgsqlTransaction tx,
        AuthorizedEscrowCertificate authorized,
        CancellationToken ct = default)
    {
        if (!authorized.IsValid)
        {
            throw new ArgumentException("AuthorizedEscrowCertificate must be verified via TryAuthorizeCertificate.", nameof(authorized));
        }

        EscrowTransferCertificate cert = authorized.Certificate;
        await using var cmd = new NpgsqlCommand(
            "SELECT bifrost_allocation.escrow_credit_transfer($1, $2, $3, $4, $5, $6, $7)",
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(cert.Pool)
            .Uuid(cert.TransferId)
            .Text(cert.SourceCell)
            .Text(cert.TargetCell)
            .Text(cert.UnitId)
            .BigInt(cert.PolicyRevision)
            .Bytea(cert.AuthMac);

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
        PgParamBuilder.For(cmd.Parameters).Uuid(transferId);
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
        PgParamBuilder.For(cmd.Parameters).Text(pool);

        var rows = new List<EscrowTransferCertificate>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(ReadEscrowTransferCertificateRow(PgRowReader.Over(reader)));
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
        PgParamBuilder.For(cmd.Parameters).Int(Math.Max(1, limit));

        var rows = new List<EscrowTransferCertificate>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(ReadEscrowTransferCertificateRow(PgRowReader.Over(reader)));
        }

        return rows;
    }

    private static EscrowTransferCertificate ReadEscrowTransferCertificateRow(PgRowReader row) =>
        new(
            row.Guid(0),
            row.String(1),
            row.String(2),
            row.String(3),
            row.String(4),
            row.Int64(5),
            row.Bytes(6));

    internal static async Task<(bool Acquired, long PolicyRevision)> EscrowTryAcquireFreezeAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        long? acquired = await TryUpdatePolicyFrozenAsync(conn, tx, pool, ct);
        if (acquired is { } acquiredRev)
        {
            return (true, acquiredRev);
        }

        await using var read = new NpgsqlCommand(
            "SELECT policy_revision FROM bifrost_allocation.capacity_policy WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(read.Parameters).Text(pool);
        object? existing = await read.ExecuteScalarAsync(ct);
        return (false, existing is long rev ? rev : 0L);
    }

    private static async Task<long?> TryUpdatePolicyFrozenAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_policy
            SET frozen = true, updated_at = clock_timestamp()
            WHERE pool = $1 AND NOT frozen
            RETURNING policy_revision
            """,
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        object? scalar = await cmd.ExecuteScalarAsync(ct);
        return scalar is long acquiredRev ? acquiredRev : null;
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
        PgParamBuilder.For(cmd.Parameters).Text(pool).Bool(frozen);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<(long Rev, string? ProtTenant, int PendingOutbox, List<string> FreeUnits, List<string> AllUnits, int Granted, int ProtGranted)> ReadEscrowCellStateAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        var (rev, protTenant) = await ReadEscrowCellPolicyForUpdateAsync(conn, tx, pool, ct);
        int pendingOutbox = await CountPendingEscrowOutboxForPoolAsync(conn, tx, pool, ct);

        var freeUnits = new List<string>();
        var allUnits = new List<string>();
        int granted = 0;
        int protGranted = 0;
        await using var ucmd = new NpgsqlCommand(
            "SELECT unit_id, state, tenant FROM bifrost_allocation.capacity_unit WHERE pool = $1 ORDER BY unit_id ASC",
            conn,
            tx);
        PgParamBuilder.For(ucmd.Parameters).Text(pool);
        await using var r = await ucmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            AccumulateEscrowCellUnitRow(PgRowReader.Over(r), protTenant, freeUnits, allUnits, ref granted, ref protGranted);
        }

        return (rev, protTenant, pendingOutbox, freeUnits, allUnits, granted, protGranted);
    }

    private static async Task<(long Rev, string? ProtTenant)> ReadEscrowCellPolicyForUpdateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var pcmd = new NpgsqlCommand(
            "SELECT policy_revision, protected_tenant FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR UPDATE",
            conn,
            tx);
        PgParamBuilder.For(pcmd.Parameters).Text(pool);
        await using var r = await pcmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return (1L, null);
        }

        var row = PgRowReader.Over(r);
        return (row.Int64(0), row.StringOrNull(1));
    }

    private static async Task<int> CountPendingEscrowOutboxForPoolAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var ocmd = new NpgsqlCommand(
            "SELECT count(*)::integer FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = $1 AND acked_at IS NULL",
            conn,
            tx);
        PgParamBuilder.For(ocmd.Parameters).Text(pool);
        return Convert.ToInt32(await ocmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static void AccumulateEscrowCellUnitRow(
        PgRowReader row,
        string? protTenant,
        List<string> freeUnits,
        List<string> allUnits,
        ref int granted,
        ref int protGranted)
    {
        string uid = row.String(0);
        allUnits.Add(uid);
        short state = row.Int16(1);
        string? tenant = row.StringOrNull(2);
        if (state == 0)
        {
            freeUnits.Add(uid);
            return;
        }

        if (state != 1)
        {
            return;
        }

        granted++;
        if (protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
        {
            protGranted++;
        }
    }

    internal static async Task<EscrowResizeDecisionRow?> EscrowReadResizeDecisionAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT target_revision, new_total_budget, new_protected_floor, retire_units, add_units, global_add_units
            FROM bifrost_allocation.capacity_resize_decision
            WHERE pool = $1
            """,
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new EscrowResizeDecisionRow(
            row.Int64(0),
            row.Int32(1),
            row.Int32(2),
            row.Value<string[]>(3),
            row.Value<string[]>(4),
            row.Value<string[]>(5));
    }

    internal static async Task EscrowUpsertResizeDecisionAsync(
        NpgsqlTransaction tx,
        string pool,
        EscrowResizeDecisionRow decision,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await EnsureEscrowPolicyFrozenAsync(conn, tx, pool, ct);

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.capacity_resize_decision
                (pool, target_revision, new_total_budget, new_protected_floor, retire_units, add_units, global_add_units, decided_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())
            ON CONFLICT (pool) DO UPDATE
                SET target_revision = EXCLUDED.target_revision,
                    new_total_budget = EXCLUDED.new_total_budget,
                    new_protected_floor = EXCLUDED.new_protected_floor,
                    retire_units = EXCLUDED.retire_units,
                    add_units = EXCLUDED.add_units,
                    global_add_units = EXCLUDED.global_add_units,
                    decided_at = clock_timestamp()
            """,
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .BigInt(decision.TargetRevision)
            .Int(decision.NewTotalBudget)
            .Int(decision.NewProtectedFloor)
            .TextArray(decision.RetireUnits)
            .TextArray(decision.AddUnits)
            .TextArray(decision.GlobalAddUnits ?? []);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task EnsureEscrowPolicyFrozenAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var ensureFrozen = new NpgsqlCommand(
            "SELECT frozen FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR UPDATE",
            conn,
            tx);
        PgParamBuilder.For(ensureFrozen.Parameters).Text(pool);
        if (await ensureFrozen.ExecuteScalarAsync(ct) is not true)
        {
            throw new InvalidOperationException($"Cannot stage resize decision for unfrozen pool '{pool}'.");
        }
    }

    internal static async Task EscrowClearResizeDecisionAndUnfreezeAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await DeleteEscrowResizeDecisionAsync(conn, tx, pool, ct);
        await EscrowSetFreezeAsync(tx, pool, frozen: false, ct);
    }

    internal static async Task EscrowClearResizeDecisionAndUnfreezeIfFrozenAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await DeleteEscrowResizeDecisionAsync(conn, tx, pool, ct);

        await using var unfreeze = new NpgsqlCommand(
            "UPDATE bifrost_allocation.capacity_policy SET frozen = false, updated_at = clock_timestamp() WHERE pool = $1 AND frozen",
            conn,
            tx);
        PgParamBuilder.For(unfreeze.Parameters).Text(pool);
        await unfreeze.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteEscrowResizeDecisionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var del = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.capacity_resize_decision WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(del.Parameters).Text(pool);
        await del.ExecuteNonQueryAsync(ct);
    }

    internal static async Task EscrowApplyDecidedResizeCellAsync(
        NpgsqlTransaction tx,
        string pool,
        string cellName,
        long targetRevision,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        long currentRevision = await LockRequiredEscrowPolicyRevisionAsync(conn, tx, pool, cellName, ct);
        if (currentRevision >= targetRevision)
        {
            return;
        }

        EscrowResizeDecisionRow decision = await EscrowReadResizeDecisionAsync(tx, pool, ct)
            ?? throw new InvalidOperationException($"Missing resize decision for pool '{pool}' on cell '{cellName}' at revision {targetRevision}.");
        if (decision.TargetRevision != targetRevision)
        {
            throw new InvalidOperationException(
                $"Mismatched resize decision revision {decision.TargetRevision} (expected {targetRevision}) for pool '{pool}' on cell '{cellName}'.");
        }

        await AdvanceEscrowPolicyRevisionAsync(conn, tx, pool, cellName, currentRevision, targetRevision, decision, ct);

        foreach (string uid in decision.RetireUnits)
        {
            await RetireFreeEscrowUnitAsync(conn, tx, pool, uid, ct);
        }

        foreach (string uid in decision.AddUnits)
        {
            await InsertAddedEscrowUnitAsync(conn, tx, pool, uid, ct);
        }
    }

    private static async Task<long> LockRequiredEscrowPolicyRevisionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        string cellName,
        CancellationToken ct)
    {
        await using var lockPolicy = new NpgsqlCommand(
            "SELECT policy_revision FROM bifrost_allocation.capacity_policy WHERE pool = $1 FOR UPDATE",
            conn,
            tx);
        PgParamBuilder.For(lockPolicy.Parameters).Text(pool);
        object? scalar = await lockPolicy.ExecuteScalarAsync(ct)
            ?? throw new InvalidOperationException($"Missing capacity policy for pool '{pool}' on cell '{cellName}'.");
        return Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task AdvanceEscrowPolicyRevisionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        string cellName,
        long currentRevision,
        long targetRevision,
        EscrowResizeDecisionRow decision,
        CancellationToken ct)
    {
        await using var upd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_policy
            SET policy_revision = $2,
                total_budget = $3,
                protected_floor = $4,
                frozen = true,
                updated_at = clock_timestamp()
            WHERE pool = $1 AND policy_revision = $5
            """,
            conn,
            tx);
        PgParamBuilder.For(upd.Parameters)
            .Text(pool)
            .BigInt(targetRevision)
            .Int(decision.NewTotalBudget)
            .Int(decision.NewProtectedFloor)
            .BigInt(currentRevision);
        if (await upd.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new InvalidOperationException(
                $"Failed to advance capacity policy for pool '{pool}' on cell '{cellName}' to revision {targetRevision}.");
        }
    }

    private static async Task RetireFreeEscrowUnitAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        string uid,
        CancellationToken ct)
    {
        await using var del = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.capacity_unit WHERE pool = $1 AND unit_id = $2 AND state = 0",
            conn,
            tx);
        PgParamBuilder.For(del.Parameters).Text(pool).Text(uid);
        int affected = await del.ExecuteNonQueryAsync(ct);
        if (affected != 1)
        {
            throw new InvalidOperationException($"Refusing to retire non-free escrow unit '{uid}'.");
        }
    }

    private static async Task InsertAddedEscrowUnitAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        string uid,
        CancellationToken ct)
    {
        await using var ins = new NpgsqlCommand(
            "INSERT INTO bifrost_allocation.capacity_unit (pool, unit_id, state) VALUES ($1, $2, 0)",
            conn,
            tx);
        PgParamBuilder.For(ins.Parameters).Text(pool).Text(uid);
        await ins.ExecuteNonQueryAsync(ct);
    }

    internal static async Task EscrowFinalizeResizeDecisionCellAsync(
        NpgsqlTransaction tx,
        string pool,
        long targetRevision,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await DeleteEscrowResizeDecisionAtRevisionAsync(conn, tx, pool, targetRevision, ct);

        await using var unfreeze = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.capacity_policy
            SET frozen = false, updated_at = clock_timestamp()
            WHERE pool = $1 AND policy_revision >= $2
            """,
            conn,
            tx);
        PgParamBuilder.For(unfreeze.Parameters).Text(pool).BigInt(targetRevision);
        await unfreeze.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteEscrowResizeDecisionAtRevisionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        long targetRevision,
        CancellationToken ct)
    {
        await using var del = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.capacity_resize_decision WHERE pool = $1 AND target_revision = $2",
            conn,
            tx);
        PgParamBuilder.For(del.Parameters).Text(pool).BigInt(targetRevision);
        await del.ExecuteNonQueryAsync(ct);
    }

    internal sealed record EscrowResizeDecisionRow(
        long TargetRevision,
        int NewTotalBudget,
        int NewProtectedFloor,
        string[] RetireUnits,
        string[] AddUnits,
        string[]? GlobalAddUnits = null);

    internal static async Task<(int Budget, int ProtFloor, string? ProtTenant, List<(string UnitId, short State, string? Tenant)> Units, List<(Guid TransferId, string UnitId, bool Acked)> Outbox, List<Guid> Receipts)> ReadEscrowAuditDataAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        var (budget, protFloor, protTenant) = await ReadEscrowAuditPolicyAsync(conn, tx, pool, ct);
        var units = await ReadEscrowAuditUnitsAsync(conn, tx, pool, ct);
        var outbox = await ReadEscrowAuditOutboxAsync(conn, tx, pool, ct);
        var receipts = await ReadEscrowAuditReceiptsAsync(conn, tx, pool, ct);
        return (budget, protFloor, protTenant, units, outbox, receipts);
    }

    private static async Task<(int Budget, int ProtFloor, string? ProtTenant)> ReadEscrowAuditPolicyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var pcmd = new NpgsqlCommand(
            "SELECT total_budget, protected_floor, protected_tenant FROM bifrost_allocation.capacity_policy WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(pcmd.Parameters).Text(pool);
        await using var r = await pcmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return (0, 0, null);
        }

        var row = PgRowReader.Over(r);
        return (row.Int32(0), row.Int32(1), row.StringOrNull(2));
    }

    private static async Task<List<(string UnitId, short State, string? Tenant)>> ReadEscrowAuditUnitsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        var units = new List<(string, short, string?)>();
        await using var ucmd = new NpgsqlCommand(
            "SELECT unit_id, state, tenant FROM bifrost_allocation.capacity_unit WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(ucmd.Parameters).Text(pool);
        await using var r = await ucmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var row = PgRowReader.Over(r);
            units.Add((row.String(0), row.Int16(1), row.StringOrNull(2)));
        }

        return units;
    }

    private static async Task<List<(Guid TransferId, string UnitId, bool Acked)>> ReadEscrowAuditOutboxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        var outbox = new List<(Guid, string, bool)>();
        await using var ocmd = new NpgsqlCommand(
            "SELECT transfer_id, unit_id, acked_at IS NOT NULL FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(ocmd.Parameters).Text(pool);
        await using var r = await ocmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var row = PgRowReader.Over(r);
            outbox.Add((row.Guid(0), row.String(1), row.Boolean(2)));
        }

        return outbox;
    }

    private static async Task<List<Guid>> ReadEscrowAuditReceiptsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        var receipts = new List<Guid>();
        await using var rcmd = new NpgsqlCommand(
            "SELECT transfer_id FROM bifrost_allocation.capacity_transfer_receipt WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(rcmd.Parameters).Text(pool);
        await using var r = await rcmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            receipts.Add(PgRowReader.Over(r).Guid(0));
        }

        return receipts;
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
        PgParamBuilder.For(cmd.Parameters).Uuid(transferId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return ReadEscrowTransferCertificateRow(PgRowReader.Over(reader));
    }

    internal static async Task<(bool Found, bool Frozen, long Rev, int ProtFloor, string? ProtTenant, List<string> FreeUnits, int ProtGranted)> ReadEscrowLendingCandidateAsync(
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        var (found, frozen, rev, protFloor, protTenant) = await ReadEscrowLendingPolicyForUpdateAsync(conn, tx, pool, ct);
        if (!found || frozen)
        {
            return (found, frozen, rev, protFloor, protTenant, [], 0);
        }

        var freeUnits = new List<string>();
        int protGranted = 0;
        await using var ucmd = new NpgsqlCommand(
            """
            SELECT unit_id, state, tenant
            FROM bifrost_allocation.capacity_unit
            WHERE pool = $1
            ORDER BY unit_id ASC
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(ucmd.Parameters).Text(pool);
        await using var r = await ucmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            AccumulateEscrowLendingUnitRow(PgRowReader.Over(r), protTenant, freeUnits, ref protGranted);
        }

        return (true, false, rev, protFloor, protTenant, freeUnits, protGranted);
    }

    private static async Task<(bool Found, bool Frozen, long Rev, int ProtFloor, string? ProtTenant)> ReadEscrowLendingPolicyForUpdateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var pcmd = new NpgsqlCommand(
            """
            SELECT frozen, policy_revision, protected_floor, protected_tenant
            FROM bifrost_allocation.capacity_policy
            WHERE pool = $1
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(pcmd.Parameters).Text(pool);
        await using var r = await pcmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return (false, false, 0L, 0, null);
        }

        var row = PgRowReader.Over(r);
        return (true, row.Boolean(0), row.Int64(1), row.Int32(2), row.StringOrNull(3));
    }

    private static void AccumulateEscrowLendingUnitRow(
        PgRowReader row,
        string? protTenant,
        List<string> freeUnits,
        ref int protGranted)
    {
        string uid = row.String(0);
        short state = row.Int16(1);
        string? tenant = row.StringOrNull(2);
        if (state == 0)
        {
            freeUnits.Add(uid);
            return;
        }

        if (state == 1 && protTenant is not null && string.Equals(tenant, protTenant, StringComparison.Ordinal))
        {
            protGranted++;
        }
    }

    internal static async Task<IReadOnlyList<string>> ReadSaturatedEscrowPoolsAsync(
        NpgsqlTransaction tx,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        bool hasWorkflowQueue = await HasWorkflowQueueTableAsync(conn, tx, ct);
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
            pools.Add(PgRowReader.Over(reader).String(0));
        }

        return pools;
    }

    private static async Task<bool> HasWorkflowQueueTableAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using var probe = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_queue') IS NOT NULL",
            conn,
            tx);
        return await probe.ExecuteScalarAsync(ct) is true;
    }
}
