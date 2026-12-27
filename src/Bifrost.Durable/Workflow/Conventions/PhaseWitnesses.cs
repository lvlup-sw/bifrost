// =============================================================================
// <copyright file="PhaseWitnesses.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow.Kernel;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Authority-typed enlisted transaction handle scoped exclusively to the bucket directory database (DR-26, BFI002).
/// Provides no implicit conversion to or from <see cref="CellTransaction"/>.
/// </summary>
internal readonly struct DirectoryTransaction
{
    private readonly NpgsqlTransaction inner;

    private DirectoryTransaction(NpgsqlTransaction inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        this.inner = inner;
    }

    /// <summary>Gets a value indicating whether this handle wraps a live directory transaction.</summary>
    public bool IsInitialized => this.inner is not null;

    /// <summary>Wraps a directory-database <see cref="NpgsqlTransaction"/>.</summary>
    /// <param name="transaction">The open directory transaction.</param>
    /// <returns>A typed <see cref="DirectoryTransaction"/>.</returns>
    public static DirectoryTransaction FromEnlisted(NpgsqlTransaction transaction) => new(transaction);

    internal NpgsqlTransaction RequireEnlisted() =>
        this.inner ?? throw new InvalidOperationException("DirectoryTransaction was not initialized.");
}

/// <summary>
/// Authority-typed enlisted transaction handle scoped exclusively to a cell database (DR-26, BFI002).
/// Provides no implicit conversion to or from <see cref="DirectoryTransaction"/>.
/// </summary>
internal readonly struct CellTransaction
{
    private readonly NpgsqlTransaction inner;

    private CellTransaction(NpgsqlTransaction inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        this.inner = inner;
    }

    /// <summary>Gets a value indicating whether this handle wraps a live cell transaction.</summary>
    public bool IsInitialized => this.inner is not null;

    /// <summary>Wraps a cell-database <see cref="NpgsqlTransaction"/>.</summary>
    /// <param name="transaction">The open cell transaction.</param>
    /// <returns>A typed <see cref="CellTransaction"/>.</returns>
    public static CellTransaction FromEnlisted(NpgsqlTransaction transaction) => new(transaction);

    internal NpgsqlTransaction RequireEnlisted() =>
        this.inner ?? throw new InvalidOperationException("CellTransaction was not initialized.");
}

/// <summary>
/// Zero-allocation linear witness proving a source bucket has been durably sealed at <see cref="SourceEpoch"/>
/// with verified digest <see cref="SnapshotDigest"/> (DR-26, BFI003).
/// </summary>
internal readonly struct SealedBucketWitness
{
    internal SealedBucketWitness(string bucketId, string sourceCell, long sourceEpoch, string snapshotDigest)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bucketId);
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceCell);
        ArgumentException.ThrowIfNullOrWhiteSpace(snapshotDigest);
        this.BucketId = bucketId;
        this.SourceCell = sourceCell;
        this.SourceEpoch = sourceEpoch;
        this.SnapshotDigest = snapshotDigest;
    }

    /// <summary>Gets the sealed bucket identifier.</summary>
    public string BucketId { get; }

    /// <summary>Gets the sealed source cell identifier.</summary>
    public string SourceCell { get; }

    /// <summary>Gets the sealed source epoch.</summary>
    public long SourceEpoch { get; }

    /// <summary>Gets the verified canonical snapshot digest.</summary>
    public string SnapshotDigest { get; }
}

/// <summary>
/// Zero-allocation linear witness proving a sealed bucket snapshot has been copied and digest-verified
/// on <see cref="TargetCell"/> prior to the directory CAS decision (DR-26, BFI003).
/// </summary>
internal readonly struct CopiedBucketWitness
{
    internal CopiedBucketWitness(SealedBucketWitness sealedWitness, string targetCell)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetCell);
        this.BucketId = sealedWitness.BucketId;
        this.SourceCell = sealedWitness.SourceCell;
        this.SourceEpoch = sealedWitness.SourceEpoch;
        this.TargetCell = targetCell;
        this.SnapshotDigest = sealedWitness.SnapshotDigest;
    }

    /// <summary>Gets the bucket identifier.</summary>
    public string BucketId { get; }

    /// <summary>Gets the source cell identifier.</summary>
    public string SourceCell { get; }

    /// <summary>Gets the source epoch.</summary>
    public long SourceEpoch { get; }

    /// <summary>Gets the verified target cell identifier.</summary>
    public string TargetCell { get; }

    /// <summary>Gets the verified snapshot digest.</summary>
    public string SnapshotDigest { get; }
}

/// <summary>
/// Zero-allocation post-commit receipt proving that the bucket directory CAS durably decided ownership
/// for <see cref="BucketId"/> on <see cref="TargetCell"/> at <see cref="TargetEpoch"/> (DR-26, BFI003).
/// Required by <see cref="WorkflowKernel.EnableBucketTargetAsync"/>.
/// </summary>
internal readonly struct CommittedMoveReceipt
{
    internal CommittedMoveReceipt(string bucketId, string targetCell, long targetEpoch)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bucketId);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetCell);
        if (targetEpoch <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(targetEpoch), targetEpoch, "Target epoch must be positive.");
        }

        this.BucketId = bucketId;
        this.TargetCell = targetCell;
        this.TargetEpoch = targetEpoch;
    }

    /// <summary>Gets the bucket identifier.</summary>
    public string BucketId { get; }

    /// <summary>Gets the decided target owner cell identifier.</summary>
    public string TargetCell { get; }

    /// <summary>Gets the decided target epoch.</summary>
    public long TargetEpoch { get; }

    /// <summary>Gets a value indicating whether this receipt was validly minted.</summary>
    public bool IsValid => !string.IsNullOrEmpty(this.BucketId) && !string.IsNullOrEmpty(this.TargetCell) && this.TargetEpoch > 0;

    /// <summary>
    /// Rehydrates a <see cref="CommittedMoveReceipt"/> exclusively for crash-recovery resumption from a
    /// directory row already in <see cref="BucketMovePhase.Decided"/>.
    /// </summary>
    /// <param name="directoryEntry">The persisted bucket directory row.</param>
    /// <returns>The rehydrated move receipt.</returns>
    public static CommittedMoveReceipt RehydrateDecided(BucketDirectoryEntry directoryEntry)
    {
        ArgumentNullException.ThrowIfNull(directoryEntry);
        if (directoryEntry.Phase != BucketMovePhase.Decided)
        {
            throw new InvalidOperationException(
                $"Cannot rehydrate CommittedMoveReceipt for bucket '{directoryEntry.BucketId}' in phase '{directoryEntry.Phase}'; only Decided rows may resume target activation.");
        }

        return new CommittedMoveReceipt(directoryEntry.BucketId, directoryEntry.OwnerCell, directoryEntry.Epoch);
    }
}

/// <summary>
/// Zero-allocation verified receipt proving an <see cref="EscrowTransferCertificate"/> passed
/// cryptographic authentication before crediting the destination cell (DR-26, BFI003).
/// </summary>
internal readonly struct AuthorizedEscrowCertificate
{
    internal AuthorizedEscrowCertificate(EscrowTransferCertificate certificate)
    {
        ArgumentNullException.ThrowIfNull(certificate);
        this.Certificate = certificate;
    }

    /// <summary>Gets the authenticated transfer certificate.</summary>
    public EscrowTransferCertificate Certificate { get; }

    /// <summary>Gets a value indicating whether this receipt holds a verified certificate.</summary>
    public bool IsValid => this.Certificate is not null;
}

/// <summary>Closed three-way replay disposition for content-checked idempotent operations (DR-26, BFI016, PG004).</summary>
[ClosedOutcome]
internal enum ReplayDisposition
{
    /// <summary>First execution of the operation key; decision was durably recorded.</summary>
    Applied,

    /// <summary>Exact replay with identical key and semantic digest; returns stored decision without mutation.</summary>
    Duplicate,

    /// <summary>Conflicting reuse of the operation key with a different semantic digest; zero mutation.</summary>
    Conflict,
}

/// <summary>
/// Zero-allocation content-bound operation envelope pairing an idempotency key with a mandatory
/// canonical semantic digest and decision payload (DR-26, BFI016, U-17).
/// </summary>
/// <typeparam name="TDecision">The committed decision payload type.</typeparam>
internal readonly struct ContentCheckedOperation<TDecision>
{
    /// <summary>Initializes a content-checked operation.</summary>
    /// <param name="operationKey">Non-empty caller-scoped idempotency key.</param>
    /// <param name="semanticDigest">Non-empty canonical SHA-256 semantic digest of the logical inputs.</param>
    /// <param name="decision">The decision payload to commit or match on replay.</param>
    public ContentCheckedOperation(string operationKey, string semanticDigest, TDecision decision)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(semanticDigest);
        this.OperationKey = operationKey;
        this.SemanticDigest = semanticDigest;
        this.Decision = decision;
    }

    /// <summary>Gets the caller-scoped idempotency key.</summary>
    public string OperationKey { get; }

    /// <summary>Gets the canonical semantic digest bound to the key.</summary>
    public string SemanticDigest { get; }

    /// <summary>Gets the logical decision payload.</summary>
    public TDecision Decision { get; }
}

/// <summary>
/// Explicit identity-only operation token for operations whose replay contract is provably invariant
/// to request content (must carry a non-empty justification; DR-26, BFI016).
/// </summary>
internal readonly struct IdentityOnlyOperation
{
    /// <summary>Initializes an explicitly justified identity-only operation.</summary>
    /// <param name="operationKey">The operation key.</param>
    /// <param name="justification">Why content binding does not apply.</param>
    public IdentityOnlyOperation(string operationKey, string justification)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(justification);
        this.OperationKey = operationKey;
        this.Justification = justification;
    }

    /// <summary>Gets the operation key.</summary>
    public string OperationKey { get; }

    /// <summary>Gets the documented justification.</summary>
    public string Justification { get; }
}

/// <summary>Result of evaluating a content-checked replay operation (DR-26, BFI016).</summary>
/// <typeparam name="TDecision">The committed decision type.</typeparam>
/// <param name="Disposition">The closed three-way replay disposition.</param>
/// <param name="StoredDecision">The durably committed decision when <see cref="ReplayDisposition.Applied"/> or <see cref="ReplayDisposition.Duplicate"/>.</param>
internal readonly record struct ReplayOutcome<TDecision>(ReplayDisposition Disposition, TDecision? StoredDecision);
