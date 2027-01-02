// =============================================================================
// <copyright file="CapacityEscrowTransferLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// Groups peer borrows on a single lender. A borrower can lose a reply and retry the exact
/// transfer. The relay sees the committed certificates even if every HTTP client disconnects.
/// </summary>
internal sealed class CapacityEscrowTransferLane : IAsyncDisposable
{
    private readonly NpgsqlDataSource source;
    private readonly string cell;
    private readonly CapacityEscrowCoordinator coordinator;
    private readonly Action? wake;
    private readonly GroupCommitLane<Borrow, (EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> lane;

    internal CapacityEscrowTransferLane(
        NpgsqlDataSource source, string cell, CapacityEscrowCoordinator coordinator,
        Action? wake, TimeSpan linger = default, TimeProvider? clock = null, CancellationToken lifetimeToken = default)
    {
        this.source = source;
        this.cell = cell;
        this.coordinator = coordinator;
        this.wake = wake;
        this.lane = new(this.CommitAsync, clock: clock, minLinger: linger, maxLinger: linger, lifetimeToken: lifetimeToken);
    }

    /// <summary>Gets the number of peer requests admitted to this server's lane.</summary>
    internal long SubmittedCount => this.lane.SubmittedCount;

    /// <summary>Gets the number of flushes for those requests.</summary>
    internal long BatchCount => this.lane.BatchCount;

    /// <summary>Waits for the committed certificate or a refusal for this exact request.</summary>
    internal ValueTask<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> BorrowAsync(
        string pool, Guid transfer, string target, CancellationToken ct) =>
        this.lane.EnqueueAsync(new Borrow(pool, transfer, target), ct);

    public ValueTask DisposeAsync() => this.lane.DisposeAsync();

    /// <summary>Locks all transfer identities before pool policies in a stable order on every lender.</summary>
    private async ValueTask CommitAsync(
        ReadOnlyMemory<Borrow> inputs,
        Memory<(EscrowDebitStatus Status, EscrowTransferCertificate? Certificate)> replies,
        CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.source, ct);
        await using var tx = await scope.Connection.BeginTransactionAsync(ct);

        var batch = inputs.ToArray();
        foreach (var transfer in batch.Select(static row => row.Transfer).Distinct().Order())
        {
            await WorkflowKernel.LockEscrowTransferKeyAsync(tx, transfer, ct);
        }

        bool committedWork = false;
        foreach (var (row, index) in batch.Select(static (row, index) => (row, index)).OrderBy(static item => item.row.Pool, StringComparer.Ordinal))
        {
            var result = await this.coordinator.DebitLockedAsync(tx, row.Pool, row.Transfer, this.cell, row.Target, 0, ct);
            replies.Span[index] = result;
            committedWork |= result.Status is EscrowDebitStatus.Debited or EscrowDebitStatus.IdempotentReplay;
        }

        await FencedCommit.CommitOnceAsync(tx, ct);
        if (committedWork)
        {
            this.wake?.Invoke();
        }
    }

    private readonly record struct Borrow(string Pool, Guid Transfer, string Target);
}
