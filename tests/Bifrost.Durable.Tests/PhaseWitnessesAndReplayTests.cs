// =============================================================================
// <copyright file="PhaseWitnessesAndReplayTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Unit and concurrency conformance tests for Layer 2 linear phase witnesses and
/// content-checked 3-way replay semantics (DR-26, BFI002, BFI003, BFI016, PG004).
/// </summary>
public sealed class PhaseWitnessesAndReplayTests
{
    [Test]
    public async Task CommittedMoveReceipt_RehydratesOnlyFromDecidedPhase()
    {
        var decided = new BucketDirectoryEntry(
            BucketId: "bucket-01",
            OwnerCell: "cell-b",
            Epoch: 2,
            Phase: BucketMovePhase.Decided,
            TargetCell: "cell-b",
            SnapshotDigest: "sha256:abc",
            ProtectedLsn: null);

        var receipt = CommittedMoveReceipt.RehydrateDecided(decided);
        await Assert.That(receipt.IsValid).IsTrue();
        await Assert.That(receipt.BucketId).IsEqualTo("bucket-01");
        await Assert.That(receipt.TargetCell).IsEqualTo("cell-b");
        await Assert.That(receipt.TargetEpoch).IsEqualTo(2L);

        foreach (var nonDecidedPhase in new[] { BucketMovePhase.Active, BucketMovePhase.Preparing, BucketMovePhase.Sealed, BucketMovePhase.Copied })
        {
            var entry = decided with { Phase = nonDecidedPhase };
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
            {
                _ = CommittedMoveReceipt.RehydrateDecided(entry);
                return Task.CompletedTask;
            });
        }
    }

    [Test]
    public async Task LinearBucketWitnessChain_PreservesBucketEpochAndDigest()
    {
        var sealedWitness = new SealedBucketWitness("bucket-02", "cell-a", 4, "sha256:deadbeef");
        var copiedWitness = new CopiedBucketWitness(sealedWitness, "cell-c");

        await Assert.That(copiedWitness.BucketId).IsEqualTo("bucket-02");
        await Assert.That(copiedWitness.SourceCell).IsEqualTo("cell-a");
        await Assert.That(copiedWitness.SourceEpoch).IsEqualTo(4L);
        await Assert.That(copiedWitness.TargetCell).IsEqualTo("cell-c");
        await Assert.That(copiedWitness.SnapshotDigest).IsEqualTo("sha256:deadbeef");
    }

    [Test]
    public async Task ContentCheckedReplay_SatisfiesThreeWayMatrixUnderConcurrentBarrier()
    {
        var ledger = new InMemoryReplayLedger<string>();
        var op = new ContentCheckedOperation<string>("op-42", "sha256:1111", "decision-A");

        using var barrier = new Barrier(2);
        var t1 = Task.Run(() =>
        {
            barrier.SignalAndWait();
            return ledger.Apply(op);
        });
        var t2 = Task.Run(() =>
        {
            barrier.SignalAndWait();
            return ledger.Apply(op);
        });

        var outcomes = await Task.WhenAll(t1, t2);
        var appliedCount = (outcomes[0].Disposition == ReplayDisposition.Applied ? 1 : 0)
            + (outcomes[1].Disposition == ReplayDisposition.Applied ? 1 : 0);
        var duplicateCount = (outcomes[0].Disposition == ReplayDisposition.Duplicate ? 1 : 0)
            + (outcomes[1].Disposition == ReplayDisposition.Duplicate ? 1 : 0);

        await Assert.That(appliedCount).IsEqualTo(1);
        await Assert.That(duplicateCount).IsEqualTo(1);
        await Assert.That(outcomes[0].StoredDecision).IsEqualTo("decision-A");
        await Assert.That(outcomes[1].StoredDecision).IsEqualTo("decision-A");

        var exactReplay = ledger.Apply(new ContentCheckedOperation<string>("op-42", "sha256:1111", "decision-A"));
        await Assert.That(exactReplay.Disposition).IsEqualTo(ReplayDisposition.Duplicate);
        await Assert.That(exactReplay.StoredDecision).IsEqualTo("decision-A");

        var bitFlipped = ledger.Apply(new ContentCheckedOperation<string>("op-42", "sha256:1110", "decision-B"));
        await Assert.That(bitFlipped.Disposition).IsEqualTo(ReplayDisposition.Conflict);
        await Assert.That(bitFlipped.StoredDecision).IsEqualTo("decision-A");
    }

    [Test]
    public async Task IdentityOnlyOperation_RequiresExplicitJustification()
    {
        await Assert.ThrowsAsync<ArgumentException>(() =>
        {
            _ = new IdentityOnlyOperation("op-1", "");
            return Task.CompletedTask;
        });

        var valid = new IdentityOnlyOperation("op-1", "Deduplicated solely by command_id per producer contract.");
        await Assert.That(valid.OperationKey).IsEqualTo("op-1");
        await Assert.That(valid.Justification).Contains("command_id");
    }

    private sealed class InMemoryReplayLedger<TDecision>
    {
        private readonly ConcurrentDictionary<string, (string Digest, TDecision Decision)> entries = new(StringComparer.Ordinal);

        public ReplayOutcome<TDecision> Apply(ContentCheckedOperation<TDecision> operation)
        {
            var entry = (operation.SemanticDigest, operation.Decision);
            if (this.entries.TryAdd(operation.OperationKey, entry))
            {
                return new ReplayOutcome<TDecision>(ReplayDisposition.Applied, operation.Decision);
            }

            var existing = this.entries[operation.OperationKey];
            return string.Equals(existing.Digest, operation.SemanticDigest, StringComparison.Ordinal)
                ? new ReplayOutcome<TDecision>(ReplayDisposition.Duplicate, existing.Decision)
                : new ReplayOutcome<TDecision>(ReplayDisposition.Conflict, existing.Decision);
        }
    }
}
