// =============================================================================
// <copyright file="ChunkedLedgerConcurrencyAndParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

using Strategos.Infrastructure.Ledgers;
using Strategos.Orchestration.Ledgers;

namespace Strategos.Infrastructure.Tests.Ledgers;

/// <summary>
/// Concurrency, persistent branching, allocation-budget, and cryptographic hash-parity tests
/// for tail-chunked <see cref="ProgressLedger"/> and <see cref="TaskLedger"/> implementations.
/// </summary>
[Property("Category", "Unit")]
public sealed class ChunkedLedgerConcurrencyAndParityTests
{
    /// <summary>
    /// Verifies that concurrent WithEntry forks from a shared ProgressLedger across chunk boundaries
    /// remain completely isolated with zero overwritten slots.
    /// </summary>
    /// <param name="baseCount">The initial entry count before concurrent branching.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(31)]
    [Arguments(32)]
    [Arguments(33)]
    [Arguments(64)]
    [Arguments(100)]
    public async Task ProgressLedger_ConcurrentBranchingAtBoundaries_PreservesBranchIsolation(int baseCount)
    {
        var baseLedger = ProgressLedger.Create("task-ledger-branch");
        for (var i = 0; i < baseCount; i++)
        {
            baseLedger = (ProgressLedger)baseLedger.WithEntry(
                ProgressEntry.Create("task-base", "exec", $"base-{i}", progressMade: true));
        }

        const int branchCount = 32;
        using var startGate = new ManualResetEventSlim(false);

        var branchTasks = Enumerable.Range(0, branchCount)
            .Select(branchId => Task.Run(() =>
            {
                startGate.Wait();
                var b1 = (ProgressLedger)baseLedger.WithEntry(
                    ProgressEntry.Create("task-branch", "exec", $"branch-{branchId}-step-1", progressMade: true));
                var b2 = (ProgressLedger)b1.WithEntry(
                    ProgressEntry.Create("task-branch", "exec", $"branch-{branchId}-step-2", progressMade: true));
                var b3 = (ProgressLedger)b2.WithEntry(
                    ProgressEntry.Create("task-branch", "exec", $"branch-{branchId}-step-3", progressMade: true));
                return (branchId, b1, b2, b3);
            }))
            .ToArray();

        startGate.Set();
        var branches = await Task.WhenAll(branchTasks);

        await Assert.That(baseLedger.Entries.Count).IsEqualTo(baseCount);
        for (var i = 0; i < baseCount; i++)
        {
            await Assert.That(baseLedger.Entries[i].Action).IsEqualTo($"base-{i}");
        }

        foreach (var (branchId, b1, b2, b3) in branches)
        {
            await Assert.That(b1.Entries.Count).IsEqualTo(baseCount + 1);
            await Assert.That(b2.Entries.Count).IsEqualTo(baseCount + 2);
            await Assert.That(b3.Entries.Count).IsEqualTo(baseCount + 3);

            await Assert.That(b1.Entries[baseCount].Action).IsEqualTo($"branch-{branchId}-step-1");
            await Assert.That(b2.Entries[baseCount].Action).IsEqualTo($"branch-{branchId}-step-1");
            await Assert.That(b2.Entries[baseCount + 1].Action).IsEqualTo($"branch-{branchId}-step-2");
            await Assert.That(b3.Entries[baseCount + 2].Action).IsEqualTo($"branch-{branchId}-step-3");
        }
    }

    /// <summary>
    /// Verifies that ProgressLedger.WithEntry stays below the 200-byte target even at 1,000+ entries.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ProgressLedger_WithEntryAt1000Entries_AllocatesUnder200Bytes()
    {
        var ledger = ProgressLedger.Create("task-ledger-alloc");
        var seedEntry = ProgressEntry.Create("task-1", "exec-1", "seed", progressMade: true);
        for (var i = 0; i < 1000; i++)
        {
            ledger = (ProgressLedger)ledger.WithEntry(seedEntry);
        }

        _ = ledger.WithEntry(seedEntry);

        var beforeFork = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 100; i++)
        {
            _ = ledger.WithEntry(seedEntry);
        }

        var forkedBytesPerOp = (GC.GetAllocatedBytesForCurrentThread() - beforeFork) / 100.0;

        var sequential = ledger;
        var beforeSeq = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 100; i++)
        {
            sequential = (ProgressLedger)sequential.WithEntry(seedEntry);
        }

        var seqBytesPerOp = (GC.GetAllocatedBytesForCurrentThread() - beforeSeq) / 100.0;

        await Assert.That(forkedBytesPerOp).IsLessThan(200.0);
        await Assert.That(seqBytesPerOp).IsLessThan(200.0);
        await Assert.That(sequential.Entries.Count).IsEqualTo(1100);
    }

    /// <summary>
    /// Verifies that ReadOnlyListSlice returned by GetRecentEntries spans chunk and overflow boundaries accurately.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ProgressLedger_GetRecentEntriesAcrossChunkAndOverflowBoundaries_PreservesExactOrder()
    {
        var ledger = ProgressLedger.Create("task-ledger-slice");
        for (var i = 0; i < 65; i++)
        {
            ledger = (ProgressLedger)ledger.WithEntry(
                ProgressEntry.Create("task-1", "exec-1", $"act-{i}", progressMade: true));
        }

        var forked = (ProgressLedger)ledger.WithEntry(
            ProgressEntry.Create("task-1", "exec-1", "act-65-a", progressMade: true));
        var forkedB = (ProgressLedger)ledger.WithEntry(
            ProgressEntry.Create("task-1", "exec-1", "act-65-b", progressMade: true));

        var slice = forkedB.GetRecentEntries(10);
        await Assert.That(slice.Count).IsEqualTo(10);
        await Assert.That(slice[0].Action).IsEqualTo("act-56");
        await Assert.That(slice[8].Action).IsEqualTo("act-64");
        await Assert.That(slice[9].Action).IsEqualTo("act-65-b");
        await Assert.That(forked.GetRecentEntries(1)[0].Action).IsEqualTo("act-65-a");

        var enumerated = slice.Select(e => e.Action).ToList();
        await Assert.That(enumerated.Count).IsEqualTo(10);
        await Assert.That(enumerated[^1]).IsEqualTo("act-65-b");
    }

    /// <summary>
    /// Verifies cryptographic SHA-256 parity across multi-kilobyte Unicode surrogate-pair descriptions
    /// that span multiple scratch buffer flushes.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TaskLedger_LongUnicodeSurrogatePairs_MatchesReferenceIncrementalSha256()
    {
        var emojiSegment = string.Concat(Enumerable.Repeat("αβγ😀🚀✨中文", 120));
        var tasks = new List<TaskEntry>();
        for (var i = 0; i < 40; i++)
        {
            tasks.Add(TaskEntry.CreateWithId($"task-{i:D4}-🔑", $"{emojiSegment}-{i}", priority: i % 5));
        }

        var request = $"Large request {emojiSegment}";
        var ledger = TaskLedger.Create(request, tasks);
        var expected = ComputeReferenceHash(request, tasks);

        await Assert.That(ledger.ContentHash).IsEqualTo(expected);
        await Assert.That(ledger.VerifyIntegrity()).IsTrue();
    }

    /// <summary>
    /// Verifies domain-separation collision resistance and tamper detection across with-expressions.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TaskLedger_BoundaryConcatenationAndTampering_DetectsMutationsAndZeroAllocsValidVerify()
    {
        var ledgerA = TaskLedger.Create(
            "req",
            [TaskEntry.CreateWithId("ab", "c")]);
        var ledgerB = TaskLedger.Create(
            "req",
            [TaskEntry.CreateWithId("a", "bc")]);

        await Assert.That(ledgerA.ContentHash).IsNotEqualTo(ledgerB.ContentHash);

        _ = ledgerA.VerifyIntegrity();
        var beforeBytes = GC.GetAllocatedBytesForCurrentThread();
        var valid = ledgerA.VerifyIntegrity();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - beforeBytes;

        await Assert.That(valid).IsTrue();
        await Assert.That(allocated).IsEqualTo(0);

        var tamperedHash = ledgerA with { ContentHash = new string('0', 64) };
        var tamperedRequest = ledgerA with { OriginalRequest = "tampered-req" };
        var tamperedTasks = ledgerA with { Tasks = [TaskEntry.CreateWithId("ab", "tampered")] };

        await Assert.That(tamperedHash.VerifyIntegrity()).IsFalse();
        await Assert.That(tamperedRequest.VerifyIntegrity()).IsFalse();
        await Assert.That(tamperedTasks.VerifyIntegrity()).IsFalse();
    }

    private static string ComputeReferenceHash(string originalRequest, IReadOnlyList<TaskEntry> tasks)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendRefString(hasher, originalRequest);
        Span<byte> countBytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(countBytes, tasks.Count);
        hasher.AppendData(countBytes);

        for (var i = 0; i < tasks.Count; i++)
        {
            AppendRefString(hasher, tasks[i].TaskId);
            AppendRefString(hasher, tasks[i].Description);
        }

        return Convert.ToHexStringLower(hasher.GetHashAndReset());
    }

    private static void AppendRefString(IncrementalHash hasher, string value)
    {
        Span<byte> lenBytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(lenBytes, value.Length);
        hasher.AppendData(lenBytes);
        hasher.AppendData(Encoding.UTF8.GetBytes(value));
    }
}
