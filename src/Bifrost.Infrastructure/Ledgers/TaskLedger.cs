// =============================================================================
// <copyright file="TaskLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Unicode;

using Bifrost.Abstractions;
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Orchestration.Ledgers;

using MemoryPack;

namespace Bifrost.Infrastructure.Ledgers;

/// <summary>
/// Represents the immutable task ledger containing the goal specification for a workflow.
/// </summary>
/// <remarks>
/// <para>
/// The task ledger defines WHAT needs to be done. It is created during the PLANNING phase
/// and remains append-only throughout the workflow. New tasks can be added but existing
/// tasks cannot be removed (though they can be marked as skipped).
/// </para>
/// <para>
/// Uses persistent tail-chunked task storage and zero-allocation incremental UTF-8 SHA-256
/// content hashing with cached integrity verification. Restored checkpoints can also use the
/// earlier MemoryPack content hash.
/// </para>
/// </remarks>
public sealed record TaskLedger : ITaskLedger
{
    private const int ScratchBufferSize = 1024;

    [ThreadStatic]
    private static IncrementalHash? t_incrementalSha256;

    private readonly string? _verifiedRequest;
    private readonly IReadOnlyList<TaskEntry>? _verifiedTasks;
    private readonly ContentDigest _verifiedDigest;
    private readonly bool _hasVerifiedDigest;
    private string? _contentHash;

    /// <summary>
    /// Initializes a new instance of the <see cref="TaskLedger"/> class.
    /// </summary>
    public TaskLedger()
    {
    }

    /// <remarks>
    /// The ledger keeps the 32-byte digest inline and makes the hexadecimal <see cref="ContentHash"/> text
    /// only when a caller reads it. It initializes the cache before marking the digest as verified.
    /// </remarks>
    [SetsRequiredMembers]
    private TaskLedger(
        string ledgerId,
        string originalRequest,
        IReadOnlyList<TaskEntry> tasks,
        DateTimeOffset createdAt,
        in ContentDigest digest,
        string? existingContentHash = null)
    {
        LedgerId = ledgerId;
        OriginalRequest = originalRequest;
        Tasks = tasks;
        CreatedAt = createdAt;
        ContentHash = null!;
        _verifiedRequest = originalRequest;
        _verifiedTasks = tasks;
        _verifiedDigest = digest;
        _hasVerifiedDigest = true;
        _contentHash = existingContentHash;
    }

    /// <inheritdoc />
    public required string LedgerId { get; init; }

    /// <inheritdoc />
    public required string OriginalRequest { get; init; }

    /// <inheritdoc />
    public required IReadOnlyList<TaskEntry> Tasks { get; init; }

    /// <inheritdoc />
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <inheritdoc />
    /// <remarks>
    /// A ledger made by <see cref="Create"/>, <see cref="WithTask"/> or <see cref="WithUpdatedTask"/> makes this text
    /// from its inline digest on the first read. An explicit null from a caller or serializer is an invalid hash.
    /// </remarks>
    public required string ContentHash
    {
        get => _contentHash ??= MaterializeContentHash();
        // A record copy already carries the digest. Explicitly clearing its hash must
        // invalidate the copy instead of asking the getter to regenerate the digest.
        init => _contentHash = value ?? (_hasVerifiedDigest ? string.Empty : null);
    }

    /// <summary>
    /// Creates a new task ledger from a user request and decomposed tasks.
    /// </summary>
    /// <param name="originalRequest">The original user request.</param>
    /// <param name="tasks">The decomposed tasks.</param>
    /// <returns>A new task ledger with computed content hash.</returns>
    /// <exception cref="ArgumentNullException">Thrown when originalRequest or tasks is null.</exception>
    public static TaskLedger Create(string originalRequest, IReadOnlyList<TaskEntry> tasks)
    {
        ArgumentNullException.ThrowIfNull(originalRequest, nameof(originalRequest));
        ArgumentNullException.ThrowIfNull(tasks, nameof(tasks));

        var ledgerId = $"ledger-{Guid.NewGuid():N}";
        var chunkedTasks = ChunkedAppendList<TaskEntry>.FromReadOnlyList(tasks);
        var digest = default(ContentDigest);
        ComputeContentDigest(originalRequest, chunkedTasks, digest);

        return new TaskLedger(
            ledgerId,
            originalRequest,
            chunkedTasks,
            DateTimeOffset.UtcNow,
            digest);
    }

    /// <inheritdoc />
    public ITaskLedger WithTask(TaskEntry task)
    {
        ArgumentNullException.ThrowIfNull(task, nameof(task));

        var baseTasks = Tasks as ChunkedAppendList<TaskEntry>
            ?? ChunkedAppendList<TaskEntry>.FromReadOnlyList(Tasks);
        var newTasks = baseTasks.AppendOne(task);
        var digest = default(ContentDigest);
        ComputeContentDigest(OriginalRequest, newTasks, digest);

        return new TaskLedger(
            LedgerId,
            OriginalRequest,
            newTasks,
            CreatedAt,
            digest);
    }

    /// <inheritdoc />
    public ITaskLedger WithUpdatedTask(string taskId, TaskEntry updatedTask)
    {
        ArgumentNullException.ThrowIfNull(taskId, nameof(taskId));
        ArgumentNullException.ThrowIfNull(updatedTask, nameof(updatedTask));

        var baseTasks = Tasks as ChunkedAppendList<TaskEntry>
            ?? ChunkedAppendList<TaskEntry>.FromReadOnlyList(Tasks);

        var newTasks = baseTasks.ReplaceMatching(
            taskId,
            static (entry, targetId) => string.Equals(entry.TaskId, targetId, StringComparison.Ordinal),
            updatedTask,
            static (existing, replacement) =>
                string.Equals(existing.TaskId, replacement.TaskId, StringComparison.Ordinal)
                && string.Equals(existing.Description, replacement.Description, StringComparison.Ordinal),
            out var found,
            out var allPreservedDigest);

        if (!found)
        {
            throw new KeyNotFoundException($"Task with ID '{taskId}' not found in ledger.");
        }

        if (allPreservedDigest
            && _hasVerifiedDigest
            && ReferenceEquals(_verifiedRequest, OriginalRequest)
            && ReferenceEquals(_verifiedTasks, Tasks))
        {
            var reusedHash = _contentHash is { Length: SHA256.HashSizeInBytes * 2 } cached
                && MatchesDigest(cached, _verifiedDigest)
                ? cached
                : null;

            return new TaskLedger(
                LedgerId,
                OriginalRequest,
                newTasks,
                CreatedAt,
                _verifiedDigest,
                reusedHash);
        }

        var digest = default(ContentDigest);
        ComputeContentDigest(OriginalRequest, newTasks, digest);

        return new TaskLedger(
            LedgerId,
            OriginalRequest,
            newTasks,
            CreatedAt,
            digest);
    }

    /// <inheritdoc />
    public IEnumerable<TaskEntry> GetReadyTasks()
    {
        var tasks = Tasks;
        var count = tasks.Count;
        if (count == 0)
        {
            return Array.Empty<TaskEntry>();
        }

        var completedIds = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < count; i++)
        {
            var t = tasks[i];
            if (t.Status == WorkflowTaskStatus.Completed)
            {
                completedIds.Add(t.TaskId);
            }
        }

        var ready = new List<TaskEntry>();
        for (var i = 0; i < count; i++)
        {
            var t = tasks[i];
            if (t.IsReadyToExecute(completedIds))
            {
                ready.Add(t);
            }
        }

        var readyCount = ready.Count;
        if (readyCount <= 1)
        {
            return ready;
        }

        if (readyCount <= 32)
        {
            InsertionSortReadyByPriority(ready, readyCount);
            return ready;
        }

        using var lease = PooledArrayLease<(TaskEntry Entry, int Order)>.Rent(readyCount);
        var rented = lease.RawArray;
        for (var i = 0; i < readyCount; i++)
        {
            rented[i] = (ready[i], i);
        }

        Array.Sort(rented, 0, readyCount, s_readyPriorityOrderComparer);

        for (var i = 0; i < readyCount; i++)
        {
            ready[i] = rented[i].Entry;
        }

        return ready;
    }

    private static void InsertionSortReadyByPriority(List<TaskEntry> ready, int readyCount)
    {
        for (var i = 1; i < readyCount; i++)
        {
            var current = ready[i];
            var currentPriority = current.Priority;
            var j = i - 1;
            while (j >= 0 && ready[j].Priority < currentPriority)
            {
                ready[j + 1] = ready[j];
                j--;
            }

            ready[j + 1] = current;
        }
    }

    private static readonly IComparer<(TaskEntry Entry, int Order)> s_readyPriorityOrderComparer =
        Comparer<(TaskEntry Entry, int Order)>.Create(static (left, right) =>
        {
            var priorityComparison = right.Entry.Priority.CompareTo(left.Entry.Priority);
            return priorityComparison != 0 ? priorityComparison : left.Order.CompareTo(right.Order);
        });

    /// <inheritdoc />
    public bool IsComplete()
    {
        var tasks = Tasks;
        var count = tasks.Count;
        for (var i = 0; i < count; i++)
        {
            var status = tasks[i].Status;
            if (status != WorkflowTaskStatus.Completed
                && status != WorkflowTaskStatus.Skipped
                && status != WorkflowTaskStatus.Failed)
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public bool VerifyIntegrity()
    {
        if (!_hasVerifiedDigest && _contentHash is null)
        {
            return false;
        }

        if (_hasVerifiedDigest
            && ReferenceEquals(_verifiedRequest, OriginalRequest)
            && ReferenceEquals(_verifiedTasks, Tasks))
        {
            return _contentHash is null || MatchesDigest(_contentHash, _verifiedDigest);
        }

        var computedHash = ComputeContentHash(OriginalRequest, Tasks);
        if (string.Equals(ContentHash, computedHash, StringComparison.Ordinal))
        {
            return true;
        }

        var legacyContent = new TaskLedgerHashContent
        {
            OriginalRequest = OriginalRequest,
            TaskIds = Tasks.Select(task => task.TaskId).ToList(),
            TaskDescriptions = Tasks.Select(task => task.Description).ToList(),
        };
        string legacyHex = Utf8Sha256.HexLower(MemoryPackSerializer.Serialize(legacyContent));
        return string.Equals(ContentHash, legacyHex, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public bool Equals(TaskLedger? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        return string.Equals(LedgerId, other.LedgerId, StringComparison.Ordinal)
            && string.Equals(OriginalRequest, other.OriginalRequest, StringComparison.Ordinal)
            && EqualityComparer<IReadOnlyList<TaskEntry>>.Default.Equals(Tasks, other.Tasks)
            && CreatedAt.Equals(other.CreatedAt)
            && string.Equals(ContentHash, other.ContentHash, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(LedgerId, OriginalRequest, Tasks, CreatedAt, ContentHash);
    }

    /// <summary>
    /// Computes the length-prefixed UTF-8 SHA-256 content hash with zero intermediate heap allocations.
    /// </summary>
    /// <param name="originalRequest">The original request text.</param>
    /// <param name="tasks">The ordered task entries.</param>
    /// <returns>The 64-character lowercase hexadecimal SHA-256 digest.</returns>
    internal static string ComputeContentHash(string originalRequest, IReadOnlyList<TaskEntry> tasks)
    {
        var digest = default(ContentDigest);
        ComputeContentDigest(originalRequest, tasks, digest);
        return Convert.ToHexStringLower(digest);
    }

    /// <summary>
    /// Computes the length-prefixed UTF-8 SHA-256 content digest into <paramref name="digest"/> with no heap allocation.
    /// </summary>
    /// <param name="originalRequest">The original request text.</param>
    /// <param name="tasks">The ordered task entries.</param>
    /// <param name="digest">Receives the 32-byte SHA-256 digest.</param>
    internal static void ComputeContentDigest(string originalRequest, IReadOnlyList<TaskEntry> tasks, Span<byte> digest) =>
        PooledIncrementalSha256Scope.Compute(originalRequest, tasks, digest);

    private static void AppendChunkedTasks(
        ChunkedAppendList<TaskEntry> chunked,
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        var chunks = chunked.FullChunks;
        for (var c = 0; c < chunks.Length; c++)
        {
            AppendTaskSpan(chunks[c], scratch, ref pos, ref hashScope);
        }

        AppendTaskSpan(chunked.TailSpan, scratch, ref pos, ref hashScope);

        if (chunked.OverflowItem is not { } overflow)
        {
            return;
        }

        AppendLengthPrefixedUtf8(overflow.TaskId, scratch, ref pos, ref hashScope);
        AppendLengthPrefixedUtf8(overflow.Description, scratch, ref pos, ref hashScope);
    }

    private static void AppendTaskSpan(
        ReadOnlySpan<TaskEntry> block,
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        for (var i = 0; i < block.Length; i++)
        {
            var entry = block[i];
            AppendLengthPrefixedUtf8(entry.TaskId, scratch, ref pos, ref hashScope);
            AppendLengthPrefixedUtf8(entry.Description, scratch, ref pos, ref hashScope);
        }
    }

    private static void AppendListTasks(
        IReadOnlyList<TaskEntry> tasks,
        int taskCount,
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        for (var i = 0; i < taskCount; i++)
        {
            var entry = tasks[i];
            AppendLengthPrefixedUtf8(entry.TaskId, scratch, ref pos, ref hashScope);
            AppendLengthPrefixedUtf8(entry.Description, scratch, ref pos, ref hashScope);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AppendInt32(
        int value,
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        if (pos + sizeof(int) > scratch.Length)
        {
            FlushScratch(scratch, ref pos, ref hashScope);
        }

        BinaryPrimitives.WriteInt32LittleEndian(scratch[pos..], value);
        pos += sizeof(int);
    }

    private static void AppendLengthPrefixedUtf8(
        string value,
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        AppendInt32(value.Length, scratch, ref pos, ref hashScope);
        if (value.Length == 0)
        {
            return;
        }

        var remaining = value.AsSpan();
        while (!remaining.IsEmpty)
        {
            if (scratch.Length - pos < 4)
            {
                FlushScratch(scratch, ref pos, ref hashScope);
            }

            var status = Utf8.FromUtf16(
                remaining,
                scratch[pos..],
                out var charsRead,
                out var bytesWritten,
                replaceInvalidSequences: false);

            if (status == OperationStatus.InvalidData)
            {
                throw new System.Text.EncoderFallbackException("Malformed UTF-16 encountered while hashing task ledger.");
            }

            pos += bytesWritten;
            remaining = remaining[charsRead..];

            if (status == OperationStatus.DestinationTooSmall)
            {
                FlushScratch(scratch, ref pos, ref hashScope);
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void FlushScratch(
        Span<byte> scratch,
        ref int pos,
        ref PooledIncrementalSha256Scope hashScope)
    {
        var hasher = hashScope.EnsureHasher();
        if (pos <= 0)
        {
            return;
        }

        hasher.AppendData(scratch[..pos]);
        pos = 0;
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct PooledIncrementalSha256Scope : IDisposable
    {
        private IncrementalHash? hasher;
        private bool hasherReset;

        public static void Compute(string originalRequest, IReadOnlyList<TaskEntry> tasks, Span<byte> digest)
        {
            Span<byte> scratch = stackalloc byte[ScratchBufferSize];
            var pos = 0;
            var hashScope = default(PooledIncrementalSha256Scope);
            try
            {
                AppendLengthPrefixedUtf8(originalRequest, scratch, ref pos, ref hashScope);
                var taskCount = tasks.Count;
                AppendInt32(taskCount, scratch, ref pos, ref hashScope);

                if (tasks is ChunkedAppendList<TaskEntry> chunked)
                {
                    AppendChunkedTasks(chunked, scratch, ref pos, ref hashScope);
                }
                else
                {
                    AppendListTasks(tasks, taskCount, scratch, ref pos, ref hashScope);
                }

                hashScope.FinalizeDigest(scratch[..pos], digest);
            }
            finally
            {
                hashScope.Dispose();
            }
        }

        public IncrementalHash EnsureHasher()
        {
            if (this.hasher is not null)
            {
                return this.hasher;
            }

            var cached = t_incrementalSha256;
            if (cached is not null)
            {
                t_incrementalSha256 = null;
                this.hasher = cached;
                return cached;
            }

            var created = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            this.hasher = created;
            return created;
        }

        public void FinalizeDigest(ReadOnlySpan<byte> tailBytes, Span<byte> digest)
        {
            if (this.hasher is null)
            {
                SHA256.HashData(tailBytes, digest);
                return;
            }

            if (!tailBytes.IsEmpty)
            {
                this.hasher.AppendData(tailBytes);
            }

            this.hasher.GetHashAndReset(digest);
            this.hasherReset = true;
        }

        public void Dispose()
        {
            var active = this.hasher;
            this.hasher = null;
            if (active is null)
            {
                return;
            }

            if (this.hasherReset && t_incrementalSha256 is null)
            {
                t_incrementalSha256 = active;
                return;
            }

            active.Dispose();
        }
    }

    private static bool MatchesDigest(string contentHash, in ContentDigest digest)
    {
        Span<char> expected = stackalloc char[SHA256.HashSizeInBytes * 2];
        _ = Convert.TryToHexStringLower(digest, expected, out _);
        return contentHash.AsSpan().SequenceEqual(expected);
    }

    private string MaterializeContentHash()
    {
        if (!_hasVerifiedDigest)
        {
            throw new InvalidOperationException("The task ledger has no content hash.");
        }

        return Convert.ToHexStringLower(_verifiedDigest);
    }

    /// <summary>
    /// The 32-byte SHA-256 content digest, stored inline in the ledger object.
    /// </summary>
    [InlineArray(SHA256.HashSizeInBytes)]
    internal struct ContentDigest
    {
        private byte _element0;
    }
}
