using System.Collections.Immutable;
using System.Text;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>One independently submitted member. Its ID survives retries in a new group.</summary>
public sealed record BatchMember<T>(Guid Id, T Input);

/// <summary>The immutable members still eligible when the worker started.</summary>
public sealed record BatchRequest<T>(Guid Id, string Key, ImmutableArray<BatchMember<T>> Members);

/// <summary>The provider's disposition of one member.</summary>
public enum BatchDisposition
{
    /// <summary>The member succeeded and supplied a value.</summary>
    Succeeded,
    /// <summary>The member definitively failed.</summary>
    Failed,
    /// <summary>The provider proved this member safe to retry independently.</summary>
    Retry,
    /// <summary>The provider may have applied this member.</summary>
    ReviewRequired,
    /// <summary>Cancelled before a send or after a proven rejection.</summary>
    Cancelled,
    /// <summary>The item was no longer eligible at the next send.</summary>
    Expired,
}

/// <summary>A worker must return exactly one outcome per eligible member.</summary>
public sealed record BatchOutcome<T>(Guid Id, BatchDisposition Disposition, T? Value = default, string? Reason = null);

/// <summary>Why membership became immutable, independently of worker availability.</summary>
public enum BatchFlushReason
{
    /// <summary>The batch reached its item limit.</summary>
    Count,
    /// <summary>Another member would exceed the byte bound, or the batch filled it exactly.</summary>
    Bytes,
    /// <summary>The first member reached its maximum age.</summary>
    Age,
    /// <summary>Only the members explicitly marked safe to retry were included.</summary>
    Retry,
    /// <summary>The host requested an early flush.</summary>
    Drain,
    /// <summary>A member reached its reserved dispatch window.</summary>
    Deadline,
}

/// <summary>Host-owned typed key projection, codec and backpressure limits for a single job.</summary>
public sealed record BatchBinding<T>
{
    /// <summary>Gets the exact versioned selector ID in the manifest.</summary>
    public required string KeySelector { get; init; }

    /// <summary>Gets a deterministic key projection applied to a deserialized copy of the input.</summary>
    public required Func<T, string> Select { get; init; }

    /// <summary>Gets the member input codec.</summary>
    public required JsonTypeInfo<T> Input { get; init; }

    /// <summary>Gets the maximum outstanding member count per job on this host or in the shared store.</summary>
    public required int Pending { get; init; }

    /// <summary>Gets the maximum outstanding member count per partition.</summary>
    public required int PendingPerKey { get; init; }

    internal void Validate(BatchPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(Select);
        ArgumentNullException.ThrowIfNull(Input);
        if (!policy.IsValid || string.IsNullOrWhiteSpace(KeySelector) || KeySelector != policy.KeySelector ||
            PendingPerKey is < 1 || Pending < PendingPerKey)
            throw new ArgumentException("Batch binding must match the declared key and have positive nested pending limits.");
    }
}

internal static class BatchRules
{
    internal static bool IsKey(string? key) =>
        !string.IsNullOrWhiteSpace(key) && !key!.Contains('\0') && Encoding.UTF8.GetByteCount(key) <= 512;

    internal static DateTimeOffset FlushAt(BatchPolicy policy, DateTimeOffset due, DateTimeOffset deadline, DateTimeOffset now)
    {
        if (policy.FlushBeforeDeadline == TimeSpan.Zero) return due;
        var candidate = deadline - now <= policy.FlushBeforeDeadline ? now : deadline - policy.FlushBeforeDeadline;
        return candidate < due ? candidate : due;
    }

    internal static BatchFlushReason? Before(BatchPolicy policy, DateTimeOffset due, DateTimeOffset now, int bytes, int incoming)
    {
        if (now >= due)
        {
            return BatchFlushReason.Age;
        }

        return incoming > policy.MaxBytes - bytes ? BatchFlushReason.Bytes : null;
    }

    internal static BatchFlushReason? After(BatchPolicy policy, int count, int bytes)
    {
        if (count == policy.MaxItems)
        {
            return BatchFlushReason.Count;
        }

        return bytes == policy.MaxBytes ? BatchFlushReason.Bytes : null;
    }

    internal static bool Valid<T>(IEnumerable<Guid> expected, ImmutableArray<BatchOutcome<T>> results)
    {
        if (results.IsDefault) return false;
        var missing = expected.ToHashSet();
        return results.Length == missing.Count && results.All(missing, static (missing, item) => item is not null && missing.Remove(item.Id) &&
            item.Disposition is >= BatchDisposition.Succeeded and <= BatchDisposition.ReviewRequired && item.Reason is not { Length: > 512 } && item.Reason?.Contains('\0') != true);
    }
}
