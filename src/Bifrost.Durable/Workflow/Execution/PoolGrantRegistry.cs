// =============================================================================
// <copyright file="PoolGrantRegistry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Conventions;
using Bifrost.Execution.Continuation;
using BitFaster.Caching;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Linear, scoped dispatch token proving that exactly one active execution holds
/// <c>(RunId, Revision, Attempt, LeaseId)</c> on this host (U-10, U-14).
/// </summary>
[ResourcePrimitive]
[MustScopeResource]
internal readonly struct StepDispatchToken : IDisposable
{
    private readonly PoolGrantRegistry? owner;
    private readonly PoolGrantRegistry.ActiveEntry? entry;

    internal StepDispatchToken(PoolGrantRegistry owner, PoolGrantRegistry.ActiveEntry entry)
    {
        this.owner = owner;
        this.entry = entry;
    }

    internal bool IsValid => this.owner is not null && this.entry is not null;

    /// <summary>Marks this execution as yielded for a later recheck so a fresh lease may re-enter the same attempt.</summary>
    internal void MarkYielded() => this.entry?.MarkYielded();

    internal bool TryConsume(PoolGrantRegistry registry, Guid leaseId) =>
        ReferenceEquals(this.owner, registry) && this.entry is { } active && registry.TryEnter(active, leaseId);

    /// <inheritdoc/>
    public void Dispose() => this.owner?.Release(this.entry);
}

/// <summary>
/// Single-mint dispatch registry enforcing that at most one handler invocation executes for any
/// <c>(RunId, Revision, Attempt)</c> or <c>LeaseId</c> on a host, and that every call to
/// <see cref="IStepExecutor.ExecuteAsync"/> carries a live scoped <see cref="StepDispatchToken"/> (U-10, U-14).
/// </summary>
internal sealed class PoolGrantRegistry
{
    private const int RecentHighWaterCapacity = 65_536;

    private readonly ConcurrentDictionary<Guid, ActiveEntry> active = new();
    private readonly ConcurrentDictionary<Guid, ActiveEntry> leases = new();
    private readonly ICache<Guid, CompletedHighWater> completed = BoundedCache.Lru<Guid, CompletedHighWater>(RecentHighWaterCapacity);
    private readonly ICache<Guid, byte> consumedLeases = BoundedCache.Lru<Guid, byte>(RecentHighWaterCapacity);
    private long duplicateRejections;

    internal long DuplicateRejections => Interlocked.Read(ref this.duplicateRejections);

    internal int ActiveCount => this.active.Count;

    /// <summary>Derives a stable per-run registry identifier across work-id rotations and waits.</summary>
    internal static Guid DeriveRunId(WorkflowRunIdentity identity)
    {
        ArgumentNullException.ThrowIfNull(identity);
        string composite = string.Create(
            CultureInfo.InvariantCulture,
            $"run:{identity.Tenant}\0{identity.Workflow.Name}\0{identity.Workflow.Version}\0{identity.Scope}\0{identity.Generation}");
        return Utf8Sha256.DeterministicGuid(composite.AsSpan());
    }

    /// <summary>Derives a stable identifier for a standalone or document dispatch address.</summary>
    internal static Guid DeriveRunId(DispatchAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);
        string composite = string.Create(
            CultureInfo.InvariantCulture,
            $"addr:{address.Tenant}\0{address.Scope}\0{address.Generation}\0{address.InvocationId:N}");
        return Utf8Sha256.DeterministicGuid(composite.AsSpan());
    }

    /// <summary>
    /// Atomically mints a linear <see cref="StepDispatchToken"/> when no active execution holds <paramref name="runId"/>,
    /// <paramref name="leaseId"/> has never been consumed, and <c>(revision, attempt)</c> has not regressed behind a
    /// completed execution for the run. Returns a default invalid token when the dispatch is a duplicate or stale.
    /// </summary>
    internal StepDispatchToken TryActivate(Guid runId, int revision, int attempt, Guid leaseId)
    {
        if (runId == Guid.Empty || leaseId == Guid.Empty || revision < 0 || attempt < 1)
        {
            return default;
        }

        if (this.IsStaleOrDuplicate(runId, revision, attempt, leaseId))
        {
            Interlocked.Increment(ref this.duplicateRejections);
            return default;
        }

        var entry = new ActiveEntry(runId, revision, attempt, leaseId);
        if (!this.active.TryAdd(runId, entry))
        {
            Interlocked.Increment(ref this.duplicateRejections);
            return default;
        }

        if (!this.leases.TryAdd(leaseId, entry) || this.IsStaleOrDuplicate(runId, revision, attempt, leaseId))
        {
            this.leases.TryRemove(new KeyValuePair<Guid, ActiveEntry>(leaseId, entry));
            this.active.TryRemove(new KeyValuePair<Guid, ActiveEntry>(runId, entry));
            Interlocked.Increment(ref this.duplicateRejections);
            return default;
        }

        return new StepDispatchToken(this, entry);
    }

    /// <summary>Executes <paramref name="request"/> through <paramref name="executor"/> only under a live matching token.</summary>
    internal ValueTask<StepExecutionOutcome> ExecuteAsync(
        IStepExecutor executor,
        StepExecutionRequest request,
        in StepDispatchToken token,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(executor);
        ArgumentNullException.ThrowIfNull(request);
        if (!token.TryConsume(this, request.LeaseId))
        {
            throw new InvalidOperationException("Step execution requires an active StepDispatchToken matching the request lease.");
        }

        return executor.ExecuteAsync(request, cancellationToken);
    }

    /// <summary>
    /// Waits for any strictly older active execution of <paramref name="runId"/> on this host (for example, a stale
    /// lease that was just cancelled upon reclaim) to finish releasing its token before activating a newer lease.
    /// </summary>
    internal async ValueTask WaitForSupersededActiveAsync(
        Guid runId,
        int revision,
        int attempt,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        while (this.active.TryGetValue(runId, out var existing) && IsStrictlyNewer(existing, revision, attempt, leaseId))
        {
            await existing.WaitForReleaseAsync(cancellationToken);
        }
    }

    internal bool TryEnter(ActiveEntry entry, Guid leaseId) =>
        this.leases.TryGetValue(leaseId, out var owner) && ReferenceEquals(owner, entry) && entry.TryEnter();

    internal void Release(ActiveEntry? entry)
    {
        if (entry is null || !entry.TryComplete(out bool wasYielded))
        {
            return;
        }

        this.consumedLeases.AddOrUpdate(entry.LeaseId, 1);
        if (!wasYielded)
        {
            var next = new CompletedHighWater(entry.Revision, entry.Attempt);
            if (this.completed.TryGet(entry.RunId, out var existing))
            {
                next = MergeHighWater(existing, next);
            }

            this.completed.AddOrUpdate(entry.RunId, next);
        }

        this.leases.TryRemove(new KeyValuePair<Guid, ActiveEntry>(entry.LeaseId, entry));
        this.active.TryRemove(new KeyValuePair<Guid, ActiveEntry>(entry.RunId, entry));
        entry.SignalReleased();
    }

    private static bool IsStrictlyNewer(ActiveEntry existing, int revision, int attempt, Guid leaseId) =>
        existing.LeaseId != leaseId
        && (revision > existing.Revision || (revision == existing.Revision && attempt > existing.Attempt));

    private bool IsStaleOrDuplicate(Guid runId, int revision, int attempt, Guid leaseId)
    {
        if (this.consumedLeases.TryGet(leaseId, out _))
        {
            return true;
        }

        if (!this.completed.TryGet(runId, out var prior))
        {
            return false;
        }

        return revision < prior.Revision
            || (revision == prior.Revision && attempt < prior.Attempt);
    }

    private static CompletedHighWater MergeHighWater(CompletedHighWater existing, CompletedHighWater candidate)
    {
        if (candidate.Revision > existing.Revision)
        {
            return candidate;
        }

        if (candidate.Revision == existing.Revision && candidate.Attempt >= existing.Attempt)
        {
            return candidate;
        }

        return existing;
    }

    private readonly record struct CompletedHighWater(int Revision, int Attempt);

    internal sealed class ActiveEntry(Guid runId, int revision, int attempt, Guid leaseId)
    {
        private const int StateActive = 0;
        private const int StateYielded = 1;
        private const int StateCompleted = 2;

        private int state;
        private TaskCompletionSource? released;

        private int entered;

        internal Guid RunId { get; } = runId;

        internal int Revision { get; } = revision;

        internal int Attempt { get; } = attempt;

        internal Guid LeaseId { get; } = leaseId;

        internal bool TryEnter() =>
            Interlocked.CompareExchange(ref this.entered, 1, 0) == 0 && Volatile.Read(ref this.state) == StateActive;

        internal void MarkYielded() =>
            Interlocked.CompareExchange(ref this.state, StateYielded, StateActive);

        internal bool TryComplete(out bool wasYielded)
        {
            int previous = Interlocked.Exchange(ref this.state, StateCompleted);
            wasYielded = previous == StateYielded;
            return previous != StateCompleted;
        }

        internal Task WaitForReleaseAsync(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref this.state) == StateCompleted)
            {
                return Task.CompletedTask;
            }

            TaskCompletionSource? signal = Volatile.Read(ref this.released);
            if (signal is null)
            {
                var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                signal = Interlocked.CompareExchange(ref this.released, created, null) ?? created;
            }

            if (Volatile.Read(ref this.state) == StateCompleted)
            {
                signal.TrySetResult();
                return Task.CompletedTask;
            }

            return signal.Task.WaitAsync(cancellationToken);
        }

        internal void SignalReleased() =>
            Volatile.Read(ref this.released)?.TrySetResult();
    }
}
