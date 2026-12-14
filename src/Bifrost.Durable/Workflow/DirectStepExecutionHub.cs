// =============================================================================
// <copyright file="DirectStepExecutionHub.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Threading.Channels;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Coordinates in-memory handoff of already-leased workflow step claims from committed start and fused outcome
/// transactions directly into <see cref="DirectStepExecutionService"/>.
/// </summary>
internal sealed class DirectStepExecutionHub
{
    private readonly ConcurrentDictionary<string, PoolRegistration> pools = new(StringComparer.Ordinal);

    public ChannelReader<ClaimedStepVisit> RegisterPool(string pool, TimeSpan leaseDuration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var registration = this.pools.GetOrAdd(
            pool,
            static (_, duration) =>
            {
                var channel = Channel.CreateUnbounded<ClaimedStepVisit>(new UnboundedChannelOptions
                {
                    SingleReader = true,
                    SingleWriter = false,
                    AllowSynchronousContinuations = false,
                });
                return new PoolRegistration(duration, channel);
            },
            leaseDuration);
        return registration.Channel.Reader;
    }

    public void UnregisterPool(string pool)
    {
        if (this.pools.TryRemove(pool, out var registration))
        {
            registration.Channel.Writer.TryComplete();
        }
    }

    public bool IsDirectPool(string pool) =>
        this.pools.ContainsKey(pool);

    public bool TryGetDirectLeaseDuration(WorkflowVisitDocument visit, out TimeSpan leaseDuration)
    {
        leaseDuration = default;
        if (visit.Origin?.Schedule is not null ||
            visit.ExternalWork is not null ||
            visit.Submission?.NotBefore is not null)
        {
            return false;
        }

        var limits = visit.Route.Limits;
        if (limits.RelaxedPriority is not null ||
            limits.FairnessKey is not null ||
            limits.VirtualPriority is not null ||
            limits.MaximumAdmissionWindow is not null)
        {
            return false;
        }

        if (!this.pools.TryGetValue(visit.Route.Pool, out var registration))
        {
            return false;
        }

        leaseDuration = registration.LeaseDuration;
        return true;
    }

    public void EnqueueCommitted(string pool, ClaimedStepVisit claim)
    {
        if (this.pools.TryGetValue(pool, out var registration))
        {
            registration.Channel.Writer.TryWrite(claim);
        }
    }

    private sealed record PoolRegistration(TimeSpan LeaseDuration, Channel<ClaimedStepVisit> Channel);
}
