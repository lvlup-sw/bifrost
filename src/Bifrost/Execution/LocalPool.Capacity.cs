using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    private readonly CapacityPlan? guarantees = limits.Capacity is { } policy
        ? new CapacityPlan(policy, limits.Concurrency, perTenantConcurrency, limits.FairnessKey?.Concurrency) : null;

    private Func<string, string?, int>? countActiveDelegate;

    private int CountActive(string owner, string? name)
    {
        if (!this.TryResolveTenantLocked(owner, out var queue))
        {
            return 0;
        }

        if (name is null)
        {
            return queue.Active;
        }

        return queue.TryResolveKeyLocked(name, out var k) ? k.Active : 0;
    }

    /// <summary>
    /// Selects the next capacity-eligible turn or parked operation under the pool gate.
    /// Dependency eligibility and capacity are rechecked after every start, including resumed attempts returning from a supplier wait.
    /// </summary>
    private bool TryCapacityTurn(int available, [NotNullWhen(true)] out TenantQueue? tenant, [NotNullWhen(true)] out KeyQueue? key)
    {
        tenant = null;
        key = null;
        var countFn = this.countActiveDelegate ??= this.CountActive;
        var plan = this.guarantees ?? throw new InvalidOperationException("Capacity guarantees must be configured before capacity turns run.");
        while (this.active < available)
        {
            var snapshot = plan.Measure(available, this.active, countFn, this.stopped);
            int best = -1;
            var resume = SelectBestParkedResume(this.parkedOperations, in snapshot, ref best);
            this.SelectBestReadyTurn(in snapshot, ref best, ref tenant, ref key, ref resume);

            if (resume is null)
            {
                return tenant is not null && key is not null;
            }

            if (!resume.Value.Resource.TryReserveOperation())
            {
                continue;
            }

            this.RestoreOperation(resume);
            resume.Value.Ready.TrySetResult();
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static LinkedListNode<ParkedOperation>? SelectBestParkedResume(
        Dictionary<LocalDependency, LinkedList<ParkedOperation>>? waits,
        in CapacityPlan.Snapshot snapshot,
        ref int best)
    {
        if (waits is null)
        {
            return null;
        }

        LinkedListNode<ParkedOperation>? resume = null;
        foreach (var pair in waits)
        {
            if (!pair.Key.CanResume)
            {
                continue;
            }

            for (var node = pair.Value.First; node is not null; node = node.Next)
            {
                var wait = node.Value;
                int rank = snapshot.Rank(wait.Tenant.Name, wait.Key.Name);
                if (rank <= best)
                {
                    continue;
                }

                resume = node;
                best = rank;
                if (best == 1)
                {
                    break;
                }
            }

            if (best == 1)
            {
                break;
            }
        }

        return resume;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SelectBestReadyTurn(
        in CapacityPlan.Snapshot snapshot,
        ref int best,
        ref TenantQueue? tenant,
        ref KeyQueue? key,
        ref LinkedListNode<ParkedOperation>? resume)
    {
        foreach (var candidate in this.turns)
        {
            if (best == 1)
            {
                break;
            }

            foreach (var ready in candidate.ReadyKeys)
            {
                int rank = snapshot.Rank(candidate.Name, ready.Name);
                if (rank <= best)
                {
                    continue;
                }

                best = rank;
                tenant = candidate;
                key = ready;
                resume = null;
                if (best == 1)
                {
                    break;
                }
            }
        }
    }
}
