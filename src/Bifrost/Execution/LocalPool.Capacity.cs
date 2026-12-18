using System.Diagnostics.CodeAnalysis;

namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    private readonly CapacityPlan? guarantees = limits.Capacity is { } policy
        ? new CapacityPlan(policy, limits.Concurrency, perTenantConcurrency, limits.FairnessKey?.Concurrency) : null;

    private Func<string, string?, int>? countActiveDelegate;

    private int CountActive(string owner, string? name)
    {
        if (!this.TryResolveTenantLocked(owner, out var queue)) return 0;
        return name is null ? queue.Active : (queue.TryResolveKeyLocked(name, out var k) ? k.Active : 0);
    }

    // The caller owns the pool gate. Dependency eligibility and capacity are rechecked
    // after every start, including resumed attempts returning from a supplier wait.
    private bool TryCapacityTurn(int available, [NotNullWhen(true)] out TenantQueue? tenant, [NotNullWhen(true)] out KeyQueue? key)
    {
        tenant = null;
        key = null;
        var countFn = this.countActiveDelegate ??= this.CountActive;
        while (this.active < available)
        {
            var snapshot = this.guarantees!.Measure(available, this.active, countFn, this.stopped);
            int best = -1;
            LinkedListNode<ParkedOperation>? resume = null;
            if (this.parkedOperations is { } waits)
            {
                foreach (var pair in waits)
                {
                    if (!pair.Key.CanResume) continue;
                    for (var node = pair.Value.First; node is not null; node = node.Next)
                    {
                        var wait = node.Value;
                        int rank = snapshot.Rank(wait.Tenant.Name, wait.Key.Name);
                        if (rank <= best) continue;
                        resume = node;
                        best = rank;
                        if (best == 1) break;
                    }

                    if (best == 1) break;
                }
            }

            foreach (var candidate in this.turns)
            {
                if (best == 1) break;
                foreach (var ready in candidate.ReadyKeys)
                {
                    int rank = snapshot.Rank(candidate.Name, ready.Name);
                    if (rank <= best) continue;
                    best = rank;
                    tenant = candidate;
                    key = ready;
                    resume = null;
                    if (best == 1) break;
                }
            }

            if (resume is null) return tenant is not null && key is not null;
            if (!resume.Value.Resource.TryReserveOperation()) continue;
            this.RestoreOperation(resume);
            resume.Value.Ready.TrySetResult();
        }

        return false;
    }
}
