using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text;

namespace Bifrost.Execution;

/// <summary>Specifies whether unused guaranteed slots can be lent to other eligible work.</summary>
public enum CapacityMode
{
    /// <summary>Hold unused floors for their owners, even when those owners have no eligible work.</summary>
    Protected,

    /// <summary>Lend idle floors and prefer eligible owners at subsequent releases. Running work is never preempted.</summary>
    Elastic,
}

/// <summary>One tenant's share or the share of a key within that tenant. A ceiling is always a hard bound.</summary>
public sealed record CapacityShare(string Tenant, int Floor, int Ceiling, string? Key = null);

/// <summary>Versioned scheduling policy for a physical pool using exact tenant rotation.</summary>
/// <param name="Revision">Positive deployment revision. Every dispatcher for a pool must agree.</param>
/// <param name="Mode">How to treat idle guaranteed capacity.</param>
/// <param name="BestEffortCeiling">Hard limit per unregistered tenant and per unregistered key within a keyed roster.</param>
/// <param name="Shares">Unique owners. Key guarantees count toward their tenant's guarantee.</param>
public sealed record TenantCapacityPolicy(long Revision, CapacityMode Mode, int BestEffortCeiling, ImmutableArray<CapacityShare> Shares);

internal sealed class CapacityPlan
{
    private readonly FrozenDictionary<string, Owner> owners;
    private readonly int fallback;
    private readonly int keyLimit;
    private readonly CapacityMode mode;

    internal CapacityPlan(TenantCapacityPolicy policy, int capacity, int tenantLimit, int? keyLimit)
    {
        var hard = Math.Min(capacity, tenantLimit);
        if (policy.Revision <= 0 || !Enum.IsDefined(policy.Mode) || policy.BestEffortCeiling < 1 ||
            policy.BestEffortCeiling > hard || policy.Shares.IsDefaultOrEmpty || policy.Shares.Length > 4096)
            throw new ArgumentException("A capacity policy needs a positive revision, a valid default ceiling and 1 to 4096 owners.", nameof(policy));
        this.mode = policy.Mode;
        this.fallback = policy.BestEffortCeiling;
        this.keyLimit = keyLimit ?? hard;
        var distinct = new HashSet<(string, string?)>();
        foreach (var share in policy.Shares)
        {
            if (share is null || !Valid(share.Tenant) || !distinct.Add((share.Tenant, share.Key)) ||
                (share.Key is not null && (keyLimit is null || !Valid(share.Key) || share.Ceiling > keyLimit)) ||
                share.Floor < 0 || share.Floor > share.Ceiling || share.Ceiling < 1 || share.Ceiling > hard)
                throw new ArgumentException("Capacity owners must be unique and their floors and ceilings must fit the deployed caps.", nameof(policy));
        }

        var tenants = new Dictionary<string, Owner>(StringComparer.Ordinal);
        long required = 0;
        foreach (var group in policy.Shares.GroupBy(share => share.Tenant, StringComparer.Ordinal))
        {
            var tenant = group.SingleOrDefault(share => share.Key is null);
            var keys = group.Where(share => share.Key is not null).ToFrozenDictionary(share => share.Key!, StringComparer.Ordinal);
            long floor = Math.Max(tenant?.Floor ?? 0, keys.Values.Sum(share => (long)share.Floor));
            int ceiling = tenant?.Ceiling ?? hard;
            if (floor > ceiling || keys.Values.Any(share => share.Ceiling > ceiling) || (required += floor) > capacity)
                throw new ArgumentException("Nested guarantees must fit the tenant and total guarantees must fit the pool.", nameof(policy));
            tenants.Add(group.Key, new((int)floor, ceiling, keys));
        }

        this.owners = tenants.ToFrozenDictionary(StringComparer.Ordinal);
        Minimum = (int)required;
    }

    internal int Minimum { get; }

    internal int Ceiling(string tenant) => owners.GetValueOrDefault(tenant)?.Ceiling ?? fallback;

    internal int KeyCeiling(string tenant, string key)
    {
        if (!owners.TryGetValue(tenant, out var owner) || owner.Keys.Count == 0) return keyLimit;
        return owner.Keys.GetValueOrDefault(key)?.Ceiling ?? Math.Min(keyLimit, fallback);
    }

    internal int Floor(string tenant, string? key = null)
    {
        if (!owners.TryGetValue(tenant, out var owner)) return 0;
        return key is null ? owner.Floor : owner.Keys.GetValueOrDefault(key)?.Floor ?? 0;
    }

    internal Snapshot Measure(int slots, int used, Func<string, string?, int> count, bool draining = false) =>
        new(this, slots, used, count, draining);

    private static bool Valid(string name) =>
        !string.IsNullOrWhiteSpace(name) && !name.Contains('\0') && Encoding.UTF8.GetByteCount(name) <= 512;

    private sealed record Owner(int Floor, int Ceiling, FrozenDictionary<string, CapacityShare> Keys);

    // Count a tenant guarantee and its nested guarantees once. A busy sibling can leave an
    // unsatisfied key guarantee even when the tenant as a whole is already above its floor.
    internal sealed class Snapshot
    {
        private readonly CapacityPlan plan;
        private readonly Func<string, string?, int> count;
        private readonly Dictionary<string, int> nested = new(StringComparer.Ordinal);
        private readonly bool protect;
        private readonly int free;
        private readonly int reserved;

        internal Snapshot(CapacityPlan plan, int slots, int used, Func<string, string?, int> count, bool draining)
        {
            this.plan = plan;
            this.count = count;
            this.protect = !draining && plan.mode == CapacityMode.Protected;
            this.free = slots - used;
            foreach (var (tenant, owner) in plan.owners)
            {
                var keys = 0;
                foreach (var (name, share) in owner.Keys)
                    keys += Math.Max(0, share.Floor - count(tenant, name));
                if (keys != 0) this.nested.Add(tenant, keys);
                this.reserved += Math.Max(keys, owner.Floor - count(tenant, null));
            }
        }

        // Negative means blocked. Among eligible turns an owner precedes a borrower.
        internal int Rank(string tenant, string key)
        {
            int active = count(tenant, null);
            int keyed = count(tenant, key);
            int remaining = plan.Ceiling(tenant) - active;
            if (free <= 0 || remaining <= 0 || keyed >= plan.KeyCeiling(tenant, key)) return -1;
            int owed = nested.GetValueOrDefault(tenant);
            bool keyDeficit = keyed < plan.Floor(tenant, key);
            bool deficit = keyDeficit || plan.Floor(tenant) - active > owed;
            if (protect && ((!keyDeficit && remaining <= owed) || (!deficit && free <= reserved))) return -1;
            return deficit ? 1 : 0;
        }
    }
}
