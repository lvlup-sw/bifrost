using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text;

using Bifrost.Collections;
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
    private readonly (string Tenant, Owner Owner, (string Name, int Floor)[] Keys)[] ownerEntries;
    private readonly int keyedOwnerCount;
    private readonly int fallback;
    private readonly int keyLimit;
    private readonly CapacityMode mode;

    // Only shares with a non-null key reach the frozen dictionary. The null key denotes the tenant itself.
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
        var entries = new List<(string Tenant, Owner Owner, (string Name, int Floor)[] Keys)>();
        int keyedIdx = 0;
        long required = 0;
        foreach (var group in policy.Shares.GroupBy(share => share.Tenant, StringComparer.Ordinal))
        {
            var tenant = group.SingleOrDefault(share => share.Key is null);
            var keys = group.Where(share => share.Key is not null).ToFrozenDictionary(share => share.Key!, StringComparer.Ordinal);
            long floor = Math.Max(tenant?.Floor ?? 0, keys.Values.Sum(share => (long)share.Floor));
            int ceiling = tenant?.Ceiling ?? hard;
            if (floor > ceiling || keys.Values.Any(ceiling, static (ceiling, share) => share.Ceiling > ceiling) || (required += floor) > capacity)
                throw new ArgumentException("Nested guarantees must fit the tenant and total guarantees must fit the pool.", nameof(policy));
            int ownerKeyedSlot = keys.Count > 0 ? keyedIdx++ : -1;
            var owner = new Owner((int)floor, ceiling, keys, ownerKeyedSlot);
            tenants.Add(group.Key, owner);
            var keyFloors = keys.Count == 0
                ? []
                : keys.Select(kvp => (kvp.Key, kvp.Value.Floor)).ToArray();
            entries.Add((group.Key, owner, keyFloors));
        }

        this.owners = tenants.ToFrozenDictionary(StringComparer.Ordinal);
        this.ownerEntries = entries.ToArray();
        this.keyedOwnerCount = keyedIdx;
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

    private sealed record Owner(int Floor, int Ceiling, FrozenDictionary<string, CapacityShare> Keys, int KeyedIndex);

    // Count a tenant guarantee and its nested guarantees once. A busy sibling can leave an
    // unsatisfied key guarantee even when the tenant as a whole is already above its floor.
    internal readonly struct Snapshot
    {
        private readonly CapacityPlan plan;
        private readonly Func<string, string?, int> count;
        private readonly int[]? nestedOwed;
        private readonly bool protect;
        private readonly int free;
        private readonly int reserved;

        internal Snapshot(CapacityPlan plan, int slots, int used, Func<string, string?, int> count, bool draining)
        {
            this.plan = plan;
            this.count = count;
            this.protect = !draining && plan.mode == CapacityMode.Protected;
            this.free = slots - used;
            int[]? owedByKeyedOwner = null;
            int totalReserved = 0;
            var entries = plan.ownerEntries;
            for (int i = 0; i < entries.Length; i++)
            {
                ref readonly var entry = ref entries[i];
                int keys = SumKeyDeficits(entry.Tenant, entry.Keys, count);
                if (keys != 0)
                {
                    owedByKeyedOwner ??= new int[plan.keyedOwnerCount];
                    owedByKeyedOwner[entry.Owner.KeyedIndex] = keys;
                }

                int tenantDeficit = entry.Owner.Floor - count(entry.Tenant, null);
                totalReserved += Math.Max(keys, tenantDeficit);
            }

            this.nestedOwed = owedByKeyedOwner;
            this.reserved = totalReserved;
        }

        // Negative means blocked. Among eligible turns an owner precedes a borrower.
        internal int Rank(string tenant, string key)
        {
            if (free <= 0) return -1;
            int active = count(tenant, null);
            int keyed = count(tenant, key);
            if (!plan.owners.TryGetValue(tenant, out var owner))
            {
                int fallbackRemaining = plan.fallback - active;
                if (fallbackRemaining <= 0 || keyed >= plan.keyLimit) return -1;
                if (protect && free <= reserved) return -1;
                return 0;
            }

            int remaining = owner.Ceiling - active;
            int keyCeiling = owner.Keys.Count == 0
                ? plan.keyLimit
                : owner.Keys.GetValueOrDefault(key)?.Ceiling ?? Math.Min(plan.keyLimit, plan.fallback);
            if (remaining <= 0 || keyed >= keyCeiling) return -1;
            int owed = nestedOwed is not null && owner.KeyedIndex >= 0 ? nestedOwed[owner.KeyedIndex] : 0;
            int keyFloor = owner.Keys.Count == 0 ? 0 : owner.Keys.GetValueOrDefault(key)?.Floor ?? 0;
            bool keyDeficit = keyed < keyFloor;
            bool deficit = keyDeficit || owner.Floor - active > owed;
            if (protect && ((!keyDeficit && remaining <= owed) || (!deficit && free <= reserved))) return -1;
            return deficit ? 1 : 0;
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        private static int SumKeyDeficits(string tenant, (string Name, int Floor)[] keyFloors, Func<string, string?, int> count)
        {
            int keys = 0;
            for (int k = 0; k < keyFloors.Length; k++)
            {
                int deficit = keyFloors[k].Floor - count(tenant, keyFloors[k].Name);
                if (deficit > 0)
                {
                    keys += deficit;
                }
            }

            return keys;
        }
    }
}
