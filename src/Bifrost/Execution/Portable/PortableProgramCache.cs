// -----------------------------------------------------------------------
// <copyright file="PortableProgramCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Bifrost.Concurrency;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Portable;

/// <summary>The identity of a compiled program in the cache: the tenant, the digest of the service and the version of the evaluator semantics.</summary>
/// <param name="Tenant">The tenant that asked for the program.</param>
/// <param name="Digest">The digest of the compiled service.</param>
/// <param name="Semantics">The version of the evaluator semantics that compiled the program.</param>
internal readonly record struct PortableProgramKey(string Tenant, string Digest, int Semantics);

/// <summary>The byte limits of <see cref="PortableProgramCache"/>.</summary>
/// <param name="HostBytes">The most bytes that all tenants together can hold.</param>
/// <param name="TenantBytes">The most bytes that one tenant can hold.</param>
internal readonly record struct PortableProgramCacheLimits(long HostBytes, long TenantBytes)
{
    /// <summary>Gets the starting limits: 256 MiB for the host and 64 MiB for each tenant.</summary>
    public static PortableProgramCacheLimits Default { get; } = new(256L << 20, 64L << 20);
}

/// <summary>
/// The cache of compiled programs. A program is found by tenant, digest and semantics version. Concurrent misses
/// for one key compile once, and a warm lookup is synchronous and allocates nothing.
/// </summary>
/// <remarks>
/// Each hit takes a <see cref="Lease"/> on the entry. An entry with a lease is never evicted, so a plan in use
/// stays valid until its lease ends. When a program does not fit within the limits after every entry without a
/// lease is evicted, it is not cached: the caller still gets a valid lease, and the cache holds no extra bytes.
/// The size of an entry is the estimate <see cref="PortableFunctions.RetainedBytes"/>.
/// </remarks>
internal sealed class PortableProgramCache
{
    /// <summary>The version of the evaluator semantics. A change to the meaning of a program raises it, and no old entry is found again.</summary>
    public const int SemanticsVersion = 1;

    /// <summary>The name of the counter of evictions. An alert rule reads it, and it has no label.</summary>
    internal const string EvictionsName = "bifrost.workflow.program_cache.evictions";

    private const int Evicted = int.MinValue;

    private static readonly Counter<long> EvictionCounter = ProcessLifetime.Own(new Meter("Bifrost.Dispatch.PostgreSql"))
        .Value.CreateCounter<long>(EvictionsName, "{program}");

    private readonly ConcurrentDictionary<PortableProgramKey, Entry> entries = new();
    private readonly List<Entry> admitted = [];
    private readonly Dictionary<string, long> tenantBytes = new(StringComparer.Ordinal);
    private readonly object gate = new();
    private readonly PortableProgramCacheLimits limits;
    private readonly Func<CompiledService, PortableFunctions> compiler;
    private long hostBytes;
    private long sequence;
    private long compiles;

    /// <summary>Initializes a new instance of the <see cref="PortableProgramCache"/> class.</summary>
    /// <param name="limits">The byte limits. The limit of a tenant is at most the limit of the host.</param>
    /// <param name="compiler">The compile step, or null for <see cref="PortableFunctions"/>. A test gives its own to hold a compile open.</param>
    public PortableProgramCache(PortableProgramCacheLimits limits, Func<CompiledService, PortableFunctions>? compiler = null)
    {
        if (limits.HostBytes <= 0 || limits.TenantBytes <= 0 || limits.TenantBytes > limits.HostBytes)
        {
            throw new ArgumentOutOfRangeException(nameof(limits), "Both limits must be positive, and the tenant limit cannot pass the host limit.");
        }

        this.limits = limits;
        this.compiler = compiler ?? (static service => new PortableFunctions(service));
    }

    /// <summary>Gets the number of times that a program was compiled.</summary>
    public long Compiles => Interlocked.Read(ref this.compiles);

    /// <summary>Gets the bytes that the cache holds for all tenants.</summary>
    public long HostBytes
    {
        get
        {
            lock (this.gate)
            {
                return this.hostBytes;
            }
        }
    }

    /// <summary>Gets the number of entries that the cache holds.</summary>
    public int Count
    {
        get
        {
            lock (this.gate)
            {
                return this.admitted.Count;
            }
        }
    }

    /// <summary>Gives the bytes that one tenant holds.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <returns>The bytes.</returns>
    public long BytesOf(string tenant)
    {
        lock (this.gate)
        {
            return this.tenantBytes.GetValueOrDefault(tenant);
        }
    }

    /// <summary>Takes a lease on a program that is already compiled. It does not allocate.</summary>
    /// <param name="key">The key.</param>
    /// <param name="lease">The lease when the program is in the cache.</param>
    /// <returns>True on a hit.</returns>
    public bool TryAcquire(in PortableProgramKey key, out Lease lease)
    {
        if (this.entries.TryGetValue(key, out var entry) && entry.Ready && entry.TryPin())
        {
            entry.Touch();
            lease = new Lease(entry);
            return true;
        }

        lease = default;
        return false;
    }

    /// <summary>Takes a lease on the program of a service. A miss compiles the program, once for all concurrent callers of the key.</summary>
    /// <param name="key">The key. Its digest must be the digest of the service.</param>
    /// <param name="service">A compiled format 4 service.</param>
    /// <returns>The lease. The caller disposes it when the plan is no longer in use.</returns>
    /// <exception cref="PortablePlanException">An expression of the service is not in the contract. Nothing is cached, and the next call tries again.</exception>
    public Lease Acquire(in PortableProgramKey key, CompiledService service)
    {
        ArgumentNullException.ThrowIfNull(service);
        if (!string.Equals(key.Digest, service.Digest, StringComparison.Ordinal))
        {
            throw new ArgumentException("The digest of the key is not the digest of the service.", nameof(key));
        }

        if (this.TryAcquire(key, out var warm))
        {
            return warm;
        }

        while (true)
        {
            var entry = this.entries.GetOrAdd(key, static current => new Entry(current));
            if (!entry.TryPin())
            {
                this.entries.TryRemove(new KeyValuePair<PortableProgramKey, Entry>(key, entry));
                continue;
            }

            try
            {
                this.Complete(entry, service);
            }
            catch
            {
                entry.Unpin();
                throw;
            }

            entry.Touch();
            return new Lease(entry);
        }
    }

    /// <summary>Compiles the program of an entry. One caller compiles. The others wait on the entry and take its result or its failure.</summary>
    private void Complete(Entry entry, CompiledService service)
    {
        lock (entry)
        {
            if (entry.Ready)
            {
                return;
            }

            if (entry.Failure is { } failure)
            {
                throw failure;
            }

            try
            {
                Interlocked.Increment(ref this.compiles);
                entry.Functions = this.compiler(service);
            }
            catch (PortablePlanException exception)
            {
                entry.Failure = exception;
                this.entries.TryRemove(new KeyValuePair<PortableProgramKey, Entry>(entry.Key, entry));
                throw;
            }

            entry.Bytes = entry.Functions.RetainedBytes;
            entry.Ready = true;
            this.Admit(entry);
        }
    }

    /// <summary>Counts the entry against the limits and evicts the oldest entries without a lease to make room. An entry that cannot fit is dropped from the cache.</summary>
    private void Admit(Entry entry)
    {
        lock (this.gate)
        {
            string tenant = entry.Key.Tenant;
            long own = this.tenantBytes.GetValueOrDefault(tenant);
            long tenantFree = this.Unpinned(tenant);
            long hostFree = this.Unpinned(null);
            bool fits = entry.Bytes <= this.limits.TenantBytes
                && entry.Bytes <= this.limits.HostBytes
                && own - tenantFree + entry.Bytes <= this.limits.TenantBytes
                && this.hostBytes - hostFree + entry.Bytes <= this.limits.HostBytes;
            if (fits)
            {
                this.EvictUntil(tenant, this.limits.TenantBytes - entry.Bytes);
                this.EvictUntil(null, this.limits.HostBytes - entry.Bytes);
                fits = this.tenantBytes.GetValueOrDefault(tenant) + entry.Bytes <= this.limits.TenantBytes
                    && this.hostBytes + entry.Bytes <= this.limits.HostBytes;
            }

            if (!fits)
            {
                this.entries.TryRemove(new KeyValuePair<PortableProgramKey, Entry>(entry.Key, entry));
                EvictionCounter.Add(1);
                return;
            }

            entry.Order = ++this.sequence;
            this.admitted.Add(entry);
            this.hostBytes += entry.Bytes;
            this.tenantBytes[tenant] = this.tenantBytes.GetValueOrDefault(tenant) + entry.Bytes;
        }
    }

    private long Unpinned(string? tenant)
    {
        long total = 0;
        foreach (var candidate in this.admitted)
        {
            if (candidate.Pins == 0 && (tenant is null || string.Equals(candidate.Key.Tenant, tenant, StringComparison.Ordinal)))
            {
                total += candidate.Bytes;
            }
        }

        return total;
    }

    /// <summary>
    /// Evicts the oldest entries of a scope until the scope holds at most the target. Only an entry with no pin is taken,
    /// through one atomic change of its count from zero to evicted. An entry that gets a pin first is skipped, and its
    /// bytes stay counted.
    /// </summary>
    private void EvictUntil(string? tenant, long target)
    {
        while (true)
        {
            long held = tenant is null ? this.hostBytes : this.tenantBytes.GetValueOrDefault(tenant);
            if (held <= target)
            {
                return;
            }

            Entry? oldest = this.FindOldestUnpinnedEntry(tenant);
            if (oldest is null)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref oldest.Pins, Evicted, 0) != 0)
            {
                continue;
            }

            this.admitted.Remove(oldest);
            this.entries.TryRemove(new KeyValuePair<PortableProgramKey, Entry>(oldest.Key, oldest));
            EvictionCounter.Add(1);
            this.hostBytes -= oldest.Bytes;
            long remaining = this.tenantBytes.GetValueOrDefault(oldest.Key.Tenant) - oldest.Bytes;
            if (remaining <= 0)
            {
                this.tenantBytes.Remove(oldest.Key.Tenant);
            }
            else
            {
                this.tenantBytes[oldest.Key.Tenant] = remaining;
            }
        }
    }

    private Entry? FindOldestUnpinnedEntry(string? tenant)
    {
        Entry? oldest = null;
        foreach (var candidate in this.admitted)
        {
            bool inScope = tenant is null || string.Equals(candidate.Key.Tenant, tenant, StringComparison.Ordinal);
            if (inScope
                && Volatile.Read(ref candidate.Pins) == 0
                && (oldest is null || candidate.Stamp < oldest.Stamp || (candidate.Stamp == oldest.Stamp && candidate.Order < oldest.Order)))
            {
                oldest = candidate;
            }
        }

        return oldest;
    }

    /// <summary>A hold on a cached program. While it is held, the entry is not evicted.</summary>
    internal readonly struct Lease : IDisposable
    {
        private readonly Entry? entry;

        internal Lease(Entry entry) => this.entry = entry;

        /// <summary>Gets the compiled functions.</summary>
        public PortableFunctions Functions => (this.entry ?? throw new InvalidOperationException("The lease is empty.")).Functions!;

        /// <summary>Ends the hold. Call it once for each lease.</summary>
        public void Dispose() => this.entry?.Unpin();
    }

    /// <summary>One cached program with its pin count and its use stamp.</summary>
    internal sealed class Entry(PortableProgramKey key)
    {
        internal int Pins;
        internal long Stamp = Environment.TickCount64;

        public PortableProgramKey Key { get; } = key;

        public PortableFunctions? Functions { get; set; }

        public PortablePlanException? Failure { get; set; }

        public long Bytes { get; set; }

        public long Order { get; set; }

        public volatile bool Ready;

        public bool TryPin()
        {
            int current = Volatile.Read(ref this.Pins);
            while (current >= 0)
            {
                int seen = Interlocked.CompareExchange(ref this.Pins, current + 1, current);
                if (seen == current)
                {
                    return true;
                }

                current = seen;
            }

            return false;
        }

        /// <summary>Ends one pin. A count of zero, or an evicted entry, is left as it is, so an extra call cannot wrap the count.</summary>
        public void Unpin()
        {
            int current = Volatile.Read(ref this.Pins);
            while (current > 0)
            {
                int seen = Interlocked.CompareExchange(ref this.Pins, current - 1, current);
                if (seen == current)
                {
                    return;
                }

                current = seen;
            }
        }

        public void Touch()
        {
            long now = Environment.TickCount64;
            if (now - Volatile.Read(ref this.Stamp) >= 1_000L)
            {
                Volatile.Write(ref this.Stamp, now);
            }
        }
    }
}
