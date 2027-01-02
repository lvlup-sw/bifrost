// =============================================================================
// <copyright file="WorkflowProgramResolver.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Bifrost.Caching;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;
using BitFaster.Caching;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// A program that the resolver found: a compiled activation that the host registered, or a published format 4 program
/// of a tenant. A closed type: decide with <see cref="Match{T}"/> (U-19).
/// </summary>
internal abstract class ResolvedProgram
{
    private ResolvedProgram()
    {
    }

    /// <summary>Gets the digest of the program.</summary>
    internal abstract string GraphDigest { get; }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(Func<WorkflowActivation, T> compiled, Func<Published, T> published);

    /// <summary>A compiled activation that the host registered in its <see cref="WorkflowActivationCatalog"/>.</summary>
    internal sealed class Compiled : ResolvedProgram
    {
        internal Compiled(WorkflowActivation activation) => this.Activation = activation;

        /// <summary>Gets the activation.</summary>
        internal WorkflowActivation Activation { get; }

        /// <inheritdoc/>
        internal override string GraphDigest => this.Activation.Manifest.GraphDigest;

        /// <inheritdoc/>
        internal override T Match<T>(Func<WorkflowActivation, T> compiled, Func<Published, T> published) => compiled(this.Activation);
    }

    /// <summary>A published format 4 program of one tenant, compiled from its exact bytes.</summary>
    internal sealed class Published : ResolvedProgram
    {
        internal Published(string tenant, CompiledService service)
        {
            this.Tenant = tenant;
            this.Service = service;
        }

        /// <summary>Gets the tenant that published the program.</summary>
        internal string Tenant { get; }

        /// <summary>Gets the compiled program.</summary>
        internal CompiledService Service { get; }

        /// <inheritdoc/>
        internal override string GraphDigest => this.Service.Digest;

        /// <summary>Takes a lease on the compiled functions of the program. The caller disposes it when the plan is no longer in use.</summary>
        /// <param name="cache">The cache of compiled programs.</param>
        /// <returns>The lease.</returns>
        internal PortableProgramCache.Lease AcquireFunctions(PortableProgramCache cache)
        {
            ArgumentNullException.ThrowIfNull(cache);
            return cache.Acquire(new PortableProgramKey(this.Tenant, this.Service.Digest, PortableProgramCache.SemanticsVersion), this.Service);
        }

        /// <inheritdoc/>
        internal override T Match<T>(Func<WorkflowActivation, T> compiled, Func<Published, T> published) => published(this);
    }
}

/// <summary>The program for a new run. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
internal abstract class ProgramStartResolution
{
    private ProgramStartResolution()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(Func<ResolvedProgram, string, T> ready, Func<T> noProgram, Func<T> retired);

    /// <summary>A new run starts on the program, and pins the program with the activation id.</summary>
    internal sealed class Ready(ResolvedProgram program, string activationId) : ProgramStartResolution
    {
        internal override T Match<T>(Func<ResolvedProgram, string, T> ready, Func<T> noProgram, Func<T> retired) => ready(program, activationId);
    }

    /// <summary>The tenant has no such program, or the service has no active program.</summary>
    internal sealed class NoProgram : ProgramStartResolution
    {
        internal override T Match<T>(Func<ResolvedProgram, string, T> ready, Func<T> noProgram, Func<T> retired) => noProgram();
    }

    /// <summary>The program is retired. It refuses new starts, and runs pinned to it go on.</summary>
    internal sealed class Retired : ProgramStartResolution
    {
        internal override T Match<T>(Func<ResolvedProgram, string, T> ready, Func<T> noProgram, Func<T> retired) => retired();
    }
}

/// <summary>
/// The one resolver from a tenant and an activation to a compiled program (DR-9). It serves the compiled activations of
/// the host and the published programs of each tenant, on both hosts.
/// </summary>
/// <remarks>
/// <para>
/// A pinned run resolves only to its own activation and digest. It never falls back to the current activation: a run
/// whose program the host cannot resolve is left alone, and the host writes no business outcome for it (DR-10).
/// </para>
/// <para>
/// A warm lookup is synchronous and allocates nothing. A program is immutable by its digest, so a published program
/// stays cached. On a miss the resolver takes the bytes that a snapshot read already returned
/// (<see cref="Admit"/>), so a fresh host resumes a pinned run with the snapshot read and the apply only; or it reads
/// the catalog in one exchange (<see cref="ResolvePinnedAsync"/>). The pointer and the retirement of a program change, so
/// the start view of a service is read again after <see cref="StartRefreshWindow"/>, or at once after
/// <see cref="Invalidate"/>. A warm start sends no query.
/// </para>
/// </remarks>
internal sealed class WorkflowProgramResolver
{
    /// <summary>The time after which a start reads the pointer and the retirement again, when no catalog notification arrived (DR-11).</summary>
    internal static readonly TimeSpan StartRefreshWindow = TimeSpan.FromMilliseconds(100);

    /// <summary>The tenant key of the compiled programs of the host in the cache. No tenant name is empty.</summary>
    private const string CompiledTenant = "";

    private const int ProgramCacheCapacity = 4_096;

    private static readonly ConditionalWeakTable<WorkflowActivationCatalog, WorkflowProgramResolver> ByCatalog = new();
    private static readonly ProgramStartResolution.NoProgram NoCompiledProgram = new();

    private readonly WorkflowActivationCatalog? compiled;
    private readonly ProgramRegistry? registry;
    private readonly TimeProvider clock;
    private readonly FrozenDictionary<string, ResolvedProgram.Compiled> compiledById;
    private readonly ProgramStartResolution.Ready? compiledStart;
    private readonly ICache<(string Tenant, string Digest), ResolvedProgram.Published> published =
        BoundedCache.Lru<(string Tenant, string Digest), ResolvedProgram.Published>(ProgramCacheCapacity);
    private readonly ICache<(string Tenant, ProgramService Service), StartView> pointers =
        BoundedCache.Lru<(string Tenant, ProgramService Service), StartView>(ProgramCacheCapacity);
    private readonly ICache<(string Tenant, string Digest), StartView> retirements =
        BoundedCache.Lru<(string Tenant, string Digest), StartView>(ProgramCacheCapacity);
    private readonly PortableProgramCache programs = new(PortableProgramCacheLimits.Default);
    private readonly ConcurrentDictionary<string, PortableProgramCache.Lease> compiledFunctions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> tenantInvalidations = new(StringComparer.Ordinal);
    private long allInvalidations;
    private long catalogReads;

    /// <summary>Initializes a new instance of the <see cref="WorkflowProgramResolver"/> class.</summary>
    /// <param name="compiled">The compiled activations of the host, or null when it has none.</param>
    /// <param name="registry">The program registry, or null when the host serves no published program.</param>
    /// <param name="clock">The clock of the refresh window, or null for the system clock. It makes no ownership decision.</param>
    internal WorkflowProgramResolver(WorkflowActivationCatalog? compiled, ProgramRegistry? registry, TimeProvider? clock = null)
    {
        this.compiled = compiled;
        this.registry = registry;
        this.clock = clock ?? TimeProvider.System;
        this.compiledById = (compiled?.Activations ?? [])
            .ToFrozenDictionary(static activation => activation.Manifest.Identity, static activation => new ResolvedProgram.Compiled(activation), StringComparer.Ordinal);
        this.compiledStart = compiled?.Current is { } current && this.compiledById.TryGetValue(current.Manifest.Identity, out var currentProgram)
            ? new ProgramStartResolution.Ready(currentProgram, current.Manifest.Identity)
            : null;
    }

    /// <summary>
    /// Gives the one resolver of a catalog of compiled activations. The host registration attaches the resolver that also
    /// serves published programs (<see cref="Attach"/>). Code that has only the catalog, such as the planners of the
    /// embedded host, gets the same resolver here, so each host has one resolver and one rule for a pinned run.
    /// </summary>
    /// <param name="catalog">The compiled activations of the host.</param>
    /// <returns>The resolver of the catalog.</returns>
    internal static WorkflowProgramResolver For(WorkflowActivationCatalog catalog)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        return ByCatalog.TryGetValue(catalog, out var held) ? held : ByCatalog.GetValue(catalog, static key => new WorkflowProgramResolver(key, null));
    }

    /// <summary>Makes a resolver with a registry and attaches it to its catalog, so that <see cref="For"/> returns it.</summary>
    /// <param name="compiled">The compiled activations of the host, or null when it has none.</param>
    /// <param name="registry">The program registry, or null when the host serves no published program.</param>
    /// <param name="clock">The clock of the refresh window, or null for the system clock.</param>
    /// <returns>The resolver.</returns>
    internal static WorkflowProgramResolver Attach(WorkflowActivationCatalog? compiled, ProgramRegistry? registry, TimeProvider? clock)
    {
        var resolver = new WorkflowProgramResolver(compiled, registry, clock);
        if (compiled is not null)
        {
            ByCatalog.AddOrUpdate(compiled, resolver);
        }

        return resolver;
    }

    /// <summary>
    /// Finds the compiled activation of a pinned run with no exchange: the activation must have the same identity and
    /// digest. It never gives the current activation in place of the pinned one.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="activationId">The activation id that the run pinned, or null.</param>
    /// <param name="graphDigest">The digest that the run pinned.</param>
    /// <returns>The activation, or null when the host does not hold it or the run pins a published program.</returns>
    internal WorkflowActivation? FindPinnedActivation(string tenant, string? activationId, string graphDigest) =>
        activationId is not null && this.TryResolvePinned(tenant, activationId, graphDigest, out var program)
            ? program.Match<WorkflowActivation?>(static activation => activation, static _ => null)
            : null;

    /// <summary>
    /// Finds the compiled program for a new run of a service with no exchange. The embedded host starts only the current
    /// activation of its compiled service.
    /// </summary>
    /// <param name="service">The key of the service.</param>
    /// <returns><see cref="ProgramStartResolution.Ready"/> for the compiled service, otherwise <see cref="ProgramStartResolution.NoProgram"/>.</returns>
    internal ProgramStartResolution ResolveCompiledStart(string service) =>
        this.compiledStart is { } start && string.Equals(this.compiled!.Current.Manifest.Service, service, StringComparison.Ordinal)
            ? start
            : NoCompiledProgram;

    /// <summary>
    /// Gives the compiled functions of a compiled format 4 activation from the cache of compiled programs. The first call
    /// compiles the program once and keeps its lease for the life of the resolver, because a compiled activation is part of
    /// the host and its plan is in use for as long as the host runs. A later call is one dictionary lookup.
    /// </summary>
    /// <param name="activation">An activation of the host.</param>
    /// <returns>The functions, or null for a legacy activation, which keeps its captured bindings.</returns>
    internal PortableFunctions? FunctionsOf(WorkflowActivation activation)
    {
        ArgumentNullException.ThrowIfNull(activation);
        if (activation.PortableService is not { } service)
        {
            return null;
        }

        var identity = activation.Manifest.Identity;
        if (this.compiledFunctions.TryGetValue(identity, out var held))
        {
            return held.Functions;
        }

        var key = new PortableProgramKey(CompiledTenant, service.Digest, PortableProgramCache.SemanticsVersion);
        using var candidate = ResourceAcquisition.Own(this.programs.Acquire(key, service));
        if (!this.compiledFunctions.TryAdd(identity, candidate.Value))
        {
            return this.compiledFunctions[identity].Functions;
        }

        candidate.CommitTo(this.compiledFunctions);
        return this.compiledFunctions[identity].Functions;
    }

    /// <summary>Gives the compiled functions of a published program from the cache of compiled programs.</summary>
    /// <param name="program">The published program.</param>
    /// <returns>The lease on the functions. The caller disposes it when the plan is no longer in use.</returns>
    internal PortableProgramCache.Lease AcquireFunctions(ResolvedProgram.Published program)
    {
        ArgumentNullException.ThrowIfNull(program);
        return program.AcquireFunctions(this.programs);
    }

    /// <summary>Gets the number of catalog reads that this resolver sent.</summary>
    internal long CatalogReads => Interlocked.Read(ref this.catalogReads);

    /// <summary>
    /// Finds the program of a pinned run with no exchange and no allocation. A compiled activation must have the same
    /// identity and digest. A published program must be held for the tenant with the same digest.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="activationId">The activation id that the run pinned.</param>
    /// <param name="graphDigest">The digest that the run pinned.</param>
    /// <param name="program">The program when the host holds it.</param>
    /// <returns>True when the host holds the program. False never means another program: the run is left alone.</returns>
    internal bool TryResolvePinned(string tenant, string activationId, string graphDigest, [NotNullWhen(true)] out ResolvedProgram? program)
    {
        if (this.compiledById.TryGetValue(activationId, out var activation)
            && string.Equals(activation.GraphDigest, graphDigest, StringComparison.Ordinal))
        {
            program = activation;
            return true;
        }

        if (this.published.TryGet((tenant, graphDigest), out var held))
        {
            program = held;
            return true;
        }

        program = null;
        return false;
    }

    /// <summary>
    /// Takes the bytes of a published program that a read returned, such as the program row of
    /// <c>read_workflow_snapshots_v1</c>, and holds the compiled program. The bytes must hash to the digest.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="graphDigest">The digest that the read named.</param>
    /// <param name="bytes">The exact bytes.</param>
    /// <returns>The program, or null when the bytes are not a format 4 program with that digest.</returns>
    internal ResolvedProgram.Published? Admit(string tenant, string graphDigest, byte[] bytes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(bytes);
        if (this.published.TryGet((tenant, graphDigest), out var held))
        {
            return held;
        }

        if (ProgramRegistry.CompileProgram(bytes) is not { } service || !string.Equals(service.Digest, graphDigest, StringComparison.Ordinal))
        {
            return null;
        }

        return this.published.GetOrAdd((tenant, graphDigest), static (key, compiled) => new ResolvedProgram.Published(key.Tenant, compiled), service);
    }

    /// <summary>Gives the digests of the published programs that the host holds for a tenant, for the held-digest argument of a read.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <returns>The digests.</returns>
    internal string[] HeldDigests(string tenant) =>
        [.. this.published.Where(tenant, static (tenant, entry) => string.Equals(entry.Key.Tenant, tenant, StringComparison.Ordinal)).Select(static entry => entry.Key.Digest)];

    /// <summary>
    /// Finds the program of a pinned run, and on a miss checks the optional shared artifact cache before reading
    /// the bytes of that digest from the catalog in one exchange. It never returns another program than the pinned one.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="activationId">The activation id that the run pinned.</param>
    /// <param name="graphDigest">The digest that the run pinned.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The program, or null when neither the host nor the catalog has it.</returns>
    internal async ValueTask<ResolvedProgram?> ResolvePinnedAsync(string tenant, string activationId, string graphDigest, CancellationToken cancellationToken)
    {
        if (this.TryResolvePinned(tenant, activationId, graphDigest, out var warm))
        {
            return warm;
        }

        if (this.registry is null || !IsDigest(graphDigest))
        {
            return null;
        }

        if (this.registry.ArtifactCache is { } artifactCache
            && await artifactCache.TryGetProgramBytesAsync(tenant, graphDigest, cancellationToken) is { } cachedBytes
            && this.Admit(tenant, graphDigest, cachedBytes) is { } admittedFromCache)
        {
            return admittedFromCache;
        }

        var view = await this.ReadAsync(tenant, new ProgramService(string.Empty, string.Empty), [graphDigest], cancellationToken);
        return view.Programs.FirstOrDefault(graphDigest, static (graphDigest, entry) => entry.Digest.Value == graphDigest) is { Bytes: { } bytes }
            ? this.Admit(tenant, graphDigest, bytes)
            : null;
    }

    /// <summary>
    /// Finds the program for a new run of a service. A compiled service of the host starts on its current activation. A
    /// published service starts on the program that its pointer names. The pointer is read again after the refresh
    /// window or an invalidation; a warm start sends no query.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="service">The service.</param>
    /// <param name="cancellationToken">A token that cancels a read.</param>
    /// <returns>The closed resolution.</returns>
    internal async ValueTask<ProgramStartResolution> ResolveStartAsync(string tenant, ProgramService service, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var compiledStart = this.ResolveCompiledStart(service.Key);
        if (compiledStart.Match(static (_, _) => true, static () => false, static () => false))
        {
            return compiledStart;
        }

        if (this.registry is null)
        {
            return new ProgramStartResolution.NoProgram();
        }

        if (this.registry.ArtifactCache is { } artifactCache)
        {
            return await this.ResolveStartThroughArtifactCacheAsync(tenant, service, artifactCache, cancellationToken);
        }

        var key = (tenant, service);
        if (!this.pointers.TryGet(key, out var view) || this.IsStale(view))
        {
            var stamp = this.ReadInvalidationStamp(tenant);
            var catalog = await this.ReadAsync(tenant, service, null, cancellationToken);
            view = await this.BuildStartViewAsync(tenant, catalog.Active, activationIdOverride: null, cancellationToken);
            this.TryCacheStartView(this.pointers, key, tenant, stamp, view);
        }

        return await this.ReadyAsync(tenant, view, activationIdOverride: null, cancellationToken);
    }

    /// <summary>
    /// Finds a named published program for a new run, such as a child that starts on the program of its parent. A
    /// retired program refuses the start. The retirement is read again after the refresh window or an invalidation.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="digest">The program.</param>
    /// <param name="activationId">The activation id that the new run pins.</param>
    /// <param name="cancellationToken">A token that cancels a read.</param>
    /// <returns>The closed resolution.</returns>
    internal async ValueTask<ProgramStartResolution> ResolveStartAsync(string tenant, ProgramDigest digest, string activationId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        if (this.registry is null)
        {
            return new ProgramStartResolution.NoProgram();
        }

        var key = (tenant, digest.Value);
        if (!this.retirements.TryGet(key, out var view) || this.IsStale(view))
        {
            var stamp = this.ReadInvalidationStamp(tenant);
            string[] held = this.published.TryGet(key, out _) ? [digest.Value] : [];
            var catalog = await this.ReadAsync(tenant, new ProgramService(string.Empty, string.Empty), [digest.Value], cancellationToken, held);
            var entry = catalog.Programs.FirstOrDefault(digest, static (digest, entry) => entry.Digest == digest);
            view = await this.BuildStartViewAsync(tenant, entry, activationId, cancellationToken);
            this.TryCacheStartView(this.retirements, key, tenant, stamp, view);
        }

        return await this.ReadyAsync(tenant, view, activationId, cancellationToken);
    }

    /// <summary>
    /// Drops the start views of a tenant, so that the next start reads the pointer and the retirement again. Call it
    /// after a local write of the catalog, and when a notification on <c>bifrost_catalog_changed</c> names the tenant.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    internal void Invalidate(string tenant)
    {
        this.tenantInvalidations.AddOrUpdate(tenant, 1L, static (_, current) => current + 1);
        foreach (var entry in this.pointers)
        {
            if (string.Equals(entry.Key.Tenant, tenant, StringComparison.Ordinal))
            {
                _ = this.pointers.TryRemove(entry);
            }
        }

        foreach (var entry in this.retirements)
        {
            if (string.Equals(entry.Key.Tenant, tenant, StringComparison.Ordinal))
            {
                _ = this.retirements.TryRemove(entry);
            }
        }
    }

    /// <summary>
    /// Drops the start views of every tenant. The catalog listener calls it after it connects again, because a
    /// notification can be lost while no session listens.
    /// </summary>
    internal void InvalidateAll()
    {
        Interlocked.Increment(ref this.allInvalidations);
        this.pointers.Clear();
        this.retirements.Clear();
    }

    private async ValueTask<ProgramStartResolution> ResolveStartThroughArtifactCacheAsync(
        string tenant,
        ProgramService service,
        IProgramArtifactCache artifactCache,
        CancellationToken cancellationToken)
    {
        var pointer = await artifactCache.TryGetServicePointerAsync(tenant, service, cancellationToken);
        if (pointer is null)
        {
            pointer = await this.LoadAndCacheServicePointerAsync(tenant, service, artifactCache, cancellationToken);
        }

        if (pointer.Digest is not { } digest)
        {
            return new ProgramStartResolution.NoProgram();
        }

        if (pointer.Retired)
        {
            return new ProgramStartResolution.Retired();
        }

        var resolved = await this.ResolvePinnedAsync(tenant, pointer.ActivationId ?? string.Empty, digest, cancellationToken);
        return resolved is not null && pointer.ActivationId is not null
            ? new ProgramStartResolution.Ready(resolved, pointer.ActivationId)
            : new ProgramStartResolution.NoProgram();
    }

    private async ValueTask<CachedServicePointer> LoadAndCacheServicePointerAsync(
        string tenant,
        ProgramService service,
        IProgramArtifactCache artifactCache,
        CancellationToken cancellationToken)
    {
        var localStamp = this.ReadInvalidationStamp(tenant);
        long epochBefore = await artifactCache.TryGetTenantEpochAsync(tenant, cancellationToken);
        var catalog = await this.ReadAsync(tenant, service, null, cancellationToken);
        long effectiveEpoch = Math.Max(catalog.Epoch, epochBefore);
        var pointer = catalog.Active is { } active
            ? new CachedServicePointer(active.Digest.Value, active.ActivationId, active.Retired, effectiveEpoch)
            : new CachedServicePointer(null, null, false, effectiveEpoch);
        if (catalog.Active is { Bytes: { } bytes } activeEntry)
        {
            _ = this.Admit(tenant, activeEntry.Digest.Value, bytes);
        }

        long epochAfter = await artifactCache.TryGetTenantEpochAsync(tenant, cancellationToken);
        if (this.ReadInvalidationStamp(tenant) == localStamp && epochAfter <= effectiveEpoch)
        {
            await artifactCache.SetServicePointerAsync(tenant, service, pointer, cancellationToken);
        }

        return pointer;
    }

    private async ValueTask<StartView> BuildStartViewAsync(
        string tenant,
        ProgramCatalogEntry? entry,
        string? activationIdOverride,
        CancellationToken cancellationToken)
    {
        long readAt = this.clock.GetTimestamp();
        if (entry is null)
        {
            return new StartView(readAt, null, null, false, null);
        }

        string digest = entry.Digest.Value;
        string? activationId = activationIdOverride is null ? entry.ActivationId : null;
        ResolvedProgram? program = entry.Retired
            ? null
            : this.ResolveViewProgram(tenant, digest, entry.Bytes)
                ?? await this.ResolvePinnedAsync(tenant, activationIdOverride ?? entry.ActivationId ?? string.Empty, digest, cancellationToken);
        return new StartView(readAt, digest, activationId, entry.Retired, program);
    }

    private static bool IsDigest(string value) =>
        value is { Length: 64 } && value.All(static c => c is (>= '0' and <= '9') or (>= 'a' and <= 'f'));

    internal (long All, long Tenant) ReadInvalidationStamp(string tenant) =>
        (Volatile.Read(ref this.allInvalidations), this.tenantInvalidations.GetValueOrDefault(tenant));

    private void TryCacheStartView<TKey>(
        ICache<TKey, StartView> cache,
        TKey key,
        string tenant,
        (long All, long Tenant) stamp,
        StartView view)
        where TKey : notnull
    {
        if (this.ReadInvalidationStamp(tenant) != stamp)
        {
            return;
        }

        cache.AddOrUpdate(key, view);
        if (this.ReadInvalidationStamp(tenant) != stamp)
        {
            _ = cache.TryRemove(KeyValuePair.Create(key, view));
        }
    }

    private async ValueTask<ProgramStartResolution> ReadyAsync(
        string tenant,
        StartView view,
        string? activationIdOverride,
        CancellationToken cancellationToken)
    {
        if (view.Digest is not { } digest)
        {
            return new ProgramStartResolution.NoProgram();
        }

        if (view.Retired)
        {
            return new ProgramStartResolution.Retired();
        }

        string? effectiveActivationId = activationIdOverride ?? view.ActivationId;
        if (effectiveActivationId is null)
        {
            return new ProgramStartResolution.NoProgram();
        }

        ResolvedProgram? program = view.Program
            ?? await this.ResolvePinnedAsync(tenant, effectiveActivationId, digest, cancellationToken);
        return program is not null
            ? new ProgramStartResolution.Ready(program, effectiveActivationId)
            : new ProgramStartResolution.NoProgram();
    }

    private ResolvedProgram? ResolveViewProgram(string tenant, string digest, byte[]? bytes)
    {
        if (this.published.TryGet((tenant, digest), out var held))
        {
            return held;
        }

        return bytes is not null ? this.Admit(tenant, digest, bytes) : null;
    }

    private bool IsStale(StartView view) => this.clock.GetElapsedTime(view.ReadAt) >= StartRefreshWindow;

    private async ValueTask<ProgramCatalogView> ReadAsync(
        string tenant, ProgramService service, string[]? digests, CancellationToken cancellationToken, string[]? held = null)
    {
        Interlocked.Increment(ref this.catalogReads);
        return await this.registry!.ReadCatalogAsync(tenant, service, digests, held ?? this.HeldDigests(tenant), cancellationToken);
    }

    /// <summary>A start view of the catalog: the program that a start would use, and when the view was read.</summary>
    private sealed record StartView(long ReadAt, string? Digest, string? ActivationId, bool Retired, ResolvedProgram? Program);
}
