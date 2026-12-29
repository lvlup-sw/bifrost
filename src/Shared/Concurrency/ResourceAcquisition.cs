// =============================================================================
// <copyright file="ResourceAcquisition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// Keeps a newly acquired resource scoped while it is configured. Transfer ownership only after
/// initialization succeeds. A constructor passed to <c>TransferTo</c> runs while cleanup is armed.
/// </summary>
[ResourcePrimitive]
internal static class ResourceAcquisition
{
    /// <summary>Protects a resource until its caller or a new owner takes responsibility for disposal.</summary>
    internal static Synchronous<T> Own<T>(T resource)
        where T : IDisposable => new(resource);

    /// <summary>Protects an asynchronously disposable resource until handoff.</summary>
    internal static Asynchronous<T> OwnAsync<T>(T resource)
        where T : IAsyncDisposable => new(resource);

    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Synchronous<T>(T resource) : IDisposable
        where T : IDisposable
    {
        private readonly Lease<T> lease = new(resource);

        internal T Value => this.lease.Value;

        internal T Transfer() => this.lease.Transfer();

        /// <summary>Commit an acquisition after a composite owner has accepted this resource.</summary>
        internal void CommitTo(object owner) => this.lease.TransferTo(owner);

        internal TOwner TransferTo<TOwner>(TOwner owner)
            where TOwner : notnull => this.lease.TransferTo(owner);

        /// <inheritdoc/>
        public void Dispose()
        {
            if (this.lease.TryTake(out var value))
            {
                value.Dispose();
            }
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Asynchronous<T>(T resource) : IAsyncDisposable
        where T : IAsyncDisposable
    {
        private readonly Lease<T> lease = new(resource);

        internal T Value => this.lease.Value;

        internal T Transfer() => this.lease.Transfer();

        /// <summary>Commit an acquisition after a composite owner has accepted this resource.</summary>
        internal void CommitTo(object owner) => this.lease.TransferTo(owner);

        internal TOwner TransferTo<TOwner>(TOwner owner)
            where TOwner : notnull => this.lease.TransferTo(owner);

        /// <inheritdoc/>
        public ValueTask DisposeAsync() => this.lease.TryTake(out var value) ? value.DisposeAsync() : default;
    }

    /// <summary>
    /// Copies share a single ownership decision. The generation prevents an old copy from detaching
    /// a later resource when the thread reuses its empty slot.
    /// </summary>
    private readonly struct Lease<T>
    {
        [ThreadStatic]
        private static Slot? cached;

        private readonly Slot? slot;
        private readonly long generation;

        internal Lease(T resource)
        {
            ArgumentNullException.ThrowIfNull(resource);
            this.slot = cached ?? new Slot();
            cached = null;
            this.slot.Resource = resource;
            this.generation = this.slot.Generation;
        }

        internal T Value => this.slot is { } state
            && state.Resource is { } resource
            && Volatile.Read(ref state.Generation) == this.generation
                ? resource
                : throw new ObjectDisposedException(nameof(ResourceAcquisition));

        internal T Transfer() => this.TryTake(out var value)
            ? value
            : throw new ObjectDisposedException(nameof(ResourceAcquisition));

        internal TOwner TransferTo<TOwner>(TOwner owner)
            where TOwner : notnull
        {
            ArgumentNullException.ThrowIfNull(owner);
            this.Transfer();
            return owner;
        }

        internal bool TryTake([NotNullWhen(true)] out T? value)
        {
            value = default;
            if (this.slot is not { } state ||
                Interlocked.CompareExchange(ref state.Generation, unchecked(this.generation + 1), this.generation) != this.generation)
            {
                return false;
            }

            value = state.Resource ?? throw new InvalidOperationException("A live acquisition must contain a resource.");
            state.Resource = default;
            cached ??= state;
            return true;
        }

        private sealed class Slot
        {
            internal long Generation;
            internal T? Resource;
        }
    }
}
