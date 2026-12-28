// =============================================================================
// <copyright file="ProcessLifetime.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.Loader;

namespace Bifrost.Concurrency;

/// <summary>
/// Keeps shared telemetry and gate maps alive until its assembly unloads. The default load context unloads at
/// process exit. A collectible host can release its registrations sooner without a process-wide event root.
/// </summary>
internal static class ProcessLifetime
{
    /// <summary>Registers a tracing source once and lends it to the emitting component.</summary>
    public static Registration<ActivitySource> Own(ActivitySource source) => new(source);

    /// <summary>Registers a meter once and lends it to the emitting component.</summary>
    public static Registration<Meter> Own(Meter meter) => new(meter);

    /// <summary>Registers a shared gate map. Individual gates are reclaimed when their last lease ends.</summary>
    public static Registration<KeyedAsyncMutex<TKey>> Own<TKey>(KeyedAsyncMutex<TKey> gates)
        where TKey : notnull => new(gates);

    /// <summary>The load context owns the registration until it releases the resource.</summary>
    internal sealed class Registration<T>
        where T : class, IDisposable
    {
        internal Registration(T value)
        {
            ArgumentNullException.ThrowIfNull(value);
            this.Value = value;
            var context = AssemblyLoadContext.GetLoadContext(typeof(ProcessLifetime).Assembly) ?? AssemblyLoadContext.Default;
            context.Unloading += this.Release;
        }

        /// <summary>Gets the borrowed resource.</summary>
        public T Value { get; }

        private void Release(AssemblyLoadContext context)
        {
            context.Unloading -= this.Release;
            this.Value.Dispose();
        }
    }
}
