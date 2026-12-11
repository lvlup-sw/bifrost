// =============================================================================
// <copyright file="DurableStartupReadiness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;

namespace Bifrost.Durable.Hosting;

internal sealed class DurableStartupReadiness(IEnumerable<DurableStartupReadiness.RequiredWarmer> requiredWarmers)
{
    private readonly ConcurrentDictionary<string, byte> remaining = new(
        requiredWarmers.Select(static item => KeyValuePair.Create(item.Key, (byte)1)),
        StringComparer.Ordinal);

    public bool IsReady => this.remaining.IsEmpty;

    public void MarkReady(string key) => this.remaining.TryRemove(key, out _);

    internal sealed record RequiredWarmer(string Key);
}
