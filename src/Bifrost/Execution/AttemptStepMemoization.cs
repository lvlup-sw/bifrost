// =============================================================================
// <copyright file="AttemptStepMemoization.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Execution;

/// <summary>Identifies a memoized sub-step scoped to an authorized tenant and stable effect root.</summary>
/// <param name="Tenant">The authoritative tenant partition.</param>
/// <param name="EffectScope">The stable effect identity preserved across retry attempts of the same visit.</param>
/// <param name="StepKey">The deterministic caller-supplied step key within the visit.</param>
public sealed record AttemptStepKey(string Tenant, string EffectScope, string StepKey);

/// <summary>Persists and replays serialized sub-step outcomes across retries of an authorized attempt.</summary>
public interface IAttemptStepMemoizer
{
    /// <summary>Reads a previously committed JSON step outcome for <paramref name="key"/>, or returns <see langword="null"/> when absent.</summary>
    ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default);

    /// <summary>Records a committed JSON step outcome for <paramref name="key"/> if no entry exists yet, returning the stored value.</summary>
    ValueTask<JsonElement> StoreIfAbsentAsync(
        AttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default);
}

/// <summary>Thread-safe in-process <see cref="IAttemptStepMemoizer"/> used by local execution pools and unit tests.</summary>
/// <remarks>
/// Entries are grouped by tenant and effect. A host releases an effect once its visit settles with
/// <see cref="ReleaseEffect"/>; as a backstop, the memoizer keeps at most a fixed number of effects and
/// evicts the oldest one first. An evicted effect only loses replay: a later retry runs its steps again.
/// </remarks>
public sealed class InMemoryAttemptStepMemoizer : IAttemptStepMemoizer
{
    private const int DefaultMaxEffects = 65_536;

    private readonly ConcurrentDictionary<(string Tenant, string EffectScope), ConcurrentDictionary<string, Entry>> effects = new();
    private readonly ConcurrentQueue<(string Tenant, string EffectScope)> admissionOrder = new();
    private readonly int maxEffects;

    /// <summary>Creates a memoizer that retains at most 65,536 effects.</summary>
    public InMemoryAttemptStepMemoizer()
        : this(DefaultMaxEffects)
    {
    }

    /// <summary>Creates a memoizer that retains at most <paramref name="maxEffects"/> effects, evicting the oldest first.</summary>
    /// <param name="maxEffects">The positive number of effects to retain.</param>
    public InMemoryAttemptStepMemoizer(int maxEffects)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxEffects);
        this.maxEffects = maxEffects;
    }

    /// <summary>Gets the number of memoized sub-step entries currently stored.</summary>
    public int Count => this.effects.Values.Sum(steps => steps.Count);

    /// <inheritdoc />
    public ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        cancellationToken.ThrowIfCancellationRequested();
        if (!this.effects.TryGetValue((key.Tenant, key.EffectScope), out var steps)
            || !steps.TryGetValue(key.StepKey, out var entry))
        {
            return ValueTask.FromResult<JsonElement?>(null);
        }

        ValidateSchema(key, entry.SchemaId, expectedSchemaId);
        return ValueTask.FromResult<JsonElement?>(entry.Value);
    }

    /// <inheritdoc />
    public ValueTask<JsonElement> StoreIfAbsentAsync(
        AttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        if (value.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("A memoized step outcome must be a defined JSON value.", nameof(value));
        }

        cancellationToken.ThrowIfCancellationRequested();
        var scope = (key.Tenant, key.EffectScope);
        var steps = this.effects.GetOrAdd(scope, this.AdmitEffect);
        var winner = steps.GetOrAdd(key.StepKey, new Entry(value.Clone(), schemaId));
        ValidateSchema(key, winner.SchemaId, schemaId);
        return ValueTask.FromResult(winner.Value);
    }

    /// <summary>Discards every memoized step of one effect, once the visit that owns it has settled.</summary>
    /// <param name="tenant">The tenant partition of the effect.</param>
    /// <param name="effectScope">The effect identity whose steps are released.</param>
    public void ReleaseEffect(string tenant, string effectScope)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(effectScope);
        this.effects.TryRemove((tenant, effectScope), out _);
    }

    private ConcurrentDictionary<string, Entry> AdmitEffect((string Tenant, string EffectScope) scope)
    {
        this.admissionOrder.Enqueue(scope);

        while (this.admissionOrder.Count > this.maxEffects && this.admissionOrder.TryDequeue(out var oldest))
        {
            if (oldest != scope)
            {
                this.effects.TryRemove(oldest, out _);
            }
        }

        return new ConcurrentDictionary<string, Entry>(StringComparer.Ordinal);
    }

    private static void ValidateKey(AttemptStepKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.EffectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StepKey);
    }

    private static void ValidateSchema(AttemptStepKey key, string? storedSchemaId, string? expectedSchemaId)
    {
        if (storedSchemaId is not null
            && expectedSchemaId is not null
            && !StringComparer.Ordinal.Equals(storedSchemaId, expectedSchemaId))
        {
            throw new InvalidOperationException(
                $"Memoized step '{key.StepKey}' under effect '{key.EffectScope}' was recorded with schema '{storedSchemaId}', not '{expectedSchemaId}'.");
        }
    }

    private readonly record struct Entry(JsonElement Value, string? SchemaId);
}

internal static class AttemptStepMemoizerRunner
{
    public static async ValueTask<T> RunAsync<T>(
        IAttemptStepMemoizer memoizer,
        AttemptStepKey key,
        JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action,
        string? schemaId,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var existing = await memoizer.TryReadAsync(key, schemaId, cancellationToken);
        if (existing is { } cached)
        {
            return DeserializeStepValue(cached, typeInfo);
        }

        var computed = await action(cancellationToken);
        var serialized = JsonSerializer.SerializeToElement(computed, typeInfo);

        var committed = await memoizer.StoreIfAbsentAsync(key, serialized, schemaId, CancellationToken.None);
        return DeserializeStepValue(committed, typeInfo);
    }

    private static T DeserializeStepValue<T>(JsonElement element, JsonTypeInfo<T> typeInfo)
    {
        if (element.ValueKind == JsonValueKind.Null)
        {
            return default!;
        }

        var value = element.Deserialize(typeInfo);
        return value is not null
            ? value
            : throw new InvalidOperationException($"The memoized step value could not be deserialized as '{typeof(T).Name}'.");
    }
}
