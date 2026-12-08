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
public sealed class InMemoryAttemptStepMemoizer : IAttemptStepMemoizer
{
    private readonly ConcurrentDictionary<AttemptStepKey, Entry> entries = new();

    /// <summary>Gets the number of memoized sub-step entries currently stored.</summary>
    public int Count => this.entries.Count;

    /// <inheritdoc />
    public ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        cancellationToken.ThrowIfCancellationRequested();
        if (!this.entries.TryGetValue(key, out var entry))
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
        var candidate = new Entry(value.Clone(), schemaId);
        var winner = this.entries.GetOrAdd(key, candidate);
        ValidateSchema(key, winner.SchemaId, schemaId);
        return ValueTask.FromResult(winner.Value);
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
        cancellationToken.ThrowIfCancellationRequested();
        var serialized = JsonSerializer.SerializeToElement(computed, typeInfo);
        var committed = await memoizer.StoreIfAbsentAsync(key, serialized, schemaId, cancellationToken);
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
