// =============================================================================
// <copyright file="AttemptStepMemoization.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using EffectScope = (string Tenant, string EffectScope);
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Concurrency;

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
/// <see cref="ReleaseEffect"/>; the memoizer retains a bounded number of inactive effects and
/// evicts the oldest one first. An evicted effect only loses replay: a later retry runs its steps again.
/// </remarks>
public sealed class InMemoryAttemptStepMemoizer : IAttemptStepMemoizer
{
    private const int DefaultMaxEffects = 65_536;

    private readonly ConcurrentDictionary<(string Tenant, string EffectScope), ConcurrentDictionary<string, Entry>> effects = new();
    private readonly ConcurrentDictionary<(string Tenant, Guid EffectId), byte> trackedGuidScopes = new();
    private readonly Lock retention = new();
    private readonly LinkedList<EffectScope> inactive = [];
    private readonly Dictionary<EffectScope, LinkedListNode<EffectScope>> retained = [];
    private readonly Dictionary<EffectScope, (int Count, bool Release)> active = [];
    private readonly int maxEffects;
    private int effectsCount;
    private int trackedScopes;

    /// <summary>Creates a memoizer that retains at most 65,536 inactive effects.</summary>
    public InMemoryAttemptStepMemoizer()
        : this(DefaultMaxEffects)
    {
    }

    /// <summary>Creates a memoizer that retains at most <paramref name="maxEffects"/> inactive effects, evicting the oldest first.</summary>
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

        RequireOrdinaryStep(entry);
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
        var steps = this.GetSteps(scope);
        if (!steps.TryGetValue(key.StepKey, out var winner))
        {
            winner = steps.GetOrAdd(
                key.StepKey,
                static (_, arg) => new Entry(arg.Value.Clone(), arg.SchemaId),
                (Value: value, SchemaId: schemaId));
        }

        RequireOrdinaryStep(winner);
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
        if (Volatile.Read(ref this.trackedScopes) == 0)
        {
            return;
        }

        this.ReleaseEffectCore(tenant, effectScope);
    }

    internal void ReleaseEffect(string tenant, Guid effectId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        if (Volatile.Read(ref this.trackedScopes) == 0 || !this.trackedGuidScopes.ContainsKey((tenant, effectId)))
        {
            return;
        }

        this.ReleaseEffectCore(tenant, effectId.ToString("N"));
    }

    private void ReleaseEffectCore(string tenant, string effectScope)
    {
        lock (this.retention)
        {
            var key = (tenant, effectScope);
            if (this.active.TryGetValue(key, out var pins))
            {
                this.active[key] = (pins.Count, true);
                return;
            }

            if (this.retained.Remove(key, out var node)) this.inactive.Remove(node);
            this.RemoveEffect(key);
            this.UntrackGuidScopeIfAbsentLocked(key);
            this.PublishTrackedScopes();
        }
    }

    // A metered attempt pins its whole effect until every sibling callback and duplicate attempt drains.
    internal void Pin(EffectScope key)
    {
        lock (this.retention)
        {
            if (this.retained.Remove(key, out var node)) this.inactive.Remove(node);
            var pins = this.active.GetValueOrDefault(key);
            this.active[key] = (pins.Count + 1, pins.Release);
            this.TrackGuidScopeLocked(key);
            this.PublishTrackedScopes();
        }
    }

    internal void Unpin(EffectScope key)
    {
        lock (this.retention)
        {
            var pins = this.active[key];
            if (pins.Count > 1)
            {
                this.active[key] = (pins.Count - 1, pins.Release);
                return;
            }

            this.active.Remove(key);
            if (pins.Release) this.RemoveEffect(key);
            else if (this.effects.ContainsKey(key)) this.Retain(key);
            this.UntrackGuidScopeIfAbsentLocked(key);
            this.PublishTrackedScopes();
        }
    }

    private ConcurrentDictionary<string, Entry> GetSteps(EffectScope scope)
    {
        if (this.effects.TryGetValue(scope, out var existing)) return existing;
        lock (this.retention)
        {
            if (this.effects.TryGetValue(scope, out existing)) return existing;
            var steps = new ConcurrentDictionary<string, Entry>(StringComparer.Ordinal);
            this.effects[scope] = steps;
            this.effectsCount++;
            this.TrackGuidScopeLocked(scope);
            if (!this.active.ContainsKey(scope)) this.Retain(scope);
            this.PublishTrackedScopes();
            return steps;
        }
    }

    // Under the retention lock, only after the last pin and its sibling callbacks drain.
    private void RemoveEffect(EffectScope key)
    {
        if (!this.effects.TryRemove(key, out var entries))
        {
            return;
        }

        this.effectsCount--;
        foreach (var pair in entries) pair.Value.Operation?.Dispose();
        this.UntrackGuidScopeIfAbsentLocked(key);
    }

    private void TrackGuidScopeLocked(EffectScope scope)
    {
        if (TryParseCanonicalLowerGuid(scope.EffectScope, out Guid effectId))
        {
            this.trackedGuidScopes[(scope.Tenant, effectId)] = 1;
        }
    }

    private void UntrackGuidScopeIfAbsentLocked(EffectScope scope)
    {
        if (!this.active.ContainsKey(scope)
            && !this.effects.ContainsKey(scope)
            && TryParseCanonicalLowerGuid(scope.EffectScope, out Guid effectId))
        {
            this.trackedGuidScopes.TryRemove((scope.Tenant, effectId), out _);
        }
    }

    private static bool TryParseCanonicalLowerGuid(string effectScope, out Guid effectId)
    {
        if (effectScope.Length != 32)
        {
            effectId = default;
            return false;
        }

        for (int i = 0; i < 32; i++)
        {
            char ch = effectScope[i];
            if ((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'))
            {
                continue;
            }

            effectId = default;
            return false;
        }

        return Guid.TryParseExact(effectScope.AsSpan(), "N", out effectId);
    }

    private void PublishTrackedScopes() =>
        Volatile.Write(ref this.trackedScopes, this.effectsCount + this.active.Count);

    private void Retain(EffectScope scope)
    {
        this.retained.Add(scope, this.inactive.AddLast(scope));
        if (this.retained.Count <= this.maxEffects || this.inactive.First is not { } oldest)
        {
            return;
        }

        this.inactive.RemoveFirst();
        this.retained.Remove(oldest.Value);
        this.RemoveEffect(oldest.Value);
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

    // Pin the supplier and schema even if the callback throws. A schema-less ordinary
    // memo must never satisfy a metered read or overwrite a pending operation.
    internal ValueTask<AsyncMutex.Lease> AcquireOperationAsync(
        AttemptStepKey key, string dependency, string schemaId, CancellationToken token, out OperationMemo memo)
    {
        var steps = this.GetSteps((key.Tenant, key.EffectScope));
        if (!steps.TryGetValue(key.StepKey, out var entry))
        {
            using var candidate = ResourceAcquisition.Own(new OperationMemo(dependency));
            entry = steps.GetOrAdd(key.StepKey, new Entry(default, schemaId, candidate.Value));
            if (ReferenceEquals(entry.Operation, candidate.Value))
            {
                candidate.CommitTo(steps);
            }
        }

        if (entry.Operation is not { } operation || operation.Dependency != dependency || entry.SchemaId != schemaId)
        {
            throw new InvalidOperationException("The step was bound to a different operation or schema.");
        }

        memo = operation;
        return operation.Gate.AcquireAsync(token);
    }

    private static void RequireOrdinaryStep(Entry entry)
    {
        if (entry.Operation is not null)
            throw new InvalidOperationException("The step is reserved for a metered operation.");
    }

    internal sealed class OperationMemo(string dependency) : IDisposable
    {
        internal string Dependency { get; } = dependency;
        internal AsyncMutex Gate { get; } = new();
        internal JsonElement? Result { get; set; }

        public void Dispose() => this.Gate.Dispose();
    }

    private readonly record struct Entry(JsonElement Value, string? SchemaId, OperationMemo? Operation = null);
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

    internal static T DeserializeStepValue<T>(JsonElement element, JsonTypeInfo<T> typeInfo)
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
