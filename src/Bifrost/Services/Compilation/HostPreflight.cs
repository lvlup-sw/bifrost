// =============================================================================
// <copyright file="HostPreflight.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if !BIFROST_ANALYZER
using System.Numerics;
#endif
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>Names deployable resources independently of physical names and provider configuration.</summary>
public enum LogicalResourceKind
{
    /// <summary>A logical allocation pool.</summary>
    Pool,

    /// <summary>A logical schedule registration.</summary>
    Schedule,

    /// <summary>A named job dependency.</summary>
    Dependency,
}

/// <summary>A resource identified by its contract kind and logical name.</summary>
public sealed record LogicalResource(LogicalResourceKind Kind, string Name);

/// <summary>Names and portable signatures required by one compiled host role.</summary>
public sealed record RoleRequirements(
    RoleManifestHeader Header,
    ImmutableArray<BindingReference> Bindings,
    ImmutableArray<string> SchemaIds,
    ImmutableArray<LogicalResource> Resources);

/// <summary>The execution implementation selected by a host.</summary>
public enum HostExecutionMode
{
    /// <summary>The host owns an in-process execution implementation.</summary>
    Local,

    /// <summary>The host uses explicitly registered durable execution infrastructure.</summary>
    Durable,
}

/// <summary>Identity metadata from the bindings, codecs, capabilities and logical resources registered by a host.</summary>
/// <remarks>Leave connection strings, endpoints, credentials and physical resource names in host configuration.</remarks>
public sealed record HostRegistration(
    HostExecutionMode Mode,
    ImmutableArray<BindingReference> Bindings,
    ImmutableArray<string> SchemaIds,
    ImmutableArray<string> Capabilities,
    ImmutableArray<LogicalResource> Resources);

/// <summary>Validates explicit host registrations against one compiled role before startup.</summary>
public static partial class HostPreflight
{
    /// <summary>Reports missing, mismatched or ambiguous registrations using only compiled requirement names.</summary>
    public static ImmutableArray<CompilerDiagnostic> Check(
        RoleRequirements requirements, HostRegistration registration, HostExecutionMode requiredMode)
    {
        PortablePlatform.ThrowIfNull(requirements, nameof(requirements));
        PortablePlatform.ThrowIfNull(registration, nameof(registration));
        if ((uint)requiredMode > (uint)HostExecutionMode.Durable)
        {
            throw new ArgumentOutOfRangeException(nameof(requiredMode));
        }

        List<CompilerDiagnostic>? diagnostics = null;
        if (registration.Mode != requiredMode)
        {
            (diagnostics ??= []).Add(new("BF200", "execution", "The host must explicitly register the required execution mode."));
        }

        if (registration.Mode == HostExecutionMode.Local && requirements.Header.Role == ServiceRole.Coordinator && requirements.Header.RoleSchemaVersion == 2)
        {
            (diagnostics ??= []).Add(new("BF204", $"capabilities/{TerminalEmission.Capability}", "Terminal emission requires durable PostgreSQL execution."));
        }

        if (requirements.Bindings.IsDefault || requirements.SchemaIds.IsDefault ||
            requirements.Header.RequiredCapabilities.IsDefault || requirements.Resources.IsDefault)
        {
            throw new ArgumentException("Host requirements collections must be initialized.", nameof(requirements));
        }

        CheckBindings(ref diagnostics, Items(requirements.Bindings), Items(registration.Bindings));
        AddMissing(ref diagnostics, Items(requirements.SchemaIds), Items(registration.SchemaIds), "schemas", "BF203");
        AddMissing(ref diagnostics, Items(requirements.Header.RequiredCapabilities), Items(registration.Capabilities), "capabilities", "BF204");
        CheckResources(ref diagnostics, Items(requirements.Resources), Items(registration.Resources));

        return diagnostics is null ? ImmutableArray<CompilerDiagnostic>.Empty : ImmutableArray.CreateRange(diagnostics);
    }

    private static void CheckBindings(
        ref List<CompilerDiagnostic>? diagnostics,
        ImmutableArray<BindingReference> requiredBindings,
        ImmutableArray<BindingReference> registeredBindings)
    {
        if (requiredBindings.IsEmpty)
        {
            return;
        }

        if (registeredBindings.Length == requiredBindings.Length && TryMatchAlignedUniqueBindings(requiredBindings, registeredBindings))
        {
            return;
        }

        if (registeredBindings.IsEmpty)
        {
            for (var i = 0; i < requiredBindings.Length; i++)
            {
                (diagnostics ??= []).Add(new("BF201", $"bindings/{requiredBindings[i].Id}", "The required binding is missing."));
            }

            return;
        }

#if !BIFROST_ANALYZER
        var regLen = registeredBindings.Length;
        var bucketCount = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, regLen * 2));
        var mask = bucketCount - 1;
        using var lease = Bifrost.Buffers.PooledArrayLease<int>.Rent(bucketCount + (regLen * 2));
        var bufSpan = lease.Span;
        var buckets = bufSpan.Slice(0, bucketCount);
        buckets.Clear();
        var next = bufSpan.Slice(bucketCount, regLen);
        var hashes = bufSpan.Slice(bucketCount + regLen, regLen);

        for (var i = 0; i < regLen; i++)
        {
            var id = registeredBindings[i].Id;
            var hash = id is null ? 0 : StringComparer.Ordinal.GetHashCode(id);
            hashes[i] = hash;
            var b = hash & mask;
            next[i] = buckets[b];
            buckets[b] = i + 1;
        }

        for (var i = 0; i < requiredBindings.Length; i++)
        {
            var required = requiredBindings[i];
            var matchCount = CountBindingMatches(registeredBindings, buckets, next, hashes, mask, required.Id, out var firstMatch);
            if (matchCount == 0)
            {
                (diagnostics ??= []).Add(new("BF201", $"bindings/{required.Id}", "The required binding is missing."));
            }
            else if (matchCount != 1 || firstMatch is null || !SameBindingSignature(firstMatch, required))
            {
                (diagnostics ??= []).Add(new("BF202", $"bindings/{required.Id}", "The binding must have one registration with the compiled schema signature."));
            }
        }
#else
        var index = new Dictionary<string, (BindingReference First, int Count)>(registeredBindings.Length, StringComparer.Ordinal);
        for (var i = 0; i < registeredBindings.Length; i++)
        {
            var binding = registeredBindings[i];
            if (index.TryGetValue(binding.Id, out var existing))
            {
                index[binding.Id] = (existing.First, existing.Count + 1);
            }
            else
            {
                index.Add(binding.Id, (binding, 1));
            }
        }

        for (var i = 0; i < requiredBindings.Length; i++)
        {
            var required = requiredBindings[i];
            if (!index.TryGetValue(required.Id, out var entry))
            {
                (diagnostics ??= []).Add(new("BF201", $"bindings/{required.Id}", "The required binding is missing."));
            }
            else if (entry.Count != 1 || !SameBindingSignature(entry.First, required))
            {
                (diagnostics ??= []).Add(new("BF202", $"bindings/{required.Id}", "The binding must have one registration with the compiled schema signature."));
            }
        }
#endif
    }

#if !BIFROST_ANALYZER
    private static int CountBindingMatches(
        ImmutableArray<BindingReference> registeredBindings,
        ReadOnlySpan<int> buckets,
        ReadOnlySpan<int> next,
        ReadOnlySpan<int> hashes,
        int mask,
        string? requiredId,
        out BindingReference? firstMatch)
    {
        var requiredHash = requiredId is null ? 0 : StringComparer.Ordinal.GetHashCode(requiredId);
        var b = requiredHash & mask;
        var matchCount = 0;
        firstMatch = null;
        for (var cur = buckets[b]; cur != 0; cur = next[cur - 1])
        {
            var idx = cur - 1;
            if (hashes[idx] != requiredHash)
            {
                continue;
            }

            var candidate = registeredBindings[idx];
            if (!StringComparer.Ordinal.Equals(candidate.Id, requiredId))
            {
                continue;
            }

            firstMatch ??= candidate;
            if (++matchCount > 1)
            {
                break;
            }
        }

        return matchCount;
    }
#endif

    private static bool TryMatchAlignedUniqueBindings(
        ImmutableArray<BindingReference> requiredBindings,
        ImmutableArray<BindingReference> registeredBindings)
    {
        for (var i = 0; i < requiredBindings.Length; i++)
        {
            var req = requiredBindings[i];
            var reg = registeredBindings[i];
            if ((i > 0 && StringComparer.Ordinal.Compare(requiredBindings[i - 1].Id, req.Id) >= 0)
                || !StringComparer.Ordinal.Equals(reg.Id, req.Id)
                || !SameBindingSignature(reg, req))
            {
                return false;
            }
        }

        return true;
    }

    private static bool SameBindingSignature(BindingReference candidate, BindingReference required)
    {
        if (!StringComparer.Ordinal.Equals(candidate.OutputSchema, required.OutputSchema))
        {
            return false;
        }

        var left = Items(candidate.InputSchemas);
        var right = Items(required.InputSchemas);
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            if (!StringComparer.Ordinal.Equals(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static void AddMissing(
        ref List<CompilerDiagnostic>? diagnostics,
        ImmutableArray<string> required,
        ImmutableArray<string> configured,
        string category,
        string code)
    {
        if (required.IsEmpty)
        {
            return;
        }

        if (configured.Length >= required.Length && ContainsOrderedSubsequence(required, configured))
        {
            return;
        }

        if (configured.Length <= 12)
        {
            AddMissingSmall(ref diagnostics, required, configured, category, code);
            return;
        }

#if !BIFROST_ANALYZER
        var cfgLen = configured.Length;
        var bucketCount = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, cfgLen * 2));
        var mask = bucketCount - 1;
        using var lease = Bifrost.Buffers.PooledArrayLease<int>.Rent(bucketCount + cfgLen);
        var bufSpan = lease.Span;
        var buckets = bufSpan.Slice(0, bucketCount);
        buckets.Clear();
        var next = bufSpan.Slice(bucketCount, cfgLen);

        for (var i = 0; i < cfgLen; i++)
        {
            var item = configured[i];
            var b = (item is null ? 0 : StringComparer.Ordinal.GetHashCode(item)) & mask;
            next[i] = buckets[b];
            buckets[b] = i + 1;
        }

        for (var i = 0; i < required.Length; i++)
        {
            var id = required[i];
            if (!BucketContainsString(configured, buckets, next, mask, id))
            {
                (diagnostics ??= []).Add(new(code, $"{category}/{id}", "The required registration is missing."));
            }
        }
#else
        var registered = GraphValidator.CreateStringHashSet(configured.Length);
        for (var i = 0; i < configured.Length; i++)
        {
            registered.Add(configured[i]);
        }

        for (var i = 0; i < required.Length; i++)
        {
            var id = required[i];
            if (!registered.Contains(id))
            {
                (diagnostics ??= []).Add(new(code, $"{category}/{id}", "The required registration is missing."));
            }
        }
#endif
    }

    private static void AddMissingSmall(
        ref List<CompilerDiagnostic>? diagnostics,
        ImmutableArray<string> required,
        ImmutableArray<string> configured,
        string category,
        string code)
    {
        for (var i = 0; i < required.Length; i++)
        {
            var id = required[i];
            if (!ContainsOrdinal(configured, id))
            {
                (diagnostics ??= []).Add(new(code, $"{category}/{id}", "The required registration is missing."));
            }
        }
    }

    private static bool ContainsOrdinal(ImmutableArray<string> configured, string id)
    {
        for (var j = 0; j < configured.Length; j++)
        {
            if (StringComparer.Ordinal.Equals(configured[j], id))
            {
                return true;
            }
        }

        return false;
    }

#if !BIFROST_ANALYZER
    private static bool BucketContainsString(
        ImmutableArray<string> configured,
        ReadOnlySpan<int> buckets,
        ReadOnlySpan<int> next,
        int mask,
        string? id)
    {
        var b = (id is null ? 0 : StringComparer.Ordinal.GetHashCode(id)) & mask;
        for (var cur = buckets[b]; cur != 0; cur = next[cur - 1])
        {
            if (StringComparer.Ordinal.Equals(configured[cur - 1], id))
            {
                return true;
            }
        }

        return false;
    }
#endif

    private static bool ContainsOrderedSubsequence(ImmutableArray<string> required, ImmutableArray<string> configured)
    {
        var j = 0;
        for (var i = 0; i < required.Length; i++)
        {
            var target = required[i];
            while (j < configured.Length && !StringComparer.Ordinal.Equals(configured[j], target))
            {
                j++;
            }

            if (j >= configured.Length)
            {
                return false;
            }

            j++;
        }

        return true;
    }

    private static void CheckResources(
        ref List<CompilerDiagnostic>? diagnostics,
        ImmutableArray<LogicalResource> requiredResources,
        ImmutableArray<LogicalResource> registeredResources)
    {
        if (requiredResources.IsEmpty)
        {
            return;
        }

        if (registeredResources.Length == requiredResources.Length && TryMatchAlignedUniqueResources(requiredResources, registeredResources))
        {
            return;
        }

        if (registeredResources.IsEmpty)
        {
            for (var i = 0; i < requiredResources.Length; i++)
            {
                var required = requiredResources[i];
                (diagnostics ??= []).Add(new("BF205", $"resources/{required.Kind}/{required.Name}", "The required logical resource is missing."));
            }

            return;
        }

#if !BIFROST_ANALYZER
        var regLen = registeredResources.Length;
        var bucketCount = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, regLen * 2));
        var mask = bucketCount - 1;
        using var lease = Bifrost.Buffers.PooledArrayLease<int>.Rent(bucketCount + regLen);
        var bufSpan = lease.Span;
        var buckets = bufSpan.Slice(0, bucketCount);
        buckets.Clear();
        var next = bufSpan.Slice(bucketCount, regLen);

        for (var i = 0; i < regLen; i++)
        {
            var name = registeredResources[i].Name;
            var b = (name is null ? 0 : StringComparer.Ordinal.GetHashCode(name)) & mask;
            next[i] = buckets[b];
            buckets[b] = i + 1;
        }

        for (var i = 0; i < requiredResources.Length; i++)
        {
            var required = requiredResources[i];
            var totalNameMatches = CountResourceMatches(registeredResources, buckets, next, mask, required, out var exactKindMatches);
            if (totalNameMatches == 0)
            {
                (diagnostics ??= []).Add(new("BF205", $"resources/{required.Kind}/{required.Name}", "The required logical resource is missing."));
            }
            else if (exactKindMatches == 0)
            {
                (diagnostics ??= []).Add(new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource is registered with a different kind."));
            }
            else if (exactKindMatches != 1)
            {
                (diagnostics ??= []).Add(new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource must have one registration."));
            }
        }
#else
        var byName = new Dictionary<string, (LogicalResource First, int ExactCount, int TotalCount)>(registeredResources.Length, StringComparer.Ordinal);
        for (var i = 0; i < registeredResources.Length; i++)
        {
            var res = registeredResources[i];
            if (!byName.TryGetValue(res.Name, out var existing))
            {
                byName.Add(res.Name, (res, 1, 1));
            }
            else
            {
                var sameKind = existing.First.Kind == res.Kind;
                byName[res.Name] = (existing.First, sameKind ? existing.ExactCount + 1 : existing.ExactCount, existing.TotalCount + 1);
            }
        }

        for (var i = 0; i < requiredResources.Length; i++)
        {
            var required = requiredResources[i];
            if (!byName.TryGetValue(required.Name, out var entry))
            {
                (diagnostics ??= []).Add(new("BF205", $"resources/{required.Kind}/{required.Name}", "The required logical resource is missing."));
                continue;
            }

            var matchCount = ResolveExactRegisteredResourceCount(entry, registeredResources, required);

            if (matchCount == 0)
            {
                (diagnostics ??= []).Add(new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource is registered with a different kind."));
            }
            else if (matchCount != 1)
            {
                (diagnostics ??= []).Add(new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource must have one registration."));
            }
        }
#endif
    }

#if !BIFROST_ANALYZER
    private static int CountResourceMatches(
        ImmutableArray<LogicalResource> registeredResources,
        ReadOnlySpan<int> buckets,
        ReadOnlySpan<int> next,
        int mask,
        LogicalResource required,
        out int exactKindMatches)
    {
        var b = (required.Name is null ? 0 : StringComparer.Ordinal.GetHashCode(required.Name)) & mask;
        var totalNameMatches = 0;
        exactKindMatches = 0;
        for (var cur = buckets[b]; cur != 0; cur = next[cur - 1])
        {
            var candidate = registeredResources[cur - 1];
            if (!StringComparer.Ordinal.Equals(candidate.Name, required.Name))
            {
                continue;
            }

            totalNameMatches++;
            if (candidate.Kind == required.Kind)
            {
                exactKindMatches++;
            }
        }

        return totalNameMatches;
    }
#else
    private static int ResolveExactRegisteredResourceCount(
        (LogicalResource First, int ExactCount, int TotalCount) entry,
        ImmutableArray<LogicalResource> registeredResources,
        LogicalResource required)
    {
        if (entry.TotalCount == 1)
        {
            return entry.First.Kind == required.Kind ? 1 : 0;
        }

        return CountExactRegisteredResources(registeredResources, required);
    }

    private static int CountExactRegisteredResources(
        ImmutableArray<LogicalResource> registeredResources,
        LogicalResource required)
    {
        var matchCount = 0;
        for (var j = 0; j < registeredResources.Length; j++)
        {
            var candidate = registeredResources[j];
            if (candidate.Kind == required.Kind && StringComparer.Ordinal.Equals(candidate.Name, required.Name))
            {
                matchCount++;
            }
        }

        return matchCount;
    }
#endif

    private static bool TryMatchAlignedUniqueResources(
        ImmutableArray<LogicalResource> requiredResources,
        ImmutableArray<LogicalResource> registeredResources)
    {
        for (var i = 0; i < requiredResources.Length; i++)
        {
            var req = requiredResources[i];
            var reg = registeredResources[i];
            if (reg.Kind != req.Kind || !StringComparer.Ordinal.Equals(reg.Name, req.Name))
            {
                return false;
            }

            if (i == 0)
            {
                continue;
            }

            var prev = requiredResources[i - 1];
            var kindCmp = ((int)prev.Kind).CompareTo((int)req.Kind);
            if (kindCmp > 0 || (kindCmp == 0 && StringComparer.Ordinal.Compare(prev.Name, req.Name) >= 0))
            {
                return false;
            }
        }

        return true;
    }

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> value) => value.IsDefault ? [] : value;
}
