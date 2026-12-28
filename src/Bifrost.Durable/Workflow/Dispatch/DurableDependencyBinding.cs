using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using System.Collections.Frozen;
using System.Text;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Maps typed dispatcher input to a deployment-enrolled physical resource.</summary>
public sealed class DurableDependencyBinding
{
    private delegate string? Projection(ReadOnlySpan<byte> input);
    private readonly Projection projection;
    private readonly string inputSchema;
    private readonly string service;

    private DurableDependencyBinding(string graphDigest, JobKeyV1 job, string input, string result, Projection projection, FrozenDictionary<string, DurableDependencyQuota> resources, bool allowUnkeyed)
    {
        GraphDigest = graphDigest;
        Job = new(job.Job, checked((int)job.Version));
        service = job.Service;
        inputSchema = input;
        ResultSchema = result;
        this.projection = projection;
        Resources = resources;
        this.allowUnkeyed = allowUnkeyed;
    }

    private readonly bool allowUnkeyed;

    internal FrozenDictionary<string, DurableDependencyQuota> Resources { get; }

    internal string GraphDigest { get; }

    internal VersionedKey Job { get; }

    internal string ResultSchema { get; }

    internal bool Matches(string serviceKey, string input) => service == serviceKey && inputSchema == input;

    /// <summary>Binds a trusted pure selector to an exact graph, generated versioned job and its input codec.</summary>
    public static DurableDependencyBinding Create<T, TResult>(string graphDigest, JobHandle<T, TResult> job,
        JsonTypeInfo<T> codec, IReadOnlyDictionary<string, DurableDependencyQuota> resources, Func<T, string?> select, bool allowUnkeyed = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(codec);
        ArgumentNullException.ThrowIfNull(select);
        ArgumentNullException.ThrowIfNull(resources);
        var encoding = new UTF8Encoding(false, true);
        foreach (var (key, quota) in resources)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(key);
            if (key.Contains('\0') || encoding.GetByteCount(key) > 128)
                throw new ArgumentException("A resource key must contain at most 128 UTF-8 bytes and no NUL.", nameof(resources));
            ArgumentNullException.ThrowIfNull(quota);
            quota.Validate();
        }

        return new(graphDigest, job.Key, job.InputSchema, job.ResultSchema, input => select(JsonSerializer.Deserialize(input, codec)!),
            resources.ToFrozenDictionary(StringComparer.Ordinal), allowUnkeyed);
    }

    internal bool RequiresResource => !allowUnkeyed && Resources.Count > 0;

    internal OperationResource SelectOperation(ReadOnlySpan<byte> input)
    {
        if (projection(input) is not { } key || !Resources.TryGetValue(key, out var quota))
            throw new UnregisteredDependencyException();
        return new(key, quota);
    }

    internal DurableJobRoute Select(DurableJobRoute route, ReadOnlySpan<byte> input)
    {
        var key = projection(input);
        if (key is null && allowUnkeyed)
            return route with { LogicalDependency = route.Dependency, Dependency = null, DependencyQuota = null, ReleaseDependencyWhileParked = false };
        if (key is null || !Resources.TryGetValue(key, out var quota))
            throw new UnregisteredDependencyException();
        return route with { LogicalDependency = route.Dependency, Dependency = key, DependencyQuota = quota };
    }

    /// <summary>
    /// Applies a resource that the selector chose earlier, as <see cref="Select"/> applies a new choice (task 4.1 step
    /// (v-c)). A carried step of a kernel run pins its choice on its intent, so a later reader never selects again. A null
    /// key is the unkeyed choice, which only a binding that allows it can have. A key that is not enrolled throws.
    /// </summary>
    /// <param name="route">The route of the job.</param>
    /// <param name="key">The pinned resource key, or null for the unkeyed choice.</param>
    /// <returns>The route with the pinned resource.</returns>
    internal DurableJobRoute Pinned(DurableJobRoute route, string? key)
    {
        if (key is null && allowUnkeyed)
            return route with { LogicalDependency = route.Dependency, Dependency = null, DependencyQuota = null, ReleaseDependencyWhileParked = false };
        if (key is null || !Resources.TryGetValue(key, out var quota))
            throw new UnregisteredDependencyException();
        return route with { LogicalDependency = route.Dependency, Dependency = key, DependencyQuota = quota };
    }
}

internal sealed class UnregisteredDependencyException() : InvalidOperationException("The selected dependency resource is not enrolled.");

internal sealed record OperationResource(string Key, DurableDependencyQuota Quota);
