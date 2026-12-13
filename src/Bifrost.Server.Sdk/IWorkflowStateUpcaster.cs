// =============================================================================
// <copyright file="IWorkflowStateUpcaster.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server.Sdk;

/// <summary>
/// Pure deterministic state-schema transformer converting a committed <c>U-7</c> workflow state JSON payload
/// from <see cref="FromVersion"/> to <see cref="ToVersion"/> during <c>resume --deployment</c> or upcast evaluation.
/// </summary>
public interface IWorkflowStateUpcaster
{
    /// <summary>Gets the portable workflow state schema identifier transformed by this upcaster.</summary>
    string SchemaId { get; }

    /// <summary>Gets the source state schema version (<c>&gt;= 1</c>).</summary>
    int FromVersion { get; }

    /// <summary>Gets the target state schema version (<c>&gt; FromVersion</c>).</summary>
    int ToVersion { get; }

    /// <summary>Transforms <paramref name="priorState"/> deterministically into the <see cref="ToVersion"/> shape.</summary>
    /// <param name="priorState">The immutable prior state JSON payload.</param>
    /// <returns>The transformed immutable state JSON payload.</returns>
    JsonElement Upcast(JsonElement priorState);
}

/// <summary>
/// Validates and executes contiguous, cycle-free <see cref="IWorkflowStateUpcaster"/> chains.
/// </summary>
public sealed class WorkflowStateUpcasterChain
{
    internal static readonly WorkflowStateUpcasterChain Empty = new([]);

    private readonly Dictionary<(string SchemaId, int FromVersion), IWorkflowStateUpcaster> steps = new();
    private readonly Dictionary<string, int> latestTargetBySchema = new(StringComparer.Ordinal);

    /// <summary>Initializes a new instance of the <see cref="WorkflowStateUpcasterChain"/> class.</summary>
    /// <param name="upcasters">The registered state upcasters.</param>
    public WorkflowStateUpcasterChain(IEnumerable<IWorkflowStateUpcaster> upcasters)
    {
        ArgumentNullException.ThrowIfNull(upcasters);
        foreach (var upcaster in upcasters)
        {
            ArgumentNullException.ThrowIfNull(upcaster);
            ArgumentException.ThrowIfNullOrWhiteSpace(upcaster.SchemaId);
            ArgumentOutOfRangeException.ThrowIfLessThan(upcaster.FromVersion, 1);
            if (upcaster.ToVersion <= upcaster.FromVersion)
            {
                throw new ArgumentException(
                    $"Upcaster for '{upcaster.SchemaId}' must advance version ({upcaster.FromVersion} -> {upcaster.ToVersion}).",
                    nameof(upcasters));
            }

            var key = (upcaster.SchemaId, upcaster.FromVersion);
            if (!this.steps.TryAdd(key, upcaster))
            {
                throw new ArgumentException(
                    $"Duplicate upcaster registered for schema '{upcaster.SchemaId}' from version {upcaster.FromVersion}.",
                    nameof(upcasters));
            }

            if (!this.latestTargetBySchema.TryGetValue(upcaster.SchemaId, out int currentMax) || upcaster.ToVersion > currentMax)
            {
                this.latestTargetBySchema[upcaster.SchemaId] = upcaster.ToVersion;
            }
        }
    }

    /// <summary>Projects the registered upcasters into <see cref="HandlerUpcasterDescriptorV1"/> discovery descriptors.</summary>
    /// <returns>The ordered discovery descriptors.</returns>
    public IReadOnlyList<HandlerUpcasterDescriptorV1> ToDiscoveryDescriptors() =>
        this.steps.Values
            .OrderBy(u => u.SchemaId, StringComparer.Ordinal)
            .ThenBy(u => u.FromVersion)
            .Select(u => new HandlerUpcasterDescriptorV1
            {
                SchemaId = u.SchemaId,
                FromVersion = u.FromVersion,
                ToVersion = u.ToVersion,
            })
            .ToArray();

    /// <summary>
    /// Applies registered upcasters sequentially from <paramref name="envelope"/>'s <c>SchemaVersion</c>
    /// to <paramref name="targetVersion"/> (or the highest reachable version when <paramref name="targetVersion"/> is <see langword="null"/>).
    /// </summary>
    /// <param name="envelope">The source state envelope.</param>
    /// <param name="targetVersion">Optional explicit target schema version.</param>
    /// <returns>The upcast <see cref="StateEnvelopeV1"/>.</returns>
    public StateEnvelopeV1 UpcastToVersion(StateEnvelopeV1 envelope, int? targetVersion = null)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        int desired = targetVersion
            ?? (this.latestTargetBySchema.TryGetValue(envelope.SchemaId, out int maxVer) ? Math.Max(maxVer, envelope.SchemaVersion) : envelope.SchemaVersion);

        if (desired == envelope.SchemaVersion)
        {
            return envelope;
        }

        if (desired < envelope.SchemaVersion)
        {
            throw new InvalidOperationException(
                $"Cannot downcast workflow state '{envelope.SchemaId}' from v{envelope.SchemaVersion} to v{desired}.");
        }

        JsonElement currentPayload = ToJsonElement(envelope.Payload);
        int currentVersion = envelope.SchemaVersion;
        while (currentVersion < desired)
        {
            if (!this.steps.TryGetValue((envelope.SchemaId, currentVersion), out var upcaster))
            {
                throw new InvalidOperationException(
                    $"Missing state upcaster for schema '{envelope.SchemaId}' from v{currentVersion} toward v{desired}.");
            }

            currentPayload = upcaster.Upcast(currentPayload).Clone();
            currentVersion = upcaster.ToVersion;
        }

        if (currentVersion != desired)
        {
            throw new InvalidOperationException(
                $"Upcaster chain for '{envelope.SchemaId}' overshot target v{desired} and landed at v{currentVersion}.");
        }

        return new StateEnvelopeV1
        {
            SchemaId = envelope.SchemaId,
            SchemaVersion = currentVersion,
            Digest = ComputePrefixedSha256(currentPayload),
            Encoding = envelope.Encoding,
            MaxInlineBytes = envelope.MaxInlineBytes,
            Payload = currentPayload,
        };
    }

    internal static string ComputePrefixedSha256(JsonElement element)
    {
        ReadOnlySpan<byte> utf8 = JsonMarshal.GetRawUtf8Value(element);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(utf8, hash);
        return string.Create(71, hash, static (chars, digest) =>
        {
            "sha256:".CopyTo(chars);
            Convert.TryToHexStringLower(digest, chars[7..], out _);
        });
    }

    internal static JsonElement UnwrapOrSerializeJsonElement(object? value)
    {
        if (value is JsonElement element)
        {
            return element;
        }

        return JsonSerializer.SerializeToElement(value, SdkWireJson.Options);
    }

    internal static JsonElement ToJsonElement(object? value)
    {
        if (value is JsonElement element)
        {
            return element.Clone();
        }

        return JsonSerializer.SerializeToElement(value, SdkWireJson.Options);
    }
}
