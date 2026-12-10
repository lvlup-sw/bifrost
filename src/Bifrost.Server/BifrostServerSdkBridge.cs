// =============================================================================
// <copyright file="BifrostServerSdkBridge.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Server.Sdk;
using Bifrost.Services;

namespace Bifrost.Server;

/// <summary>
/// Adapts an Apache-2.0 <see cref="IRemoteAttemptStepMemoizer"/> to Bifrost's core <see cref="IAttemptStepMemoizer"/>
/// contract so <see cref="JobAttemptContext.RunAsync{T}"/> replays inline retry snapshots with zero read RPCs and
/// fences new writes with the active attempt's scoped lease token.
/// </summary>
public sealed class RemoteExecutionAttemptStepMemoizer : IAttemptStepMemoizer
{
    private readonly IRemoteAttemptStepMemoizer inner;

    /// <summary>Initializes a new instance of the <see cref="RemoteExecutionAttemptStepMemoizer"/> class.</summary>
    /// <param name="inner">The remote SDK step memoizer.</param>
    public RemoteExecutionAttemptStepMemoizer(IRemoteAttemptStepMemoizer inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        this.inner = inner;
    }

    /// <inheritdoc/>
    public ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        return this.inner.TryReadAsync(
            new RemoteAttemptStepKey
            {
                Tenant = key.Tenant,
                EffectScope = key.EffectScope,
                StepKey = key.StepKey,
            },
            expectedSchemaId,
            cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<JsonElement> StoreIfAbsentAsync(
        AttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        return this.inner.StoreIfAbsentAsync(
            new RemoteAttemptStepKey
            {
                Tenant = key.Tenant,
                EffectScope = key.EffectScope,
                StepKey = key.StepKey,
            },
            value,
            schemaId,
            cancellationToken);
    }
}

/// <summary>
/// Bridges Apache-2.0 <see cref="HandlerAttemptContext"/> instances into core <see cref="JobAttemptContext"/>
/// instances for workers running <c>Bifrost.Agents</c> or <c>JobAttemptContext.RunAsync</c> sub-steps.
/// </summary>
public static class HandlerAttemptContextExtensions
{
    /// <summary>
    /// Projects <paramref name="context"/> into a <see cref="JobAttemptContext"/> backed by a lease-token-fenced
    /// <see cref="RemoteExecutionAttemptStepMemoizer"/>.
    /// </summary>
    /// <param name="context">The active Handler SDK attempt context.</param>
    /// <returns>A <see cref="JobAttemptContext"/> wired to <paramref name="context"/>'s remote memoizer.</returns>
    public static JobAttemptContext ToJobAttemptContext(this HandlerAttemptContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        Guid invocationId = Guid.TryParse(context.InvocationId, out Guid inv) ? inv : DeriveGuid(context.InvocationId);
        Guid workId = Guid.TryParse(context.WorkId, out Guid wid) ? wid : DeriveGuid(context.WorkId);
        Guid effectId = Guid.TryParse(context.EffectScope, out Guid eid) ? eid : DeriveGuid(context.EffectScope);

        return new JobAttemptContext(
            context.Tenant,
            invocationId,
            Guid.CreateVersion7(),
            effectId,
            new OperationKey(context.OperationKey))
        {
            WorkId = workId,
            StepMemoizer = new RemoteExecutionAttemptStepMemoizer(context.StepMemoizer),
        };
    }

    private static Guid DeriveGuid(string value)
    {
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(value), hash);
        return new Guid(hash[..16]);
    }
}
