// =============================================================================
// <copyright file="ServerWorkflowRuntime.StepPayload.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// The stored form of a workflow step intent. The intent keeps a pointer to the checkpoint of its step, and the
/// runtime rebuilds the full step from that checkpoint when it claims the intent outside the fused handoff.
/// </summary>
/// <remarks>
/// The state, the loop counters and the step input of a step are already in <c>bifrost_server.workflow_checkpoint</c>,
/// written in the same transaction as the intent or before it. A stored copy in <c>intent.payload</c> wrote the same
/// bytes a second time on every step.
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    private const string LoadStepCheckpointSql = """
        SELECT generation, node_key, effect_scope, state_envelope::text, loop_iterations::text, staged_dispatch::text
        FROM bifrost_server.workflow_checkpoint
        WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4 AND revision = $5
        """;

    private const int MaxLocalStepPayloads = 65_536;

    private readonly ConcurrentDictionary<(string Tenant, Guid InvocationId), DispatchedGrantPayload> localStepPayloads = new();

    /// <summary>
    /// Returns the stored form of a step payload and keeps the full step in memory until this host claims the intent,
    /// so a local claim reads no checkpoint. The memory holds at most <see cref="MaxLocalStepPayloads"/> steps; past
    /// that, or on another host, the claim reads the checkpoint.
    /// </summary>
    private string StoreStepPayload(string tenant, Guid invocationId, DispatchedGrantPayload payload)
    {
        string stored = SerializeStoredStepPayload(payload);
        if (payload.ContinuationContext is not null && this.localStepPayloads.Count < MaxLocalStepPayloads)
        {
            this.localStepPayloads[(tenant, invocationId)] = payload;
        }

        return stored;
    }

    /// <summary>Takes the full step that this host kept for an intent, if it has one.</summary>
    private DispatchedGrantPayload? TakeLocalStepPayload(string tenant, Guid invocationId) =>
        this.localStepPayloads.TryRemove((tenant, invocationId), out var payload) ? payload : null;

    /// <summary>
    /// Serializes a workflow step payload for <c>intent.payload</c>: a step with a continuation context keeps only the
    /// fields that locate its checkpoint; any other payload is serialized unchanged.
    /// </summary>
    private static string SerializeStoredStepPayload(DispatchedGrantPayload payload)
    {
        if (!string.Equals(payload.Kind, "workflow-step", StringComparison.Ordinal) ||
            payload.ContinuationContext is not { } context)
        {
            return JsonSerializer.Serialize(payload, WireOptions);
        }

        return JsonSerializer.Serialize(
            payload with
            {
                Input = default,
                ContinuationContext = null,
                CheckpointRevision = context.ExpectedRunRevision,
            },
            WireOptions);
    }

    /// <summary>
    /// Rebuilds a stored step payload from its checkpoint. Returns <see langword="null"/> when the checkpoint is gone
    /// or belongs to another generation, so the caller runs no handler for a superseded step.
    /// </summary>
    internal async ValueTask<DispatchedGrantPayload?> HydrateStoredStepPayloadAsync(
        string tenant,
        DispatchedGrantPayload stored,
        CancellationToken cancellationToken)
    {
        if (stored.CheckpointRevision is not { } revision ||
            stored.WorkflowName is not { } workflowName ||
            stored.WorkflowScope is not { } scope)
        {
            return null;
        }

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(LoadStepCheckpointSql, connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(stored.WorkflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(revision);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) ||
            reader.GetInt64(0) != stored.Generation ||
            await reader.IsDBNullAsync(5, cancellationToken))
        {
            return null;
        }

        string nodeKey = reader.GetString(1);
        string effectScope = reader.GetString(2);
        var state = JsonSerializer.Deserialize<StateEnvelopeV1>(reader.GetString(3), WireOptions);
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(reader.GetString(4), WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = JsonSerializer.Deserialize<StagedDispatchIntentV1>(reader.GetString(5), WireOptions);
        if (state is null || staged is null)
        {
            return null;
        }

        return stored with
        {
            EffectScope = effectScope,
            Input = ToJsonElement(staged.Request),
            CheckpointRevision = null,
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = workflowName,
                WorkflowVersion = stored.WorkflowVersion,
                Scope = scope,
                DeploymentId = stored.DeploymentId ?? "default",
                GraphDigest = stored.GraphDigest,
                CurrentNode = nodeKey,
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };
    }
}
