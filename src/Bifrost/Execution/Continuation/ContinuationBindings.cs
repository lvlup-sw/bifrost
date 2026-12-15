// -----------------------------------------------------------------------
// <copyright file="ContinuationBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Services;

namespace Bifrost.Execution.Continuation;

/// <summary>Invokes the typed, named coordinator bindings supplied by the host.</summary>
public interface IContinuationBindings
{
    /// <summary>Invokes a deterministic host binding using its compiled input and output schemas.</summary>
    /// <param name="binding">The exact ID, ordered input schemas, and output schema to resolve.</param>
    /// <param name="arguments">JSON values in compiled input order.</param>
    /// <returns>A JSON value matching the compiled output schema.</returns>
    /// <remarks>
    /// Verify the exact signature against the host registration and validate data with the application's
    /// registered type metadata. Operation keys and instants return JSON strings. Do not perform external effects.
    /// </remarks>
    JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments);
}

/// <summary>Supplies storage anchored to one caller-owned continuation transaction.</summary>
public interface IContinuationTransaction
{
    /// <summary>Reads the linked work revision and matching persisted outcome with the workflow visit and state.</summary>
    /// <param name="notification">The address and revision being considered.</param>
    /// <param name="cancellationToken">Cancels the storage read.</param>
    /// <returns>The guarded observation or null if no mapping can be established.</returns>
    ValueTask<ContinuationObservation?> ObserveAsync(OutcomeNotification notification, CancellationToken cancellationToken);

    /// <summary>Conditionally stages the visit, workflow state, and successor in the same transaction.</summary>
    /// <param name="observation">The expected workflow revision, generation, visit, and linked work revision.</param>
    /// <param name="mutation">The transition and optional next immutable admission intent to persist.</param>
    /// <param name="cancellationToken">Cancels the staged write.</param>
    /// <returns>True if the expected snapshot matched and all writes were staged.</returns>
    /// <remarks>
    /// Keep the generation and outcome stable by locking them through commit, or compare them at the write.
    /// Stage the state, successor cursor, next admission intent and its outgoing message with the visit update.
    /// A successor at an immediate node has a cursor even when it has no admission intent yet.
    /// Only the caller commits or rolls back.
    /// Return false without staging any transition when the observation changed.
    /// </remarks>
    ValueTask<bool> TryStageAsync(
        ContinuationObservation observation, ContinuationMutation mutation, CancellationToken cancellationToken);
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ChildSelection<JsonElement>), TypeInfoPropertyName = "ChildSelection")]
[JsonSerializable(typeof(ChildCompletion<JsonElement>), TypeInfoPropertyName = "ChildCompletion")]
[JsonSerializable(typeof(CompensationContext))]
[JsonSerializable(typeof(DispatchCancellation))]
[JsonSerializable(typeof(DispatchFailure))]
[JsonSerializable(typeof(DispatchReviewRequired))]
[JsonSerializable(typeof(DispatchSupersession))]
internal sealed partial class ContinuationJsonContext : JsonSerializerContext;
