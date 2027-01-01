// -----------------------------------------------------------------------
// <copyright file="ContinuationBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Services;

namespace Bifrost.Execution.Continuation;

/// <summary>
/// Carries workflow state across consecutive pure workflow transitions without redundant
/// JSON round-trips. A value holds either a materialized <see cref="JsonElement"/>, an in-memory
/// typed state instance with its schema identifier, or both.
/// </summary>
/// <param name="Json">The JSON representation, or <c>default</c> when only <paramref name="Typed"/> is populated.</param>
/// <param name="Typed">The live CLR state instance, or <see langword="null"/> when only <paramref name="Json"/> is populated.</param>
/// <param name="Schema">The schema identifier of <paramref name="Typed"/>, when populated.</param>
public readonly record struct WorkflowStateValue(JsonElement Json, object? Typed = null, string? Schema = null)
{
    /// <summary>Gets a value indicating whether <see cref="Json"/> is materialized.</summary>
    public bool HasJson => this.Json.ValueKind != JsonValueKind.Undefined;

    /// <summary>Gets a value indicating whether a live CLR <see cref="Typed"/> instance is present.</summary>
    public bool HasTyped => this.Typed is not null;

    /// <summary>Creates a <see cref="WorkflowStateValue"/> backed by a <see cref="JsonElement"/>.</summary>
    /// <param name="json">The detached JSON state.</param>
    /// <returns>A JSON-backed <see cref="WorkflowStateValue"/>.</returns>
    public static WorkflowStateValue FromJson(JsonElement json) => new(json, null, null);

    /// <summary>Creates a <see cref="WorkflowStateValue"/> backed by a live CLR state instance.</summary>
    /// <param name="typed">The live CLR state instance.</param>
    /// <param name="schema">The compiled schema identifier.</param>
    /// <returns>A typed <see cref="WorkflowStateValue"/>.</returns>
    public static WorkflowStateValue FromTyped(object typed, string schema)
    {
        ArgumentNullException.ThrowIfNull(typed);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        return new(default, typed, schema);
    }
}

/// <summary>Represents one completed fork arm passed directly to a join merge binding without intermediate JSON array re-encoding.</summary>
/// <param name="Arm">The labeled arm name.</param>
/// <param name="Outcome">The terminal outcome name of the arm.</param>
/// <param name="State">The terminal JSON state of the arm.</param>
public readonly record struct JoinArmOutcome(string Arm, string Outcome, JsonElement State)
{
    /// <summary>Serializes a span of arm outcomes into a JSON array element for fallback invocation paths.</summary>
    /// <param name="arms">The completed arm outcomes.</param>
    /// <returns>A detached JSON array element.</returns>
    public static JsonElement ToJsonArray(ReadOnlySpan<JoinArmOutcome> arms) =>
        JsonSerializer.SerializeToElement(arms.ToArray(), ContinuationJsonContext.Default.JoinArmOutcomeArray);
}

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
    JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments);

    /// <summary>Applies a single-argument pure state transition binding, preserving live typed state when supported.</summary>
    /// <param name="binding">The compiled step binding reference.</param>
    /// <param name="state">The current workflow state.</param>
    /// <returns>The next workflow state.</returns>
    WorkflowStateValue InvokeStateStep(BindingReference binding, in WorkflowStateValue state)
    {
        JsonElement json = this.MaterializeState(in state);
        return WorkflowStateValue.FromJson(this.Invoke(binding, MemoryMarshal.CreateReadOnlySpan(ref json, 1)).Clone());
    }

    /// <summary>Evaluates a single-argument branch or loop guard directly as a <see cref="bool"/>.</summary>
    /// <param name="binding">The compiled guard binding reference.</param>
    /// <param name="state">The current workflow state.</param>
    /// <returns>The boolean guard result.</returns>
    bool InvokeGuard(BindingReference binding, in WorkflowStateValue state)
    {
        JsonElement json = this.MaterializeState(in state);
        return this.Invoke(binding, MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetBoolean();
    }

    /// <summary>Evaluates a single-argument instant binding directly as a <see cref="DateTimeOffset"/>.</summary>
    /// <param name="binding">The compiled instant binding reference.</param>
    /// <param name="state">The current workflow state.</param>
    /// <returns>The computed instant.</returns>
    DateTimeOffset InvokeInstant(BindingReference binding, in WorkflowStateValue state)
    {
        JsonElement json = this.MaterializeState(in state);
        return this.Invoke(binding, MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetDateTimeOffset();
    }

    /// <summary>Evaluates a single-argument operation-key binding directly as an <see cref="OperationKey"/>.</summary>
    /// <param name="binding">The compiled operation-key binding reference.</param>
    /// <param name="state">The current workflow state.</param>
    /// <returns>The validated <see cref="OperationKey"/>.</returns>
    OperationKey InvokeOperationKey(BindingReference binding, in WorkflowStateValue state)
    {
        JsonElement json = this.MaterializeState(in state);
        return new OperationKey(this.Invoke(binding, MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetString() ?? string.Empty);
    }

    /// <summary>Applies a join merge binding directly over completed arm outcomes without intermediate JSON re-parsing.</summary>
    /// <param name="binding">The compiled join merge binding reference.</param>
    /// <param name="seed">The workflow state entering the fork.</param>
    /// <param name="arms">Completed arm outcomes in declared arm order.</param>
    /// <returns>The merged workflow state.</returns>
    WorkflowStateValue InvokeJoin(BindingReference binding, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms)
    {
        JsonElement seedJson = this.MaterializeState(in seed);
        JsonElement armsJson = JsonSerializer.SerializeToElement(arms.ToArray(), ContinuationJsonContext.Default.JoinArmOutcomeArray);
        ReadOnlySpan<JsonElement> arguments = [seedJson, armsJson];
        return WorkflowStateValue.FromJson(this.Invoke(binding, arguments).Clone());
    }

    /// <summary>Materializes a <see cref="WorkflowStateValue"/> to a detached <see cref="JsonElement"/>.</summary>
    /// <param name="state">The workflow state value.</param>
    /// <returns>The materialized JSON state.</returns>
    JsonElement MaterializeState(in WorkflowStateValue state) =>
        state.HasJson
            ? state.Json
            : throw new InvalidOperationException("The continuation bindings cannot materialize a typed workflow state without JSON representation.");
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
[JsonSerializable(typeof(JoinArmOutcome[]))]
internal sealed partial class ContinuationJsonContext : JsonSerializerContext;
