// -----------------------------------------------------------------------
// <copyright file="WorkflowActivation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Collections;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Continuation;

/// <summary>The facts and trusted time recorded before running the first binding of an activation.</summary>
public sealed record WorkflowActivationInputs(DateTimeOffset CapturedAt, string FactsJson)
{
    /// <summary>Absolute UTC cutoff for durable work, inherited unchanged by child runs.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? ExecutionDeadline { get; init; }

    /// <summary>Records the exact JSON evidence without depending on the storage provider's JSON normalization.</summary>
    public static WorkflowActivationInputs Capture(DateTimeOffset capturedAt, JsonElement facts) =>
        new(capturedAt.ToUniversalTime(), facts.GetRawText());
}

/// <summary>The only recorded time and facts provided to activated deterministic bindings.</summary>
public sealed record WorkflowActivationContext(
    string ActivationId, DateTimeOffset CapturedAt, JsonElement Facts, JsonElement EffectiveSettings, DateTimeOffset? OutcomeRecordedAt);

/// <summary>Provides the coordinator executable and named readers registered from verified deployment artifacts.</summary>
public interface IActivatedContinuationBindings
{
    /// <summary>The deployed coordinator executable or image digest.</summary>
    string ArtifactDigest { get; }

    /// <summary>The immutable named implementation digests registered by the coordinator.</summary>
    ImmutableArray<ActivationComponent> Bindings { get; }

    /// <summary>The immutable reader digests registered by the coordinator.</summary>
    ImmutableArray<ActivationComponent> Readers { get; }

    /// <summary>Invokes a deterministic binding using only its arguments and recorded activation context.</summary>
    JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments, WorkflowActivationContext context);

    /// <summary>Applies a single-argument pure state transition binding, preserving live typed state when supported.</summary>
    WorkflowStateValue InvokeStateStep(BindingReference binding, in WorkflowStateValue state, WorkflowActivationContext context)
    {
        JsonElement json = this.MaterializeState(in state, context);
        return WorkflowStateValue.FromJson(this.Invoke(binding, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1), context).Clone());
    }

    /// <summary>Evaluates a single-argument branch or loop guard directly as a <see cref="bool"/>.</summary>
    bool InvokeGuard(BindingReference binding, in WorkflowStateValue state, WorkflowActivationContext context)
    {
        JsonElement json = this.MaterializeState(in state, context);
        return this.Invoke(binding, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1), context).GetBoolean();
    }

    /// <summary>Evaluates a single-argument instant binding directly as a <see cref="DateTimeOffset"/>.</summary>
    DateTimeOffset InvokeInstant(BindingReference binding, in WorkflowStateValue state, WorkflowActivationContext context)
    {
        JsonElement json = this.MaterializeState(in state, context);
        return this.Invoke(binding, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1), context).GetDateTimeOffset();
    }

    /// <summary>Evaluates a single-argument operation-key binding directly as an <see cref="OperationKey"/>.</summary>
    OperationKey InvokeOperationKey(BindingReference binding, in WorkflowStateValue state, WorkflowActivationContext context)
    {
        JsonElement json = this.MaterializeState(in state, context);
        return new OperationKey(this.Invoke(binding, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1), context).GetString() ?? string.Empty);
    }

    /// <summary>Applies a join merge binding directly over completed arm outcomes without intermediate JSON re-parsing.</summary>
    WorkflowStateValue InvokeJoin(BindingReference binding, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms, WorkflowActivationContext context)
    {
        JsonElement seedJson = this.MaterializeState(in seed, context);
        JsonElement armsJson = JsonSerializer.SerializeToElement(arms.ToArray(), ContinuationJsonContext.Default.JoinArmOutcomeArray);
        ReadOnlySpan<JsonElement> arguments = [seedJson, armsJson];
        return WorkflowStateValue.FromJson(this.Invoke(binding, arguments, context).Clone());
    }

    /// <summary>Materializes a <see cref="WorkflowStateValue"/> to a detached <see cref="JsonElement"/>.</summary>
    JsonElement MaterializeState(in WorkflowStateValue state, WorkflowActivationContext context) =>
        state.HasJson
            ? state.Json
            : throw new InvalidOperationException("The activated continuation bindings cannot materialize a typed workflow state without JSON representation.");
}

/// <summary>A verified coordinator executable and readers for an immutable activation.</summary>
public sealed class WorkflowActivation
{
    private static readonly JsonDocumentOptions StrictFactsOptions = new() { AllowDuplicateProperties = false };
    private static readonly JsonElement EmptyObjectFacts = Bifrost.Buffers.DetachedJson.ParseElement("{}"u8, StrictFactsOptions);
    private static readonly JsonElement NullFacts = Bifrost.Buffers.DetachedJson.ParseElement("null"u8, StrictFactsOptions);
    private readonly IActivatedContinuationBindings binding;
    private readonly FrozenDictionary<VersionedKey, WorkflowTransitionTable> tables;

    /// <summary>Binds the registered implementation digests to the exact compiled coordinator role.</summary>
    public WorkflowActivation(ActivationManifest manifest, CoordinatorManifest coordinator, IActivatedContinuationBindings bindings)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(bindings);
        if (!RoleArtifacts.SupportsCoordinator(coordinator) || RoleArtifacts.CheckCompatibility(coordinator.Header, ServiceRole.Coordinator, coordinator.Header.RoleSchemaVersion,
                manifest.GraphDigest) is not null ||
            coordinator.Header.ServiceKey != manifest.Service || bindings.ArtifactDigest != manifest.CoordinatorArtifact ||
            !Matches(manifest.CoordinatorBindings, bindings.Bindings) || !Matches(manifest.CoordinatorReaders, bindings.Readers))
        {
            throw new ArgumentException("The loaded coordinator implementation does not match its activation manifest.");
        }

        Manifest = manifest;
        Coordinator = coordinator;
        binding = bindings;
        var transitions = new Dictionary<VersionedKey, WorkflowTransitionTable>(coordinator.Workflows.Length);
        foreach (var workflow in coordinator.Workflows)
        {
            transitions.Add(workflow.Key, RoleArtifacts.TransitionsFor(coordinator, workflow.Key));
        }

        tables = transitions.ToFrozenDictionary();
    }

    /// <summary>
    /// Binds the registered implementation digests to the coordinator role of a compiled service. When the service is
    /// a format 4 program, the activation keeps it, and a durable host evaluates the expressions of the program in
    /// place of the bindings.
    /// </summary>
    /// <param name="manifest">The activation manifest.</param>
    /// <param name="service">The compiled service. Its coordinator role must match the manifest.</param>
    /// <param name="bindings">The activated bindings of the coordinator.</param>
    public WorkflowActivation(ActivationManifest manifest, CompiledService service, IActivatedContinuationBindings bindings)
        : this(manifest, (service ?? throw new ArgumentNullException(nameof(service))).Coordinator, bindings)
    {
        if (PortableFunctions.IsPortable(service))
        {
            PortableService = string.Equals(service.Digest, manifest.GraphDigest, StringComparison.Ordinal)
                ? service
                : throw new ArgumentException("The format 4 program does not have the digest of the activation manifest.", nameof(service));
        }
    }

    /// <summary>The immutable activation that this loaded coordinator implements.</summary>
    public ActivationManifest Manifest { get; }

    /// <summary>
    /// Gets the compiled format 4 program of the activation, or null for a legacy catalog. A durable host compiles its
    /// expressions once and uses them in place of the captured bindings.
    /// </summary>
    internal CompiledService? PortableService { get; }

    /// <summary>The graph role artifact required by this coordinator.</summary>
    public CoordinatorManifest Coordinator { get; }

    /// <summary>Finds the transition table for a workflow in this exact activation.</summary>
    public WorkflowTransitionTable? FindWorkflow(VersionedKey workflow) => tables.GetValueOrDefault(workflow);

    /// <summary>Attaches recorded input and optional committed-outcome time to the verified bindings.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IContinuationBindings Bind(WorkflowActivationInputs input, DateTimeOffset? outcomeAt = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        JsonElement parsedFacts = input.FactsJson switch
        {
            "{}" => EmptyObjectFacts,
            "null" => NullFacts,
            var rawJson => ParseFacts(rawJson),
        };
        return new CapturedBindings(binding, new(Manifest.Identity, input.CapturedAt.ToUniversalTime(),
            parsedFacts, Manifest.EffectiveSettings, outcomeAt?.ToUniversalTime()));
    }

    /// <summary>Attaches recorded UTF-8 JSON facts and optional committed-outcome time without intermediate UTF-16 conversion.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal IContinuationBindings Bind(DateTimeOffset capturedAt, ReadOnlyMemory<byte> factsUtf8, DateTimeOffset? outcomeAt = null)
    {
        JsonElement parsedFacts = ParseFacts(factsUtf8.Span);
        return new CapturedBindings(binding, new(Manifest.Identity, capturedAt.ToUniversalTime(),
            parsedFacts, Manifest.EffectiveSettings, outcomeAt?.ToUniversalTime()));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static JsonElement ParseFacts(ReadOnlySpan<byte> rawUtf8)
    {
        if (rawUtf8.SequenceEqual("{}"u8))
        {
            return EmptyObjectFacts;
        }

        if (rawUtf8.SequenceEqual("null"u8))
        {
            return NullFacts;
        }

        return Bifrost.Buffers.DetachedJson.ParseElement(rawUtf8, StrictFactsOptions);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static JsonElement ParseFacts(string rawJson)
    {
        Span<byte> scratch = stackalloc byte[256];
        using var buffer = Bifrost.Buffers.ValueByteBuffer.Acquire(scratch, System.Text.Encoding.UTF8.GetMaxByteCount(rawJson.Length));
        int written = System.Text.Encoding.UTF8.GetBytes(rawJson.AsSpan(), buffer.RawSpan);
        return Bifrost.Buffers.DetachedJson.ParseElement(buffer.RawSpan.Slice(0, written), StrictFactsOptions);
    }

    private static bool Matches(ImmutableArray<ActivationComponent> registered, ImmutableArray<ActivationComponent> deployed) =>
        registered.SequenceEqual(deployed.OrderBy(component => component.Name, StringComparer.Ordinal));

    private sealed class CapturedBindings(IActivatedContinuationBindings binding, WorkflowActivationContext context) : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference reference, ReadOnlySpan<JsonElement> arguments) =>
            binding.Invoke(reference, arguments, context);

        public WorkflowStateValue InvokeStateStep(BindingReference reference, in WorkflowStateValue state) =>
            binding.InvokeStateStep(reference, in state, context);

        public bool InvokeGuard(BindingReference reference, in WorkflowStateValue state) =>
            binding.InvokeGuard(reference, in state, context);

        public DateTimeOffset InvokeInstant(BindingReference reference, in WorkflowStateValue state) =>
            binding.InvokeInstant(reference, in state, context);

        public OperationKey InvokeOperationKey(BindingReference reference, in WorkflowStateValue state) =>
            binding.InvokeOperationKey(reference, in state, context);

        public WorkflowStateValue InvokeJoin(BindingReference reference, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms) =>
            binding.InvokeJoin(reference, in seed, arms, context);

        public JsonElement MaterializeState(in WorkflowStateValue state) =>
            binding.MaterializeState(in state, context);
    }
}

/// <summary>Separates the executable chosen for new requests from immutable activations still available to resume.</summary>
public sealed class WorkflowActivationCatalog
{
    private readonly FrozenDictionary<string, WorkflowActivation> entries;

    /// <summary>Registers the active coordinator and the older executables explicitly retained for continuation.</summary>
    public WorkflowActivationCatalog(
        WorkflowActivation current, IEnumerable<WorkflowActivation>? retained = null)
    {
        ArgumentNullException.ThrowIfNull(current);
        Current = current;
        var registrations = (retained ?? []).Append(current).ToArray();
        if (registrations.Any(current, static (current, entry) => entry.Manifest.Service != current.Manifest.Service) ||
            registrations.Select(entry => entry.Manifest.Identity).Distinct(StringComparer.Ordinal).Count() != registrations.Length)
        {
            throw new ArgumentException("The coordinator activation catalog requires unique identities for the same service.", nameof(retained));
        }

        entries = registrations.ToFrozenDictionary(entry => entry.Manifest.Identity, StringComparer.Ordinal);
    }

    /// <summary>All executable activations available for new or retained runs.</summary>
    public IEnumerable<WorkflowActivation> Activations => entries.Values;

    /// <summary>The activation selected for new requests.</summary>
    public WorkflowActivation Current { get; }

    /// <summary>Finds a retained executable by exact immutable activation identity.</summary>
    public WorkflowActivation? Find(string activationId) => entries.GetValueOrDefault(activationId);

    /// <summary>
    /// Finds the executable that a run pinned: the activation with this identity and this graph digest. It never
    /// returns <see cref="Current"/> or another activation in place of the pinned one, so a run whose activation the
    /// host does not hold stays unresolved.
    /// </summary>
    /// <param name="activationId">The activation identity that the run recorded.</param>
    /// <param name="graphDigest">The graph digest that the run recorded.</param>
    /// <returns>The pinned activation, or null.</returns>
    public WorkflowActivation? FindPinned(string? activationId, string graphDigest) =>
        activationId is not null && entries.GetValueOrDefault(activationId) is { } activation &&
        string.Equals(activation.Manifest.GraphDigest, graphDigest, StringComparison.Ordinal)
            ? activation
            : null;
}
