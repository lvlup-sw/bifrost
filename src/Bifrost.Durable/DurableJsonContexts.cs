using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(CompensationContext))]
[JsonSerializable(typeof(CompletionReceipt))]
[JsonSerializable(typeof(WorkflowEmissionReceipt))]
[JsonSerializable(typeof(WorkerInferenceCandidate))]
[JsonSerializable(typeof(IsolatedWorkerRequest))]
[JsonSerializable(typeof(WorkerIsolationDeployment))]
internal sealed partial class DurableWebJsonContext : JsonSerializerContext;

[JsonSourceGenerationOptions]
[JsonSerializable(typeof(Allocation.CapacityDeployment))]
[JsonSerializable(typeof(WorkerInferenceProvenance))]
[JsonSerializable(typeof(InferenceProofPayload))]
[JsonSerializable(typeof(EffectDecisionFingerprintPayload))]
[JsonSerializable(typeof(RecoveryReference))]
[JsonSerializable(typeof(ArtifactRegistrationIdentityPayload))]
[JsonSerializable(typeof(PostgresRecoveryCatalog.CatalogPayload))]
[JsonSerializable(typeof(RecoveryScopeEvidence))]
[JsonSerializable(typeof(RecoveryScopeReconciliation))]
[JsonSerializable(typeof(EmbeddedKernelStagedDispatch))]
[JsonSerializable(typeof(EmbeddedKernelRunOrigin))]
[JsonSerializable(typeof(KernelChildMemberRecord[]))]
[JsonSerializable(typeof(ImmutableDictionary<string, int>))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(BatchRequest<JsonElement>), TypeInfoPropertyName = "BatchInput")]
[JsonSerializable(typeof(ImmutableArray<BatchOutcome<JsonElement>>), TypeInfoPropertyName = "BatchOutputs")]
[JsonSerializable(typeof(JsonElement))]
[JsonSerializable(typeof(SupervisorLimits))]
[JsonSerializable(typeof(WorkflowSupervisorLaunch))]
[JsonSerializable(typeof(DurableDependencyQuota))]
[JsonSerializable(typeof(WorkflowOperation))]
[JsonSerializable(typeof(WorkflowBatchGroup))]
[JsonSerializable(typeof(WorkflowBatchItem))]
[JsonSerializable(typeof(WorkflowInferenceEvidenceDocument))]
[JsonSerializable(typeof(WorkflowDeliveryDocument))]
[JsonSerializable(typeof(WorkflowRunDocument))]
[JsonSerializable(typeof(WorkflowActivationDocument))]
[JsonSerializable(typeof(WorkflowRunSeedDocument))]
[JsonSerializable(typeof(WorkflowHistoryDocument))]
[JsonSerializable(typeof(WorkflowVisitDocument))]
[JsonSerializable(typeof(WorkflowResultDocument))]
[JsonSerializable(typeof(WorkflowApprovalDocument))]
[JsonSerializable(typeof(WorkflowSignalCursorDocument))]
[JsonSerializable(typeof(WorkflowCompensationDocument))]
[JsonSerializable(typeof(DurableAdmissionMessage))]
[JsonSerializable(typeof(WorkflowEffectTransfer))]
[JsonSerializable(typeof(Dictionary<string, string?>), TypeInfoPropertyName = "DictionaryStringNullableString")]
[JsonSerializable(typeof(WorkflowReconciliationDocument))]
[JsonSerializable(typeof(InProcessLaunchOutputDocument))]
[JsonSerializable(typeof(WorkflowSupervisorBudget))]
[JsonSerializable(typeof(WorkflowDependencyBucket))]
[JsonSerializable(typeof(WorkflowDependencyTransition))]
[JsonSerializable(typeof(WorkflowEmissionReceipt))]
internal sealed partial class DurableDefaultJsonContext : JsonSerializerContext;

[JsonSourceGenerationOptions(PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(DispatchAddress))]
[JsonSerializable(typeof(WorkerResultArtifact))]
[JsonSerializable(typeof(RecoveryArtifactRegistration))]
internal sealed partial class SupervisorArtifactJsonContext : JsonSerializerContext;

internal sealed record InferenceProofPayload(
    [property: JsonPropertyName("provenance")] WorkerInferenceProvenance Provenance,
    [property: JsonPropertyName("artifact")] WorkerResultArtifact Artifact,
    [property: JsonPropertyName("launchId")] Guid? LaunchId);

internal sealed record EffectDecisionFingerprintPayload(
    [property: JsonPropertyName("caseId")] Guid CaseId,
    long ExpectedRevision,
    string Actor,
    string Reason,
    string? Owner,
    [property: JsonPropertyName("evidence")] WorkflowEffectJournal.ObservationValue Evidence,
    [property: JsonPropertyName("completion")] WorkflowEffectCompletion? Completion,
    [property: JsonPropertyName("closure")] WorkflowPreAdmissionClosure? Closure);

internal sealed record ArtifactRegistrationIdentityPayload(
    string SystemIdentifier,
    string Scope,
    RecoveryReferenceKind Kind,
    string Location,
    string Version);

/// <summary>
/// The embedded cursor and original dispatch IDs are private to the embedded reader. Write
/// 16 network-order bytes as base64 and keep accepting the canonical dashed UUID from 4.1.
/// IDs compared by SQL, including the staged invocation and delivery ID, stay in their text form.
/// Bound the input before decoding, allowing for a JSON Unicode escape for each of 36 characters.
/// </summary>
internal sealed class EmbeddedCursorIdConverter : JsonConverter<Guid>
{
    /// <inheritdoc/>
    public override Guid Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String ||
            (reader.HasValueSequence ? reader.ValueSequence.Length : reader.ValueSpan.Length) > 36 * 6)
        {
            throw new JsonException("A workflow cursor requires an identifier.");
        }

        if (reader.TryGetGuid(out var original))
        {
            return original;
        }

        if (reader.TryGetBytesFromBase64(out var bytes) && bytes.Length == 16)
        {
            return new Guid(bytes, bigEndian: true);
        }

        throw new JsonException("A workflow cursor requires a UUID or its 16 bytes.");
    }

    /// <inheritdoc/>
    public override void Write(Utf8JsonWriter writer, Guid value, JsonSerializerOptions options)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes, bigEndian: true, out _);
        writer.WriteBase64StringValue(bytes);
    }
}

internal sealed record EmbeddedKernelStagedDispatch(
    [property: JsonPropertyName("c"), JsonConverter(typeof(EmbeddedCursorIdConverter)), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] Guid CursorId,
    [property: JsonPropertyName("i"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] Guid InvocationId = default,
    [property: JsonPropertyName("k"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? StoredKey = null,
    [property: JsonPropertyName("u"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? DeadlineUtc = null,
    [property: JsonPropertyName("w"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? WakeAtUtc = null,
    [property: JsonPropertyName("d"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Duration = null,
    [property: JsonPropertyName("rb"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? RollbackId = null,
    [property: JsonPropertyName("cs"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] long? CompensationStepOrd = null,
    [property: JsonPropertyName("cr"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? CompensationEntryRunId = null,
    [property: JsonPropertyName("co"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? CompensationOriginalInvocationId = null,
    [property: JsonPropertyName("ce"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? CompensationEffectId = null,
    [property: JsonPropertyName("ck"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? CompensationKey = null,
    [property: JsonPropertyName("ca"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? CompensationAttempt = null,
    [property: JsonPropertyName("rf"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? RollbackFinalOutcome = null,
    [property: JsonPropertyName("ra"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? RollbackActor = null,
    [property: JsonPropertyName("rr"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? RollbackReason = null,
    [property: JsonPropertyName("rq"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? QuiescingForkId = null,
    [property: JsonPropertyName("rc"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] bool RollbackCompleted = false,
    [property: JsonPropertyName("ie"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? InheritedEffectId = null,
    [property: JsonPropertyName("et"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] WorkflowEffectTransfer? EffectTransfer = null,
    [property: JsonPropertyName("po"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? PreviousStepOutcome = null,
    [property: JsonPropertyName("ts"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? TerminalStatus = null)
{
    /// <summary>
    /// Gets the operation key of the staged dispatch. The record stores no key when the key is the invocation id in its
    /// <c>N</c> form, which is the usual case, so that each run row and checkpoint is smaller (DR-15: WAL for each run).
    /// </summary>
    [JsonIgnore]
    public string? OperationKey => this.StoredKey ?? (this.InvocationId == default ? null : this.InvocationId.ToString("N"));

    /// <summary>Gives the key to store for <paramref name="invocationId"/>: null when the key is the invocation id in its <c>N</c> form.</summary>
    /// <param name="invocationId">The invocation of the dispatch.</param>
    /// <param name="operationKey">The operation key of the dispatch.</param>
    /// <returns>The key to store, or null.</returns>
    internal static string? CompactKey(Guid? invocationId, string? operationKey) =>
        invocationId is { } id && id != default && operationKey is not null && string.Equals(operationKey, id.ToString("N"), StringComparison.Ordinal)
            ? null
            : operationKey;
}

internal sealed record KernelChildMemberRecord(
    [property: JsonPropertyName("k")] string Key,
    [property: JsonPropertyName("c")] Guid CallId);

internal sealed record EmbeddedKernelRunOrigin(
    [property: JsonPropertyName("c")] DateTimeOffset CapturedAt,
    [property: JsonPropertyName("f")] string FactsJson,
    [property: JsonPropertyName("a"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? IngressActor = null,
    [property: JsonPropertyName("w"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? WorkClass = null,
    [property: JsonPropertyName("s"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? StateSchema = null,
    [property: JsonPropertyName("v"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Service = null,
    [property: JsonPropertyName("i"), JsonConverter(typeof(EmbeddedCursorIdConverter)), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? FirstInvocationId = null,
    [property: JsonPropertyName("u"), JsonConverter(typeof(EmbeddedCursorIdConverter)), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? FirstCursorId = null,
    [property: JsonPropertyName("k"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? StoredFirstKey = null,
    [property: JsonPropertyName("d"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? DeliveryId = null,
    [property: JsonPropertyName("initial"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] JsonElement? SubmittedState = null,
    [property: JsonPropertyName("ed"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] DateTimeOffset? ExecutionDeadline = null)
{
    /// <summary>Gets the operation key of the first dispatch. The origin stores no key when it is the first invocation id in its <c>N</c> form.</summary>
    [JsonIgnore]
    public string? FirstOperationKey => this.StoredFirstKey ?? this.FirstInvocationId?.ToString("N");

    /// <summary>Reconstructs the persisted activation inputs including any execution deadline.</summary>
    public WorkflowActivationInputs ToActivationInputs() =>
        new(this.CapturedAt, this.FactsJson) { ExecutionDeadline = this.ExecutionDeadline };
}
