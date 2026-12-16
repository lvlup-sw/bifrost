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
[JsonSerializable(typeof(ImmutableDictionary<string, int>))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(BatchRequest<JsonElement>), TypeInfoPropertyName = "BatchInput")]
[JsonSerializable(typeof(ImmutableArray<BatchOutcome<JsonElement>>), TypeInfoPropertyName = "BatchOutputs")]
[JsonSerializable(typeof(JsonElement))]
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

internal sealed record EmbeddedKernelStagedDispatch(
    [property: JsonPropertyName("c")] Guid CursorId,
    [property: JsonPropertyName("i"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] Guid InvocationId = default,
    [property: JsonPropertyName("k"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? OperationKey = null,
    [property: JsonPropertyName("u"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? DeadlineUtc = null,
    [property: JsonPropertyName("w"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? WakeAtUtc = null,
    [property: JsonPropertyName("d"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Duration = null);

internal sealed record EmbeddedKernelRunOrigin(
    [property: JsonPropertyName("c")] DateTimeOffset CapturedAt,
    [property: JsonPropertyName("f")] string FactsJson,
    [property: JsonPropertyName("a"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? IngressActor = null,
    [property: JsonPropertyName("w"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? WorkClass = null,
    [property: JsonPropertyName("s"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? StateSchema = null,
    [property: JsonPropertyName("v"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Service = null,
    [property: JsonPropertyName("i"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? FirstInvocationId = null,
    [property: JsonPropertyName("u"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? FirstCursorId = null,
    [property: JsonPropertyName("k"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? FirstOperationKey = null,
    [property: JsonPropertyName("d"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? DeliveryId = null);
