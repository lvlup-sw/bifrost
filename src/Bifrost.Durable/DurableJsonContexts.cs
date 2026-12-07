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
[JsonSerializable(typeof(WorkerInferenceProvenance))]
[JsonSerializable(typeof(InferenceProofPayload))]
[JsonSerializable(typeof(EffectDecisionFingerprintPayload))]
[JsonSerializable(typeof(RecoveryReference))]
[JsonSerializable(typeof(ArtifactRegistrationIdentityPayload))]
[JsonSerializable(typeof(PostgresRecoveryCatalog.CatalogPayload))]
[JsonSerializable(typeof(RecoveryScopeEvidence))]
[JsonSerializable(typeof(RecoveryScopeReconciliation))]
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
