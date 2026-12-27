using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

[Property("Category", "Unit")]
public sealed class DurableJsonSourceGenTests
{
    private const string Sha = "25fd98b1d2ec33aa4b9d96d38a614e6b5a2b3eaebbaed3d625a3dc4a92ed3ce8";
    private static readonly JsonSerializerOptions CaseInsensitiveOptions = new() { PropertyNameCaseInsensitive = true };

    [Test]
    public async Task DurableWebJsonContext_RoundTripsAndMatchesWebOptionsBytes()
    {
        var now = new DateTimeOffset(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
        var address = new DispatchAddress("tenant-1", "scope-1", 2, Guid.NewGuid());
        var jobKey = new CompiledJobIdentity("orders", "export", 1);

        var compensation = new CompensationContext("inv-1", "eff-1");
        await AssertWebParityAsync(compensation, DurableWebJsonContext.Default.CompensationContext);

        var completion = new CompletionReceipt(
            Guid.NewGuid(),
            Guid.NewGuid(),
            "tenant-1",
            "scope-1",
            2,
            new VersionedKey("workflow", 1),
            Sha,
            Sha,
            "done",
            3,
            new TerminalApproval(Guid.NewGuid(), "approve", "grant", Guid.NewGuid(), "Approved", "alice", now),
            Guid.NewGuid(),
            Guid.NewGuid(),
            4,
            null);
        await AssertWebParityAsync(completion, DurableWebJsonContext.Default.CompletionReceipt);

        var emission = new WorkflowEmissionReceipt(completion.EmissionId, completion, "terminal.v1", 1, Sha, Sha, "{}");
        await AssertWebParityAsync(emission, DurableWebJsonContext.Default.WorkflowEmissionReceipt);

        var evidence = ImmutableArray.Create(new WorkerInferenceEvidence("doc", "rev-1", Sha, "idx-1", "prof-1", "model-1"));
        var candidate = new WorkerInferenceCandidate(
            "tenant-1",
            "actor-1",
            address.InvocationId,
            address.Generation,
            Guid.NewGuid(),
            jobKey,
            JsonSerializer.SerializeToElement(new { answer = 42 }),
            "model-1",
            evidence);
        var candidateBytes = JsonSerializer.SerializeToUtf8Bytes(candidate, DurableWebJsonContext.Default.WorkerInferenceCandidate);
        var candidateRoundTrip = JsonSerializer.Deserialize(candidateBytes, DurableWebJsonContext.Default.WorkerInferenceCandidate) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(candidateRoundTrip.Tenant).IsEqualTo(candidate.Tenant);
        await Assert.That(candidateRoundTrip.Output.GetProperty("answer").GetInt32()).IsEqualTo(42);
        await Assert.That(candidateRoundTrip.Evidence.Length).IsEqualTo(1);
        await Assert.That(candidateBytes.AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(candidate, JsonSerializerOptions.Web))).IsTrue();

        var workerRequest = new IsolatedWorkerRequest(
            Guid.NewGuid(),
            address,
            Guid.NewGuid(),
            Sha,
            new ActivatedJobExecutable(new("trusted-worker", 1), "worker", Sha, Sha, Sha, Sha),
            "input.v1",
            "result.v1",
            JsonSerializer.SerializeToElement(new { x = 1 }),
            now.AddMinutes(5),
            100)
        {
            OperationKey = "op-1",
            IngressActor = "actor-1",
        };
        var workerBytes = JsonSerializer.SerializeToUtf8Bytes(workerRequest, DurableWebJsonContext.Default.IsolatedWorkerRequest);
        var workerRoundTrip = JsonSerializer.Deserialize(workerBytes, DurableWebJsonContext.Default.IsolatedWorkerRequest) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(workerRoundTrip.LaunchId).IsEqualTo(workerRequest.LaunchId);
        await Assert.That(workerRoundTrip.Address).IsEqualTo(workerRequest.Address);
        await Assert.That(workerBytes.AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(workerRequest, JsonSerializerOptions.Web))).IsTrue();

        var deployment = new WorkerIsolationDeployment(Sha, $"ghcr.io/lvlup/worker@sha256:{Sha}", "worker-id");
        await AssertWebParityAsync(deployment, DurableWebJsonContext.Default.WorkerIsolationDeployment);
    }

    [Test]
    public async Task DurableDefaultJsonContext_RoundTripsAndPreservesExactDigestPayloads()
    {
        var now = new DateTimeOffset(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
        var evidence = ImmutableArray.Create(new WorkerInferenceEvidence("doc", "rev-1", Sha, "idx-1", "prof-1", null));
        var provenance = new WorkerInferenceProvenance("actor-1", "model-1", new WorkerInferenceRetrievalPin("idx-1", "prof-1", null), evidence);
        var provenanceJson = JsonSerializer.Serialize(provenance, DurableDefaultJsonContext.Default.WorkerInferenceProvenance);
        await Assert.That(provenanceJson).IsEqualTo(JsonSerializer.Serialize(provenance));
        var provenanceRoundTrip = JsonSerializer.Deserialize(provenanceJson, DurableDefaultJsonContext.Default.WorkerInferenceProvenance) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(provenanceRoundTrip.Actor).IsEqualTo("actor-1");
        await Assert.That(provenanceRoundTrip.Evidence.Length).IsEqualTo(1);

        var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, "s3://bucket/obj", Sha, "application/json", 128), "v1");
        var launchId = Guid.NewGuid();
        var proofPayloadJson = JsonSerializer.Serialize(
            new InferenceProofPayload(provenance, artifact, launchId),
            DurableDefaultJsonContext.Default.InferenceProofPayload);
        var legacyProofJson = JsonSerializer.Serialize(new { provenance, artifact, launchId });
        await Assert.That(proofPayloadJson).IsEqualTo(legacyProofJson);

        var caseId = Guid.NewGuid();
        long expectedRevision = 3;
        const string actor = "operator";
        const string reason = "verified";
        const string owner = "team-a";
        var obs = new WorkflowEffectJournal.ObservationValue(1, "receipt-1", 2);
        var completion = new WorkflowEffectCompletion(Guid.NewGuid(), 4, WorkflowEffectResolution.ConfirmNotApplied);
        var closure = new WorkflowPreAdmissionClosure(5, Guid.NewGuid(), "step-1");
        var decisionJson = JsonSerializer.Serialize(
            new EffectDecisionFingerprintPayload(caseId, expectedRevision, actor, reason, owner, obs, completion, closure),
            DurableDefaultJsonContext.Default.EffectDecisionFingerprintPayload);
        var legacyDecisionJson = JsonSerializer.Serialize(new
        {
            caseId,
            ExpectedRevision = expectedRevision,
            Actor = actor,
            Reason = reason,
            Owner = owner,
            evidence = obs,
            completion,
            closure,
        });
        await Assert.That(decisionJson).IsEqualTo(legacyDecisionJson);

        var recoveryRef = new RecoveryReference("scope-1", RecoveryReferenceKind.Object, "s3://bucket/key", "v1", 256, Sha, "key-v1");
        var refBytes = JsonSerializer.SerializeToUtf8Bytes(recoveryRef, DurableDefaultJsonContext.Default.RecoveryReference);
        await Assert.That(refBytes.AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(recoveryRef))).IsTrue();
        await Assert.That(JsonSerializer.Deserialize(refBytes, DurableDefaultJsonContext.Default.RecoveryReference)).IsEqualTo(recoveryRef);

        var identityBytes = JsonSerializer.SerializeToUtf8Bytes(
            new ArtifactRegistrationIdentityPayload("sys-1", recoveryRef.Scope, recoveryRef.Kind, recoveryRef.Location, recoveryRef.Version),
            DurableDefaultJsonContext.Default.ArtifactRegistrationIdentityPayload);
        var legacyIdentityBytes = JsonSerializer.SerializeToUtf8Bytes(new
        {
            SystemIdentifier = "sys-1",
            recoveryRef.Scope,
            recoveryRef.Kind,
            recoveryRef.Location,
            recoveryRef.Version,
        });
        await Assert.That(identityBytes.AsSpan().SequenceEqual(legacyIdentityBytes)).IsTrue();

        var position = new RecoveryPosition("7398472037850231724", 1, "1/0000001a");
        var inventory = new RecoveryInventory("backup-1", Sha, position, "pt-1", now, [recoveryRef]);
        var catalogPayload = new PostgresRecoveryCatalog.CatalogPayload(inventory, position, now.AddDays(7));
        var catalogBytes = JsonSerializer.SerializeToUtf8Bytes(catalogPayload, DurableDefaultJsonContext.Default.CatalogPayload);
        var catalogRoundTrip = JsonSerializer.Deserialize(catalogBytes, DurableDefaultJsonContext.Default.CatalogPayload) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(catalogRoundTrip.Inventory.BackupId).IsEqualTo("backup-1");
        await Assert.That(catalogRoundTrip.Inventory.References.Length).IsEqualTo(1);
        await Assert.That(catalogBytes.AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(catalogPayload))).IsTrue();

        var scope = new RecoveryScope("tenant-1", "scope-1");
        var epoch = new RecoveryEpoch("install-1", 2);
        var scopeEvidence = new RecoveryScopeEvidence(
            epoch,
            scope,
            "ev-1",
            "rp-1",
            now,
            now.AddMinutes(1),
            ["ingress"],
            [new RecoveryEnumeration("ingress", now, now.AddMinutes(1), true)],
            [new RecoveryMutationEvidence(Guid.NewGuid(), "r-1", RecoveryEvidenceDisposition.Applied, true)],
            []);
        var scopeEvidenceJson = JsonSerializer.Serialize(scopeEvidence, DurableDefaultJsonContext.Default.RecoveryScopeEvidence);
        await Assert.That(scopeEvidenceJson).IsEqualTo(JsonSerializer.Serialize(scopeEvidence));

        var reconciliation = new RecoveryScopeReconciliation(scope, "ev-1", true, []);
        var reconciliationJson = JsonSerializer.Serialize(reconciliation, DurableDefaultJsonContext.Default.RecoveryScopeReconciliation);
        await Assert.That(reconciliationJson).IsEqualTo(JsonSerializer.Serialize(reconciliation));
    }

    [Test]
    public async Task SupervisorArtifactJsonContext_DeserializesCaseInsensitively()
    {
        var now = new DateTimeOffset(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
        var address = new DispatchAddress("tenant-1", "scope-1", 1, Guid.NewGuid());
        var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, "s3://bucket/a", Sha, "application/json", 64), "v1");
        var registration = new RecoveryArtifactRegistration(
            Sha,
            new RecoveryReference("tenant-1", RecoveryReferenceKind.Object, "s3://bucket/a", "v1", 64, Sha),
            now.AddDays(1),
            now);

        using var addressDoc = JsonDocument.Parse(JsonSerializer.Serialize(address, JsonSerializerOptions.Web));
        using var artifactDoc = JsonDocument.Parse(JsonSerializer.Serialize(artifact, JsonSerializerOptions.Web));
        using var regDoc = JsonDocument.Parse(JsonSerializer.Serialize(registration, JsonSerializerOptions.Web));

        await Assert.That(addressDoc.RootElement.Deserialize(SupervisorArtifactJsonContext.Default.DispatchAddress))
            .IsEqualTo(addressDoc.RootElement.Deserialize<DispatchAddress>(CaseInsensitiveOptions));
        await Assert.That(artifactDoc.RootElement.Deserialize(SupervisorArtifactJsonContext.Default.WorkerResultArtifact))
            .IsEqualTo(artifactDoc.RootElement.Deserialize<WorkerResultArtifact>(CaseInsensitiveOptions));
        await Assert.That(regDoc.RootElement.Deserialize(SupervisorArtifactJsonContext.Default.RecoveryArtifactRegistration))
            .IsEqualTo(regDoc.RootElement.Deserialize<RecoveryArtifactRegistration>(CaseInsensitiveOptions));
    }

    private static async Task AssertWebParityAsync<T>(
        T value,
        System.Text.Json.Serialization.Metadata.JsonTypeInfo<T> typeInfo)
    {
        var sourceGenBytes = JsonSerializer.SerializeToUtf8Bytes(value, typeInfo);
        var reflectionBytes = JsonSerializer.SerializeToUtf8Bytes(value, JsonSerializerOptions.Web);
        await Assert.That(sourceGenBytes.AsSpan().SequenceEqual(reflectionBytes)).IsTrue();
        var roundTrip = JsonSerializer.Deserialize(sourceGenBytes, typeInfo);
        await Assert.That(roundTrip).IsEqualTo(value);
    }
}
