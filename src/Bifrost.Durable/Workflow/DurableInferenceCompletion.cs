using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>The supervisor's original authenticated execution claim and pinned result reader.</summary>
public sealed record WorkerInferenceAdmission(
    DispatchAddress Address, Guid WorkId, Guid LeaseId, string ActivationId, ActivatedJobExecutable Executable, string ResultSchema)
{
    internal Guid? IsolatedLaunchId { get; init; }
}

/// <summary>Resolves the admitted actor from trusted host state.</summary>
/// <remarks>The implementation reads local transactional admission state. It must not trust the candidate or perform external I/O.</remarks>
public interface IDurableInferenceAuthority
{
    /// <summary>Returns the original authenticated actor or null if authority cannot be established.</summary>
    ValueTask<string?> FindAdmittedActorAsync(
        WorkflowTransactionContext context, DispatchIntent intent, Guid workId, CancellationToken cancellationToken);
}

/// <summary>Publishes a verified final inference candidate using the ordinary leased outcome writer.</summary>
public sealed class DurableInferenceCompletion(
    DurableOutcomeWriter writer, WorkflowActivationCatalog activations, IDurableInferenceAuthority authority)
{
    /// <summary>Commits exact admitted identity, validated inference provenance and the typed result in one transaction.</summary>
    /// <remarks>Only trusted hosts should call this method after authenticating the publisher or verifying its immutable artifact.</remarks>
    public async ValueTask<WorkerInferenceCommitStatus> CommitAsync(
        WorkerInferenceAdmission admission, WorkerInferenceCandidate candidate, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(admission);
        ArgumentNullException.ThrowIfNull(admission.Address);
        ArgumentNullException.ThrowIfNull(candidate);

        if (candidate.Tenant != admission.Address.Tenant || candidate.InvocationId != admission.Address.InvocationId ||
            candidate.Generation != admission.Address.Generation || candidate.AttemptId != (admission.IsolatedLaunchId ?? admission.LeaseId) ||
            candidate.Output.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            return WorkerInferenceCommitStatus.Stale;
        }

        var committed = await writer.CompleteInferenceAsync(
            new InferenceCompletion(admission, candidate, activations, authority), cancellationToken);
        return committed.Status switch
        {
            OutcomeStatus.Applied => WorkerInferenceCommitStatus.Committed,
            OutcomeStatus.Duplicate => WorkerInferenceCommitStatus.Duplicate,
            _ => WorkerInferenceCommitStatus.Stale,
        };
    }

    internal async Task<WorkflowInferenceEvidenceDocument?> VerifyCarrierAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, KernelSupervisedStep step, WorkflowSupervisorLaunch launch,
        CancellationToken cancellationToken)
    {
        if (launch.InferenceCandidate is not { } candidate || launch.Artifact is not { } artifact)
        {
            return null;
        }

        var request = launch.Request;
        var admission = new WorkerInferenceAdmission(claim.Address, claim.WorkId, claim.LeaseId,
            request.ActivationId, request.Executable, request.ResultSchema) { IsolatedLaunchId = launch.Id };
        var verification = new InferenceCompletion(admission, candidate, activations, authority, artifact);
        var proof = await verification.VerifyAsync(context, step.Payload.Intent, cancellationToken, step);
        if (proof is null)
        {
            return null;
        }

        string digest = DurableOutcomeWriter.Digest(JsonSerializer.Serialize(
            new InferenceProofPayload(proof, artifact, launch.Id), DurableDefaultJsonContext.Default.InferenceProofPayload));
        return new WorkflowInferenceEvidenceDocument(
            WorkflowResultDocument.Key(claim.WorkId, 1), claim.Address, request.ActivationId, request.Executable, digest, proof)
        {
            Artifact = artifact,
            IsolatedLaunchId = launch.Id,
        };
    }

    internal Task<OutcomeResult> CommitIsolatedAsync(
        SupervisedClaim claim, IsolatedWorkerRequest request, WorkerInferenceCandidate candidate, WorkerResultArtifact artifact,
        WorkflowEffectIntent? effect, CancellationToken cancellationToken, RecoveryEpoch? recoveryFence = null)
    {
        var admission = new WorkerInferenceAdmission(claim.Address, claim.WorkId, claim.LeaseId,
            request.ActivationId, request.Executable, request.ResultSchema)
        {
            IsolatedLaunchId = request.LaunchId,
        };
        return writer.CompleteInferenceAsync(
            new InferenceCompletion(admission, candidate, activations, authority, artifact), cancellationToken, effect, recoveryFence);
    }
}

/// <summary>Registers inference completion only for a host with trusted admission actor storage.</summary>
public static class DurableInferenceRegistration
{
    /// <summary>Registers isolated inference with the durable ingress actor and the runner's versioned artifact store.</summary>
    public static IServiceCollection AddBifrostIsolatedInference<TStore>(this IServiceCollection services)
        where TStore : class, IIsolatedInferenceArtifactStore
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IIsolatedInferenceArtifactStore, TStore>();
        return services.AddBifrostDurableInference<PersistedInferenceAuthority>();
    }

    /// <summary>Registers isolated inference using the worker's authorized artifact namespace and exact-version reader.</summary>
    /// <remarks>Use provider credentials scoped to the worker result namespace. Protected operation separately
    /// registers and verifies independent retention before accepting the result.</remarks>
    public static IServiceCollection AddBifrostIsolatedInference(this IServiceCollection services,
        IWorkerRecoveryArtifactSource source, IRecoveryArtifactReader reader)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(reader);
        if (services.Any(service => service.ServiceType == typeof(IIsolatedInferenceArtifactStore)))
        {
            throw new InvalidOperationException("An isolated inference host can have only one artifact store.");
        }

        services.AddSingleton<IIsolatedInferenceArtifactStore>(new VersionedInferenceArtifactStore(source, reader));
        return services.AddBifrostDurableInference<PersistedInferenceAuthority>();
    }

    /// <summary>Registers the normal leased outcome adapter and the local admission-actor resolver.</summary>
    public static IServiceCollection AddBifrostDurableInference<TAuthority>(this IServiceCollection services)
        where TAuthority : class, IDurableInferenceAuthority
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IDurableInferenceAuthority, TAuthority>();
        services.TryAddScoped<DurableOutcomeWriter>();
        services.TryAddScoped<DurableInferenceCompletion>();
        return services;
    }
}

internal sealed record InferenceCompletion(
    WorkerInferenceAdmission Admission, WorkerInferenceCandidate Candidate, WorkflowActivationCatalog Activations, IDurableInferenceAuthority Authority,
    WorkerResultArtifact? Artifact = null)
{
    internal async ValueTask<WorkerInferenceProvenance?> VerifyAsync(
        WorkflowTransactionContext context, DispatchIntent intent, CancellationToken cancellationToken, KernelSupervisedStep? carrier = null)
    {
        if (this.Candidate.Tenant != intent.Run.Tenant || this.Candidate.InvocationId != intent.InvocationId ||
            this.Candidate.Generation != intent.Run.Generation || this.Candidate.AttemptId != (this.Admission.IsolatedLaunchId ?? this.Admission.LeaseId) ||
            this.Candidate.Output.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null ||
            intent.Run.ActivationId != this.Admission.ActivationId ||
            intent.Executable != this.Admission.Executable || intent.ResultSchema != this.Admission.ResultSchema ||
            this.Activations.Find(this.Admission.ActivationId) is not { } activation ||
            activation.Manifest.Workers.SingleOrDefault(worker => worker.Job == intent.Job) != intent.Executable ||
            this.Candidate.Job != new CompiledJobIdentity(activation.Manifest.Service, intent.Job.Name, intent.Job.Version) ||
            !Fits(this.Candidate.Actor, 256) ||
            !this.MatchesPinnedSettings(activation.Manifest.EffectiveSettings, intent, out var retrieval) ||
            (carrier is not null && this.Authority is PersistedInferenceAuthority
                ? carrier.Payload.IngressActor
                : await this.Authority.FindAdmittedActorAsync(context, intent, this.Admission.WorkId, cancellationToken)) != this.Candidate.Actor)
        {
            return null;
        }

        var proof = new WorkerInferenceProvenance(
            this.Candidate.Actor, this.Candidate.ModelId, retrieval, this.Candidate.Evidence);
        var json = JsonSerializer.SerializeToUtf8Bytes(
            proof, DurableDefaultJsonContext.Default.WorkerInferenceProvenance);
        return json.Length <= 65_536 ? proof : null;
    }

    private bool MatchesPinnedSettings(
        JsonElement settings, DispatchIntent intent, out WorkerInferenceRetrievalPin? retrieval)
    {
        retrieval = null;
        if (!TryGetPin(settings, intent.Job, out var pin) ||
            !Fits(this.Candidate.ModelId, 256) || ReadString(pin, "model") != this.Candidate.ModelId ||
            this.Candidate.Evidence.IsDefault || this.Candidate.Evidence.Length > 128)
        {
            return false;
        }

        var profile = ReadString(pin, "retrievalProfile");
        var index = ReadString(pin, "indexVersion");
        var model = ReadString(pin, "retrievalModel");
        if (TryGet(pin, "retrievalProfile", out _) || TryGet(pin, "indexVersion", out _) || TryGet(pin, "retrievalModel", out _))
        {
            bool validModel = !TryGet(pin, "retrievalModel", out var modelValue) || modelValue.ValueKind == JsonValueKind.Null
                || Fits(model, 256);
            if (!(Fits(profile, 256) && Fits(index, 256) && validModel))
            {
                return false;
            }

            retrieval = new(index!, profile!, model);
        }

        return this.Candidate.Evidence.All(item => item is not null && Fits(item.Source, 512) && Fits(item.Revision, 512) &&
            item.Sha256 is { Length: 64 } && item.Sha256.All(c => c is >= '0' and <= '9' or >= 'a' and <= 'f') &&
            item.RetrievalProfile == profile && item.IndexVersion == index && item.RetrievalModel == model);
    }

    private const int MaxCachedManifestSets = 256;
    private static readonly ConcurrentDictionary<string, FrozenSet<VersionedKey>> ManifestInferenceJobs = new(StringComparer.Ordinal);
    private static readonly ConditionalWeakTable<ActivationManifest, FrozenSet<VersionedKey>> CompiledManifestInferenceJobs = new();

    [ThreadStatic]
    private static (string? Json, FrozenSet<VersionedKey>? Jobs) mruManifestJobs;

    internal static bool RequiresEvidence(ActivationManifest manifest, VersionedKey job) =>
        CompiledManifestInferenceJobs.GetValue(manifest, static m => ExtractInferenceJobs(m.EffectiveSettings)).Contains(job);

    internal static bool RequiresEvidence(JsonElement settings, VersionedKey job) =>
        TryGetPin(settings, job, out _);

    internal static bool RequiresEvidence(KernelRunSnapshot run, VersionedKey job) => RequiresEvidence(run.ActivationManifest, job);

    internal static bool RequiresEvidence(string manifestJson, VersionedKey job)
    {
        var mru = mruManifestJobs;
        if (mru.Jobs is not null && string.Equals(mru.Json, manifestJson, StringComparison.Ordinal))
        {
            return mru.Jobs.Contains(job);
        }

        if (!ManifestInferenceJobs.TryGetValue(manifestJson, out var jobs))
        {
            using var manifest = JsonDocument.Parse(manifestJson);
            jobs = TryGet(manifest.RootElement, "settings", out var settings)
                ? ExtractInferenceJobs(settings)
                : FrozenSet<VersionedKey>.Empty;
            if (ManifestInferenceJobs.Count >= MaxCachedManifestSets)
            {
                ManifestInferenceJobs.Clear();
            }

            jobs = ManifestInferenceJobs.GetOrAdd(manifestJson, jobs);
        }

        mruManifestJobs = (manifestJson, jobs);
        return jobs.Contains(job);
    }

    private static FrozenSet<VersionedKey> ExtractInferenceJobs(JsonElement settings)
    {
        if (!TryGet(settings, "workerInference", out var configured) || configured.ValueKind != JsonValueKind.Object)
        {
            return FrozenSet<VersionedKey>.Empty;
        }

        HashSet<VersionedKey>? set = null;
        foreach (var entry in configured.EnumerateObject())
        {
            int atIdx = entry.Name.LastIndexOf('@');
            if (atIdx > 0 &&
                atIdx < entry.Name.Length - 1 &&
                entry.Name[atIdx + 1] != '0' &&
                IsValidPortableIdentifier(entry.Name.AsSpan(0, atIdx)) &&
                int.TryParse(entry.Name.AsSpan(atIdx + 1), NumberStyles.None, CultureInfo.InvariantCulture, out int version) &&
                version > 0)
            {
                set ??= [];
                set.Add(new VersionedKey(entry.Name[..atIdx], version));
            }
        }

        return set is null ? FrozenSet<VersionedKey>.Empty : set.ToFrozenSet();
    }

    private static bool IsValidPortableIdentifier(ReadOnlySpan<char> value)
    {
        if (value.Length is < 1 or > 128 || !char.IsAsciiLetterOrDigit(value[0]))
        {
            return false;
        }

        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or ':' or '-'))
            {
                return false;
            }
        }

        return true;
    }

    private static bool TryGetPin(JsonElement settings, VersionedKey job, out JsonElement pin)
    {
        pin = default;
        if (!TryGet(settings, "workerInference", out var configured) || configured.ValueKind != JsonValueKind.Object)
        {
            return false;
        }

        string key = FormattableString.Invariant($"{job.Name}@{job.Version}");
        return TryGet(configured, key, out pin);
    }

    private static bool Fits(string? value, int maximum) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= maximum;

    private static string? ReadString(JsonElement item, string name) =>
        TryGet(item, name, out var found) && found.ValueKind == JsonValueKind.String ? found.GetString() : null;

    private static bool TryGet(JsonElement item, string name, out JsonElement result)
    {
        result = default;
        return item.ValueKind == JsonValueKind.Object && item.TryGetProperty(name, out result);
    }
}

/// <summary>The immutable retrieval profile bound to one activated inference job.</summary>
public sealed record WorkerInferenceRetrievalPin(string IndexVersion, string RetrievalProfile, string? RetrievalModel);

/// <summary>Authoritative evidence and provider selected for one successful inference outcome.</summary>
public sealed record WorkerInferenceProvenance(
    string Actor, string ModelId, WorkerInferenceRetrievalPin? Retrieval, ImmutableArray<WorkerInferenceEvidence> Evidence);

internal sealed class PersistedInferenceAuthority : IDurableInferenceAuthority
{
    public async ValueTask<string?> FindAdmittedActorAsync(
        WorkflowTransactionContext context, DispatchIntent intent, Guid workId, CancellationToken cancellationToken)
    {
        var run = intent.Run;
        if (!run.Scope.StartsWith("standalone-", StringComparison.Ordinal))
        {
            var store = context.Documents.DocumentStore;
            var saved = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                store.DataSource, context.Transaction.Connection!, context.Transaction, run.Tenant, run.Workflow.Name,
                run.Workflow.Version, run.Scope, cancellationToken, run.Generation);
            return saved?.ServiceSchema == store.SchemaName && EmbeddedWorkflowKernelStore.ToRunSnapshot(saved).Run == run
                ? saved.Origin?.IngressActor
                : null;
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(intent.InvocationId, cancellationToken);
        return visit?.Visit.Intent.Run == intent.Run && visit.Visit.WorkId == workId ? visit.Origin?.Actor : null;
    }
}
