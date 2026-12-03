using System.Collections.Immutable;
using System.Text.Json;

using Strategos.Services.Compilation;

namespace Strategos.Execution;

/// <summary>A retained, digest-bound evidence revision supplied to an inference model.</summary>
public sealed record WorkerInferenceEvidence(
    string Source, string Revision, string Sha256, string? IndexVersion, string? RetrievalProfile, string? RetrievalModel);

/// <summary>A complete invocation output ready for verification by the trusted completion host.</summary>
public sealed record WorkerInferenceCandidate(
    string Tenant, string Actor, Guid InvocationId, long Generation, Guid AttemptId, CompiledJobIdentity Job,
    JsonElement Output, string ModelId, ImmutableArray<WorkerInferenceEvidence> Evidence);

/// <summary>The result of publishing one candidate under its exact execution authority.</summary>
public enum WorkerInferenceCommitStatus
{
    /// <summary>The typed result and evidence committed with one workflow notification.</summary>
    Committed,

    /// <summary>The exact result and evidence already committed.</summary>
    Duplicate,

    /// <summary>The candidate failed verification or its execution authority expired.</summary>
    Stale,
}
