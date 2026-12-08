using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Agents.Workers;

/// <summary>Tenant, actor, and grants issued by authenticated host code to one worker invocation.</summary>
/// <remarks>Build this value from the admitted execution scope. Do not bind it from tool arguments or model output.</remarks>
public sealed class AgentAuthority
{
    /// <summary>Copies the trusted identity and its grants into an immutable scope.</summary>
    public AgentAuthority(string tenant, string actor, IEnumerable<string> grants)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentNullException.ThrowIfNull(grants);
        this.Tenant = tenant;
        this.Actor = actor;
        this.Grants = grants.ToImmutableHashSet(StringComparer.Ordinal);
    }

    /// <summary>The authoritative tenant partition.</summary>
    public string Tenant { get; }

    /// <summary>The authenticated actor within the tenant.</summary>
    public string Actor { get; }

    /// <summary>The grants available to this authenticated execution.</summary>
    public ImmutableHashSet<string> Grants { get; }
}

/// <summary>Identifies a claimed attempt of a specific workflow invocation and generation.</summary>
public sealed record AgentAttempt
{
    /// <summary>Creates a trusted attempt stamp using execution data from the host.</summary>
    public AgentAttempt(
        CompiledJobIdentity job, AgentAuthority authority, string invocation, long generation, string attempt, string? effect = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentException.ThrowIfNullOrWhiteSpace(invocation);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);
        ArgumentException.ThrowIfNullOrWhiteSpace(attempt);
        this.Job = job;
        this.Authority = authority;
        this.Invocation = invocation;
        this.Generation = generation;
        this.Attempt = attempt;
        this.Effect = effect ?? invocation;
        ArgumentException.ThrowIfNullOrWhiteSpace(this.Effect, nameof(effect));
    }

    /// <summary>Identity of the generated job selected by the admitted attempt.</summary>
    public CompiledJobIdentity Job { get; }

    /// <summary>Trusted authority for evidence and authorized effects.</summary>
    public AgentAuthority Authority { get; }

    /// <summary>The stable workflow invocation named by the outcome.</summary>
    public string Invocation { get; }

    /// <summary>The workflow generation that owns this attempt.</summary>
    public long Generation { get; }

    /// <summary>The attempt identity used for fencing.</summary>
    public string Attempt { get; }

    /// <summary>The stable effect root retained across retries for application reconciliation.</summary>
    public string Effect { get; }

    /// <summary>Optional durable or in-process step memoizer preserving tool and inference sub-steps across retries of <see cref="Effect"/>.</summary>
    [JsonIgnore]
    public IAttemptStepMemoizer? StepMemoizer { get; init; }

    /// <summary>Executes <paramref name="action"/> once per <paramref name="stepKey"/> under this attempt's <see cref="Effect"/> and replays the stored result on retry.</summary>
    public async ValueTask<T> RunStepAsync<T>(
        string stepKey,
        JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentNullException.ThrowIfNull(typeInfo);
        ArgumentNullException.ThrowIfNull(action);
        cancellationToken.ThrowIfCancellationRequested();
        if (this.StepMemoizer is null)
        {
            return await action(cancellationToken);
        }

        var key = new AttemptStepKey(this.Authority.Tenant, this.Effect, stepKey);
        var existing = await this.StepMemoizer.TryReadAsync(key, schemaId, cancellationToken);
        if (existing is { } cached)
        {
            return cached.ValueKind == JsonValueKind.Null
                ? default!
                : cached.Deserialize(typeInfo)
                    ?? throw new InvalidOperationException($"The memoized step value could not be deserialized as '{typeof(T).Name}'.");
        }

        var computed = await action(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var serialized = JsonSerializer.SerializeToElement(computed, typeInfo);
        var committed = await this.StepMemoizer.StoreIfAbsentAsync(key, serialized, schemaId, cancellationToken);
        return committed.ValueKind == JsonValueKind.Null
            ? default!
            : committed.Deserialize(typeInfo)
                ?? throw new InvalidOperationException($"The memoized step value could not be deserialized as '{typeof(T).Name}'.");
    }
}

/// <summary>Deployment bounds for evidence and tool turns within a single inference attempt.</summary>
public sealed record AgentLimits
{
    /// <summary>Requires finite nonnegative limits for all optional context and tool use.</summary>
    public AgentLimits(int evidenceItems, int evidenceBytes, int toolCalls, int toolInputBytes = 16384, int toolOutputBytes = 65536)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(evidenceItems);
        ArgumentOutOfRangeException.ThrowIfNegative(evidenceBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(toolCalls);
        ArgumentOutOfRangeException.ThrowIfNegative(toolInputBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(toolOutputBytes);
        this.EvidenceItems = evidenceItems;
        this.EvidenceBytes = evidenceBytes;
        this.ToolCalls = toolCalls;
        this.ToolInputBytes = toolInputBytes;
        this.ToolOutputBytes = toolOutputBytes;
    }

    /// <summary>Maximum retained evidence items.</summary>
    public int EvidenceItems { get; }

    /// <summary>Maximum combined UTF-8 size of evidence values and provenance fields.</summary>
    public int EvidenceBytes { get; }

    /// <summary>Maximum admitted tool calls in one attempt.</summary>
    public int ToolCalls { get; }

    /// <summary>Maximum UTF-8 JSON size of one tool input.</summary>
    public int ToolInputBytes { get; }

    /// <summary>Maximum UTF-8 JSON size of one tool response.</summary>
    public int ToolOutputBytes { get; }
}

/// <summary>One typed piece of evidence and its provenance.</summary>
public sealed record AgentEvidence<TEvidence>(
    TEvidence Value,
    string Source,
    string Revision,
    string? IndexVersion = null,
    string? RetrievalProfile = null,
    string? RetrievalModel = null);

/// <summary>Identifies the evidence the worker supplied to its provider.</summary>
public sealed record AgentEvidenceReference(
    string Source,
    string Revision,
    string Sha256,
    string? IndexVersion,
    string? RetrievalProfile,
    string? RetrievalModel);

/// <summary>The typed input and trusted scope for an evidence read.</summary>
public sealed record AgentEvidenceRequest<TRequest>(TRequest Input, AgentAttempt Attempt, int MaximumItems, int MaximumBytes)
{
    /// <summary>Authenticated scope that the source must apply before ranking evidence.</summary>
    public AgentAuthority Authority => Attempt.Authority;
}

/// <summary>Supplies typed evidence under the execution's authenticated scope.</summary>
public interface IAgentEvidenceSource<TRequest, TEvidence>
{
    /// <summary>Reads evidence until the caller reaches its context budget.</summary>
    IAsyncEnumerable<AgentEvidence<TEvidence>> ReadAsync(AgentEvidenceRequest<TRequest> request, CancellationToken cancellationToken);
}

/// <summary>Bounded evidence and scoped tools exposed to the typed inference provider.</summary>
public sealed record AgentContext<TRequest, TEvidence>(
    TRequest Input,
    ImmutableArray<AgentEvidence<TEvidence>> Evidence,
    AgentToolSession Tools);

/// <summary>Runs one inference attempt with typed context and a defined final result type.</summary>
public interface IAgentProvider<TRequest, TEvidence, TResult>
{
    /// <summary>The immutable model identifier configured by the host.</summary>
    string ModelId { get; }

    /// <summary>Returns the final typed result, or an incomplete disposition for this attempt.</summary>
    ValueTask<AgentInferenceResult<TResult>> InferAsync(AgentContext<TRequest, TEvidence> context, CancellationToken cancellationToken);
}

/// <summary>Separates a provider's final typed output from interruption or incomplete inference.</summary>
public abstract record AgentInferenceResult<TResult>;

/// <summary>Complete provider output that can become a candidate for the host's fenced completion transaction.</summary>
public sealed record AgentFinal<TResult>(TResult Output) : AgentInferenceResult<TResult>;

/// <summary>A provider stopped without producing a complete typed output.</summary>
public sealed record AgentIncomplete<TResult>(string Reason) : AgentInferenceResult<TResult>;

/// <summary>Immutable, uncommitted output captured from a complete inference attempt.</summary>
public sealed class AgentFinalCandidate<TResult>
{
    internal AgentFinalCandidate(
        AgentAttempt attempt, JsonElement output, string modelId, ImmutableArray<AgentEvidenceReference> evidence)
    {
        this.Attempt = attempt;
        this.Output = output;
        this.ModelId = modelId;
        this.Evidence = evidence;
    }

    /// <summary>Identifies the attempt the completion store must check under its transaction.</summary>
    public AgentAttempt Attempt { get; }

    /// <summary>Snapshot of the complete payload to record as the work result.</summary>
    public JsonElement Output { get; }

    /// <summary>The inference provider model for the candidate.</summary>
    public string ModelId { get; }

    /// <summary>Pinned evidence references the host can record with the output.</summary>
    public ImmutableArray<AgentEvidenceReference> Evidence { get; }

    /// <summary>Decodes the final payload with the job's typed schema metadata.</summary>
    public TResult? ReadOutput(JsonTypeInfo<TResult> serializer) => this.Output.Deserialize(serializer);
}

/// <summary>Stores a final output and the notification to its workflow under the same fenced commit.</summary>
public interface IAgentFinalOutputStore<TResult>
{
    /// <summary>Checks the tenant, invocation, generation, and attempt, and commits result and notification together.</summary>
    /// <remarks>Duplicate and stale attempts must emit no new notification or workflow transition.</remarks>
    ValueTask<AgentCommitStatus> CommitFinalAsync(AgentFinalCandidate<TResult> candidate, CancellationToken cancellationToken);
}

/// <summary>Authoritative result of attempting to commit a complete inference output.</summary>
public enum AgentCommitStatus
{
    /// <summary>The current attempt's outcome and one notification committed together.</summary>
    Committed,

    /// <summary>The same final output was already committed without a new notification.</summary>
    Duplicate,

    /// <summary>The attempt or generation lost authority before final output could be recorded.</summary>
    Stale,
}
