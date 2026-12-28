// =============================================================================
// <copyright file="AgentWorker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
using Bifrost.Concurrency;

namespace Bifrost.Agents.Workers;

/// <summary>Executes typed inference without advancing the workflow or holding an outcome transaction open.</summary>
public sealed class AgentWorker<TRequest, TEvidence, TResult>
{
    private readonly IAgentProvider<TRequest, TEvidence, TResult> provider;
    private readonly string modelId;
    private readonly ImmutableArray<IAgentEvidenceSource<TRequest, TEvidence>> sources;
    private readonly FrozenDictionary<string, AgentTool> tools;
    private readonly AgentTool[] sortedTools;
    private readonly AgentLimits limits;
    private readonly JsonTypeInfo<TEvidence> evidenceJson;
    private readonly JsonTypeInfo<TResult> outputJson;
    private readonly IAgentToolAuthorizer? authorizer;
    private readonly IAgentToolAudit? audit;

    /// <summary>Creates a composable worker with explicit provider, schema metadata and bounds.</summary>
    public AgentWorker(
        AgentWorkerBinding binding,
        IAgentProvider<TRequest, TEvidence, TResult> provider,
        AgentLimits limits,
        JsonTypeInfo<TEvidence> evidenceJson,
        JsonTypeInfo<TResult> outputJson,
        IEnumerable<IAgentEvidenceSource<TRequest, TEvidence>>? sources = null,
        IEnumerable<AgentTool>? tools = null,
        IAgentToolAuthorizer? authorizer = null,
        IAgentToolAudit? audit = null)
    {
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(limits);
        ArgumentNullException.ThrowIfNull(evidenceJson);
        ArgumentNullException.ThrowIfNull(outputJson);
        var configuredModel = provider.ModelId;
        ArgumentException.ThrowIfNullOrWhiteSpace(configuredModel);
        this.Binding = binding;
        this.provider = provider;
        this.modelId = configuredModel;
        this.limits = limits;
        this.evidenceJson = evidenceJson;
        this.outputJson = outputJson;
        this.sources = sources is null ? [] : [.. sources];
        if (tools is null)
        {
            this.tools = FrozenDictionary<string, AgentTool>.Empty;
            this.sortedTools = [];
        }
        else
        {
            var dict = new Dictionary<string, AgentTool>(StringComparer.Ordinal);
            foreach (var tool in tools)
            {
                dict.Add(tool.Name, tool);
            }

            this.tools = dict.ToFrozenDictionary(StringComparer.Ordinal);
            var ordered = new AgentTool[dict.Count];
            int idx = 0;
            foreach (var tool in dict.Values)
            {
                ordered[idx++] = tool;
            }

            Array.Sort(ordered, static (a, b) => string.CompareOrdinal(a.Name, b.Name));
            this.sortedTools = ordered;
        }

        if (this.tools.Count != 0 && authorizer is null)
        {
            throw new InvalidOperationException("An inference worker with tools requires a live grant authorizer.");
        }

        this.authorizer = authorizer;
        this.audit = audit;
    }

    /// <summary>The job and required handler this worker can execute.</summary>
    public AgentWorkerBinding Binding { get; }

    /// <summary>Runs under the supplied trusted attempt and returns only a complete, uncommitted final candidate.</summary>
    /// <remarks>Bind this method inside the typed job handler. Forward its candidate to the host completion transaction.</remarks>
    public async ValueTask<AgentFinalCandidate<TResult>?> RunAsync(
        TRequest input, AgentAttempt attempt, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(attempt);
        if (attempt.Job != this.Binding.Identity)
        {
            throw new InvalidOperationException("The attempt job does not match this worker's compiled binding.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        var (evidence, references) = await this.ReadEvidenceAsync(input, attempt, cancellationToken);
        using var gate = new AsyncMutex();
        var session = new AgentToolSession(attempt, this.tools, this.sortedTools, this.limits, this.authorizer, this.audit, gate, cancellationToken);
        var result = await this.InferUnderScopedSessionAsync(input, evidence, session, cancellationToken);

        cancellationToken.ThrowIfCancellationRequested();
        if (result is not AgentFinal<TResult> { Output: not null } final)
        {
            return null;
        }

        var output = JsonSerializer.SerializeToElement(final.Output, this.outputJson);
        return output.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined
            ? null
            : new(attempt, output, this.modelId, references);
    }

    /// <summary>Offers a final candidate to the host's fenced outcome transaction, if the provider produced one.</summary>
    /// <returns>The host's commit disposition, or null for incomplete inference.</returns>
    public async ValueTask<AgentCommitStatus?> RunAndCommitAsync(
        TRequest input, AgentAttempt attempt, IAgentFinalOutputStore<TResult> store, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        var candidate = await this.RunAsync(input, attempt, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return candidate is null ? null : await store.CommitFinalAsync(candidate, cancellationToken);
    }

    private static string ComputeSha256HexLower(ReadOnlySpan<byte> encoded) => Utf8Sha256.HexLower(encoded);

    private async ValueTask<AgentInferenceResult<TResult>> InferUnderScopedSessionAsync(
        TRequest input,
        ImmutableArray<AgentEvidence<TEvidence>> evidence,
        AgentToolSession session,
        CancellationToken cancellationToken)
    {
        await using var sessionScope = session.ScopeClose();
        return await this.provider.InferAsync(new(input, evidence, session), cancellationToken);
    }

    private async ValueTask<(ImmutableArray<AgentEvidence<TEvidence>> Evidence, ImmutableArray<AgentEvidenceReference> References)>
        ReadEvidenceAsync(TRequest input, AgentAttempt attempt, CancellationToken cancellationToken)
    {
        if (this.limits.EvidenceItems == 0 || this.limits.EvidenceBytes == 0 || this.sources.IsEmpty)
        {
            return ([], []);
        }

        var evidence = ImmutableArray.CreateBuilder<AgentEvidence<TEvidence>>();
        var references = ImmutableArray.CreateBuilder<AgentEvidenceReference>();
        var remaining = this.limits.EvidenceBytes;
        foreach (var source in this.sources)
        {
            var request = new AgentEvidenceRequest<TRequest>(input, attempt, this.limits.EvidenceItems - evidence.Count, remaining);
            await foreach (var item in source.ReadAsync(request, cancellationToken).WithCancellation(cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                ArgumentException.ThrowIfNullOrWhiteSpace(item.Source);
                ArgumentException.ThrowIfNullOrWhiteSpace(item.Revision);
                long provenanceBytes = Encoding.UTF8.GetByteCount(item.Source)
                    + (long)Encoding.UTF8.GetByteCount(item.Revision)
                    + (item.IndexVersion is { Length: > 0 } iv ? Encoding.UTF8.GetByteCount(iv) : 0)
                    + (item.RetrievalProfile is { Length: > 0 } rp ? Encoding.UTF8.GetByteCount(rp) : 0)
                    + (item.RetrievalModel is { Length: > 0 } rm ? Encoding.UTF8.GetByteCount(rm) : 0);
                if (provenanceBytes >= remaining)
                {
                    return (evidence.ToImmutable(), references.ToImmutable());
                }

                var encoded = JsonSerializer.SerializeToUtf8Bytes(item.Value, this.evidenceJson);
                long cost = encoded.Length + provenanceBytes;
                if (cost > remaining)
                {
                    return (evidence.ToImmutable(), references.ToImmutable());
                }

                var snapshot = JsonSerializer.Deserialize(encoded, this.evidenceJson);
                evidence.Add(item with { Value = snapshot! });
                references.Add(new(item.Source, item.Revision, ComputeSha256HexLower(encoded),
                    item.IndexVersion, item.RetrievalProfile, item.RetrievalModel));
                remaining -= (int)cost;
                if (remaining == 0 || evidence.Count == this.limits.EvidenceItems)
                {
                    return (evidence.ToImmutable(), references.ToImmutable());
                }
            }
        }

        return (evidence.ToImmutable(), references.ToImmutable());
    }
}
