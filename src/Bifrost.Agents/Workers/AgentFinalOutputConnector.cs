using System.Collections.Immutable;

using Strategos.Execution;

namespace Strategos.Agents.Workers;

/// <summary>Offers a typed final candidate to the attached trusted worker completion host.</summary>
/// <remarks>The delegate is supplied by the host and can cross a private runner boundary. Model code never receives it.</remarks>
public sealed class AgentFinalOutputConnector<TResult> : IAgentFinalOutputStore<TResult>
{
    private readonly AgentAttempt attempt;
    private readonly Guid invocationId;
    private readonly Guid attemptId;
    private readonly Func<WorkerInferenceCandidate, CancellationToken, ValueTask<WorkerInferenceCommitStatus>> publish;

    /// <summary>Binds publication to the exact admitted attempt.</summary>
    public AgentFinalOutputConnector(AgentAttempt attempt,
        Func<WorkerInferenceCandidate, CancellationToken, ValueTask<WorkerInferenceCommitStatus>> publish)
    {
        ArgumentNullException.ThrowIfNull(attempt);
        ArgumentNullException.ThrowIfNull(publish);
        if (!Guid.TryParse(attempt.Invocation, out this.invocationId) || this.invocationId == Guid.Empty ||
            !Guid.TryParse(attempt.Attempt, out this.attemptId) || this.attemptId == Guid.Empty)
        {
            throw new ArgumentException("Trusted completion requires durable invocation and attempt identifiers.", nameof(attempt));
        }

        this.attempt = attempt;
        this.publish = publish;
    }

    /// <inheritdoc />
    public async ValueTask<AgentCommitStatus> CommitFinalAsync(
        AgentFinalCandidate<TResult> candidate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        cancellationToken.ThrowIfCancellationRequested();
        if (candidate.Attempt != this.attempt)
        {
            return AgentCommitStatus.Stale;
        }

        ImmutableArray<WorkerInferenceEvidence> evidence = [.. candidate.Evidence.Select(item =>
            new WorkerInferenceEvidence(item.Source, item.Revision, item.Sha256,
                item.IndexVersion, item.RetrievalProfile, item.RetrievalModel))];
        var status = await this.publish(new WorkerInferenceCandidate(this.attempt.Authority.Tenant, this.attempt.Authority.Actor,
            this.invocationId, this.attempt.Generation, this.attemptId, this.attempt.Job, candidate.Output, candidate.ModelId,
            evidence), cancellationToken).ConfigureAwait(false);
        return status switch
        {
            WorkerInferenceCommitStatus.Committed => AgentCommitStatus.Committed,
            WorkerInferenceCommitStatus.Duplicate => AgentCommitStatus.Duplicate,
            _ => AgentCommitStatus.Stale,
        };
    }
}
