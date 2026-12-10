using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>The deployment's immutable image and restricted identity for one activated worker executable.</summary>
public sealed record WorkerIsolationDeployment(string ExecutableDigest, string Image, string WorkerIdentity)
{
    internal bool IsPinnedTo(string digest)
    {
        if (string.IsNullOrWhiteSpace(this.Image) || this.Image.Any(char.IsWhiteSpace) || this.Image.Any(char.IsControl) ||
            string.IsNullOrWhiteSpace(this.WorkerIdentity) || this.ExecutableDigest != digest)
        {
            return false;
        }

        const string algorithm = "@sha256:";
        int separator = this.Image.IndexOf(algorithm, StringComparison.Ordinal);
        return separator > 0 && this.Image.Length - separator == algorithm.Length + 64 &&
            this.Image[(separator + algorithm.Length)..].All(char.IsAsciiHexDigitLower);
    }
}

/// <summary>Resolves an activated executable through a trusted deployment manifest.</summary>
public interface IWorkerIsolationDeployments
{
    /// <summary>Resolves a pinned image and the identity allowed for this job.</summary>
    WorkerIsolationDeployment? Resolve(IsolatedWorkerRequest request);
}

/// <summary>One immutable isolated worker assignment accepted by a trusted runner.</summary>
public sealed record WorkerIsolationLaunch(IsolatedWorkerRequest Request, WorkerIsolationDeployment Deployment);

/// <summary>Provides a deterministic external container identity and durable retirement.</summary>
/// <remarks>Implementations must make the exact LaunchId their provider idempotency key.
/// A tombstone must fence repeated and delayed start operations even after adapter restart.</remarks>
public interface IWorkerIsolationBackend
{
    /// <summary>Whether the provider checks the independent epoch at launch, effect and termination acceptance.</summary>
    bool EnforcesRecoveryEpoch { get; }

    /// <summary>Reads the existing external launch by its exact deterministic identity.</summary>
    /// <remarks>
    /// When the worker's handler threw <see cref="Execution.JobDeferredException"/>, which <c>DurableWorkerHandlers.InvokeAsync</c>
    /// passes through, report <see cref="IsolatedWorkerObservation.Deferred"/> with the exception's <c>RetryAt</c> and
    /// <c>Reason</c>, the current recovery epoch, and no external reference. The supervisor then closes the launch with nothing
    /// held and no attempt spent. Report a refused container start the same way from <see cref="StartAsync"/>.
    /// </remarks>
    ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken);

    /// <summary>Creates the container once under the supplied immutable image and restricted identity.</summary>
    /// <remarks>Invoke the supplied authority check at the final provider acceptance point. The worker receives only the request
    /// payload, with no control-plane lease, runner credential, database access or publisher authority. The provider must enforce
    /// expiry and the persisted stop tombstone at acceptance.</remarks>
    ValueTask<IsolatedWorkerObservation> StartAsync(WorkerIsolationLaunch launch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken);

    /// <summary>Stops only the identified launch and writes its durable start tombstone.</summary>
    /// <remarks>Return Stopped only after termination and acceptance fencing are both authoritative.</remarks>
    ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, RecoveryEpoch? epoch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken);
}
