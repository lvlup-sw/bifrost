using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.WorkerRunner.Testing.Tests;

/// <summary>The contract breach that a defective reference backend shows.</summary>
public enum BackendDefect
{
    /// <summary>No defect.</summary>
    None,

    /// <summary>A managed backend advertises no epoch guard.</summary>
    MissingEpochGuard,

    /// <summary>A backend returns observations from another generation.</summary>
    StaleEpoch,

    /// <summary>A start ignores the stop tombstone.</summary>
    IgnoresTombstone,

    /// <summary>A duplicate start asks for acceptance and runs again.</summary>
    StartsTwice,

    /// <summary>A start runs the worker when acceptance is refused.</summary>
    IgnoresRefusedAcceptance,
}

/// <summary>The provider state that every reference backend instance of one target shares, as a durable store would.</summary>
internal sealed class ReferenceProvider
{
    internal ConcurrentDictionary<Guid, IsolatedWorkerObservation> Launches { get; } = new();

    internal ConcurrentDictionary<Guid, IsolatedWorkerObservation> Tombstones { get; } = new();
}

/// <summary>An in-memory backend that meets the isolation contract unless a defect is set.</summary>
internal sealed class ReferenceBackend(ReferenceProvider provider, BackendDefect defect, TimeProvider time, bool cancelsStop, RecoveryEpoch? expected)
    : IWorkerIsolationBackend
{
    public bool EnforcesRecoveryEpoch => expected is not null && defect != BackendDefect.MissingEpochGuard;

    public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
        ValueTask.FromResult(provider.Tombstones.TryGetValue(launchId, out var tombstone) ? tombstone
            : provider.Launches.GetValueOrDefault(launchId, new IsolatedWorkerObservation(IsolatedWorkerState.Missing)));

    public async ValueTask<IsolatedWorkerObservation> StartAsync(WorkerIsolationLaunch launch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
    {
        var request = launch.Request;
        if (request.RecoveryEpoch != expected)
        {
            throw new InvalidOperationException("The launch did not carry the case epoch.");
        }

        if (defect != BackendDefect.IgnoresTombstone && provider.Tombstones.TryGetValue(request.LaunchId, out var tombstone))
        {
            return tombstone;
        }

        if (defect != BackendDefect.StartsTwice && provider.Launches.TryGetValue(request.LaunchId, out var existing))
        {
            return existing;
        }

        if (time.GetUtcNow() >= request.ExecutionDeadline)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Missing);
        }

        if (!await authorizeAcceptance(cancellationToken) && defect != BackendDefect.IgnoresRefusedAcceptance)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        var observed = Run(launch) with { RecoveryEpoch = defect == BackendDefect.StaleEpoch ? null : expected };
        provider.Launches[request.LaunchId] = observed;
        provider.Tombstones.TryRemove(request.LaunchId, out _);
        return observed;
    }

    public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, RecoveryEpoch? epoch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
    {
        if (epoch != expected)
        {
            throw new InvalidOperationException("The stop did not carry the case epoch.");
        }

        if (cancelsStop)
        {
            throw new TaskCanceledException("The backend cancelled the stop.");
        }

        if (provider.Tombstones.TryGetValue(launchId, out var prior))
        {
            return prior;
        }

        if (!await authorizeAcceptance(cancellationToken))
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        provider.Launches.TryRemove(launchId, out _);
        var tombstone = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, ActualSpend: 0) { RecoveryEpoch = epoch };
        provider.Tombstones[launchId] = tombstone;
        return tombstone;
    }

    private static IsolatedWorkerObservation Run(WorkerIsolationLaunch launch)
    {
        var request = launch.Request;
        string behavior = request.Input.GetProperty("conformance").GetString()!;
        if (behavior == "wait")
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Running) { ExternalReference = request.LaunchId.ToString("N") };
        }

        if (behavior == "fail")
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Failed, 0);
        }

        if (behavior == "defer")
        {
            return IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(5), "reference-defer");
        }

        if (behavior == "finalfailure")
        {
            return IsolatedWorkerObservation.FinalFailure("reference-final", actualSpend: 0);
        }

        byte[] bytes = Encoding.UTF8.GetBytes($$"""{"echo":"{{request.Input.GetProperty("nonce").GetString()}}"}""");
        string sha = Convert.ToHexStringLower(SHA256.HashData(bytes));
        return new IsolatedWorkerObservation(IsolatedWorkerState.Succeeded, 0,
            new WorkerResultArtifact(new ArtifactRefV1(1, "memory:" + sha, sha, "application/json", bytes.Length), sha),
            JsonSerializer.Deserialize<JsonElement>(bytes), request.ActivationId, request.Executable.ArtifactDigest);
    }
}

/// <summary>A conformance target over one shared reference provider.</summary>
internal sealed class ReferenceTarget(BackendDefect defect, bool cancelsStop = false, RecoveryEpoch? epoch = null) : WorkerIsolationConformanceTarget
{
    private readonly ReferenceProvider provider = new();

    public override RecoveryEpoch? Epoch => epoch;

    public override TimeSpan Timeout => TimeSpan.FromSeconds(5);

    public override TimeSpan PollInterval => TimeSpan.FromMilliseconds(5);

    public override IWorkerIsolationBackend CreateBackend() => new ReferenceBackend(this.provider, defect, this.TimeProvider, cancelsStop, epoch);

    public override WorkerIsolationDeployment Deployment(WorkerConformanceBehavior behavior, IsolatedWorkerRequest request) =>
        new(request.Executable.ArtifactDigest, "reference.invalid/worker@sha256:" + new string('0', 64), "reference");
}
