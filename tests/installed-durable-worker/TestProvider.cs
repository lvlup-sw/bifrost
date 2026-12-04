using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;

internal sealed class TestProvider(DurableWorkerHandlers handlers, TimeSpan? recheck = null) : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler
{
    public bool EnforcesLaunchAuthority => true;

    private readonly Lock gate = new();
    private readonly Dictionary<Guid, Launch> launches = [];
    public Func<SupervisedClaim, Guid, CancellationToken, Task<bool>> Verify { get; set; } = null!;
    public Func<IsolatedWorkerRequest, CancellationToken, Task>? BeforeLookup { get; set; }
    public int Starts { get { lock (gate) return launches.Count; } }

    public async ValueTask<IsolatedWorkerObservation> LookupAsync(Guid id, CancellationToken ct)
    {
        Launch? launch;
        lock (gate) launches.TryGetValue(id, out launch);
        if (launch is null) return new(IsolatedWorkerState.Missing);
        if (BeforeLookup is { } before) await before(launch.Request, ct);
        return Observe(launch);
    }

    public async ValueTask<IsolatedWorkerObservation> StartAsync(IsolatedWorkerRequest request, SupervisedClaim claim, CancellationToken ct)
    {
        if (!await Verify(claim, request.LaunchId, ct))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        lock (gate)
        {
            if (!launches.TryGetValue(request.LaunchId, out var launch))
            {
                launch = new(request, claim, handlers.InvokeAsync(request, CancellationToken.None).AsTask());
                launches.Add(request.LaunchId, launch);
            }

            return Observe(launch);
        }
    }

    public ValueTask<IsolatedWorkerObservation> StopAsync(Guid id, SupervisedClaim claim, CancellationToken ct) =>
        ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Unknown));

    public ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid id, CancellationToken ct) =>
        ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Unknown));

    public ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement value, CancellationToken ct)
    {
        lock (gate)
        {
            return ValueTask.FromResult(launches.TryGetValue(request.LaunchId, out var launch) && launch.Output.IsCompletedSuccessfully &&
                CreateArtifact(request, launch.Output.Result) == artifact && JsonElement.DeepEquals(launch.Output.Result, value));
        }
    }

    public ValueTask<WorkerEffectDecision> ReconcileAsync(WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken ct) =>
        ValueTask.FromResult(WorkerEffectDecision.Unknown);

    public async Task<bool> RejectsStaleAsync(CancellationToken ct)
    {
        Launch old;
        lock (gate) old = launches.Values.First();
        return (await StartAsync(old.Request, old.Claim, ct)).State == IsolatedWorkerState.Unknown;
    }

    private IsolatedWorkerObservation Observe(Launch launch)
    {
        if (!launch.Output.IsCompleted) return new(IsolatedWorkerState.ExternalWait) { WaitReason = "test provider is parked", RecheckAt = recheck is { } delay ? DateTimeOffset.UtcNow + delay : null };
        if (!launch.Output.IsCompletedSuccessfully) return new(IsolatedWorkerState.Failed);
        var output = launch.Output.Result;
        return new(IsolatedWorkerState.Succeeded, 1, CreateArtifact(launch.Request, output), output, launch.Request.ActivationId,
            launch.Request.Executable.ArtifactDigest);
    }

    private static WorkerResultArtifact CreateArtifact(IsolatedWorkerRequest request, JsonElement output)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(output);
        return new(new ArtifactRefV1(1, $"immutable/{request.LaunchId:N}", Convert.ToHexStringLower(SHA256.HashData(bytes)),
            "application/json", bytes.Length), "one");
    }

    private sealed record Launch(IsolatedWorkerRequest Request, SupervisedClaim Claim, Task<JsonElement> Output);
}
