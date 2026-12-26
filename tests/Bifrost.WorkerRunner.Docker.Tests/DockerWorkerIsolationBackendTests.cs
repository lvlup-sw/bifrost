using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using TUnit.Core;

namespace Bifrost.WorkerRunner.Docker.Tests;

/// <summary>Checks the container restrictions, the result artifact and the options of the Docker backend.</summary>
public class DockerWorkerIsolationBackendTests
{
    private static readonly Func<CancellationToken, ValueTask<bool>> Allow = _ => ValueTask.FromResult(true);

    private static readonly TimeSpan CallBudget = TimeSpan.FromSeconds(30);

    /// <summary>The worker container has no network, no capabilities, no new privileges and a read-only root.</summary>
    /// <returns>A task.</returns>
    [Test]
    [SkipIfNoDocker]
    public async Task StartAsync_WaitingWorker_RunsRestricted()
    {
        string root = DockerFixture.NewDirectory();
        using var backend = new DockerWorkerIsolationBackend(DockerFixture.Options(root));
        var launch = Launch("wait");
        try
        {
            using var budget = new CancellationTokenSource(CallBudget);
            var started = await backend.StartAsync(launch, Allow, budget.Token);
            await Assert.That(started.State).IsEqualTo(IsolatedWorkerState.Running);
            using var inspect = JsonDocument.Parse(DockerFixture.Docker("container", "inspect", backend.ContainerName(launch.Request.LaunchId)));
            var container = inspect.RootElement[0];
            var host = container.GetProperty("HostConfig");
            await Assert.That(host.GetProperty("NetworkMode").GetString()).IsEqualTo("none");
            await Assert.That(host.GetProperty("ReadonlyRootfs").GetBoolean()).IsTrue();
            await Assert.That(host.GetProperty("CapDrop").GetArrayLength()).IsGreaterThan(0);
            string status = DockerFixture.Docker("exec", backend.ContainerName(launch.Request.LaunchId), "cat", "/proc/1/status");
            foreach (string field in new[] { "CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb" })
            {
                await Assert.That(status).Contains($"{field}:\t0000000000000000");
            }

            await Assert.That(host.GetProperty("SecurityOpt").EnumerateArray().Select(value => value.GetString())).Contains("no-new-privileges");
            await Assert.That(container.GetProperty("Config").GetProperty("User").GetString()).IsEqualTo("65534:65534");
            string[] environment = container.GetProperty("Config").GetProperty("Env").EnumerateArray().Select(value => value.GetString()!).ToArray();
            await Assert.That(environment.Where(entry => entry.StartsWith("BIFROST_", StringComparison.Ordinal)))
                .IsEquivalentTo(["BIFROST_REQUEST=/bifrost/request.json", "BIFROST_RESULT=/bifrost/out/result.json", "BIFROST_OUTCOME=/bifrost/out/outcome.json"]);
        }
        finally
        {
            await StopAsync(backend, launch);
        }
    }

    /// <summary>A succeeded launch writes an artifact that the dispatcher-side verifier accepts, and only for its result.</summary>
    /// <returns>A task.</returns>
    [Test]
    [SkipIfNoDocker]
    public async Task VerifyAsync_SucceededLaunch_AcceptsOnlyItsResult()
    {
        string root = DockerFixture.NewDirectory();
        var options = DockerFixture.Options(root);
        using var backend = new DockerWorkerIsolationBackend(options);
        var launch = Launch("succeed");
        try
        {
            using var budget = new CancellationTokenSource(CallBudget);
            await backend.StartAsync(launch, Allow, budget.Token);
            IsolatedWorkerObservation? done = null;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async ct =>
                {
                    done = await backend.LookupAsync(launch.Request.LaunchId, ct);
                    return done.State != IsolatedWorkerState.Running;
                },
                CallBudget,
                budget.Token);

            await Assert.That(done!.State).IsEqualTo(IsolatedWorkerState.Succeeded);
            var verifier = new FileWorkerArtifactVerifier(options.ArtifactDirectory);
            await Assert.That(await verifier.VerifyAsync(launch.Request, done.Artifact!, done.Result, budget.Token)).IsTrue();
            var other = JsonSerializer.SerializeToElement(new { echo = "other" });
            await Assert.That(await verifier.VerifyAsync(launch.Request, done.Artifact!, other, budget.Token)).IsFalse();
            var otherLaunch = launch.Request with { LaunchId = Guid.NewGuid() };
            await Assert.That(await verifier.VerifyAsync(otherLaunch, done.Artifact!, done.Result, budget.Token)).IsFalse();
        }
        finally
        {
            await StopAsync(backend, launch);
        }
    }

    /// <summary>A deferred outcome remains visible until the host authorizes a stop.</summary>
    [Test]
    public async Task StopAsync_RefusedAfterDeferral_PreservesRetry()
    {
        var options = DockerFixture.Options(DockerFixture.NewDirectory());
        var id = Guid.NewGuid();
        var deferred = IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(1), "busy");
        new LaunchStateStore(options.StateDirectory).WriteTombstone(id, deferred);
        using var backend = new DockerWorkerIsolationBackend(options);

        var refused = await backend.StopAsync(id, null, _ => ValueTask.FromResult(false), CancellationToken.None);

        await Assert.That(refused.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(await backend.LookupAsync(id, CancellationToken.None)).IsEqualTo(deferred);
    }

    /// <summary>An authorized stop replaces a deferred outcome and fences delayed starts across restarts.</summary>
    [Test]
    [SkipIfNoDocker]
    public async Task StopAsync_DeferredLaunch_PersistsStopAcrossRestart()
    {
        var options = DockerFixture.Options(DockerFixture.NewDirectory());
        var launch = Launch("defer", "unreachable.invalid/worker@sha256:" + new string('0', 64));
        var id = launch.Request.LaunchId;
        new LaunchStateStore(options.StateDirectory).WriteTombstone(id,
            IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(1), "busy"));
        using var budget = new CancellationTokenSource(CallBudget);
        using (var backend = new DockerWorkerIsolationBackend(options))
        {
            var stopped = await backend.StopAsync(id, null, Allow, budget.Token);
            await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        }

        using var restarted = new DockerWorkerIsolationBackend(options);
        var replay = await restarted.StartAsync(launch, Allow, budget.Token);
        await Assert.That(replay.State).IsEqualTo(IsolatedWorkerState.Stopped);
        var repeated = await restarted.StopAsync(id, null, _ => ValueTask.FromResult(false), budget.Token);
        await Assert.That(repeated.State).IsEqualTo(IsolatedWorkerState.Stopped);
    }

    /// <summary>A stop with a recovery epoch is refused, because the backend does not verify epochs.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task StopAsync_WithEpoch_ReportsUnknown()
    {
        using var backend = new DockerWorkerIsolationBackend(DockerFixture.Options(DockerFixture.NewDirectory()));
        var epoch = new Bifrost.Durable.Workflow.Recovery.RecoveryEpoch("installation", 1);
        var stopped = await backend.StopAsync(Guid.NewGuid(), epoch, Allow, CancellationToken.None);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.EnforcesRecoveryEpoch).IsFalse();
    }

    /// <summary>Options without a state or artifact directory are refused at construction.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task Constructor_MissingDirectories_Throws()
    {
        await Assert.That(() => new DockerWorkerIsolationBackend(new DockerWorkerIsolationOptions())).Throws<ArgumentException>();
    }

    /// <summary>An Engine that does not answer gives Unknown for a lookup and a start, and runs nothing.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task StartAsync_UnreachableEngine_ReportsUnknown()
    {
        var options = DockerFixture.Options(DockerFixture.NewDirectory());
        options.Endpoint = new Uri("unix://" + Path.Combine(DockerFixture.NewDirectory(), "missing.sock"));
        options.PullMissingImages = false;
        using var backend = new DockerWorkerIsolationBackend(options);
        var launch = Launch("succeed", "unreachable.invalid/worker@sha256:" + new string('0', 64));
        int acceptances = 0;
        var started = await backend.StartAsync(launch, _ =>
        {
            acceptances++;
            return ValueTask.FromResult(true);
        }, CancellationToken.None);
        var looked = await backend.LookupAsync(launch.Request.LaunchId, CancellationToken.None);
        await Assert.That(started.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(looked.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(acceptances).IsEqualTo(0);
    }

    /// <summary>When the stop state cannot be read, a lookup and a start report Unknown and ask for no acceptance.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task StartAsync_UnreadableStopState_ReportsUnknown()
    {
        var options = DockerFixture.Options(DockerFixture.NewDirectory());
        using var backend = new DockerWorkerIsolationBackend(options);
        Directory.Delete(options.StateDirectory, recursive: true);
        var launch = Launch("succeed", "unreachable.invalid/worker@sha256:" + new string('0', 64));
        int acceptances = 0;
        var started = await backend.StartAsync(launch, _ =>
        {
            acceptances++;
            return ValueTask.FromResult(true);
        }, CancellationToken.None);
        var looked = await backend.LookupAsync(launch.Request.LaunchId, CancellationToken.None);
        await Assert.That(started.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(looked.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(acceptances).IsEqualTo(0);
    }

    /// <summary>An endpoint that the Engine client cannot use is refused at construction and by options validation.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task AddBifrostDockerWorkerIsolation_UnsupportedEndpoint_FailsValidation()
    {
        var options = DockerFixture.Options(DockerFixture.NewDirectory());
        options.Endpoint = new Uri("https://engine.example:2376");
        await Assert.That(() => new DockerWorkerIsolationBackend(options)).Throws<ArgumentException>();

        var services = new ServiceCollection();
        services.AddBifrostDockerWorkerIsolation(configured =>
        {
            configured.StateDirectory = options.StateDirectory;
            configured.ArtifactDirectory = options.ArtifactDirectory;
            configured.Endpoint = new Uri("https://engine.example:2376");
        });
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<IOptions<DockerWorkerIsolationOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    /// <summary>The registration binds the options through the options pattern, so every configure call applies.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task AddBifrostDockerWorkerIsolation_TwoCalls_ComposeOptions()
    {
        string root = DockerFixture.NewDirectory();
        var services = new ServiceCollection();
        services.AddBifrostDockerWorkerIsolation(options =>
        {
            options.StateDirectory = Path.Combine(root, "state");
            options.ArtifactDirectory = Path.Combine(root, "artifacts");
        });
        services.AddBifrostDockerWorkerIsolation(options => options.ContainerPrefix = "custom-");
        await using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<DockerWorkerIsolationOptions>>().Value;
        var backend = provider.GetRequiredService<IWorkerIsolationBackend>();
        await Assert.That(options.ContainerPrefix).IsEqualTo("custom-");
        await Assert.That(options.StateDirectory).IsEqualTo(Path.Combine(root, "state"));
        await Assert.That(backend).IsTypeOf<DockerWorkerIsolationBackend>();
        await Assert.That(((DockerWorkerIsolationBackend)backend).ContainerName(Guid.Empty)).StartsWith("custom-");
    }

    /// <summary>Options without a state directory fail validation when the options are resolved.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task AddBifrostDockerWorkerIsolation_MissingStateDirectory_FailsValidation()
    {
        var services = new ServiceCollection();
        services.AddBifrostDockerWorkerIsolation(options => options.ArtifactDirectory = DockerFixture.NewDirectory());
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<IOptions<DockerWorkerIsolationOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    /// <summary>The portable worker outcome protocol round-trips deferrals and final failures with string enums.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task WorkerIsolationProtocol_Outcome_RoundTripsDeferredAndFinalFailure()
    {
        var retryAt = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var deferred = new IsolatedWorkerOutcome(IsolatedWorkerOutcomeKind.Deferred, retryAt, "rate-limited");
        var deferredJson = JsonSerializer.Serialize(deferred, WorkerIsolationProtocol.Outcome);
        await Assert.That(deferredJson).Contains("\"kind\":\"Deferred\"");
        var parsedDeferred = JsonSerializer.Deserialize(deferredJson, WorkerIsolationProtocol.Outcome);
        await Assert.That(parsedDeferred).IsEqualTo(deferred);

        var finalFailure = new IsolatedWorkerOutcome(IsolatedWorkerOutcomeKind.FinalFailure, Reason: "invalid-payload");
        var finalJson = JsonSerializer.Serialize(finalFailure, WorkerIsolationProtocol.Outcome);
        await Assert.That(finalJson).Contains("\"kind\":\"FinalFailure\"");
        var parsedFinal = JsonSerializer.Deserialize(finalJson, WorkerIsolationProtocol.Outcome);
        await Assert.That(parsedFinal).IsEqualTo(finalFailure);

        var shellDeferred = JsonSerializer.Deserialize(
            "{\"kind\":\"deferred\",\"retryAt\":\"2099-01-01T00:00:00Z\",\"reason\":\"conformance-defer\"}",
            WorkerIsolationProtocol.Outcome);
        await Assert.That(shellDeferred).IsEqualTo(new IsolatedWorkerOutcome(IsolatedWorkerOutcomeKind.Deferred, retryAt, "conformance-defer"));
    }

    private static async Task StopAsync(DockerWorkerIsolationBackend backend, WorkerIsolationLaunch launch)
    {
        using var budget = new CancellationTokenSource(CallBudget);
        await backend.StopAsync(launch.Request.LaunchId, null, Allow, budget.Token);
    }

    private static WorkerIsolationLaunch Launch(string behavior, string? image = null)
    {
        var input = JsonSerializer.SerializeToElement(new Dictionary<string, string> { ["conformance"] = behavior, ["nonce"] = "abc123" });
        string digest = new('a', 64);
        var request = new IsolatedWorkerRequest(Guid.NewGuid(), new DispatchAddress("t", "s", 1, Guid.NewGuid()), Guid.NewGuid(),
            "activation", new ActivatedJobExecutable(new VersionedKey("job", 1), "handler", digest, digest, digest, digest),
            "in/v1", "out/v1", input, DateTimeOffset.UtcNow.AddMinutes(5), 10);
        return new WorkerIsolationLaunch(request, new WorkerIsolationDeployment(digest, image ?? DockerFixture.Image, "65534:65534"));
    }
}
