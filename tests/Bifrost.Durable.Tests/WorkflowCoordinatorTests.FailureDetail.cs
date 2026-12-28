using Microsoft.Extensions.DependencyInjection;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "197")]
    public async Task OriginalActionFailureSurvives()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var schema = "p" + Guid.NewGuid().ToString("N");
        var limits = NewSupervisorLimits();
        Task<Fixture> OpenAsync() => Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner, supervisedLimits: limits);
        try
        {
            Guid id;
            await using (var host = await OpenAsync())
            {
                runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
                var claim = await StartSupervisedAsync(host);
                id = (await host.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
                runner.FailWith(id, RunCustomAction(id), true);
                await Assert.That((await host.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            }

            await using var reopened = await OpenAsync();
            var detail = await ReadFailureDetailAsync(reopened, id);
            await Assert.That(detail.Causes.Select(c => c.Type).ToArray()).IsEquivalentTo(["InvalidOperationException", "IOException"]);
            await Assert.That(detail.Causes[0].Type).IsEqualTo("InvalidOperationException");
            await Assert.That(detail.Secondary.Single().Type).IsEqualTo("TimeoutException");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    [Property("Consumer", "199")]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task FailureCodeCrossesBoundaries()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(new FailureCodePolicy(["bad/code"])));
        var limits = NewSupervisorLimits() with { SpendLimit = 30 };
        await using var host = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            configureProducer: services => services.AddSingleton(new FailureCodePolicy(["UPSTREAM_TIMEOUT"])),
            service: Compile(supervisedRetry: true, retryDelay: TimeSpan.FromMilliseconds(100)));
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(host);
        var id = (await host.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        var before = await host.ReadSupervisorLaunchAsync(id);
        await Assert.That((before.Deserialize<WorkflowSupervisorLaunch>() ?? throw new InvalidOperationException("Expected non-null value.")).Failure).IsNull();
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(WorkerFailure.Capture(id, new IOException(), "bad/code")));
        var failure = RunCustomAction(id);
        await Assert.That(WorkerFailure.Validate(failure with { Code = "bad/code" }, id)).IsNull();
        runner.FailWith(id, failure, false);
        await Assert.That((await host.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var detail = await ReadFailureDetailAsync(host, id);
        await Assert.That(detail.Code).IsEqualTo("UPSTREAM_TIMEOUT");
        await Assert.That(detail.Attempt).IsEqualTo(1);
        await Assert.That(Guid.Parse(detail.WorkId)).IsEqualTo(claim.WorkId);
        await Assert.That((await host.ReadSupervisorLaunchAsync(id)).GetProperty("Failure").GetProperty("Code").GetString())
            .IsEqualTo(detail.Code);
        await Task.Delay(200);
        var retry = (await host.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((runner.RequestFor(retry).PreviousFailure ?? throw new InvalidOperationException("Expected non-null value.")).Code).IsEqualTo(detail.Code);
        runner.FailWith(retry, RunCustomAction(retry) with { Code = "UNKNOWN_CODE" }, true);
        await host.Supervisor.AdvanceAsync(claim);
        var denied = (await host.ReadSupervisorLaunchAsync(retry)).Deserialize<WorkflowSupervisorLaunch>() ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(denied.Failure).IsNotNull();
        await Assert.That(denied.Failure!.Code).IsNull();
        await Assert.That((await ReadFailureDetailAsync(host, retry)).Code).IsNull();
    }

    [Test]
    [Property("Consumer", "201")]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task RetryReceivesPriorFailure()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        var limits = NewSupervisorLimits() with { CpuSlots = 4, ProviderPermits = 4, SpendLimit = 30 };
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var host = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            service: Compile(supervisedRetry: true, retryDelay: TimeSpan.FromMilliseconds(100)),
            allocationLimits: new() { Pool = 4, PerTenant = 4 });
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(host, token: token);
        var id = (await host.Supervisor.AdvanceAsync(claim, token)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(runner.RequestFor(id).PreviousFailure).IsNull();
        runner.FailWith(id, RunCustomAction(id), false);
        await host.Supervisor.AdvanceAsync(claim, token);
        await host.ExpireLeaseAsync(claim);
        var peer = host.NewSupervisor(runner, limits);
        runner.VerifyAuthority = peer.VerifyLaunchAuthorityAsync;
        await Task.Delay(200, token);
        var lease = (await peer.ClaimAsync(claim.Address, claim.WorkId, token)) ?? throw new InvalidOperationException("Expected non-null value.");
        var retry = TestValue.Required((await peer.AdvanceAsync(lease, token)).LaunchId);
        await Assert.That(retry).IsNotEqualTo(id);
        var previousFailure = TestValue.Required(runner.RequestFor(retry).PreviousFailure);
        await Assert.That(previousFailure.LaunchId).IsEqualTo(id);
        await Assert.That(previousFailure.Code).IsEqualTo("UPSTREAM_TIMEOUT");
        foreach (var tenant in new[] { claim.Address.Tenant, "other" })
        {
            var sibling = await StartSupervisedAsync(host, tenant, token);
            var other = TestValue.Required((await peer.AdvanceAsync(sibling, token)).LaunchId);
            await Assert.That(runner.RequestFor(other).PreviousFailure).IsNull();
        }
    }

    [Test]
    [Property("Consumer", "236")]
    public async Task TerminalCauseAndStackSurvive()
    {
        const string variable = "BIFROST_TEST_FAILURE_LAUNCH";
        if (Environment.GetEnvironmentVariable(variable) is { } child)
        {
            var launchId = Guid.Parse(child);
            await using var output = new StreamWriter(Console.OpenStandardOutput());
            await output.WriteLineAsync($"\nDIAGNOSTIC={launchId:D}:" + JsonSerializer.Serialize(RunCustomAction(launchId)));
            return;
        }

        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var host = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(host);
        var id = (await host.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            ArgumentList =
            {
                typeof(WorkflowCoordinatorTests).Assembly.Location, "--treenode-filter",
                "/*/*/WorkflowCoordinatorTests/" + nameof(TerminalCauseAndStackSurvive), "--output", "Detailed",
            },
            Environment = { [variable] = id.ToString("D") },
        };
        using var childProcess = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var text = await childProcess.StandardOutput.ReadToEndAsync(timeout.Token);
        await childProcess.WaitForExitAsync(timeout.Token);
        await Assert.That(childProcess.ExitCode).IsZero();
        var prefix = $"DIAGNOSTIC={id:D}:";
        var line = text.Split('\n').Single(x => x.StartsWith(prefix, StringComparison.Ordinal));
        runner.FailWith(id, JsonSerializer.Deserialize<WorkerFailure>(line[prefix.Length..]) ?? throw new InvalidOperationException("Expected non-null value."), true);
        await host.Supervisor.AdvanceAsync(claim);
        var detail = await ReadFailureDetailAsync(host, id);
        await Assert.That(detail.Truncated).IsTrue();
        await Assert.That(detail.Causes[1].Type).IsEqualTo("IOException");
        await Assert.That(detail.Causes[1].Frames.Any(x => x.Contains("ThrowNested", StringComparison.Ordinal))).IsTrue();
        await Assert.That(JsonSerializer.Serialize(detail).Contains("secret-marker", StringComparison.Ordinal)).IsFalse();
    }

    private static WorkerFailure RunCustomAction(Guid id)
    {
        try
        {
            try
            {
                ThrowNested(12);
            }
            catch (IOException inner)
            {
                throw new InvalidOperationException("secret-marker", inner);
            }
        }
        catch (Exception error)
        {
            try
            {
                throw new TimeoutException("secret-marker-cleanup");
            }
            catch (TimeoutException cleanup)
            {
                return WorkerFailure.Capture(id, error, "UPSTREAM_TIMEOUT", cleanup);
            }
        }

        throw new InvalidOperationException("Expected custom action failure.");

        static void ThrowNested(int depth)
        {
            if (depth == 0) throw new IOException("secret-marker-inner");
            ThrowNested(depth - 1);
        }
    }

    private static async Task<FailureDetailV1> ReadFailureDetailAsync(Fixture fixture, Guid id)
    {
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        var query = new FailureQueryV1 { LaunchId = id.ToString("D") };
        await using var host = await OperationsHostAsync(store, "tenant-test");
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var denied = await Assert.ThrowsAsync<HttpRequestException>(() => client.ReadFailureAsync(query));
        await Assert.That(denied!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        http.DefaultRequestHeaders.Add("test-diagnostics", "1");
        await using var other = await OperationsHostAsync(store, "foreign");
        using var outside = new HttpClient { BaseAddress = new Uri(other.Urls.Single()) };
        outside.DefaultRequestHeaders.Add("test-diagnostics", "1");
        var foreign = await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(outside).ReadFailureAsync(query));
        await Assert.That(foreign!.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        return await client.ReadFailureAsync(query);
    }

    private sealed partial class SupervisorRunner
    {
        internal void FailWith(Guid id, WorkerFailure failure, bool final) =>
            this.Observe(id, new IsolatedWorkerObservation(IsolatedWorkerState.Failed) { Failure = failure, IsFinalFailure = final });
    }
}
