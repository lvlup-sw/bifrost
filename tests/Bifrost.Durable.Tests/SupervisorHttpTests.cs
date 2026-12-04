using System.Net;
using System.Text.Json;

using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution.Continuation;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed class SupervisorHttpTests
{
    [Test]
    public async Task PrivateRunnerUsesTheSameIdentityAndKeepsAuthorityOutOfTheWorkerPayload()
    {
        const string digest = "25fd98b1d2ec33aa4b9d96d38a614e6b5a2b3eaebbaed3d625a3dc4a92ed3ce8";
        var launchId = Guid.NewGuid();
        string path = "/runner/launches/" + launchId.ToString("N");
        var address = new DispatchAddress("tenant", "scope", 1, Guid.NewGuid());
        var worker = new IsolatedWorkerRequest(launchId, address, Guid.NewGuid(), digest,
            new ActivatedJobExecutable(new("trusted-worker", 1), "worker", digest, digest, digest, digest), "input", "result",
            JsonSerializer.SerializeToElement(2), DateTimeOffset.UtcNow.AddMinutes(1), 1);
        var authority = new SupervisedClaim(address, Guid.NewGuid(), Guid.NewGuid());
        using var handler = new RunnerHandler();
        using var client = new HttpClient(handler) { BaseAddress = new Uri("https://runner.example.test/runner/") };
        var launcher = new HttpIsolatedWorkerLauncher(client, enforcesLaunchAuthority: true);

        var launched = await launcher.StartAsync(worker, authority, CancellationToken.None);
        await Assert.That(launched.State).IsEqualTo(IsolatedWorkerState.Running);
        var start = handler.Calls[0];
        await Assert.That(start.Method).IsEqualTo(HttpMethod.Put);
        await Assert.That(start.Path).IsEqualTo(path);
        using var command = JsonDocument.Parse(start.Body!);
        await Assert.That(command.RootElement.GetProperty("authority").GetProperty("leaseId").GetGuid()).IsEqualTo(authority.LeaseId);
        await Assert.That(command.RootElement.GetProperty("worker").TryGetProperty("leaseId", out _)).IsFalse();

        await launcher.LookupAsync(launchId, CancellationToken.None);
        await launcher.StopAsync(launchId, authority, CancellationToken.None);
        await launcher.StopRetiredAsync(launchId, CancellationToken.None);
        await Assert.That(handler.Calls.Select(call => call.Path)).IsEquivalentTo([path, path, path + "/stop", path + "/retire"]);
    }

    [Test]
    public async Task OnlyAuthoritativeLookupNotFoundMeansTheLaunchIsMissing()
    {
        using var handler = new RunnerHandler { Response = HttpStatusCode.NotFound };
        using var client = new HttpClient(handler) { BaseAddress = new Uri("https://runner.example.test/") };
        var launcher = new HttpIsolatedWorkerLauncher(client, enforcesLaunchAuthority: true);
        var launch = Guid.NewGuid();

        await Assert.That((await launcher.LookupAsync(launch, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Missing);
        await Assert.That((await launcher.StopRetiredAsync(launch, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Unknown);

        handler.Response = HttpStatusCode.OK;
        handler.Observation = "{}";
        await Assert.ThrowsAsync<WorkerLaunchUncertainException>(async () =>
            await launcher.LookupAsync(launch, CancellationToken.None));
    }

    private sealed class RunnerHandler : HttpMessageHandler
    {
        public HttpStatusCode Response { get; set; } = HttpStatusCode.OK;

        public string Observation { get; set; } = """{"state":"Running"}""";

        public List<(HttpMethod Method, string Path, string? Body)> Calls { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string? body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            this.Calls.Add((request.Method, request.RequestUri!.AbsolutePath, body));
            return new HttpResponseMessage(this.Response) { Content = new StringContent(this.Observation) };
        }
    }
}
