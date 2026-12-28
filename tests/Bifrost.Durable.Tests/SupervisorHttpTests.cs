using System.Net;
using System.Text.Json;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed class SupervisorHttpTests
{
    [Test]
    public async Task PrivateRunnerUsesTheSameIdentityAndKeepsAuthorityOutOfTheWorkerPayload()
    {
        var launchId = Guid.NewGuid();
        string path = "/runner/launches/" + launchId.ToString("N");
        var worker = NewWorker(launchId);
        var address = worker.Address;
        var authority = new SupervisedClaim(address, Guid.NewGuid(), Guid.NewGuid());
        using var handler = new RunnerHandler();
        using var client = new HttpClient(handler) { BaseAddress = new Uri("https://runner.example.test/runner/") };
        var launcher = new HttpIsolatedWorkerLauncher(client, enforcesLaunchAuthority: true);

        var handed = new IsolatedWorkerLaunch(worker, "provider-job-7");
        var launched = await launcher.StartAsync(handed, authority, CancellationToken.None);
        await Assert.That(launched.State).IsEqualTo(IsolatedWorkerState.Running);
        var start = handler.Calls[0];
        await Assert.That(start.Method).IsEqualTo(HttpMethod.Put);
        await Assert.That(start.Path).IsEqualTo(path);
        using var command = JsonDocument.Parse(start.Body ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(command.RootElement.GetProperty("authority").GetProperty("leaseId").GetGuid()).IsEqualTo(authority.LeaseId);
        await Assert.That(command.RootElement.GetProperty("worker").TryGetProperty("leaseId", out _)).IsFalse();

        var scope = new RecoveryScope(address.Tenant, address.Scope);
        await launcher.LookupAsync(handed, CancellationToken.None);
        await launcher.StopAsync(handed, new IsolatedWorkerStop { Authority = authority, Scope = scope }, CancellationToken.None);
        await launcher.StopAsync(handed, new IsolatedWorkerStop { Scope = scope }, CancellationToken.None);
        await Assert.That(handler.Calls.Select(call => call.Path)).IsEquivalentTo([path, path, path + "/stop", path + "/retire"]);
    }

    [Test]
    public async Task OnlyAuthoritativeLookupNotFoundMeansTheLaunchIsMissing()
    {
        using var handler = new RunnerHandler { Response = HttpStatusCode.NotFound };
        using var client = new HttpClient(handler) { BaseAddress = new Uri("https://runner.example.test/") };
        var launcher = new HttpIsolatedWorkerLauncher(client, enforcesLaunchAuthority: true);
        var launch = new IsolatedWorkerLaunch(NewWorker(Guid.NewGuid()));
        var retire = new IsolatedWorkerStop { Scope = new RecoveryScope(launch.Request.Address.Tenant, launch.Request.Address.Scope) };

        await Assert.That((await launcher.LookupAsync(launch, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Missing);
        await Assert.That((await launcher.StopAsync(launch, retire, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Unknown);

        handler.Response = HttpStatusCode.OK;
        handler.Observation = "{}";
        await Assert.ThrowsAsync<WorkerLaunchUncertainException>(async () =>
            await launcher.LookupAsync(launch, CancellationToken.None));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ARunnerReplyOverTheClientLimitLeavesTheLaunchUncertain(bool chunked)
    {
        using var handler = new RunnerHandler { Observation = """{"state":"Running"}""" + new string(' ', 4096), Chunked = chunked };
        using var client = new HttpClient(handler, disposeHandler: false)
        {
            BaseAddress = new Uri("https://runner.example.test/"),
            MaxResponseContentBufferSize = 1024,
        };
        var launcher = new HttpIsolatedWorkerLauncher(client, enforcesLaunchAuthority: true);
        var launch = new IsolatedWorkerLaunch(NewWorker(Guid.NewGuid()));

        var uncertain = await Assert.ThrowsAsync<WorkerLaunchUncertainException>(async () =>
            await launcher.LookupAsync(launch, CancellationToken.None));
        await Assert.That(uncertain?.InnerException).IsTypeOf<HttpRequestException>();

        using var roomy = new HttpClient(handler, disposeHandler: false) { BaseAddress = new Uri("https://runner.example.test/") };
        var observed = await new HttpIsolatedWorkerLauncher(roomy, enforcesLaunchAuthority: true).LookupAsync(launch, CancellationToken.None);
        await Assert.That(observed.State).IsEqualTo(IsolatedWorkerState.Running);
    }

    private static IsolatedWorkerRequest NewWorker(Guid launchId)
    {
        const string digest = "25fd98b1d2ec33aa4b9d96d38a614e6b5a2b3eaebbaed3d625a3dc4a92ed3ce8";
        return new IsolatedWorkerRequest(launchId, new DispatchAddress("tenant", "scope", 1, Guid.NewGuid()), Guid.NewGuid(), digest,
            new ActivatedJobExecutable(new("trusted-worker", 1), "worker", digest, digest, digest, digest), "input", "result",
            JsonSerializer.SerializeToElement(2), DateTimeOffset.UtcNow.AddMinutes(1), 1);
    }

    private sealed class RunnerHandler : HttpMessageHandler
    {
        public HttpStatusCode Response { get; set; } = HttpStatusCode.OK;

        public string Observation { get; set; } = """{"state":"Running"}""";

        public bool Chunked { get; set; }

        public List<(HttpMethod Method, string Path, string? Body)> Calls { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string? body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            this.Calls.Add((request.Method, (request.RequestUri ?? throw new InvalidOperationException("Expected non-null value.")).AbsolutePath, body));
            var content = new StringContent(this.Observation);
            if (this.Chunked)
            {
                content.Headers.ContentLength = null;
            }

            return new HttpResponseMessage(this.Response) { Content = content };
        }
    }
}
