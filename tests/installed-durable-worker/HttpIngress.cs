using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Encodings.Web;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

internal static class HttpIngress
{
    // Receipt lookup below starts with only the authenticated tenant and original delivery.
    public static async Task<ReceiptV1> CommitAndLoseResponseAsync(IServiceProvider services, DispatcherManifest role, VersionedKey key,
        JobHandle<int, int> job, RemoteJobPrincipal principal, ReceiptV1 first, IJobClient direct, CancellationToken ct)
    {
        await using var app = await OpenAsync(services, role, key, principal, ct);
        using var http = Connect(app, new HttpClientHandler(), "fixture");
        var transport = new BifrostClient(http);
        var advertised = await transport.GetCapabilitiesAsync(job.Key, ct);
        Require(advertised is { Durable: true, Management: false, ExternalWait: false, DependencyLimits: false } && advertised == await services.GetRequiredService<IJobCapabilities>().GetCapabilitiesAsync(job.Key, ct),
            "A status-only host must advertise the same read-only capabilities over HTTP and DI");
        var client = new JobClient(transport, WorkerJson.Default.Options);
        Require(await client.RecoverAsync(job, "one", ct) == new JobStartResult<int>.Accepted(job.Ticket(first), first, true), "HTTP recovers DI receipt");
        var missingKey = JsonNode.Parse(WireJson.Serialize(new JobStartV1(1, job.Key, "missing-key", job.InputSchema,
            JsonSerializer.SerializeToElement(6))))!.AsObject();
        Require(missingKey.Remove("deliveryKey"), "remove the authenticated request's delivery key");
        using var malformed = new StringContent(missingKey.ToJsonString(), Encoding.UTF8, "application/json");
        using var invalidResponse = await http.PostAsync("/bifrost/v1/jobs/start", malformed, ct);
        using var rejection = JsonDocument.Parse(await invalidResponse.Content.ReadAsByteArrayAsync(ct));
        Require(invalidResponse.StatusCode == HttpStatusCode.BadRequest && rejection.RootElement.GetProperty("code").GetString() == "invalid_request",
            "missing key returns the stable invalid_request error before admission");
        using var anonymous = new HttpClient { BaseAddress = http.BaseAddress };
        var receiptKey = WireJson.Serialize(new JobStartKeyV1(1, job.Key, "one"));
        using var lookup = new ByteArrayContent(receiptKey);
        lookup.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var unauthenticated = await anonymous.PostAsync("/bifrost/v1/jobs/start/receipt", lookup, ct);
        Require(unauthenticated.StatusCode == HttpStatusCode.Unauthorized, "receipt lookup requires authentication");
        using var viewer = Connect(app, new HttpClientHandler(), "viewer");
        Require(await new BifrostClient(viewer).Jobs(WorkerJson.Default.Options).RecoverAsync(job, "one", ct)
            is JobStartResult<int>.Rejected { Reason: JobStartFailure.Forbidden }, "current actor grant protects replay");
        var invalid = new JobStartResult<int>.Rejected(JobStartFailure.InvalidRequest);
        Require(await client.StartJobAsync(job, -1, "invalid", ct) == invalid && await direct.StartJobAsync(job, -1, "invalid", ct) == invalid,
            "HTTP and DI validate the same input");

        var loss = new LoseAcceptedResponse();
        using var broken = Connect(app, loss, "fixture");
        try
        {
            await new JobClient(new BifrostClient(broken), WorkerJson.Default.Options).StartJobAsync(job, 6, "two", ct);
            throw new InvalidOperationException("Expected a dropped HTTP response.");
        }
        catch (IOException ex) when (ex.Message == LoseAcceptedResponse.Marker)
        {
        }

        var replay = (JobStartResult<int>.Accepted)await client.RecoverAsync(job, "two", ct);
        Require(loss.StatusLocation is not null, "newly accepted work has a status location");
        using var located = await http.GetAsync(loss.StatusLocation, ct);
        located.EnsureSuccessStatusCode();
        var locatedStatus = WireJson.Deserialize<JobStatusV1>(await located.Content.ReadAsByteArrayAsync(ct));
        Require(locatedStatus.Receipt == replay.Receipt, "Location resolves to the exact committed work receipt");
        Require(await client.StartJobAsync(job, 8, "saturated", ct) is JobStartResult<int>.Rejected { Reason: JobStartFailure.Full } &&
            await client.RecoverAsync(job, "saturated", ct) is JobStartResult<int>.Rejected { Reason: JobStartFailure.NotFound },
            "saturated HTTP admission leaves no receipt");
        Require(await client.RecoverAsync(job, "invalid", ct) is JobStartResult<int>.Rejected { Reason: JobStartFailure.NotFound },
            "invalid input leaves no receipt");
        Require(replay.Replayed && replay.Receipt.OperationKey == "two" && replay == await direct.RecoverAsync(job, "two", ct), "lost response recovery");
        Require(await client.StartJobAsync(job, 6, "two", ct) == replay && await direct.StartJobAsync(job, 6, "two", ct) == replay, "full-capacity replay");
        Require(await client.StartJobAsync(job, 8, "two", ct) is JobStartResult<int>.Rejected { Reason: JobStartFailure.Conflict }, "HTTP payload conflict");
        using var foreign = Connect(app, new HttpClientHandler(), "other");
        var hidden = await new JobClient(new BifrostClient(foreign), WorkerJson.Default.Options).RecoverAsync(job, "two", ct);
        Require(hidden is JobStartResult<int>.Rejected { Reason: JobStartFailure.NotFound }, "HTTP tenant visibility");
        return replay.Receipt;
    }

    public static async Task CheckRestartAsync(IServiceProvider services, DispatcherManifest role, VersionedKey key,
        JobHandle<int, int> job, RemoteJobPrincipal principal, ReceiptV1 receipt, CancellationToken ct)
    {
        await using var app = await OpenAsync(services, role, key, principal, ct);
        using var http = Connect(app, new HttpClientHandler(), "fixture");
        var client = new JobClient(new BifrostClient(http), WorkerJson.Default.Options);
        var work = Guid.Parse(receipt.WorkId);
        var inspection = new BifrostClient(http).Inspection;
        var first = await inspection.FindWorkHistoryAsync(receipt.TenantId, job.Key, work, limit: 1, cancellationToken: ct);
        Require(first is { RecordedFromAdmission: true, NextAfter: 1 } && first.Receipt == receipt &&
            first.Entries.Single() is { Revision: 1, Kind: "admitted", Attempts: 0, FailureCount: 0 }, "work history admission after restart");
        var rest = (await inspection.FindWorkHistoryAsync(receipt.TenantId, job.Key, work, after: 1, cancellationToken: ct))!;
        Require(rest.Entries.Select(e => e.Revision).SequenceEqual(Enumerable.Range(2, rest.Entries.Length).Select(i => (long)i)) &&
            rest.Entries.Any(e => e.Kind == "lease-granted" && e.Attempts > 0) &&
            rest.Entries.Any(e => e.Kind == "running") && rest.Entries[^1].State == "succeeded", "single durable work revision");
        using var other = Connect(app, new HttpClientHandler(), "other");
        Require(await new BifrostClient(other).Inspection.FindWorkHistoryAsync("foreign", job.Key, work, cancellationToken: ct) is null,
            "foreign work timeline");
        var history = await new BifrostClient(http).FindDependencyHistoryAsync(receipt.TenantId, job.Key, work, cancellationToken: ct);
        Require(history is { PermitHeld: false } && history.Receipt == receipt &&
            history.Entries.LastOrDefault()?.State == JobWorkerLaunchStateV1.Closed, "HTTP authenticated dependency history retained the producer receipt and closure");
        Require(await client.RecoverAsync(job, "two", ct) == new JobStartResult<int>.Accepted(job.Ticket(receipt), receipt, true) &&
            (await client.GetStatusAsync(job.Ticket(receipt), ct))?.Receipt == receipt && (await client.GetResultAsync(job.Ticket(receipt), ct))?.Value == 12,
            "HTTP recovery, status and typed result after restart");
    }

    private static async Task<WebApplication> OpenAsync(IServiceProvider services, DispatcherManifest role, VersionedKey key,
        RemoteJobPrincipal principal, CancellationToken ct)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0));
        builder.Services.AddSingleton(principal);
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, Authentication>("fixture", _ => { });
        builder.Services.AddSingleton(services.GetRequiredService<IRemoteJobDependencyHistory>());
        builder.Services.AddSingleton(services.GetRequiredService<IRemoteJobWorkHistory>());
        builder.Services.AddSingleton(services.GetRequiredService<IStandaloneJobStore>());
        builder.Services.AddSingleton(services.GetRequiredService<IStandaloneJobCapabilities>());
        builder.Services.AddBifrostJobHttp().AddBifrostHttpJob(role, key, WorkerJson.Default.Int32,
            (caller, _) => caller.ActorId == "producer", input => input >= 0);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        await app.StartAsync(ct);
        return app;
    }

    private static HttpClient Connect(WebApplication app, HttpMessageHandler handler, string token)
    {
        var http = new HttpClient(handler) { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return http;
    }

    private static void Require(bool condition, string operation)
    {
        if (!condition) throw new InvalidOperationException(operation);
    }

    private sealed class LoseAcceptedResponse() : DelegatingHandler(new HttpClientHandler())
    {
        internal Uri? StatusLocation { get; private set; }
        internal const string Marker = "The committed first response was lost.";
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            using var response = await base.SendAsync(request, cancellationToken);
            Require(response.StatusCode == HttpStatusCode.Accepted, $"Expected 202 before dropping response, got {response.StatusCode}.");
            StatusLocation = response.Headers.Location;
            throw new IOException(Marker);
        }
    }

    private sealed class Authentication(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory log, UrlEncoder encoder,
        RemoteJobPrincipal identity) : AuthenticationHandler<AuthenticationSchemeOptions>(options, log, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var tenant = Request.Headers.Authorization.ToString() switch { "Bearer fixture" or "Bearer viewer" => identity.TenantId, "Bearer other" => identity.TenantId + "-foreign", _ => null };
            if (tenant is null) return Task.FromResult(AuthenticateResult.NoResult());
            var claims = new[] { new Claim(JobHttpClaimsResolver.TenantClaim, tenant), new Claim(ClaimTypes.NameIdentifier, Request.Headers.Authorization.ToString() == "Bearer viewer" ? "viewer" : identity.ActorId) };
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(new ClaimsIdentity(claims, Scheme.Name)), Scheme.Name)));
        }
    }
}
