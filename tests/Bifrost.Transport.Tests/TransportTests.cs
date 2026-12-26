using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.AspNetCore;
using Bifrost.Services;
using Bifrost.Client;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Bifrost.Transport.Tests;

/// <summary>Exercises the installed endpoints and typed client over the HTTP protocol.</summary>
public sealed partial class TransportTests
{
    private const string JobsPath = "bifrost/v1/jobs";
    private const string LookupPath = "bifrost/v1/receipts/lookup";
    private const string OperationHeader = "Idempotency-Key";
    private const string InputSchema = "exports.input.v1";
    private static readonly DateTimeOffset Now = new(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
    private static readonly JobKeyV1 Job = new("order-export", "export", 2);

    /// <summary>Preserves one receipt for exact replay and expires requests without prior admission.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task ReplaysAtCapacityAndAfterDeadlineStillReturnTheOriginalReceipt()
    {
        var store = new ReceiptStore(Now, capacity: 1);
        await using var app = await StartAsync(store);
        using var http = Http(app, "tenant-a");
        var client = new BifrostClient(http);
        var request = Create("tenant-a", "export:batch");
        await Assert.That(await client.FindReceiptAsync(request)).IsNull();

        var outcomes = await Task.WhenAll(client.SubmitAsync(request), client.SubmitAsync(request));
        var first = outcomes[0];
        await Assert.That(outcomes[1]).IsEqualTo(first);
        await RequireStatusAsync(HttpStatusCode.TooManyRequests,
            () => client.SubmitAsync(Create("tenant-a", "export:full")));
        await Assert.That(store.Admitted).IsEqualTo(1);
        store.Clock = request.AdmissionDeadline;
        await Assert.That(await client.SubmitAsync(request)).IsEqualTo(first);
        await Assert.That(await client.FindReceiptAsync(request)).IsEqualTo(first);
        await Assert.That(store.Admitted).IsEqualTo(1);

        await RequireStatusAsync(HttpStatusCode.Gone, () => client.SubmitAsync(Create("tenant-a", "export:unseen")));
        await RequireStatusAsync(HttpStatusCode.Conflict, () => client.SubmitAsync(request with
        {
            Input = JsonSerializer.SerializeToElement(new ExportInput("new-batch", 2), TransportTestJsonContext.Default.ExportInput),
        }));
        await RequireStatusAsync(HttpStatusCode.Conflict, () => client.FindReceiptAsync(request with
        {
            AdmissionDeadline = request.AdmissionDeadline.AddHours(1),
        }));
        await RequireStatusAsync(HttpStatusCode.Conflict, () => client.SubmitAsync(request with
        {
            InvocationId = "other-visit",
        }));
        await RequireStatusAsync(HttpStatusCode.Conflict, () => client.SubmitAsync(request with
        {
            Generation = 2,
        }));
    }

    /// <summary>Preserves generic HTTP conflicts when an intermediary returns an unverifiable typed body.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task UnverifiedCollisionDoesNotTriggerAdmissionRecovery()
    {
        var job = Create("tenant-a", "export:conflict");
        var differentVisit = new DispatchConflictV2(2, "operationKeyCollision", job.Job, job.TenantId,
            "different-invocation", job.OperationKey, job.Generation);
        var bodies = new[]
        {
            WireJson.Serialize(differentVisit),
            Encoding.UTF8.GetBytes("""{"kind":"conflict"}"""),
            Encoding.UTF8.GetBytes(new string('x', 17 * 1024)),
        };
        foreach (var body in bodies)
        {
            using var handler = new ConflictResponseHandler(body);
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") };
            await RequireStatusAsync(HttpStatusCode.Conflict, () => new BifrostClient(http).SubmitAsync(job));
            await Assert.That(handler.Calls).IsEqualTo(1);
        }
    }

    [Test]
    public async Task StatusWithoutARegisteredReaderDoesNotSubmitOrLookUpReceipts()
    {
        var store = new ReceiptStore(Now);
        await using var app = await StartAsync(store);
        using var http = Http(app, "tenant-a");
        var request = Create("tenant-a", "export:status");
        var client = new BifrostClient(http);
        await Assert.That(await client.FindStatusAsync(request)).IsNull();
        await Assert.That(await client.FindStatusByWorkIdAsync(request.Job, Guid.NewGuid())).IsNull();
        await Assert.That(store.SubmitAttempts).IsEqualTo(0);
        await Assert.That(store.LookupAttempts).IsEqualTo(0);
    }

    [Test]
    public async Task StatusClientRefusesDifferentAdmissionAndInvalidOutcomeRevision()
    {
        var request = Create("tenant-a", "export:status");
        var receipt = new ReceiptV1(1, request.Job, request.TenantId, request.InvocationId, request.OperationKey,
            "work", request.Generation, Now, request.AdmissionDeadline);
        JobStatusV1[] incompatible =
        [
            new(1, receipt with { InvocationId = "foreign-visit" }, JobStateV1.Succeeded, 1),
            new(1, receipt, JobStateV1.Running, 1),
            new(1, receipt, JobStateV1.Succeeded, 0),
        ];
        foreach (var status in incompatible)
        {
            using var handler = new StatusResponseHandler(status);
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") };
            await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(http).FindStatusAsync(request));
        }
    }

    [Test]
    public async Task PoolSearchClientValidatesThePhysicalPoolAndNewestFirstVisibleReceipts()
    {
        var query = new JobPoolSearchV1(1, Job, "tenant-a", "native-export", Now.AddMinutes(-2), Now.AddMinutes(1), 2);
        var recent = new JobStatusV1(1, new ReceiptV1(1, Job, query.TenantId, "recent", "op-recent",
            Guid.NewGuid().ToString("N"), 1, Now, Now.AddMinutes(5)), JobStateV1.Pending, 0);
        var old = recent with
        {
            Receipt = recent.Receipt with
            {
                InvocationId = "old", OperationKey = "op-old", WorkId = Guid.NewGuid().ToString("N"), AcceptedAt = Now.AddMinutes(-1),
            },
        };
        var valid = new JobPoolSearchPageV1(1, query.PhysicalPool, [recent, old], "protected-token");
        using (var handler = new PoolSearchResponseHandler(valid))
        using (var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") })
        {
            var page = (await new BifrostClient(http).SearchPoolAsync(query))!;
            await Assert.That(page.Items.Select(item => item.Receipt.WorkId)).IsEquivalentTo(
                valid.Items.Select(item => item.Receipt.WorkId));
            await Assert.That(handler.Path).IsEqualTo("/bifrost/v1/jobs/search/pool");
            await Assert.That(handler.Method).IsEqualTo(HttpMethod.Post);
            await Assert.That(handler.Query).IsEqualTo(query);
        }

        JobPoolSearchPageV1[] incompatible =
        [
            valid with { PhysicalPool = "another-pool" },
            valid with { Items = [old, recent] },
            valid with { Items = [recent, recent] },
            valid with { Items = [recent, old with { Receipt = old.Receipt with { TenantId = "another-tenant" } }] },
        ];
        foreach (var page in incompatible)
        {
            using var handler = new PoolSearchResponseHandler(page);
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") };
            await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(http).SearchPoolAsync(query));
        }
    }

    [Test]
    public async Task WorkStatusClientUsesReadOnlyTransportAndRejectsAMismatchedReceipt()
    {
        var request = Create("tenant-a", "export:status");
        var work = Guid.NewGuid();
        var receipt = new ReceiptV1(1, request.Job, request.TenantId, request.InvocationId, request.OperationKey,
            work.ToString("N"), request.Generation, Now, request.AdmissionDeadline);
        JobStatusV1[] incompatible =
        [
            new(1, receipt with { WorkId = Guid.NewGuid().ToString("N") }, JobStateV1.Succeeded, 1),
            new(1, receipt with { Job = request.Job with { Version = request.Job.Version + 1 } }, JobStateV1.Succeeded, 1),
            new(1, receipt, JobStateV1.Running, 1),
        ];
        foreach (var status in incompatible)
        {
            using var handler = new StatusResponseHandler(status);
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") };
            await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(http).FindStatusByWorkIdAsync(request.Job, work));
            await Assert.That(handler.Method).IsEqualTo(HttpMethod.Get);
            await Assert.That(handler.HadContent).IsFalse();
        }
    }

    [Test]
    public async Task WorkHistoryClientRejectsOutOfOrderEntriesAndWrongScope()
    {
        var request = Create("tenant-a", "export:history");
        var work = Guid.NewGuid();
        var receipt = new ReceiptV1(1, request.Job, request.TenantId, request.InvocationId, request.OperationKey,
            work.ToString("N"), request.Generation, Now, request.AdmissionDeadline);
        var reviewed = new JobOutcomeHistoryEntryV1(1, OutcomeKindV1.ReviewRequired, Now);
        var approved = new JobOutcomeHistoryEntryV1(2, OutcomeKindV1.Succeeded, Now);
        JobOutcomeHistoryV1[] incompatible =
        [
            new(1, receipt, [approved, reviewed]),
            new(1, receipt, [reviewed, reviewed]),
            new(1, receipt, [reviewed, approved], NextAfter: 1),
            new(1, receipt with { WorkId = Guid.NewGuid().ToString("N") }, [approved]),
        ];
        foreach (var page in incompatible)
        {
            using var handler = new HistoryResponseHandler(page);
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://localhost/") };
            await Assert.ThrowsAsync<HttpRequestException>(() =>
                new BifrostClient(http).FindOutcomeHistoryByWorkIdAsync(request.Job, work, limit: 2));
            await Assert.That(handler.RequestUri?.Query).IsEqualTo("?after=0&limit=2");
            await Assert.That(handler.Method).IsEqualTo(HttpMethod.Get);
        }
    }

    /// <summary>Recovers a dropped committed response without another admission attempt.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task LostReplyRecoversThroughReadOnlyLookupUsingOriginalBytes()
    {
        var store = new ReceiptStore(Now);
        await using var app = await StartAsync(store);
        using var loss = new LostReceiptHandler(new SocketsHttpHandler());
        using var interrupted = Http(app, "tenant-a", loss);
        var client = new BifrostClient(interrupted);
        var request = Create("tenant-a", "export:loss");
        var recovered = await client.SubmitAsync(request);
        await Assert.That(store.SubmitAttempts).IsEqualTo(1);
        await Assert.That(store.LookupAttempts).IsEqualTo(1);
        await Assert.That(store.Admitted).IsEqualTo(1);
        await Assert.That(loss.SubmitBody!.SequenceEqual(loss.LookupBody!)).IsTrue();
        await Assert.That(recovered.InvocationId).IsEqualTo(request.InvocationId);
        await Assert.That(recovered.OperationKey).IsEqualTo(request.OperationKey);
        await Assert.That(recovered.AdmissionDeadline).IsEqualTo(request.AdmissionDeadline);
    }

    /// <summary>Keeps the original invocation when recovery cannot locate a receipt.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task NoReceiptAfterLostReplyRemainsExplicitlyUncertain()
    {
        var store = new ReceiptStore(Now);
        await using var app = await StartAsync(store);
        using var loss = new LostReceiptHandler(new SocketsHttpHandler(), hideReceipt: true);
        using var interrupted = Http(app, "tenant-a", loss);
        var client = new BifrostClient(interrupted);
        var initial = Create("tenant-a", "export:uncertain");
        var failure = await Assert.ThrowsAsync<BifrostSubmissionUncertainException>(() => client.SubmitAsync(initial));
        await Assert.That(failure!.OriginalRequest.OperationKey).IsEqualTo(initial.OperationKey);
        await Assert.That(failure.OriginalRequest.AdmissionDeadline).IsEqualTo(initial.AdmissionDeadline);
        await Assert.That(failure.OriginalRequest.Input.GetRawText()).IsEqualTo(initial.Input.GetRawText());
        await Assert.That(store.Admitted).IsEqualTo(1);

        using var http = Http(app, "tenant-a");
        var receipt = await new BifrostClient(http).FindReceiptAsync(failure.OriginalRequest);
        await Assert.That(receipt!.TenantId).IsEqualTo("tenant-a");
        await Assert.That(store.Admitted).IsEqualTo(1);
    }

    /// <summary>Enforces trusted scopes for the same operation key across callers and tenants.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task CrossTenantAndUnauthorizedJobOperationsCannotReachStorage()
    {
        var store = new ReceiptStore(Now);
        await using var app = await StartAsync(store);
        using var alice = Http(app, "tenant-a");
        using var bob = Http(app, "tenant-b");
        using var viewer = Http(app, "lookup-only");
        using var unauthenticated = Http(app, null);
        using var ambiguous = Http(app, "ambiguous");
        var original = Create("tenant-a", "export:same-key");
        var receipt = await new BifrostClient(alice).SubmitAsync(original);
        await RequireStatusAsync(HttpStatusCode.Forbidden, () => new BifrostClient(bob).FindReceiptAsync(original));
        await RequireStatusAsync(HttpStatusCode.Forbidden, () => new BifrostClient(bob).SubmitAsync(original));
        await RequireStatusAsync(HttpStatusCode.Unauthorized, () => new BifrostClient(unauthenticated).SubmitAsync(original));
        await RequireStatusAsync(HttpStatusCode.Forbidden, () => new BifrostClient(ambiguous).FindReceiptAsync(original));
        await RequireStatusAsync(HttpStatusCode.NotFound, () => new BifrostClient(viewer).SubmitAsync(original));
        await Assert.That(store.SubmitAttempts).IsEqualTo(1);
        await Assert.That(store.LookupAttempts).IsEqualTo(0);

        await Assert.That(await new BifrostClient(viewer).FindReceiptAsync(original)).IsNull();
        var own = original with { TenantId = "tenant-b" };
        await Assert.That(await new BifrostClient(bob).FindReceiptAsync(own)).IsNull();
        var independent = await new BifrostClient(bob).SubmitAsync(own);
        await Assert.That(independent.WorkId).IsNotEqualTo(receipt.WorkId);
        await Assert.That(independent.TenantId).IsEqualTo("tenant-b");
    }

    /// <summary>Rejects malformed wire, wrong job versions and invalid typed input before storage.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task RejectsMalformedRequestsAndInvalidPayloadsWithNoAdmission()
    {
        var store = new ReceiptStore(Now);
        await using var app = await StartAsync(store, maxBodyBytes: 2048);
        using var http = Http(app, "tenant-a");
        var original = Create("tenant-a", "export:malformed");
        var canonical = Encoding.UTF8.GetString(WireJson.Serialize(original));
        var inputs = new[]
        {
            (canonical.Replace("\"schemaVersion\":1", "\"schemaVersion\":2", StringComparison.Ordinal), original.OperationKey),
            (canonical.Replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"schemaVersion\":1", StringComparison.Ordinal), original.OperationKey),
            ("{\"extra\":1," + canonical[1..], original.OperationKey),
            (canonical, "different-key"),
            (canonical, null),
        };
        foreach (var (body, key) in inputs)
        {
            using var response = await PostAsync(http, JobsPath, body, key);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        var client = new BifrostClient(http);
        await RequireStatusAsync(HttpStatusCode.NotFound, () => client.SubmitAsync(original with { Job = Job with { Version = 3 } }));
        await RequireStatusAsync(HttpStatusCode.BadRequest, () => client.SubmitAsync(original with { InputSchema = "other.input.v1" }));
        await RequireStatusAsync(HttpStatusCode.BadRequest, () => client.SubmitAsync(original with
        {
            Input = JsonSerializer.Deserialize<JsonElement>("""{"batch":"x","count":"not-a-number"}"""),
        }));
        await RequireStatusAsync(HttpStatusCode.BadRequest, () => client.SubmitAsync(original with
        {
            Input = JsonSerializer.Deserialize<JsonElement>("""{"batch":"x","count":1,"unexpected":0}"""),
        }));
        await RequireStatusAsync(HttpStatusCode.BadRequest, () => client.SubmitAsync(original with
        {
            Input = JsonSerializer.Deserialize<JsonElement>("null"),
        }));
        using var tooLarge = await PostAsync(http, JobsPath, new string(' ', 2049), original.OperationKey);
        await Assert.That(tooLarge.StatusCode).IsEqualTo(HttpStatusCode.RequestEntityTooLarge);
        using var wrongMedia = await PostAsync(http, LookupPath, canonical, original.OperationKey, "text/plain");
        await Assert.That(wrongMedia.StatusCode).IsEqualTo(HttpStatusCode.UnsupportedMediaType);
        await Assert.That(store.SubmitAttempts).IsEqualTo(0);
        await Assert.That(store.LookupAttempts).IsEqualTo(0);
    }

    /// <summary>Checks that even a valid but mismatched HTTP receipt is rejected by the client.</summary>
    /// <returns>A task representing the test.</returns>
    [Test]
    public async Task ClientRejectsReceiptFromAnotherInvocation()
    {
        var request = Create("tenant-a", "export:wrong-receipt");
        using var transport = new WrongReceiptHandler(request);
        using var http = new HttpClient(transport) { BaseAddress = new Uri("http://example.invalid/") };
        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(http).FindReceiptAsync(request));
        await Assert.That(failure!.Message).Contains("different admission");
    }

    private static JobRequestV1 Create(string tenant, string operation) =>
        BifrostClient.CreateRequest(Job, tenant, "visit-a", operation, 1, InputSchema,
            new ExportInput("batch-a", 2), TransportTestJsonContext.Default.ExportInput, Now.AddSeconds(15));

    private static async Task RequireStatusAsync<T>(HttpStatusCode status, Func<Task<T>> operation)
    {
        var failure = await Assert.ThrowsAsync<HttpRequestException>(async () => _ = await operation());
        await Assert.That(failure!.StatusCode).IsEqualTo(status);
    }

    private static async Task<HttpResponseMessage> PostAsync(
        HttpClient client, string path, string body, string? key, string mediaType = "application/json")
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path)
        {
            Content = new StringContent(body, Encoding.UTF8, mediaType),
        };
        if (key is not null)
        {
            request.Headers.Add(OperationHeader, key);
        }

        return await client.SendAsync(request);
    }

    private static HttpClient Http(WebApplication app, string? token, HttpMessageHandler? transport = null)
    {
        var http = new HttpClient(transport ?? new SocketsHttpHandler(), disposeHandler: transport is null)
        {
            BaseAddress = new Uri(app.Urls.Single().TrimEnd('/') + "/"),
        };
        if (token is not null)
        {
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }

        return http;
    }

    private static async Task<WebApplication> StartAsync(ReceiptStore store, int maxBodyBytes = 1_048_576, IStandaloneJobStore? standalone = null)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));

        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, FixtureAuthentication>("fixture", _ => { });
        builder.Services.AddSingleton<IRemoteJobAdmission>(store);
        if (standalone is not null)
        {
            builder.Services.AddSingleton(standalone);
        }

        var service = Service.Create(Job.Service);
        var job = service.Job(Job.Job, (int)Job.Version, new Schema<ExportInput>(InputSchema), new Schema<string>("exports.output.v1"))
            .In(service.Pool("exports")).Handler("exports.run");
        var dispatcher = ServiceCompiler.Compile(service.Build()).Service!.Dispatcher;
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(dispatcher, job.Key, TransportTestJsonContext.Default.ExportInput,
                (principal, operation) => principal.ActorId == "producer" || operation == JobHttpOperation.Lookup,
                payload => !string.IsNullOrWhiteSpace(payload.Batch) && payload.Count > 0);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp(options => options.MaxBodyBytes = maxBodyBytes);
        try
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private sealed class FixtureAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var label = this.Request.Headers.Authorization.ToString();
            if (label is not ("Bearer tenant-a" or "Bearer tenant-b" or "Bearer lookup-only" or "Bearer ambiguous"))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var claims = new List<Claim>
            {
                new(JobHttpClaimsResolver.TenantClaim, label == "Bearer tenant-b" ? "tenant-b" : "tenant-a"),
                new(ClaimTypes.NameIdentifier, label == "Bearer lookup-only" ? "viewer" : "producer"),
            };
            if (label == "Bearer ambiguous")
            {
                claims.Add(new Claim(JobHttpClaimsResolver.TenantClaim, "tenant-b"));
            }

            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, this.Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, this.Scheme.Name)));
        }
    }

    private sealed class ReceiptStore(DateTimeOffset now, int capacity = int.MaxValue) : IRemoteJobAdmission
    {
        private readonly Lock gate = new();
        private readonly Dictionary<(string Tenant, string Actor, string Service, string Operation), (JobRequestV1 Request, ReceiptV1 Receipt)>
            rows = [];

        internal DateTimeOffset Clock { get; set; } = now;

        internal int Admitted { get; private set; }

        internal int SubmitAttempts { get; private set; }

        internal int LookupAttempts { get; private set; }

        public ValueTask<RemoteJobAdmission> SubmitAsync(
            RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken)
        {
            lock (this.gate)
            {
                this.SubmitAttempts++;
                if (this.Lookup(principal, request) is { } prior)
                {
                    return ValueTask.FromResult(prior);
                }

                if (this.Clock >= request.AdmissionDeadline)
                {
                    return ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.DeadlineElapsed));
                }

                if (this.rows.Count >= capacity)
                {
                    return ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.Full));
                }

                var receipt = new ReceiptV1(1, request.Job, principal.TenantId, request.InvocationId,
                    request.OperationKey, Guid.NewGuid().ToString("N"), request.Generation, this.Clock, request.AdmissionDeadline);
                this.rows.Add(Key(principal, request), (request, receipt));
                this.Admitted++;
                return ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.Admitted, receipt));
            }
        }

        public ValueTask<RemoteJobAdmission> FindReceiptAsync(
            RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken)
        {
            lock (this.gate)
            {
                this.LookupAttempts++;
                return ValueTask.FromResult(this.Lookup(principal, request)
                    ?? new RemoteJobAdmission(RemoteJobAdmissionDisposition.NotFound));
            }
        }

        private static (string Tenant, string Actor, string Service, string Operation) Key(RemoteJobPrincipal caller, JobRequestV1 request) =>
            (caller.TenantId, caller.ActorId, request.Job.Service, request.OperationKey);

        private RemoteJobAdmission? Lookup(RemoteJobPrincipal principal, JobRequestV1 request)
        {
            if (!this.rows.TryGetValue(Key(principal, request), out var prior))
            {
                return null;
            }

            return prior.Request.Job == request.Job
                && prior.Request.InvocationId == request.InvocationId
                && prior.Request.Generation == request.Generation
                && prior.Request.AdmissionDeadline == request.AdmissionDeadline
                && prior.Request.InputSchema == request.InputSchema
                && prior.Request.Input.GetRawText() == request.Input.GetRawText()
                ? new RemoteJobAdmission(RemoteJobAdmissionDisposition.Existing, prior.Receipt)
                : new RemoteJobAdmission(RemoteJobAdmissionDisposition.Conflict);
        }
    }

    private sealed class LostReceiptHandler(HttpMessageHandler inner, bool hideReceipt = false) : DelegatingHandler(inner)
    {
        internal byte[]? SubmitBody { get; private set; }

        internal byte[]? LookupBody { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri!.AbsolutePath.EndsWith("/jobs", StringComparison.Ordinal))
            {
                this.SubmitBody = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
                using var committed = await base.SendAsync(request, cancellationToken);
                if (committed.StatusCode != HttpStatusCode.Accepted)
                {
                    throw new InvalidOperationException("Expected a committed submission before dropping the response.");
                }

                throw new HttpRequestException("Simulated response loss after committed submission.");
            }

            this.LookupBody = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
            return hideReceipt ? new HttpResponseMessage(HttpStatusCode.NotFound)
                : await base.SendAsync(request, cancellationToken);
        }
    }

    private sealed class ConflictResponseHandler(byte[] body) : HttpMessageHandler
    {
        internal int Calls { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
        {
            this.Calls++;
            var response = new HttpResponseMessage(HttpStatusCode.Conflict) { Content = new ByteArrayContent(body) };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return Task.FromResult(response);
        }
    }

    private sealed class PoolSearchResponseHandler(JobPoolSearchPageV1 page) : HttpMessageHandler
    {
        internal string? Path { get; private set; }

        internal HttpMethod? Method { get; private set; }

        internal JobPoolSearchV1? Query { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            this.Path = request.RequestUri?.AbsolutePath;
            this.Method = request.Method;
            this.Query = WireJson.Deserialize<JobPoolSearchV1>(
                await request.Content!.ReadAsByteArrayAsync(cancellationToken));
            var content = new ByteArrayContent(WireJson.Serialize(page));
            content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = content };
        }
    }

    private sealed class StatusResponseHandler(JobStatusV1 status) : HttpMessageHandler
    {
        public HttpMethod? Method { get; private set; }

        public bool HadContent { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
        {
            this.Method = message.Method;
            this.HadContent = message.Content is not null;
            var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(WireJson.Serialize(status)) };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return Task.FromResult(response);
        }
    }

    private sealed class HistoryResponseHandler(JobOutcomeHistoryV1 page) : HttpMessageHandler
    {
        public Uri? RequestUri { get; private set; }

        public HttpMethod? Method { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
        {
            this.RequestUri = message.RequestUri;
            this.Method = message.Method;
            var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(WireJson.Serialize(page)) };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return Task.FromResult(response);
        }
    }

    private sealed class WrongReceiptHandler(JobRequestV1 request) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
        {
            var wrong = new ReceiptV1(1, request.Job, request.TenantId, "foreign-visit",
                request.OperationKey, "different-work", request.Generation, Now, request.AdmissionDeadline);
            var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(WireJson.Serialize(wrong)) };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return Task.FromResult(response);
        }
    }
}

[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
internal sealed record ExportInput([property: JsonRequired] string Batch, [property: JsonRequired] int Count);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ExportInput))]
internal sealed partial class TransportTestJsonContext : JsonSerializerContext;
