// =============================================================================
// <copyright file="NdjsonStreamingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.AspNetCore;
using Bifrost.Builders;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Testing;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Bifrost.Transport.Tests;

public sealed partial class NdjsonStreamingTests
{
    private static readonly DateTimeOffset BaseInstant = new(2028, 5, 1, 12, 0, 0, TimeSpan.Zero);

    [Test]
    public async Task PoolAndScopeSearch_NegotiatesNdjsonForEmptySingleAndMultiItemWhilePreservingJson()
    {
        var definition = Service.Create("ndjson-proof");
        var schema = new Schema<NdjsonPayload>("ndjson.payload");
        var job = definition.Job("process", 1, schema, schema).In(definition.Pool("shared")).Handler("ndjson.copy");
        var compiled = ServiceCompiler.Compile(definition.Build()).Service!;
        var typed = TypedJob<NdjsonPayload, NdjsonPayload>.From(job);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typed, "ndjson.copy", (_, value, _) => ValueTask.FromResult(value)).Build();

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture")
            .AddScheme<AuthenticationSchemeOptions, NdjsonFixtureAuthentication>("fixture", _ => { });
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new(20, 10, 1, TimeSpan.Zero) { TerminalHistoryCapacity = 8 },
        });
        builder.Services.AddSingleton<ILocalWorkManagementAccess, AllowAllLocalAccess>();
        builder.Services.AddBifrostJobHttp()
            .AddBifrostHttpJob(compiled.Dispatcher, job.Key, NdjsonTestJsonContext.Default.NdjsonPayload, (_, _) => true)
            .AddBifrostLocalWorkManagement<AllowAllLocalAccess>()
            .UseBifrostPoolWorkSearch()
            .UseBifrostScopedWorkSearch();

        await using var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        await app.StartAsync();

        var local = app.Services.GetRequiredService<LocalDispatcher>();
        local.SetPoolConcurrencyTarget("shared", 0);

        using var http = CreateHttpClient(app, "tenant-a");
        var client = new BifrostClient(http);
        var jobKey = new JobKeyV1("ndjson-proof", "process", 1);
        var now = DateTimeOffset.UtcNow;
        var from = now.AddMinutes(-5);
        var before = now.AddMinutes(5);
        var poolQuery = new JobPoolSearchV1(1, jobKey, "tenant-a", "shared", from, before, 10);
        var scopeQuery = new JobScopeSearchV1(1, jobKey, "tenant-a", "scope-a", 7, from, before, 10);

        // 1. Empty stream
        using (var emptyResp = await PostRawAsync(http, "bifrost/v1/jobs/search/pool", WireJson.Serialize(poolQuery), "application/x-ndjson"))
        {
            await Assert.That(emptyResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(emptyResp.Content.Headers.ContentType?.MediaType).IsEqualTo("application/x-ndjson");
            await Assert.That(await emptyResp.Content.ReadAsStringAsync()).IsEqualTo(string.Empty);
        }

        await Assert.That(await CollectAsync(client.StreamPoolAsync(poolQuery))).IsEmpty();
        await Assert.That(await CollectAsync(client.StreamScopeAsync(scopeQuery))).IsEmpty();
        var emptyJsonPage = await client.SearchPoolAsync(poolQuery);
        await Assert.That(emptyJsonPage!.Items).IsEmpty();

        // 2. Single item
        var first = Dispatch("first", "scope-a", 7);
        var singleNdjson = await CollectAsync(client.StreamPoolAsync(poolQuery));
        await Assert.That(singleNdjson.Count).IsEqualTo(1);
        await Assert.That(singleNdjson[0].Receipt.WorkId).IsEqualTo(first.ToString("N"));
        await Assert.That((await CollectAsync(client.StreamScopeAsync(scopeQuery))).Single().Receipt.WorkId).IsEqualTo(first.ToString("N"));

        // 3. Multi-item + class filter + cursor header + JSON parity
        var second = Dispatch("second", "scope-a", 7, WorkflowWorkClass.Interactive);
        var third = Dispatch("third", "scope-a", 7);

        var jsonPoolPage = (await client.SearchPoolAsync(poolQuery))!;
        var ndjsonPoolItems = await CollectAsync(client.StreamPoolAsync(poolQuery));
        await Assert.That(ndjsonPoolItems).IsEquivalentTo(jsonPoolPage.Items);

        var jsonScopePage = (await client.SearchScopeAsync(scopeQuery))!;
        var ndjsonScopeItems = await CollectAsync(client.StreamScopeAsync(scopeQuery));
        await Assert.That(ndjsonScopeItems).IsEquivalentTo(jsonScopePage.Items);

        var interactiveStream = await CollectAsync(client.StreamPoolByClassAsync(poolQuery, WorkflowWorkClass.Interactive));
        await Assert.That(interactiveStream.Single().Receipt.WorkId).IsEqualTo(second.ToString("N"));

        // Verify raw NDJSON framing, cursor header when truncated, and Accept negotiation
        using (var pagedNdjson = await PostRawAsync(http, "bifrost/v1/jobs/search/pool",
            WireJson.Serialize(poolQuery with { Limit = 2 }), "application/x-ndjson, application/json;q=0.8"))
        {
            await Assert.That(pagedNdjson.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(pagedNdjson.Content.Headers.ContentType?.MediaType).IsEqualTo("application/x-ndjson");
            await Assert.That(pagedNdjson.Headers.Contains("X-Bifrost-Cursor")).IsTrue();
            var raw = await pagedNdjson.Content.ReadAsStringAsync();
            var lines = raw.Split('\n', StringSplitOptions.RemoveEmptyEntries);
            await Assert.That(lines.Length).IsEqualTo(2);
            await Assert.That(raw.EndsWith('\n')).IsTrue();
            var parsed0 = WireJson.Deserialize<JobStatusV1>(Encoding.UTF8.GetBytes(lines[0]));
            var parsed1 = WireJson.Deserialize<JobStatusV1>(Encoding.UTF8.GetBytes(lines[1]));
            await Assert.That(parsed0).IsEqualTo(jsonPoolPage.Items[0]);
            await Assert.That(parsed1).IsEqualTo(jsonPoolPage.Items[1]);
        }

        // Default Accept: */* and rejected ndjson q=0 must return exact application/json wrapper
        foreach (string? accept in new[] { null, "*/*", "application/json", "application/json, application/x-ndjson;q=0.5", "application/x-ndjson;q=0" })
        {
            using var jsonResp = await PostRawAsync(http, "bifrost/v1/jobs/search/pool", WireJson.Serialize(poolQuery), accept);
            await Assert.That(jsonResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(jsonResp.Content.Headers.ContentType?.MediaType).IsEqualTo("application/json");
            var decoded = WireJson.Deserialize<JobPoolSearchPageV1>(await jsonResp.Content.ReadAsByteArrayAsync());
            await Assert.That(decoded.Items).IsEquivalentTo(jsonPoolPage.Items);
        }

        // Verify error status codes remain intact under Accept: application/x-ndjson
        using (var badResp = await PostRawAsync(http, "bifrost/v1/jobs/search/pool",
            WireJson.Serialize(poolQuery with { AdmittedBefore = poolQuery.AdmittedFrom }), "application/x-ndjson"))
        {
            await Assert.That(badResp.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        await Assert.That(third).IsNotEqualTo(Guid.Empty);

        Guid Dispatch(string key, string scope, long generation, WorkflowWorkClass workClass = WorkflowWorkClass.Default)
        {
            var poolClass = workClass switch
            {
                WorkflowWorkClass.Interactive => PoolWorkClass.Interactive,
                WorkflowWorkClass.Batch => PoolWorkClass.Batch,
                _ => PoolWorkClass.Default,
            };
            var req = new LocalDispatchRequest<NdjsonPayload>(
                "tenant-a",
                Guid.NewGuid(),
                new(key),
                now.AddMinutes(30),
                new(key, 1),
                Class: poolClass)
            {
                Scope = scope,
                Generation = generation,
            };
            return local.TryDispatchRetained(typed, req, NdjsonTestJsonContext.Default.NdjsonPayload).Ticket!.WorkId;
        }
    }

    [Test]
    public async Task ArchiveSearch_NegotiatesNdjsonForEmptySingleAndMultiItemWhilePreservingJson()
    {
        var discovery = new StubArchiveDiscovery();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture")
            .AddScheme<AuthenticationSchemeOptions, NdjsonFixtureAuthentication>("fixture", _ => { });
        builder.Services.AddAuthorization();
        builder.Services.AddDataProtection();
        builder.Services.AddSingleton<IJobHttpPrincipalResolver, JobHttpClaimsResolver>();
        builder.Services.AddSingleton<IRetainedBifrostDiscovery>(discovery);
        builder.Services.AddSingleton<IRetainedBifrostJournal>(new StubArchiveJournal());

        await using var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostArchivedWork();
        await app.StartAsync();

        using var http = CreateHttpClient(app, "tenant-a");
        var client = new BifrostClient(http);
        var query = new ArchivedWorkSearchV1(1, "legacy", "tenant-a", "pool-a", BaseInstant.AddMinutes(-10), BaseInstant, 10);

        // 1. Empty
        discovery.Items = [];
        await Assert.That(await CollectAsync(client.StreamArchivedWorkAsync(query))).IsEmpty();
        await Assert.That((await client.SearchArchivedWorkAsync(query))!.Items).IsEmpty();

        // 2. Single
        var item1 = new ArchivedWorkSummaryV1(Guid.NewGuid().ToString("D"), BaseInstant.AddMinutes(-1), 0, 2, 4, "import");
        discovery.Items = [item1];
        await Assert.That((await CollectAsync(client.StreamArchivedWorkAsync(query))).Single()).IsEqualTo(item1);

        // 3. Multi-item + JSON parity
        var item2 = new ArchivedWorkSummaryV1(Guid.NewGuid().ToString("D"), BaseInstant.AddMinutes(-2), 1, 3, 2, "export");
        var item3 = new ArchivedWorkSummaryV1(Guid.NewGuid().ToString("D"), BaseInstant.AddMinutes(-3), 0, 2, 1, null);
        discovery.Items = [item1, item2, item3];

        var jsonPage = (await client.SearchArchivedWorkAsync(query))!;
        var ndjsonItems = await CollectAsync(client.StreamArchivedWorkAsync(query));
        await Assert.That(ndjsonItems).IsEquivalentTo(jsonPage.Items);

        // Verify Accept: */* returns exact application/json page bytes
        using var defaultResp = await PostRawAsync(http, "bifrost/v1/archive/search", WireJson.Serialize(query), "*/*");
        await Assert.That(defaultResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(defaultResp.Content.Headers.ContentType?.MediaType).IsEqualTo("application/json");
        var rawBytes = await defaultResp.Content.ReadAsByteArrayAsync();
        await Assert.That(rawBytes).IsEquivalentTo(WireJson.Serialize(jsonPage));
    }

    [Test]
    public async Task ClientNdjsonReader_HandlesChunkedMultiSegmentStreamsNoTrailingNewlineAndRejectsInvalidResponses()
    {
        var items = Enumerable.Range(1, 5)
            .Select(i => new NdjsonPayload($"item-{i}-{new string('x', 1500)}", i))
            .ToArray();

        // Build NDJSON with CRLF, blank lines, and no trailing newline
        var sb = new StringBuilder();
        for (int i = 0; i < items.Length; i++)
        {
            sb.Append(JsonSerializer.Serialize(items[i], NdjsonTestJsonContext.Default.NdjsonPayload));
            if (i < items.Length - 1)
            {
                sb.Append("\r\n\r\n");
            }
        }

        byte[] payload = Encoding.UTF8.GetBytes(sb.ToString());
        using var handler = new ChunkedNdjsonHandler(payload, chunkSize: 127, "application/x-ndjson");
        using var http = new HttpClient(handler) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);

        var roundTripped = await CollectAsync(client.StreamNdjsonAsync(
            "custom/stream",
            new NdjsonPayload("req", 1),
            NdjsonTestJsonContext.Default.NdjsonPayload,
            NdjsonTestJsonContext.Default.NdjsonPayload));
        await Assert.That(roundTripped).IsEquivalentTo(items);
        await Assert.That(handler.CapturedAccept).Contains("application/x-ndjson");

        // Wrong Content-Type must be rejected
        using var wrongTypeHandler = new ChunkedNdjsonHandler(payload, chunkSize: 512, "application/json");
        using var wrongTypeHttp = new HttpClient(wrongTypeHandler) { BaseAddress = new Uri("https://example.invalid/") };
        await Assert.ThrowsAsync<HttpRequestException>(async () =>
            await CollectAsync(new BifrostClient(wrongTypeHttp).StreamNdjsonAsync(
                "custom/stream",
                new NdjsonPayload("req", 1),
                NdjsonTestJsonContext.Default.NdjsonPayload,
                NdjsonTestJsonContext.Default.NdjsonPayload)));

        // Out-of-scope item returned to StreamScopeAsync must be rejected
        var job = new JobKeyV1("svc", "job", 1);
        var query = new JobScopeSearchV1(1, job, "tenant-a", "scope-a", 1, BaseInstant.AddMinutes(-5), BaseInstant, 10);
        var foreignStatus = new JobStatusV1(
            1,
            new ReceiptV1(1, job, "tenant-other", "inv", "op", Guid.NewGuid().ToString("N"), 1, BaseInstant.AddMinutes(-1), BaseInstant.AddMinutes(5)),
            JobStateV1.Pending,
            0);
        byte[] tamperedLine = [.. WireJson.Serialize(foreignStatus), (byte)'\n'];
        using var tamperedHandler = new ChunkedNdjsonHandler(tamperedLine, chunkSize: 64, "application/x-ndjson");
        using var tamperedHttp = new HttpClient(tamperedHandler) { BaseAddress = new Uri("https://example.invalid/") };
        await Assert.ThrowsAsync<HttpRequestException>(async () =>
            await CollectAsync(new BifrostClient(tamperedHttp).StreamScopeAsync(query)));
    }

    [Test]
    public async Task ClientNdjsonReader_RejectsOversizedUnterminatedRecordDeliveredInChunks()
    {
        // An unterminated JSON string with no line feed, larger than the record limit.
        var oversized = new byte[(8 * 1024 * 1024) + 4096];
        Array.Fill(oversized, (byte)'a');
        "{\"name\":\""u8.CopyTo(oversized);

        using var handler = new ChunkedNdjsonHandler(oversized, chunkSize: 64 * 1024, "application/x-ndjson");
        using var http = new HttpClient(handler) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);

        await Assert.ThrowsAsync<HttpRequestException>(async () =>
            await CollectAsync(client.StreamNdjsonAsync(
                "custom/stream",
                new NdjsonPayload("req", 1),
                NdjsonTestJsonContext.Default.NdjsonPayload,
                NdjsonTestJsonContext.Default.NdjsonPayload)));
    }

    private static async Task<List<T>> CollectAsync<T>(IAsyncEnumerable<T> source)
    {
        var list = new List<T>();
        await foreach (var item in source)
        {
            list.Add(item);
        }

        return list;
    }

    private static HttpClient CreateHttpClient(WebApplication app, string token)
    {
        var http = new HttpClient(new SocketsHttpHandler(), disposeHandler: true)
        {
            BaseAddress = new Uri(app.Urls.Single().TrimEnd('/') + "/"),
        };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return http;
    }

    private static async Task<HttpResponseMessage> PostRawAsync(HttpClient http, string path, byte[] body, string? accept)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path)
        {
            Content = new ByteArrayContent(body),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        if (accept is not null)
        {
            request.Headers.TryAddWithoutValidation("Accept", accept);
        }

        return await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
    }

    private sealed class AllowAllLocalAccess : ILocalWorkManagementAccess
    {
        public bool Allows(
            RemoteJobPrincipal principal,
            JobKeyV1 job,
            string pool,
            LocalManagementOperation operation,
            string? scope,
            LocalWorkSnapshot? work) => true;
    }

    private sealed class NdjsonFixtureAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var label = this.Request.Headers.Authorization.ToString();
            if (label != "Bearer tenant-a")
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var claims = new Claim[]
            {
                new(JobHttpClaimsResolver.TenantClaim, "tenant-a"),
                new(ClaimTypes.NameIdentifier, "producer"),
            };
            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, this.Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, this.Scheme.Name)));
        }
    }

    private sealed class StubArchiveDiscovery : IRetainedBifrostDiscovery
    {
        public ArchivedWorkSummaryV1[] Items { get; set; } = [];

        public ValueTask<ArchivedWorkDiscoveryPage?> SearchAsync(
            RemoteJobPrincipal principal,
            ArchivedWorkSearchV1 filter,
            ArchivedWorkPosition? after,
            CancellationToken cancellationToken)
        {
            var taken = this.Items.Take((int)filter.Limit).ToArray();
            return ValueTask.FromResult<ArchivedWorkDiscoveryPage?>(new ArchivedWorkDiscoveryPage(taken, null));
        }
    }

    private sealed class StubArchiveJournal : IRetainedBifrostJournal
    {
        public ValueTask<ArchivedWorkHistoryV1?> ReadHistoryAsync(
            RemoteJobPrincipal principal, RetainedBifrostWork work, long afterRevision, int limit, CancellationToken cancellationToken) =>
            ValueTask.FromResult<ArchivedWorkHistoryV1?>(null);

        public ValueTask<ArchivedWorkActionV1?> ReadActionAsync(
            RemoteJobPrincipal principal, RetainedBifrostWork work, Guid actionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<ArchivedWorkActionV1?>(null);
    }

    private sealed class ChunkedNdjsonHandler(byte[] body, int chunkSize, string contentType) : HttpMessageHandler
    {
        public List<string> CapturedAccept { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            foreach (var header in request.Headers.Accept)
            {
                this.CapturedAccept.Add(header.MediaType ?? string.Empty);
            }

            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new ChunkedReadStream(body, chunkSize)),
            };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue(contentType);
            return Task.FromResult(response);
        }
    }

    private sealed class ChunkedReadStream(byte[] data, int chunkSize) : Stream
    {
        private int offset;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => data.Length;
        public override long Position
        {
            get => this.offset;
            set => throw new NotSupportedException();
        }

        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (this.offset >= data.Length)
            {
                return ValueTask.FromResult(0);
            }

            int take = Math.Min(Math.Min(chunkSize, buffer.Length), data.Length - this.offset);
            data.AsMemory(this.offset, take).CopyTo(buffer);
            this.offset += take;
            return ValueTask.FromResult(take);
        }
    }
}

internal sealed record NdjsonPayload(string Name, int Sequence);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(NdjsonPayload))]
internal sealed partial class NdjsonTestJsonContext : JsonSerializerContext;
