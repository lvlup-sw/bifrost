// =============================================================================
// <copyright file="JobHttpIngressPooledBodyAndClaimsParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Claims;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.AspNetCore;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Transport.Tests;

/// <summary>
/// Parity tests for bounded pooled <c>ArrayPool&lt;byte&gt;</c> HTTP body reading
/// and zero-LINQ <see cref="JobHttpClaimsResolver"/> claim resolution.
/// </summary>
public sealed partial class JobHttpIngressPooledBodyAndClaimsParityTests
{
    private static readonly DateTimeOffset BaseInstant = new(2028, 4, 15, 0, 0, 0, TimeSpan.Zero);
    private static readonly JobKeyV1 TestJob = new("ingress-svc", "import", 1);

    [Test]
    public async Task PooledRequestReader_EnforcesExactByteCapAcrossChunkedSizedAndLyingStreams()
    {
        const int maxBytes = 2048;
        var store = new EchoAdmissionStore(BaseInstant);
        var builder = WebApplication.CreateSlimBuilder();
        builder.Services.AddSingleton<IJobAdmissionStore>(store);
        builder.Services.AddBifrostJobHttp();
        builder.Services.AddBifrostHttpJob(
            TestJob,
            "ingress.import.v1",
            IngressTestJsonContext.Default.ImportEnvelope,
            static (_, _) => true);

        await using var app = builder.Build();
        app.MapBifrostJobHttp(options => options.MaxBodyBytes = maxBytes);
        var dataSource = ((IEndpointRouteBuilder)app).DataSources.Single();
        var submitEndpoint = dataSource.Endpoints.OfType<RouteEndpoint>()
            .Single(e => e.RoutePattern.RawText == "/bifrost/v1/jobs");

        var validRequest = new JobRequestV1(
            1,
            TestJob,
            "tenant-1",
            "inv-1",
            "op-1",
            1,
            "ingress.import.v1",
            JsonSerializer.SerializeToElement(new ImportEnvelope(new string('p', 900)), IngressTestJsonContext.Default.ImportEnvelope),
            BaseInstant.AddMinutes(5));
        byte[] validBytes = WireJson.Serialize(validRequest);

        var principal = CreatePrincipal("tenant-1", "actor-1");

        int irregularChunkStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-1",
            new DripStream(validBytes, maxReadSize: 37),
            contentLength: null);
        await Assert.That(irregularChunkStatus).IsEqualTo(StatusCodes.Status202Accepted);

        byte[] oversizedBytes = new byte[maxBytes + 1];
        oversizedBytes.AsSpan().Fill((byte)' ');

        int sizedTooLargeStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-1",
            new DripStream(oversizedBytes, maxReadSize: 256),
            contentLength: oversizedBytes.Length);
        await Assert.That(sizedTooLargeStatus).IsEqualTo(StatusCodes.Status413PayloadTooLarge);

        int chunkedTooLargeStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-1",
            new DripStream(oversizedBytes, maxReadSize: 113),
            contentLength: null);
        await Assert.That(chunkedTooLargeStatus).IsEqualTo(StatusCodes.Status413PayloadTooLarge);

        int lyingContentLengthStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-1",
            new DripStream(oversizedBytes, maxReadSize: 512),
            contentLength: 32);
        await Assert.That(lyingContentLengthStatus).IsEqualTo(StatusCodes.Status413PayloadTooLarge);

        int emptyBodyStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-1",
            new DripStream([], maxReadSize: 64),
            contentLength: 0);
        await Assert.That(emptyBodyStatus).IsEqualTo(StatusCodes.Status400BadRequest);
    }

    [Test]
    public async Task PooledRequestReader_MaxBodyBytesIntMaxValue_DoesNotOverflowOnChunkedOrSizedRequests()
    {
        var store = new EchoAdmissionStore(BaseInstant);
        var builder = WebApplication.CreateSlimBuilder();
        builder.Services.AddSingleton<IJobAdmissionStore>(store);
        builder.Services.AddBifrostJobHttp();
        builder.Services.AddBifrostHttpJob(
            TestJob,
            "ingress.import.v1",
            IngressTestJsonContext.Default.ImportEnvelope,
            static (_, _) => true);

        await using var app = builder.Build();
        app.MapBifrostJobHttp(options => options.MaxBodyBytes = int.MaxValue);
        var dataSource = ((IEndpointRouteBuilder)app).DataSources.Single();
        var submitEndpoint = dataSource.Endpoints.OfType<RouteEndpoint>()
            .Single(e => e.RoutePattern.RawText == "/bifrost/v1/jobs");

        var validRequest = new JobRequestV1(
            1,
            TestJob,
            "tenant-1",
            "inv-intmax",
            "op-intmax",
            1,
            "ingress.import.v1",
            JsonSerializer.SerializeToElement(new ImportEnvelope("int-max-ok"), IngressTestJsonContext.Default.ImportEnvelope),
            BaseInstant.AddMinutes(5));
        byte[] validBytes = WireJson.Serialize(validRequest);
        var principal = CreatePrincipal("tenant-1", "actor-1");

        int chunkedStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-intmax",
            new DripStream(validBytes, maxReadSize: 64),
            contentLength: null);
        await Assert.That(chunkedStatus).IsEqualTo(StatusCodes.Status202Accepted);

        int sizedStatus = await SendRawAsync(
            submitEndpoint,
            app.Services,
            principal,
            "op-intmax",
            new DripStream(validBytes, maxReadSize: 64),
            contentLength: validBytes.Length);
        await Assert.That(sizedStatus).IsEqualTo(StatusCodes.Status202Accepted);
    }

    [Test]
    public async Task PooledRequestReader_SmallMaxBodyBytesBelow256_HandlesSizedEmptyValidAndOversizedRequests()
    {
        var principal = CreatePrincipal("t", "a");
        var compactJob = new JobKeyV1("s", "j", 1);
        var store = new EchoAdmissionStore(BaseInstant);

        var builder240 = WebApplication.CreateSlimBuilder();
        builder240.Services.AddSingleton<IJobAdmissionStore>(store);
        builder240.Services.AddBifrostJobHttp();
        builder240.Services.AddBifrostHttpJob(
            compactJob,
            "x",
            IngressTestJsonContext.Default.ImportEnvelope,
            static (_, _) => true);

        await using var app240 = builder240.Build();
        app240.MapBifrostJobHttp(options => options.MaxBodyBytes = 240);
        var endpoint240 = ((IEndpointRouteBuilder)app240).DataSources.Single().Endpoints.OfType<RouteEndpoint>()
            .Single(e => e.RoutePattern.RawText == "/bifrost/v1/jobs");

        var compactRequest = new JobRequestV1(
            1,
            compactJob,
            "t",
            "i",
            "k",
            1,
            "x",
            JsonSerializer.SerializeToElement(new ImportEnvelope("v"), IngressTestJsonContext.Default.ImportEnvelope),
            BaseInstant.AddMinutes(5));
        byte[] compactBytes = WireJson.Serialize(compactRequest);
        await Assert.That(compactBytes.Length).IsLessThanOrEqualTo(240);

        int admitted240 = await SendRawAsync(
            endpoint240,
            app240.Services,
            principal,
            "k",
            new DripStream(compactBytes, maxReadSize: 32),
            contentLength: compactBytes.Length);
        await Assert.That(admitted240).IsEqualTo(StatusCodes.Status202Accepted);

        foreach (int tinyCap in new[] { 1, 128 })
        {
            var tinyBuilder = WebApplication.CreateSlimBuilder();
            tinyBuilder.Services.AddSingleton<IJobAdmissionStore>(store);
            tinyBuilder.Services.AddBifrostJobHttp();
            tinyBuilder.Services.AddBifrostHttpJob(
                compactJob,
                "x",
                IngressTestJsonContext.Default.ImportEnvelope,
                static (_, _) => true);

            await using var tinyApp = tinyBuilder.Build();
            tinyApp.MapBifrostJobHttp(options => options.MaxBodyBytes = tinyCap);
            var tinyEndpoint = ((IEndpointRouteBuilder)tinyApp).DataSources.Single().Endpoints.OfType<RouteEndpoint>()
                .Single(e => e.RoutePattern.RawText == "/bifrost/v1/jobs");

            int emptySizedStatus = await SendRawAsync(
                tinyEndpoint,
                tinyApp.Services,
                principal,
                "k",
                new DripStream([], maxReadSize: 16),
                contentLength: 0);
            await Assert.That(emptySizedStatus).IsEqualTo(StatusCodes.Status400BadRequest);

            byte[] oneByte = [(byte)'{'];
            int withinCapInvalidJsonStatus = await SendRawAsync(
                tinyEndpoint,
                tinyApp.Services,
                principal,
                "k",
                new DripStream(oneByte, maxReadSize: 16),
                contentLength: 1);
            await Assert.That(withinCapInvalidJsonStatus).IsEqualTo(StatusCodes.Status400BadRequest);

            byte[] overCap = new byte[tinyCap + 1];
            overCap.AsSpan().Fill((byte)' ');
            int sizedOverCapStatus = await SendRawAsync(
                tinyEndpoint,
                tinyApp.Services,
                principal,
                "k",
                new DripStream(overCap, maxReadSize: 16),
                contentLength: overCap.Length);
            await Assert.That(sizedOverCapStatus).IsEqualTo(StatusCodes.Status413PayloadTooLarge);

            int lyingOverCapStatus = await SendRawAsync(
                tinyEndpoint,
                tinyApp.Services,
                principal,
                "k",
                new DripStream(overCap, maxReadSize: 16),
                contentLength: 1);
            await Assert.That(lyingOverCapStatus).IsEqualTo(StatusCodes.Status413PayloadTooLarge);
        }
    }

    [Test]
    public async Task ClaimsResolver_PreservesStrictSingleIdentityAndDuplicateClaimRejection()
    {
        var resolver = new JobHttpClaimsResolver();

        var primaryAuth = new ClaimsIdentity(
            [
                new Claim(JobHttpClaimsResolver.TenantClaim, "t-1"),
                new Claim(ClaimTypes.NameIdentifier, "u-1"),
                new Claim("sub", "u-1"),
            ],
            authenticationType: "Bearer");
        var unauthenticated = new ClaimsIdentity([new Claim("extra", "ignored")]);
        var combinedValid = new ClaimsPrincipal([unauthenticated, primaryAuth]);
        var resolved = resolver.Resolve(combinedValid);
        await Assert.That(resolved).IsEqualTo(new JobHttpPrincipal { TenantId = "t-1", ActorId = "u-1" });

        var secondAuth = new ClaimsIdentity(
            [new Claim(JobHttpClaimsResolver.TenantClaim, "t-1"), new Claim("sub", "u-1")],
            authenticationType: "Cookie");
        await Assert.That(resolver.Resolve(new ClaimsPrincipal([primaryAuth, secondAuth]))).IsNull();

        var duplicateTenant = new ClaimsPrincipal(new ClaimsIdentity(
            [
                new Claim(JobHttpClaimsResolver.TenantClaim, "t-1"),
                new Claim(JobHttpClaimsResolver.TenantClaim, "t-2"),
                new Claim("sub", "u-1"),
            ],
            authenticationType: "Bearer"));
        await Assert.That(resolver.Resolve(duplicateTenant)).IsNull();

        var mismatchedSub = new ClaimsPrincipal(new ClaimsIdentity(
            [
                new Claim(JobHttpClaimsResolver.TenantClaim, "t-1"),
                new Claim(ClaimTypes.NameIdentifier, "u-1"),
                new Claim("sub", "u-2"),
            ],
            authenticationType: "Bearer"));
        await Assert.That(resolver.Resolve(mismatchedSub)).IsNull();

        var duplicateSub = new ClaimsPrincipal(new ClaimsIdentity(
            [
                new Claim(JobHttpClaimsResolver.TenantClaim, "t-1"),
                new Claim("sub", "u-1"),
                new Claim("sub", "u-1"),
            ],
            authenticationType: "Bearer"));
        await Assert.That(resolver.Resolve(duplicateSub)).IsNull();
    }

    private static ClaimsPrincipal CreatePrincipal(string tenant, string actor) =>
        new(new ClaimsIdentity(
            [
                new Claim(JobHttpClaimsResolver.TenantClaim, tenant),
                new Claim("sub", actor),
            ],
            authenticationType: "Bearer"));

    private static async Task<int> SendRawAsync(
        RouteEndpoint endpoint,
        IServiceProvider services,
        ClaimsPrincipal user,
        string operationKey,
        Stream requestBody,
        long? contentLength)
    {
        using var responseBody = new MemoryStream();
        var context = new DefaultHttpContext
        {
            RequestServices = services,
            User = user,
        };
        context.Request.Method = HttpMethods.Post;
        context.Request.ContentType = "application/json";
        context.Request.Headers["Idempotency-Key"] = operationKey;
        context.Request.ContentLength = contentLength;
        context.Request.Body = requestBody;
        context.Response.Body = responseBody;

        await endpoint.RequestDelegate!(context);
        return context.Response.StatusCode;
    }

    internal sealed record ImportEnvelope(string Data);

    [JsonSerializable(typeof(ImportEnvelope))]
    internal sealed partial class IngressTestJsonContext : JsonSerializerContext;

    private sealed class EchoAdmissionStore(DateTimeOffset now) : IJobAdmissionStore
    {
        public ValueTask<JobHttpAdmission> SubmitAsync(JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken)
        {
            var receipt = new ReceiptV1(
                1,
                request.Job,
                request.TenantId,
                request.InvocationId,
                request.OperationKey,
                Guid.NewGuid().ToString("N"),
                request.Generation,
                now,
                request.AdmissionDeadline);
            return ValueTask.FromResult(new JobHttpAdmission(JobHttpAdmissionDisposition.Admitted, receipt));
        }

        public ValueTask<JobHttpAdmission> FindReceiptAsync(JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new JobHttpAdmission(JobHttpAdmissionDisposition.NotFound));
    }

    private sealed class DripStream(byte[] payload, int maxReadSize) : Stream
    {
        private int _pos;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            int rem = payload.Length - _pos;
            if (rem <= 0)
            {
                return 0;
            }

            int take = Math.Min(Math.Min(buffer.Length, maxReadSize), rem);
            payload.AsSpan(_pos, take).CopyTo(buffer);
            _pos += take;
            return take;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Read(buffer.Span));

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
