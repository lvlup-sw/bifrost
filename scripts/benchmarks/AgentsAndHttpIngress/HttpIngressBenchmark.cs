// =============================================================================
// <copyright file="HttpIngressBenchmark.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Security.Claims;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.AspNetCore;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Benchmarks <c>JobHttpEndpoints</c> request body admission, principal resolution, and receipt lookup.
/// </summary>
internal static partial class HttpIngressBenchmark
{
    private const int IterationsPerSample = 5_000;
    private const int Samples = 5;

    private static readonly DateTimeOffset Now = new(2028, 6, 1, 12, 0, 0, TimeSpan.Zero);
    private static readonly JobKeyV1 BenchJob = new("billing-export", "invoice-batch", 1);

    public static async Task<IReadOnlyList<BenchmarkMetric>> RunAsync(CancellationToken cancellationToken)
    {
        var store = new FastInMemoryAdmissionStore(Now);
        var builder = WebApplication.CreateSlimBuilder();
        builder.Services.AddSingleton<IJobAdmissionStore>(store);
        builder.Services.AddBifrostJobHttp();
        builder.Services.AddBifrostHttpJob(
            BenchJob,
            "billing.invoice.v1",
            HttpBenchJsonContext.Default.InvoiceBatchPayload,
            static (_, _) => true);

        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        var dataSource = ((IEndpointRouteBuilder)app).DataSources.Single();

        var submitEndpoint = FindRouteEndpoint(dataSource, "/bifrost/v1/jobs");
        var lookupEndpoint = FindRouteEndpoint(dataSource, "/bifrost/v1/receipts/lookup");

        var payload = new InvoiceBatchPayload(
            "batch-2028-06-01-west",
            250,
            new string('x', 1024));
        var jobRequest = new JobRequestV1(
            1,
            BenchJob,
            "tenant-enterprise-1",
            "inv-0001",
            "op-bench-key-0001",
            1,
            "billing.invoice.v1",
            JsonSerializer.SerializeToElement(payload, HttpBenchJsonContext.Default.InvoiceBatchPayload),
            Now.AddMinutes(10));
        byte[] requestBytes = WireJson.Serialize(jobRequest);

        var identity = new ClaimsIdentity(
            [
                new Claim("iss", "https://auth.example.internal"),
                new Claim("aud", "bifrost-api"),
                new Claim("scope", "jobs.submit jobs.read"),
                new Claim(JobHttpClaimsResolver.TenantClaim, "tenant-enterprise-1"),
                new Claim(ClaimTypes.NameIdentifier, "actor-worker-09"),
                new Claim("sub", "actor-worker-09"),
            ],
            authenticationType: "Bearer");
        var principal = new ClaimsPrincipal(identity);

        using var responseSink = new NullWriteStream();
        using var chunkedStream = new ReusableChunkedReadStream(requestBytes, chunkSize: 512);

        for (int warmup = 0; warmup < 300; warmup++)
        {
            await InvokeEndpointAsync(submitEndpoint, app.Services, principal, jobRequest.OperationKey, chunkedStream, responseSink, includeContentLength: false, cancellationToken).ConfigureAwait(false);
            await InvokeEndpointAsync(lookupEndpoint, app.Services, principal, jobRequest.OperationKey, chunkedStream, responseSink, includeContentLength: true, cancellationToken).ConfigureAwait(false);
        }

        var submitMicros = new double[Samples];
        var submitBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < IterationsPerSample; i++)
            {
                await InvokeEndpointAsync(submitEndpoint, app.Services, principal, jobRequest.OperationKey, chunkedStream, responseSink, includeContentLength: false, cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            submitMicros[sample] = elapsedMicros / IterationsPerSample;
            submitBytes[sample] = (double)allocDelta / IterationsPerSample;
        }

        var lookupMicros = new double[Samples];
        var lookupBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < IterationsPerSample; i++)
            {
                await InvokeEndpointAsync(lookupEndpoint, app.Services, principal, jobRequest.OperationKey, chunkedStream, responseSink, includeContentLength: true, cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            lookupMicros[sample] = elapsedMicros / IterationsPerSample;
            lookupBytes[sample] = (double)allocDelta / IterationsPerSample;
        }

        return
        [
            StreamingBenchmark.BuildMetric("HttpIngress.SubmitChunked1_5KB", IterationsPerSample, submitMicros, submitBytes),
            StreamingBenchmark.BuildMetric("HttpIngress.ReceiptLookupSized1_5KB", IterationsPerSample, lookupMicros, lookupBytes),
        ];
    }

    private static RouteEndpoint FindRouteEndpoint(EndpointDataSource dataSource, string pattern)
    {
        foreach (var endpoint in dataSource.Endpoints)
        {
            if (endpoint is RouteEndpoint route && string.Equals(route.RoutePattern.RawText, pattern, StringComparison.Ordinal))
            {
                return route;
            }
        }

        throw new InvalidOperationException($"Endpoint '{pattern}' was not mapped.");
    }

    private static async Task InvokeEndpointAsync(
        RouteEndpoint endpoint,
        IServiceProvider services,
        ClaimsPrincipal user,
        string operationKey,
        ReusableChunkedReadStream requestStream,
        Stream responseStream,
        bool includeContentLength,
        CancellationToken cancellationToken)
    {
        requestStream.Reset();
        var context = new DefaultHttpContext
        {
            RequestServices = services,
            User = user,
            RequestAborted = cancellationToken,
        };
        context.Request.Method = HttpMethods.Post;
        context.Request.ContentType = "application/json; charset=utf-8";
        context.Request.Headers["Idempotency-Key"] = operationKey;
        if (includeContentLength)
        {
            context.Request.ContentLength = requestStream.TotalLength;
        }

        context.Request.Body = requestStream;
        context.Response.Body = responseStream;

        await endpoint.RequestDelegate!(context).ConfigureAwait(false);
        if (context.Response.StatusCode is not (StatusCodes.Status200OK or StatusCodes.Status202Accepted))
        {
            throw new InvalidOperationException($"Unexpected HTTP status {context.Response.StatusCode}.");
        }
    }

    internal sealed record InvoiceBatchPayload(string BatchId, int Count, string MetadataBlob);

    [JsonSerializable(typeof(InvoiceBatchPayload))]
    internal sealed partial class HttpBenchJsonContext : JsonSerializerContext;

    private sealed class FastInMemoryAdmissionStore : IJobAdmissionStore
    {
        private readonly ReceiptV1 _receipt;
        private readonly JobHttpAdmission _admitted;
        private readonly JobHttpAdmission _existing;

        public FastInMemoryAdmissionStore(DateTimeOffset now)
        {
            _receipt = new ReceiptV1(
                1,
                BenchJob,
                "tenant-enterprise-1",
                "inv-0001",
                "op-bench-key-0001",
                Guid.NewGuid().ToString("N"),
                1,
                now,
                now.AddMinutes(10));
            _admitted = new JobHttpAdmission(JobHttpAdmissionDisposition.Admitted, _receipt);
            _existing = new JobHttpAdmission(JobHttpAdmissionDisposition.Existing, _receipt);
        }

        public ValueTask<JobHttpAdmission> SubmitAsync(JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(_admitted);

        public ValueTask<JobHttpAdmission> FindReceiptAsync(JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(_existing);
    }

    private sealed class ReusableChunkedReadStream(byte[] source, int chunkSize) : Stream
    {
        private int _offset;

        public int TotalLength => source.Length;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public void Reset() => _offset = 0;

        public override int Read(byte[] buffer, int offset, int count) =>
            Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            int remaining = source.Length - _offset;
            if (remaining <= 0)
            {
                return 0;
            }

            int take = Math.Min(Math.Min(buffer.Length, chunkSize), remaining);
            source.AsSpan(_offset, take).CopyTo(buffer);
            _offset += take;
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

    private sealed class NullWriteStream : Stream
    {
        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => 0;

        public override long Position
        {
            get => 0;
            set
            {
            }
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => 0;

        public override long Seek(long offset, SeekOrigin origin) => 0;

        public override void SetLength(long value)
        {
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }
}
