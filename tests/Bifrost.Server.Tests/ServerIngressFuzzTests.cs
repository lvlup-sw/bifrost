// =============================================================================
// <copyright file="ServerIngressFuzzTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Builders;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using TUnit.Core;

namespace Bifrost.Server.Tests;

/// <summary>
/// Fuzz and boundary conformance tests for <see cref="BoundedIngress"/> and <see cref="Http2RelayClient"/> (DR-29, BFI012).
/// </summary>
public sealed class ServerIngressFuzzTests
{
    [Test]
    public async Task BoundedIngress_RejectsChunkedBodyExceedingLimitWithoutContentLength()
    {
        var context = new DefaultHttpContext();
        var oversized = Encoding.UTF8.GetBytes("{\"name\":\"" + new string('a', 512) + "\"}");
        context.Request.Body = new MemoryStream(oversized);
        context.Request.ContentLength = null;

        var result = await BoundedIngress.ReadAsync<ProbePayload>(context.Request, maxBytes: 128);

        var code = result.Match(
            _ => StatusCodes.Status200OK,
            _ => StatusCodes.Status400BadRequest,
            _ => StatusCodes.Status413PayloadTooLarge);
        await Assert.That(code).IsEqualTo(StatusCodes.Status413PayloadTooLarge);
    }

    [Test]
    public async Task BoundedIngress_RejectsDeclaredContentLengthExceedingLimitBeforeReading()
    {
        var context = new DefaultHttpContext();
        context.Request.Body = new ThrowingStream();
        context.Request.ContentLength = 1024;

        var result = await BoundedIngress.ReadAsync<ProbePayload>(context.Request, maxBytes: 256);

        var limit = result.Match(
            _ => -1L,
            _ => -2L,
            tooLarge => tooLarge.LimitBytes);
        await Assert.That(limit).IsEqualTo(256L);
    }

    [Test]
    public async Task BoundedIngress_StripsUtf8BomAndAcceptsValidJsonWithinLimit()
    {
        var context = new DefaultHttpContext();
        byte[] bom = [0xEF, 0xBB, 0xBF];
        byte[] json = Encoding.UTF8.GetBytes("{\"name\":\"bifrost\"}");
        byte[] combined = [.. bom, .. json];
        context.Request.Body = new MemoryStream(combined);

        var result = await BoundedIngress.ReadAsync<ProbePayload>(context.Request, maxBytes: 128);

        var name = result.Match<string?>(
            accepted => accepted.Value.Name,
            _ => null,
            _ => null);
        await Assert.That(name).IsEqualTo("bifrost");
    }

    [Test]
    public async Task BoundedIngress_RejectsEmptyAndMalformedPayloadsAsBadRequest()
    {
        string[] malformedInputs = ["", "   ", "{", "[]", "null", "{\"name\": 123}"];
        foreach (string input in malformedInputs)
        {
            var context = new DefaultHttpContext();
            context.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes(input));

            var result = await BoundedIngress.ReadAsync<ProbePayload>(context.Request, maxBytes: 128);
            var isBadRequest = result.Match(
                _ => false,
                _ => true,
                _ => false);
            await Assert.That(isBadRequest).IsTrue();
        }
    }

    [Test]
    public async Task BoundedIngress_AcceptsFragmentedBomAtTheExactLimitAndRejectsOneMoreByte()
    {
        byte[] bytes = "\uFEFF{\"name\":\"abc\"}"u8.ToArray();
        var context = new DefaultHttpContext();
        await using var stream = new FragmentedInput(bytes);
        context.Request.Body = stream;
        var read = await BoundedIngress.ReadAsync<ProbePayload>(context.Request, maxBytes: bytes.Length);
        await Assert.That(read.Match(static value => value.Value.Name, static _ => "invalid", static _ => "oversize")).IsEqualTo("abc");

        var smaller = new DefaultHttpContext();
        await using var overLimit = new FragmentedInput(bytes);
        smaller.Request.Body = overLimit;
        var rejected = await BoundedIngress.ReadAsync<ProbePayload>(smaller.Request, maxBytes: bytes.Length - 1);
        await Assert.That(rejected.Match(static _ => false, static _ => false, static _ => true)).IsTrue();
    }

    [Test]
    public async Task BoundedIngress_OptionalCommandDefaultsOnlyForAnEmptyBody()
    {
        var empty = new DefaultHttpContext();
        var blank = await BoundedIngress.ReadCommandAsync(empty.Request, typeInfo: null, JsonSerializerOptions.Web,
            CancellationToken.None, static () => new ProbePayload("missing"));
        await Assert.That(blank?.Name).IsEqualTo("missing");

        var malformed = new DefaultHttpContext();
        await using var content = new FragmentedInput("{"u8.ToArray());
        malformed.Request.Body = content;
        var invalid = await BoundedIngress.ReadCommandAsync(malformed.Request, typeInfo: null, JsonSerializerOptions.Web,
            CancellationToken.None, static () => new ProbePayload("missing"));
        await Assert.That(invalid).IsNull();
    }

    [Test]
    [Arguments(131072, StatusCodes.Status400BadRequest)]
    [Arguments(131073, StatusCodes.Status413PayloadTooLarge)]
    public async Task RuntimeCalendarRejectsOversizedChunkedInputBeforeDecodingJson(int length, int expectedStatus)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        var service = Service.Create("calendar-limit");
        var schema = new Schema<string>("value");
        service.Job("run", 1, schema, schema).In(service.Pool("default")).Handler("calendar.run");
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Invalid calendar fixture.");
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest, []);
        await using var host = WebApplication.CreateSlimBuilder().Build();
        host.MapBifrostRuntimeCalendars(new PostgresWorkflowScheduleJournal(source), bindings);
        var route = ((IEndpointRouteBuilder)host).DataSources.SelectMany(static source => source.Endpoints).OfType<RouteEndpoint>()
            .Single(static endpoint => endpoint.RoutePattern.RawText == "/bifrost/calendars");
        var context = new DefaultHttpContext
        {
            RequestServices = host.Services,
            User = new ClaimsPrincipal(new ClaimsIdentity("operator")),
        };
        using var input = new MemoryStream(new byte[length]);
        context.Request.Method = HttpMethods.Post;
        context.Request.ContentType = "application/json";
        context.Request.Headers.TransferEncoding = "chunked";
        context.Request.Body = input;
        await (route.RequestDelegate ?? throw new InvalidOperationException("Missing route handler."))(context);

        await Assert.That(context.Response.StatusCode).IsEqualTo(expectedStatus);
    }

    [Test]
    public async Task Http2RelayClient_PinsHttp2ExactAndDisablesRedirectsThroughDelegatingHandlers()
    {
        var sockets = new SocketsHttpHandler { AllowAutoRedirect = true };
        var outer = new PassthroughHandler { InnerHandler = sockets };
        using var client = Http2RelayClient.CreateClient(outer, disposeHandler: true);
        using var request = Http2RelayClient.CreateRequest(HttpMethod.Post, new Uri("https://peer.internal/bifrost/v1/domains/invocations"));

        await Assert.That(sockets.AllowAutoRedirect).IsFalse();
        await Assert.That(client.DefaultRequestVersion).IsEqualTo(HttpVersion.Version20);
        await Assert.That(client.DefaultVersionPolicy).IsEqualTo(HttpVersionPolicy.RequestVersionExact);
        await Assert.That(request.Version).IsEqualTo(HttpVersion.Version20);
        await Assert.That(request.VersionPolicy).IsEqualTo(HttpVersionPolicy.RequestVersionExact);
    }

    private sealed record ProbePayload(string Name);

    private sealed class PassthroughHandler : DelegatingHandler;

    private sealed class FragmentedInput(byte[] bytes) : MemoryStream(bytes)
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            base.ReadAsync(buffer[..Math.Min(1, buffer.Length)], cancellationToken);
    }

    private sealed class ThrowingStream : Stream
    {
        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush() => throw new NotSupportedException();

        public override int Read(byte[] buffer, int offset, int count) => throw new InvalidOperationException("Body should not be read.");

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Body should not be read.");

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
