using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Transport.Tests;

public sealed class WorkStopClientBufferTests
{
    [Test]
    public async Task BifrostWorkStopClient_SerializesReasonViaPooledBufferWriter()
    {
        var job = new JobKeyV1("svc", "job", 1);
        var workId = Guid.NewGuid();
        var decisionId = Guid.NewGuid();
        const string reason = "Stop requested: 領域-日本語-🚀";
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var audit = new JobActionAuditV1(
            1,
            new ReceiptV1(1, job, "tenant-a", "inv-1", "op-1", workId.ToString("N"), 1, now, now.AddMinutes(5)),
            decisionId.ToString("N"),
            "operator",
            0,
            1,
            OutcomeKindV1.Cancelled,
            now.AddSeconds(1),
            reason);

        var handler = new CaptureHandler(WireJson.Serialize(audit));
        using var http = new HttpClient(handler) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostWorkStopClient(http);

        var result = await client.RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = workId, DecisionId = decisionId }, 0, reason);

        await Assert.That(result.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(result.Audit).IsEqualTo(audit);
        await Assert.That(handler.CapturedContentType).IsEqualTo("application/json");
        await Assert.That(handler.CapturedBody).IsNotNull();
        await Assert.That(JsonSerializer.Deserialize<string>(handler.CapturedBody ?? string.Empty)).IsEqualTo(reason);
    }

    [Test]
    public async Task BifrostClient_StopImportedWorkAsync_SerializesReasonViaPooledBufferWriter()
    {
        var job = new JobKeyV1("svc", "job", 1);
        var historicalId = Guid.NewGuid();
        var nativeWorkId = Guid.NewGuid();
        var decisionId = Guid.NewGuid();
        const string reason = "Imported stop: 領域-日本語-🚀";
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var audit = new JobActionAuditV1(
            1,
            new ReceiptV1(1, job, "tenant-a", "inv-1", "op-1", nativeWorkId.ToString("N"), 1, now, now.AddMinutes(5)),
            decisionId.ToString("N"),
            "operator",
            2,
            3,
            OutcomeKindV1.Cancelled,
            now.AddSeconds(1),
            reason);
        var receipt = new ImportedWorkStopReceiptV1(
            1,
            "legacy_schema",
            "tenant-a",
            "pool-a",
            historicalId.ToString("D"),
            5,
            audit);

        var handler = new CaptureHandler(WireJson.Serialize(receipt));
        using var http = new HttpClient(handler) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);

        var result = await client.Operations.StopImportedWorkAsync(
            "tenant-a",
            new ImportedWorkStop
            {
                Work = new RetainedBifrostWork("legacy_schema", "pool-a", historicalId),
                SourceRevision = 5,
                NativeRevision = 2,
                Decision = decisionId,
                Reason = reason,
            });

        await Assert.That(result.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(result.Audit).IsEqualTo(audit);
        await Assert.That(handler.CapturedContentType).IsEqualTo("application/json");
        await Assert.That(handler.CapturedBody).IsNotNull();
        await Assert.That(JsonSerializer.Deserialize<string>(handler.CapturedBody ?? string.Empty)).IsEqualTo(reason);
    }

    private sealed class CaptureHandler(byte[] responseBody) : HttpMessageHandler
    {
        public string? CapturedBody { get; private set; }
        public string? CapturedContentType { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            this.CapturedContentType = request.Content?.Headers.ContentType?.MediaType;
            this.CapturedBody = request.Content is null
                ? null
                : Encoding.UTF8.GetString(await request.Content.ReadAsByteArrayAsync(cancellationToken));

            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new ByteArrayContent(responseBody),
            };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            return response;
        }
    }
}
