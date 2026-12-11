using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkIdOutcomeHistoryPagesOnlyCommittedOutcomesWithinTheCurrentVisitScope()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled,
            allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var request = ToWire(intent);
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct);
        var address = new Uri(app.Urls.Single());
        using var producer = Authenticated("producer-fixture");
        using var denied = Authenticated("other-actor-fixture");
        using var foreign = Authenticated("other-tenant-fixture");
        var client = new BifrostClient(producer);
        var receipt = await client.SubmitAsync(request, ct);
        var work = Guid.ParseExact(receipt.WorkId, "N");

        var pending = (await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct))!;
        await Assert.That(pending.Receipt).IsEqualTo(receipt);
        await Assert.That(pending.Entries).IsEmpty();
        await Assert.That(pending.NextAfter).IsNull();

        var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
        var running = (await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct))!;
        await Assert.That(running.Entries).IsEmpty();
        var review = await fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "private review evidence"), cancellationToken: ct);
        await fixture.Coordinator.ResumeAsync(new(intent.Address, work, review.Receipt!.Revision), cancellationToken: ct);
        var completed = await fixture.Writer.DecideAsync(intent.Address, work,
            new(Guid.NewGuid(), review.Receipt.Revision, "private-actor", "private reason", new(AllocationOutcomeKind.Succeeded)),
            new(Schema, Json(17)), cancellationToken: ct);

        var first = (await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, limit: 1, cancellationToken: ct))!;
        await Assert.That(first.Receipt).IsEqualTo(receipt);
        await Assert.That(first.Entries.Single()).IsEqualTo(new JobOutcomeHistoryEntryV1(1, OutcomeKindV1.ReviewRequired, review.Receipt.RecordedAt));
        await Assert.That(first.NextAfter).IsEqualTo(1L);
        var second = (await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, first.NextAfter!.Value, 1, ct))!;
        await Assert.That(second.Entries.Single()).IsEqualTo(new JobOutcomeHistoryEntryV1(2, OutcomeKindV1.Succeeded, completed.Receipt!.RecordedAt));
        await Assert.That(second.NextAfter).IsNull();
        var attempts = (await client.FindAttemptHistoryV2ByWorkIdAsync(request.Job, work, cancellationToken: ct))!;
        await Assert.That(attempts.Entries.Length).IsEqualTo(2);
        await Assert.That(attempts.Entries[^1]).IsEqualTo(new JobAttemptEventV2(
            2, 1, JobAttemptEventKindV2.Finished, review.Receipt.RecordedAt, review.Receipt.Revision));
        var last = (await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, 2, cancellationToken: ct))!;
        await Assert.That(last.Entries).IsEmpty();
        await Assert.That(last.Receipt).IsEqualTo(receipt);

        using (var response = await producer.GetAsync(HistoryPath(request.Job, work), ct))
        {
            response.EnsureSuccessStatusCode();
            using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
            await Assert.That(body.RootElement.GetProperty("entries").EnumerateArray().All(item =>
                item.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal)
                    .SequenceEqual(["outcome", "recordedAt", "revision"]))).IsTrue();
        }

        await RefusedAsync(denied, request.Job, work);
        await RefusedAsync(foreign, request.Job, work);
        await RefusedAsync(producer, request.Job with { Version = request.Job.Version + 1 }, work);
        await RefusedAsync(producer, request.Job, Guid.NewGuid());
        using (var invalid = await producer.GetAsync(HistoryPath(request.Job, work) + "?limit=201", ct))
        {
            await Assert.That(invalid.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        using (var invalid = await producer.GetAsync(HistoryPath(request.Job, work) + "?after=-1", ct))
        {
            await Assert.That(invalid.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, work)).IsTrue();
        await RefusedAsync(producer, request.Job, work);

        HttpClient Authenticated(string token)
        {
            var http = new HttpClient { BaseAddress = address };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        async Task RefusedAsync(HttpClient http, JobKeyV1 job, Guid workId)
        {
            using var response = await http.GetAsync(HistoryPath(job, workId), ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
        }

        static string HistoryPath(JobKeyV1 job, Guid workId) =>
            $"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{workId:N}/history";
    }
}
