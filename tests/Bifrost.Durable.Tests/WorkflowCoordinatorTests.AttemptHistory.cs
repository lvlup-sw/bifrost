using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AuthorizedAttemptHistoryRecordsRealGrantsAndOnlyObservedExpirations()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled,
            allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var run = fixture.NewRun();
        var visit = (await fixture.StageDispatchAsync(run, Json(13), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var request = ToWire(visit);
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct);
        using var producer = Auth("producer-fixture");
        using var otherActor = Auth("other-actor-fixture");
        using var otherTenant = Auth("other-tenant-fixture");
        var client = new BifrostClient(producer);
        var receipt = await client.SubmitAsync(request, ct);
        var work = Guid.ParseExact(receipt.WorkId, "N");
        await Assert.That(await fixture.RollBackClaimAsync(run.Tenant, work)).IsNotNull();
        var before = (await client.FindAttemptHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(before.Receipt).IsEqualTo(receipt);
        await Assert.That(before.Entries).IsEmpty();

        var oldLease = (await fixture.ClaimAsync(run.Tenant, work, TimeSpan.FromMicroseconds(1))) ?? throw new InvalidOperationException("Expected non-null value.");
        var claimed = (await client.FindAttemptHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claimed.Entries.Single().Kind).IsEqualTo(JobAttemptEventKindV1.Claimed);
        var replacement = (await fixture.ClaimAsync(run.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(replacement.LeaseId).IsNotEqualTo(oldLease.LeaseId);
        await Assert.That(await fixture.ClaimAsync(run.Tenant, work)).IsNull();
        var first = (await client.FindAttemptHistoryByWorkIdAsync(request.Job, work, limit: 2, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(first.Receipt).IsEqualTo(receipt);
        await Assert.That(first.Entries.Select(item => item.Sequence)).IsEquivalentTo([1L, 2L]);
        await Assert.That(first.Entries.Select(item => item.Attempt).SequenceEqual([1L, 1L])).IsTrue();
        await Assert.That(first.Entries.Select(item => item.Kind)
            .SequenceEqual([JobAttemptEventKindV1.Claimed, JobAttemptEventKindV1.Expired])).IsTrue();
        await Assert.That(first.NextAfter).IsEqualTo(2L);
        var last = TestValue.Required(
            await client.FindAttemptHistoryByWorkIdAsync(request.Job, work, TestValue.Required(first.NextAfter), 2, ct));
        await Assert.That(last.Entries.Single().Sequence).IsEqualTo(3L);
        await Assert.That(last.Entries.Single().Attempt).IsEqualTo(2L);
        await Assert.That(last.Entries.Single().Kind).IsEqualTo(JobAttemptEventKindV1.Claimed);
        await Assert.That(last.NextAfter).IsNull();

        using (var response = await producer.GetAsync(PathFor(work), ct))
        {
            response.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
            await Assert.That(json.RootElement.GetProperty("entries").EnumerateArray().All(HasExpectedFields)).IsTrue();
        }

        static bool HasExpectedFields(JsonElement item) =>
            item.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal)
                .SequenceEqual(["attempt", "kind", "recordedAt", "sequence"]);

        await Refused(otherActor, work);
        await Refused(otherTenant, work);
        await Refused(producer, Guid.NewGuid());
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        var result = new DurableTypedResult(Schema, Json(22));
        await Assert.That((await fixture.Writer.CompleteAsync(visit.Address, work, oldLease.LeaseId, success, result, ct)).Status)
            .IsEqualTo(OutcomeStatus.Stale);

        fixture.Fault.Cut(ExecutionTransaction.Outcome, "outcome");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(visit.Address, work, replacement.LeaseId, success, result, ct));
        var rolledBack = (await client.FindAttemptHistoryV2ByWorkIdAsync(request.Job, work, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(rolledBack.Entries.Select(item => item.Kind))
            .IsEquivalentTo([JobAttemptEventKindV2.Claimed, JobAttemptEventKindV2.Expired, JobAttemptEventKindV2.Claimed]);
        await Assert.That(rolledBack.Entries.All(item => item.OutcomeRevision is null)).IsTrue();
        await Assert.That(((await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries).IsEmpty();

        var outcome = await fixture.Writer.CompleteAsync(visit.Address, work, replacement.LeaseId, success, result, ct);
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That((await fixture.Writer.CompleteAsync(visit.Address, work, replacement.LeaseId, success, result, ct)).Status)
            .IsEqualTo(OutcomeStatus.Duplicate);
        var claimAndCursor = (await client.FindAttemptHistoryV2ByWorkIdAsync(request.Job, work, 2, 1, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claimAndCursor.NextAfter).IsEqualTo(3L);
        await Assert.That(claimAndCursor.Entries.Single().Kind).IsEqualTo(JobAttemptEventKindV2.Claimed);
        var finished = TestValue.Required(
            await client.FindAttemptHistoryV2ByWorkIdAsync(request.Job, work, TestValue.Required(claimAndCursor.NextAfter), 1, ct));
        var committedOutcome = TestValue.Required(await client.FindOutcomeHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct)).Entries.Single();
        await Assert.That(finished.Receipt).IsEqualTo(receipt);
        await Assert.That(finished.Entries.Single()).IsEqualTo(new JobAttemptEventV2(
            4, 2, JobAttemptEventKindV2.Finished, committedOutcome.RecordedAt, committedOutcome.Revision));
        await Assert.That(finished.NextAfter).IsNull();
        await Assert.That(((await client.FindAttemptHistoryByWorkIdAsync(request.Job, work, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries.Length).IsEqualTo(3);

        using (var response = await producer.GetAsync(PathFor(work, v2: true) + "?after=3", ct))
        {
            response.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
            await Assert.That(json.RootElement.GetProperty("entries").EnumerateArray().Single().EnumerateObject()
                .Select(property => property.Name).Order(StringComparer.Ordinal)
                .SequenceEqual(["attempt", "kind", "outcomeRevision", "recordedAt", "sequence"])).IsTrue();
        }

        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        await Refused(otherActor, work, v2: true);
        await Refused(otherTenant, work, v2: true);
        await Refused(producer, Guid.NewGuid(), v2: true);
        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, work)).IsTrue();
        await Refused(producer, work);
        await Refused(producer, work, v2: true);

        HttpClient Auth(string token)
        {
            var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        string PathFor(Guid id, bool v2 = false) =>
            $"bifrost/v1/jobs/by-work/{request.Job.Service}/{request.Job.Job}/{request.Job.Version}/{id:N}/attempts{(v2 ? "/v2" : "")}";

        async Task Refused(HttpClient http, Guid id, bool v2 = false)
        {
            using var response = await http.GetAsync(PathFor(id, v2), ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
        }
    }
}
