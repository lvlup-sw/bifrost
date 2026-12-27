using System.Net;
using System.Net.Http.Headers;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkIdStatusRequiresTheCurrentActorAndRetainedExactVisit()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled,
            allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var run = fixture.NewRun();
        var intent = (await fixture.StageDispatchAsync(run, Json(8), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var request = ToWire(intent);
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct);
        var address = new Uri(app.Urls.Single());
        using var producer = Authenticated("producer-fixture");
        using var denied = Authenticated("other-actor-fixture");
        using var foreign = Authenticated("other-tenant-fixture");
        var client = new BifrostClient(producer);

        var receipt = await client.SubmitAsync(request, ct);
        var workId = Guid.ParseExact(receipt.WorkId, "N");
        var pending = await client.FindStatusByWorkIdAsync(request.Job, workId, ct);
        await Assert.That(pending).IsEqualTo(new JobStatusV1(1, receipt, JobStateV1.Pending, 0));
        await Assert.That(await client.FindStatusAsync(request, ct)).IsEqualTo(pending);

        await RefusedAsync(denied, request.Job, workId);
        await RefusedAsync(foreign, request.Job, workId);
        await RefusedAsync(producer, request.Job with { Version = request.Job.Version + 1 }, workId);
        await RefusedAsync(producer, request.Job, Guid.NewGuid());

        var lease = (await fixture.ClaimAsync(run.Tenant, workId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await client.FindStatusByWorkIdAsync(request.Job, workId, ct))
            .IsEqualTo(new JobStatusV1(1, receipt, JobStateV1.Running, 0));
        await fixture.Writer.CompleteAsync(intent.Address, workId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(19)), ct);
        var succeeded = await client.FindStatusByWorkIdAsync(request.Job, workId, ct);
        await Assert.That(succeeded).IsEqualTo(new JobStatusV1(1, receipt, JobStateV1.Succeeded, 1));
        await Assert.That(await client.FindStatusAsync(request, ct)).IsEqualTo(succeeded);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, workId)).IsTrue();
        await RefusedAsync(producer, request.Job, workId);
        await RefusedAsync(denied, request.Job, workId);
        await Assert.That(await client.FindStatusAsync(request, ct)).IsNull();

        HttpClient Authenticated(string token)
        {
            var http = new HttpClient { BaseAddress = address };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        async Task RefusedAsync(HttpClient http, JobKeyV1 job, Guid work)
        {
            using var response = await http.GetAsync($"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{work:N}/status", ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
        }
    }
}
