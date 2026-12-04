using System.Net;
using System.Net.Http.Headers;

using Bifrost.Client;
using Bifrost.Contracts;

using Strategos.Durable.Allocation;
using Strategos.Execution;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task InstalledJobInputAppliesTheSameRulesAtBothAdmissionBoundaries()
    {
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled);
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var request = ToWire((await fixture.Coordinator.StartAsync(run, Json(27), window))!);
        var producer = new RemoteJobPrincipal(run.Tenant, "producer");
        var input = RemoteJobInput.Create(request.Job, request.InputSchema, FixtureFairnessJson.Default.Int32, value => value > 0);
        await using var host = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None, registeredInput: input);
        using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new("Bearer", "producer-fixture");

        await CompareAsync(request with { Job = request.Job with { Version = 2 } }, RemoteJobAdmissionDisposition.NotFound, HttpStatusCode.NotFound);
        await CompareAsync(request with { Input = Json(-1) }, RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);
        await CompareAsync(request with { InputSchema = "wrong" }, RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);
        await CompareAsync(request with { Input = Json(28) }, RemoteJobAdmissionDisposition.Conflict, HttpStatusCode.Conflict);
        var first = await input.SubmitAsync(fixture.Remote, producer, request);
        await Assert.That(first.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Admitted);
        await Assert.That(await new BifrostClient(http).SubmitAsync(request)).IsEqualTo(first.Receipt);

        async Task CompareAsync(JobRequestV1 candidate, RemoteJobAdmissionDisposition disposition, HttpStatusCode status)
        {
            await Assert.That((await input.SubmitAsync(fixture.Remote, producer, candidate)).Disposition).IsEqualTo(disposition);
            using var submit = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/jobs");
            submit.Content = new ByteArrayContent(WireJson.Serialize(candidate));
            submit.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            submit.Headers.Add("Idempotency-Key", candidate.OperationKey);
            using var response = await http.SendAsync(submit);
            await Assert.That(response.StatusCode).IsEqualTo(status);
        }
    }

    [Test]
    public async Task RouteCeilingCountsAllTenantReservationsAndReplaysAtCapacity()
    {
        string pool = "shared-" + Guid.NewGuid().ToString("N");
        var limits = new WorkflowPendingLimits(6, 4);
        await using var batch = await Fixture.StartAsync(pending: limits with { RoutePerTenant = 2 }, physicalPool: pool);
        await using var interactive = await Fixture.StartAsync(pending: limits, physicalPool: pool);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var firstRun = interactive.NewRun();
        var first = (await interactive.Coordinator.StartAsync(firstRun, Json(1), window))!;
        var contenders = await Task.WhenAll(Enumerable.Range(0, 5).Select(index =>
            batch.Coordinator.StartAsync(batch.NewRun(), Json(index), window)));
        var observed = await Task.WhenAll(contenders.Select(item => batch.ReadVisitAsync(item!.InvocationId)));
        await Assert.That(observed.Count(item => item!.PendingReserved)).IsEqualTo(1);
        await Assert.That(await batch.CountTenantPendingAsync(firstRun.Tenant)).IsEqualTo(2L);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(12), window);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(13), window);
        var replay = await interactive.Coordinator.StartAsync(firstRun, Json(1), window);
        await Assert.That(replay!.InvocationId).IsEqualTo(first.InvocationId);
        await Assert.That(await interactive.CountTenantPendingAsync(firstRun.Tenant)).IsEqualTo(4L);
        await batch.Coordinator.StartAsync(batch.NewRun("other"), Json(14), window);
        await Assert.That(await batch.CountTenantPendingAsync("other")).IsEqualTo(1L);
    }
}
