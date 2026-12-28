using System.Net;
using System.Net.Http.Headers;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task InstalledJobInputAppliesTheSameRulesAtBothAdmissionBoundaries()
    {
        var compiled = Compile();
        var declared = compiled.Dispatcher.Jobs.Single();
        var key = new JobKeyV1(compiled.Dispatcher.Header.ServiceKey, declared.Key.Name, declared.Key.Version);
        int minimum = 1;
        var input = RemoteJobInput.Create(key, declared.InputSchema, FixtureFairnessJson.Default.Int32, value => value >= minimum);
        await using var fixture = await Fixture.StartAsync(service: compiled, typedInput: input,
            allocationLimits: new() { Pool = 4, PerTenant = 4, MaximumAdmissionWindow = TimeSpan.FromMinutes(10), ReceiptRetention = TimeSpan.FromHours(1) });
        var direct = fixture.TypedAdmission(key);
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var request = ToWire((await fixture.StageDispatchAsync(run, Json(27), window)) ?? throw new InvalidOperationException("Expected non-null value."));
        var producer = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        await using var host = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None, registeredInput: input);
        using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new("Bearer", "producer-fixture");

        await CompareAsync(request with { Job = request.Job with { Version = 2 } }, RemoteJobAdmissionDisposition.NotFound, HttpStatusCode.NotFound);
        await CompareAsync(request with { Input = Json(-1) }, RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);
        await CompareAsync(request with { InputSchema = "wrong" }, RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);
        await CompareAsync(request with { Input = Json(28) }, RemoteJobAdmissionDisposition.Conflict, HttpStatusCode.Conflict);
        var first = await direct.SubmitAsync(producer, request);
        await Assert.That(first.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Admitted);
        await Assert.That(await new BifrostClient(http).SubmitAsync(request)).IsEqualTo(first.Receipt);
        minimum = 100;
        await Assert.That(await new BifrostClient(http).SubmitAsync(request)).IsEqualTo(first.Receipt);
        await Assert.That((await direct.SubmitAsync(producer, request)).Receipt).IsEqualTo(first.Receipt);
        await Assert.That((await direct.FindReceiptAsync(producer, request)).Receipt).IsEqualTo(first.Receipt);
        await Assert.That((await direct.SubmitAsync(producer with { ActorId = "denied" }, request)).Receipt).IsNull();
        await CompareAsync(request with { Input = Json(28) }, RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);

        minimum = 1;
        var rejected = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(-1), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        await CompareAsync(ToWire(rejected), RemoteJobAdmissionDisposition.InvalidPayload, HttpStatusCode.BadRequest);
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNull();
        minimum = -1;
        http.DefaultRequestHeaders.Authorization = new("Bearer", "duplicate-subject-fixture");
        await PostAsync(ToWire(rejected), HttpStatusCode.Forbidden);
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNull();
        http.DefaultRequestHeaders.Authorization = new("Bearer", "mismatched-sub-fixture");
        await PostAsync(ToWire(rejected), HttpStatusCode.Forbidden);
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNull();
        http.DefaultRequestHeaders.Authorization = new("Bearer", "raw-sub-fixture");
        await PostAsync(ToWire(rejected), HttpStatusCode.Accepted);
        http.DefaultRequestHeaders.Authorization = new("Bearer", "producer-fixture");
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNotNull();
        minimum = 1;
        var expired = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(9), Inputs(DateTimeOffset.UtcNow.AddMilliseconds(450)))) ?? throw new InvalidOperationException("Expected non-null value.");
        await Task.Delay(550);
        await PostAsync(ToWire(expired), HttpStatusCode.Gone);
        await Assert.That(await fixture.FindReceiptAsync(expired)).IsNull();
        var far = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(10), Inputs(DateTimeOffset.UtcNow.AddHours(2)))) ?? throw new InvalidOperationException("Expected non-null value.");
        await PostAsync(ToWire(far), HttpStatusCode.UnprocessableEntity);
        await Assert.That(await fixture.FindReceiptAsync(far)).IsNull();

        async Task CompareAsync(JobRequestV1 candidate, RemoteJobAdmissionDisposition disposition, HttpStatusCode status)
        {
            await Assert.That((await direct.SubmitAsync(producer, candidate)).Disposition).IsEqualTo(disposition);
            await PostAsync(candidate, status);
        }

        async Task PostAsync(JobRequestV1 candidate, HttpStatusCode status)
        {
            using var submit = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/jobs");
            submit.Content = new ByteArrayContent(WireJson.Serialize(candidate));
            submit.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            submit.Headers.Add("Idempotency-Key", candidate.OperationKey);
            using var response = await http.SendAsync(submit);
            await Assert.That(response.StatusCode).IsEqualTo(status);
        }
    }

    [Test]
    public async Task PoolCensusCountsOnlyTheAuthorizedTenantAndSeparatesWaitingAdmissionFromRunningWork()
    {
        var compiled = Compile();
        string pool = "census-" + Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, countAccess: new FixtureCountAccess(pool));
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        var job = ToWire(first).Job;
        await using var host = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None);
        using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new("Bearer", "producer-fixture");
        var client = new BifrostClient(http);
        async Task<JobTenantCountsV1> ReadAsync() => (await client.ReadTenantCountsAsync(job, first.Run.Tenant, pool)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await ReadAsync()).ReservedPending).IsEqualTo(1L);
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.StageDispatchAsync(fixture.NewRun("other-tenant"), Json(2), inputs);
        var unknown = await (fixture.TenantCounts ?? throw new InvalidOperationException("Expected non-null value.")).ReadAsync(new() { TenantId = first.Run.Tenant, ActorId = "producer" }, job with { Version = job.Version + 1 }, pool);
        await Assert.That(unknown).IsNull();
        var admitted = await ReadAsync();
        await Assert.That(admitted.ReservedPending).IsEqualTo(0L);
        await Assert.That(admitted.AdmittedPending).IsEqualTo(1L);
        var lease = (await fixture.ClaimAsync(first.Run.Tenant, receipt.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await ReadAsync()).Running).IsEqualTo(1L);
        await fixture.Writer.CompleteAsync(first.Address, receipt.WorkId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded), new(Schema, Json(10)));
        var finished = await ReadAsync();
        await Assert.That(finished.Running).IsEqualTo(0L);
        await Assert.That(finished.Succeeded).IsEqualTo(1L);
        http.DefaultRequestHeaders.Authorization = new("Bearer", "other-actor-fixture");
        var denied = await Assert.ThrowsAsync<HttpRequestException>(() => client.ReadTenantCountsAsync(job, first.Run.Tenant, pool));
        await Assert.That(denied!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
    }

    private sealed class FixtureCountAccess(string pool) : IRemoteTenantCountAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" && principal.TenantId == "tenant-test" && physicalPool == pool);
    }

    [Test]
    public async Task RouteCeilingCountsAllTenantReservationsAndReplaysAtCapacity()
    {
        string pool = "shared-" + Guid.NewGuid().ToString("N");
        var limits = new WorkflowPendingLimits { Pool = 6, PerTenant = 4 };
        var policy = new AllocationLimits { Pool = 1, PerTenant = 1 };
        await using var batch = await Fixture.StartAsync(pending: limits with { RoutePerTenant = 2 }, physicalPool: pool, allocationLimits: policy);
        await using var interactive = await Fixture.StartAsync(pending: limits with { RoutePerTenant = 4 }, physicalPool: pool, allocationLimits: policy);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var firstRun = interactive.NewRun();
        var first = (await interactive.Coordinator.StartAsync(firstRun, Json(1), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var admitted = await Task.WhenAll(Enumerable.Range(0, 5).Select(async index =>
        {
            var contender = batch.NewRun();
            try
            {
                var intent = await batch.Coordinator.StartAsync(contender, Json(index), window);
                await Assert.That(intent).IsNotNull();
                return true;
            }
            catch (WorkflowKernel.QueueFullException)
            {
                await Assert.That(await batch.ReadRunAsync(contender)).IsNull();
                return false;
            }
        }));
        await Assert.That(admitted.Count(value => value)).IsEqualTo(1);
        await Assert.That(await batch.CountTenantPendingAsync(firstRun.Tenant)).IsEqualTo(2L);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(12), window);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(13), window);
        var replay = await interactive.Coordinator.StartAsync(firstRun, Json(1), window);
        await Assert.That((replay ?? throw new InvalidOperationException("Expected non-null value.")).InvocationId).IsEqualTo(first.InvocationId);
        await Assert.That(await interactive.CountTenantPendingAsync(firstRun.Tenant)).IsEqualTo(4L);
        await batch.Coordinator.StartAsync(batch.NewRun("other"), Json(14), window);
        await Assert.That(await batch.CountTenantPendingAsync("other")).IsEqualTo(1L);
    }

    [Test]
    public async Task ClassWatermarksRejectBatchBeforeThePoolIsFullAndKeepHeadroomForInteractive()
    {
        string pool = "classes-" + Guid.NewGuid().ToString("N");
        var limits = new WorkflowPendingLimits { Pool = 4, PerTenant = 4, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } };
        await using var batch = await Fixture.StartAsync(pending: limits, physicalPool: pool, workClass: WorkflowWorkClass.Batch);
        await using var interactive = await Fixture.StartAsync(pending: limits, physicalPool: pool, workClass: WorkflowWorkClass.Interactive);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await batch.Coordinator.StartAsync(batch.NewRun(), Json(0), window);
        await batch.Coordinator.StartAsync(batch.NewRun(), Json(1), window);
        var refused = batch.NewRun();
        await Assert.ThrowsAsync<WorkflowKernel.QueueFullException>(() => batch.Coordinator.StartAsync(refused, Json(2), window));
        await Assert.That(await batch.ReadRunAsync(refused)).IsNull();
        await Assert.That(await batch.CountTenantPendingAsync(refused.Tenant)).IsEqualTo(2L);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(10), window);
        await interactive.Coordinator.StartAsync(interactive.NewRun(), Json(11), window);
        await Assert.That(await interactive.CountTenantPendingAsync(interactive.NewRun().Tenant)).IsEqualTo(4L);
    }

    [Test]
    public async Task RunsCarryTheCallersWorkClassAheadOfTheRouteClass()
    {
        var limits = new WorkflowPendingLimits { Pool = 4, PerTenant = 4, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } };
        await using var fixture = await Fixture.StartAsync(pending: limits, workClass: WorkflowWorkClass.Default);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), window, WorkflowWorkClass.Batch);
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window, WorkflowWorkClass.Batch);
        var refused = fixture.NewRun();
        await Assert.ThrowsAsync<WorkflowKernel.QueueFullException>(() =>
            fixture.Coordinator.StartAsync(refused, Json(2), window, WorkflowWorkClass.Batch));
        await Assert.That(await fixture.ReadRunAsync(refused)).IsNull();
        await Assert.That(await fixture.CountTenantPendingAsync(refused.Tenant)).IsEqualTo(2L);

        var run = fixture.NewRun();
        var interactive = (await fixture.Coordinator.StartAsync(run, Json(10), window, WorkflowWorkClass.Interactive)) ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(11), window, WorkflowWorkClass.Interactive);
        await Assert.That(((await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.")).CurrentInvocation).IsEqualTo(interactive.InvocationId);
        await Assert.That(TestValue.Required(await fixture.ReadRunAsync(run)).WorkClass).IsEqualTo(WorkflowWorkClass.Interactive);
        await Assert.That(await fixture.CountTenantPendingAsync(run.Tenant)).IsEqualTo(4L);
        var repeated = await fixture.Coordinator.StartAsync(run, Json(10), window, WorkflowWorkClass.Batch);
        await Assert.That(repeated?.InvocationId).IsEqualTo(interactive.InvocationId);
        await Assert.That(TestValue.Required(await fixture.ReadRunAsync(run)).WorkClass).IsEqualTo(WorkflowWorkClass.Interactive);
    }

    [Test]
    public async Task ClassWatermarksMustIncreaseFromBatchToInteractive()
    {
        await Assert.That(new DurableClassWatermarks { Batch = 0.29 }.Ceiling(100, PoolWorkClass.Batch)).IsEqualTo(29);
        await Assert.That(new DurableClassWatermarks { Batch = 0.01 }.Ceiling(10, PoolWorkClass.Batch)).IsEqualTo(1);
        await Assert.That(() => new DurableClassWatermarks { Batch = 0.9, Default = 0.5 }.Validate()).Throws<ArgumentException>();
        await Assert.That(() => new DurableClassWatermarks { Interactive = 1.5 }.Validate()).Throws<ArgumentException>();
    }
}
