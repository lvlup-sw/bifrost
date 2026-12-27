using System.Net;
using System.Net.Http.Headers;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkerLaunchHistoryReadsCommittedSupervisorRetriesThroughAuthorizedHttp()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var compiled = Compile(supervisedRetry: true);
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var options = new AllocationLimits { Pool = 4, PerTenant = 4, ReceiptRetention = TimeSpan.FromMicroseconds(1) };
        await using var fixture = await Fixture.StartAsync(service: compiled, supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            allocationLimits: options);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddBifrostDurableWorkerLaunchHistory();
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);

        using var http = Authenticated("producer-fixture");
        using var wrongActor = Authenticated("other-actor-fixture");
        using var wrongTenant = Authenticated("other-tenant-fixture");
        var client = new BifrostClient(http);
        var claim = await StartSupervisedAsync(fixture);
        var visit = ((await fixture.ReadVisitAsync(claim.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent;
        var job = ToWire(visit).Job;
        var workId = claim.WorkId;

        fixture.Fault.Cut(ExecutionTransaction.Admit, "supervisor-launch-reserved");
        await Assert.ThrowsAsync<FixtureFault>(() => supervisor.AdvanceAsync(claim, ct));
        var empty = (await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(empty.Entries).IsEmpty();
        await Assert.That(runner.StartCount).IsEqualTo(0);

        var first = (await supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        var active = ((await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries.Single();
        await Assert.That(active.State).IsEqualTo(JobWorkerLaunchStateV1.Reserved);
        await Assert.That(active.ReservedAt.HasValue).IsTrue();
        await Assert.That(active.ClosedAt).IsNull();

        runner.Fail(first);
        await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var waiting = TestValue.Required(await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, cancellationToken: ct)).Entries.Single();
        await Assert.That(waiting.State).IsEqualTo(JobWorkerLaunchStateV1.Closed);
        await Assert.That(waiting.Outcome).IsEqualTo(OutcomeKindV1.Failed);
        await Assert.That(waiting.ClosedAt.HasValue).IsTrue();
        await Assert.That(waiting.RetryAt.HasValue).IsTrue();
        await Assert.That(((await client.FindAttemptHistoryV2ByWorkIdAsync(job, workId, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries.Single().Kind)
            .IsEqualTo(JobAttemptEventKindV2.Claimed);

        var second = (await supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Fail(second);
        await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var page = (await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, limit: 1, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(page.Receipt).IsEqualTo(empty.Receipt);
        await Assert.That(page.Entries.Single()).IsEqualTo(waiting);
        await Assert.That(page.NextAfter).IsEqualTo(1L);
        var last = (await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, after: TestValue.Required(page.NextAfter),
            limit: 1, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(last.Entries.Single().LaunchId).IsEqualTo(second.ToString("N"));
        await Assert.That(last.Entries.Single().Number).IsEqualTo(2L);
        await Assert.That(last.Entries.Single().RetryAt).IsNull();
        await Assert.That(last.NextAfter).IsNull();

        await Assert.That(await fixture.RemoveSupervisorLaunchTimestampsAsync(first)).IsTrue();
        var historical = ((await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, limit: 1, cancellationToken: ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries.Single();
        await Assert.That(historical).IsEqualTo(waiting with { ReservedAt = null, ClosedAt = null });
        foreach (var denied in new[] { wrongActor, wrongTenant })
        {
            await Assert.That(await new BifrostClient(denied).FindWorkerLaunchHistoryByWorkIdAsync(job, workId, cancellationToken: ct)).IsNull();
        }

        using var malformed = await http.GetAsync($"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{workId:N}/launches?after=1&after=2", ct);
        await Assert.That(malformed.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(malformed.Headers.CacheControl?.NoStore).IsTrue();
        await Assert.That(await fixture.PruneReceiptAsync(claim.Address.Tenant, workId)).IsTrue();
        await Assert.That(await client.FindWorkerLaunchHistoryByWorkIdAsync(job, workId, cancellationToken: ct)).IsNull();

        HttpClient Authenticated(string token)
        {
            var authenticated = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            authenticated.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return authenticated;
        }
    }
}
