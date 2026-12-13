using Bifrost.AspNetCore;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Execution;
using Bifrost.Wolverine;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WolverineInvoiceAdoptsAnAlreadyIssuedReplacementAndRestartsItsPoll()
    {
        using var timeout = new CancellationTokenSource(ProducerProcessDeadline);
        var ct = timeout.Token;
        var compiled = Compile(approvalFirst: true, jobName: "send-invoice");
        var runner = new SupervisorRunner { LoseResponse = false };
        var rights = new InvoiceAdoptionRights();
        await using var fixture = await Fixture.StartAsync(service: compiled, supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            effects: true, effectPlan: new FixtureRerunEffectPlan(), rerunAccess: new FixtureRerunAccess(), remoteAccess: rights);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(17), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var approval = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        var visit = (await fixture.Coordinator.DecideApprovalAsync(approval.Run, approval.CursorId!.Value, decision, ct)).NextIntent!;
        var request = ToWire(visit);

        int submits = 0;
        int advanceCheckOnLineageRead = 0;
        var scratch = Directory.CreateTempSubdirectory("bifrost-invoice-adoption-");
        string dbFile = Path.Combine(scratch.FullName, "producer.sqlite");
        string requestFile = Path.Combine(scratch.FullName, "issued.json");
        var sqlite = new SqliteConnectionStringBuilder { DataSource = dbFile, Pooling = false }.ToString();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(System.Net.IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddSingleton<IRemoteWorkflowRerunLineageAccess>(rights);
        builder.Services.AddBifrostDurableRerunLineage<InvoiceAdoptionRights>();
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.Use(async (context, next) =>
        {
            if (context.Request.Path == "/bifrost/v1/jobs")
            {
                Interlocked.Increment(ref submits);
            }

            if (context.Request.Path.Value?.EndsWith("/rerun-lineage", StringComparison.Ordinal) == true &&
                Interlocked.Exchange(ref advanceCheckOnLineageRead, 0) == 1)
            {
                await ReadProducerSqliteAsync(sqlite, "UPDATE ApprovedInvoices SET CheckNumber = CheckNumber + 1", ct);
            }

            await next(context);
        });
        app.MapBifrostJobHttp();
        app.MapBifrostWorkRerunLineage();
        await app.StartAsync(ct);

        string address = app.Urls.Single();
        try
        {
            await CreateLegacyPreviewDatabaseAsync(sqlite, ct);
            await File.WriteAllBytesAsync(requestFile, WireJson.Serialize(request), ct);
            Guid firstWork;
            long reviewCheck;
            using (var producer = StartProducer("producer-fixture", "approve-invoice", dbFile, address, requestFile, "--foreground"))
            {
                var drained = DrainProducerOutputAsync(producer);
                try
                {
                    await WaitForInvoiceAsync(sqlite, ApprovedInvoicePhase.Waiting, 0, ct);
                    firstWork = (await fixture.FindReceiptAsync(visit))!.WorkId;
                    var firstClaim = (await supervisor.ClaimAsync(visit.Address, firstWork, ct))!;
                    var launch = await supervisor.AdvanceAsync(firstClaim, ct);
                    runner.Succeed(launch.LaunchId!.Value, 13);
                    await Assert.That((await supervisor.AdvanceAsync(firstClaim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
                    await fixture.Coordinator.ResumeAsync(new(visit.Address, firstWork, 1), cancellationToken: ct);
                    reviewCheck = await WaitForInvoiceAsync(sqlite, ApprovedInvoicePhase.Review, 1, ct);
                }
                finally
                {
                    await KillProducerAsync(producer);
                    await drained;
                }
            }

            await ReadProducerSqliteAsync(sqlite, "DROP TABLE ApprovedInvoiceAdoptions", ct);
            await using var ops = fixture.OpenEffectScope();
            var reruns = ops.ServiceProvider.GetRequiredService<DurableWorkReruns>();
            var issued = await reruns.IssueAsync(new() { TenantId = run.Tenant, ActorId = "operator" },
                new(visit.Address, firstWork, Guid.NewGuid(), 1, "Verified effect-free fixture."), ct);
            await Assert.That(issued.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
            var child = issued.Receipt!;
            Guid replacement = child.Allocation.WorkId;
            await Assert.That(await AdoptAsync("other-actor-fixture", replacement)).IsNotEqualTo(0);

            var invoiceInvocation = Guid.Parse(request.InvocationId);
            await WithApprovedInvoiceProducerAsync(sqlite, address, async services =>
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    ApprovedInvoiceProducer.AdoptRerunAsync(services, invoiceInvocation, Guid.NewGuid(), ct));
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    ApprovedInvoiceProducer.AdoptRerunAsync(services, invoiceInvocation, firstWork, ct));

                await ReadProducerSqliteAsync(sqlite, """
                    CREATE TRIGGER reject_local_adoption BEFORE INSERT ON ApprovedInvoiceAdoptions
                    BEGIN SELECT RAISE(ABORT, 'fixture vetoes adoption'); END
                    """, ct);
                await Assert.ThrowsAsync<DbUpdateException>(() =>
                    ApprovedInvoiceProducer.AdoptRerunAsync(services, invoiceInvocation, replacement, ct));
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM ApprovedInvoices", ct))
                    .IsEqualTo(firstWork.ToString("N"));
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM ApprovedInvoiceAdoptions", ct))
                    .IsEqualTo(0L);
                await ReadProducerSqliteAsync(sqlite, "DROP TRIGGER reject_local_adoption", ct);

                Volatile.Write(ref advanceCheckOnLineageRead, 1);
                await ApprovedInvoiceProducer.AdoptRerunAsync(services, invoiceInvocation, replacement, ct);
                await Assert.That(Volatile.Read(ref advanceCheckOnLineageRead)).IsEqualTo(0);
                await ApprovedInvoiceProducer.AdoptRerunAsync(services, invoiceInvocation, replacement, ct);
            }, ct);
            var original = WireJson.Deserialize<ReceiptV1>((byte[])(await ReadProducerSqliteAsync(sqlite,
                "SELECT OriginalReceipt FROM ApprovedInvoiceAdoptions", ct))!);
            var adopted = WireJson.Deserialize<ReceiptV1>((byte[])(await ReadProducerSqliteAsync(sqlite,
                "SELECT ReplacementReceipt FROM ApprovedInvoiceAdoptions", ct))!);
            await Assert.That(original.WorkId).IsEqualTo(firstWork.ToString("N"));
            await Assert.That(original.InvocationId).IsEqualTo(request.InvocationId);
            await Assert.That(adopted.WorkId).IsEqualTo(replacement.ToString("N"));
            await Assert.That(adopted.InvocationId).IsEqualTo(child.Child.InvocationId.ToString("N"));
            var stored = (byte[])(await ReadProducerSqliteAsync(sqlite, "SELECT Request FROM ApprovedInvoices", ct))!;
            await Assert.That(stored.AsSpan().SequenceEqual(WireJson.Serialize(request))).IsTrue();

            var childClaim = (await supervisor.ClaimAsync(child.Child, replacement, ct))!;
            var childLaunch = await supervisor.AdvanceAsync(childClaim, ct);
            runner.Succeed(childLaunch.LaunchId!.Value, 27);
            await Assert.That((await supervisor.AdvanceAsync(childClaim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            using (var restarted = StartProducer("producer-fixture", "run", dbFile, address))
            {
                var drained = DrainProducerOutputAsync(restarted);
                try
                {
                    await WaitForInvoiceAsync(sqlite, ApprovedInvoicePhase.Sent, 1, ct, reviewCheck + 1);
                    await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM ApprovedInvoices", ct))
                        .IsEqualTo(replacement.ToString("N"));
                }
                finally
                {
                    await KillProducerAsync(restarted);
                    await drained;
                }
            }

            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2);
            await Assert.That(Volatile.Read(ref submits)).IsEqualTo(1);
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
            scratch.Delete(recursive: true);
        }

        async Task<int> AdoptAsync(string token, Guid childId)
        {
            using var process = StartProducer(token, "adopt-rerun", dbFile, address, request.InvocationId, childId.ToString("N"));
            var output = process.StandardOutput.ReadToEndAsync(ct);
            var error = process.StandardError.ReadToEndAsync(ct);
            await process.WaitForExitAsync(ct);
            if (process.ExitCode != 0)
            {
                Console.WriteLine(await output);
                Console.WriteLine(await error);
            }

            return process.ExitCode;
        }
    }

    private sealed class InvoiceAdoptionRights : IRemoteWorkflowVisitAccess, IRemoteWorkflowRerunLineageAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && (!submit || principal.ActorId == "producer"));

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent replacement, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == replacement.Run.Tenant && principal.ActorId == "producer");
    }
}
