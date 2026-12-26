using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;

using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OperatorOnlyHostClosesAVisitWithoutAllocatingWorkOrResolvingAWorker()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var run = fixture.NewRun();
        var intent = await StageEffectIntentAsync(fixture, run, DateTimeOffset.UtcNow.AddMinutes(-1));
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Status).IsEqualTo(AdmissionStatus.Expired);
        var stored = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.ExecuteEffectFixtureSqlAsync("""
            INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority)
            SELECT tenant, invocation_id, pool, 0 FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2
            """, intent.Run.Tenant, intent.InvocationId);

        var schema = "operator" + Guid.NewGuid().ToString("N");
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
        {
            options.UseBifrostWorkflowPostgresql(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."),
                new DurableWorkflowSchemas { Documents = fixture.Documents.Options.DatabaseSchemaName, Messages = schema + "msg", Queues = schema + "queue" });
            options.Discovery.DisableConventionalDiscovery();
            options.Services.AddBifrostWorkflowEffects([]);
        }).Build();
        await host.Services.MigrateBifrostWorkflowStorageAsync();
        await host.StartAsync();
        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            await Assert.That(services.GetService<DurableDispatcher>()).IsNull();
            await Assert.That(services.GetService<DurableCoordinator>()).IsNull();
            await Assert.That(services.GetService<IDurableResultReader>()).IsNull();
            await Assert.That(services.GetService<IIsolatedWorkerLauncher>()).IsNull();

            var journal = services.GetRequiredService<WorkflowEffectJournal>();
            var effect = (await journal.OpenPreAdmissionReviewAsync(intent.Address)).Case ?? throw new InvalidOperationException("Expected non-null value.");
            var decision = Decision(effect, new WorkflowEffectObservation.ProvenNotApplied("admission expired", 0));
            var closure = new WorkflowPreAdmissionClosure(stored.Revision, intent.CursorId, intent.Node);
            var result = await journal.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure);
            await Assert.That(result.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            await Assert.That(result.WorkflowRevision).IsEqualTo(stored.Revision + 1);
            await Assert.That(result.WorkRevision).IsNull();
            await Assert.That(await journal.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure)).IsEqualTo(result);
            var audit = await journal.FindDecisionAuditAsync(intent.Address, effect.Id, decision.DecisionId);
            await Assert.That((audit ?? throw new InvalidOperationException("Expected non-null value.")).Receipt).IsEqualTo(result);
            await Assert.That(audit.Observation).IsEqualTo(decision.Observation);
            await Assert.That(audit.RecordedAt >= effect.CreatedAt).IsTrue();
            await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.Phase).IsEqualTo(DispatchPhase.Completed);
            await Assert.That((await fixture.ReadRunAsync(run))?.CurrentInvocation).IsNull();
            await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();
            await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync("""
                SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2
                """, intent.Run.Tenant, intent.InvocationId)).IsEqualTo((object)0L);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
