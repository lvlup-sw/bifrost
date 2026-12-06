using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution.Continuation;

using Wolverine;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OperatorOnlyHostClosesAVisitWithoutAllocatingWorkOrResolvingAWorker()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(-1))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Status).IsEqualTo(AdmissionStatus.Expired);
        var stored = (await fixture.ReadRunAsync(run))!;
        await fixture.ExecuteEffectFixtureSqlAsync("""
            INSERT INTO strategos_allocation.workflow_pending (tenant, invocation_id, pool, priority, rotates_keys)
            SELECT tenant, invocation_id, pool, 0, false FROM strategos_allocation.intent WHERE tenant = $1 AND invocation_id = $2
            """, intent.Run.Tenant, intent.InvocationId);

        var schema = "operator" + Guid.NewGuid().ToString("N");
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
        {
            options.UseStrategosWorkflowPostgresql(Environment.GetEnvironmentVariable(ConnectionVariable)!,
                fixture.Documents.Options.DatabaseSchemaName, schema + "msg", schema + "queue", DurableWorkflowDocuments.Configure);
            options.Discovery.DisableConventionalDiscovery();
            options.Services.AddStrategosWorkflowEffects([]);
        }).Build();
        await host.Services.MigrateStrategosWorkflowStorageAsync();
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
            var effect = (await journal.OpenPreAdmissionReviewAsync(intent.Address)).Case!;
            var decision = Decision(effect, new WorkflowEffectObservation.ProvenNotApplied("admission expired", 0));
            var closure = new WorkflowPreAdmissionClosure(stored.Revision, intent.CursorId, intent.Node);
            var result = await journal.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure);
            await Assert.That(result.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            await Assert.That(result.WorkflowRevision).IsEqualTo(stored.Revision + 1);
            await Assert.That(result.WorkRevision).IsNull();
            await Assert.That(await journal.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure)).IsEqualTo(result);
            var audit = await journal.FindDecisionAuditAsync(intent.Address, effect.Id, decision.DecisionId);
            await Assert.That(audit!.Receipt).IsEqualTo(result);
            await Assert.That(audit.Observation).IsEqualTo(decision.Observation);
            await Assert.That(audit.RecordedAt >= effect.CreatedAt).IsTrue();
            await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.Phase).IsEqualTo(DispatchPhase.Completed);
            await Assert.That((await fixture.ReadRunAsync(run))?.CurrentInvocation).IsNull();
            await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();
            await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync("""
                SELECT count(*) FROM strategos_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2
                """, intent.Run.Tenant, intent.InvocationId)).IsEqualTo((object)0L);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
