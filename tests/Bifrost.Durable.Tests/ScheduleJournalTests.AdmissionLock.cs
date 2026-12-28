using System.Text.Json;
using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    // NOWAIT makes the pre-fix lock inversion a deterministic PostgreSQL 55P03.
    [Test]
    public async Task BlockedPoolDoesNotHoldTheOccurrenceAndAStolenLeaseRollsBackAdmission()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(ct);
        var spec = ScheduleAt(now);
        await journal.RegisterAsync(spec, ct);
        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now, 1, ct)).Single();
        await journal.ReconcileAsync(wake, now, ct);
        var claim = (await journal.ClaimAsync(spec.Scope.Service, now, TimeSpan.FromSeconds(10), ct))!;
        var route = new DurableJobRoute(Digest, Job, "lock-" + Guid.NewGuid().ToString("N"), new() { Pool = 2, PerTenant = 2 });
        var payload = JsonSerializer.SerializeToElement("authorized input");
        await using var blockerScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var blocker = blockerScope.Connection;
        await using (var create = new NpgsqlCommand("INSERT INTO bifrost_allocation.pool(pool) VALUES($1)", blocker))
        {
            PgParamBuilder.For(create.Parameters).Text(route.Pool);
            await create.ExecuteNonQueryAsync(ct);
        }

        await using var tx = await blocker.BeginTransactionAsync(ct);
        await using (var take = new NpgsqlCommand("SELECT pool FROM bifrost_allocation.pool WHERE pool=$1 FOR UPDATE", blocker, tx))
        {
            PgParamBuilder.For(take.Parameters).Text(route.Pool);
            await take.ExecuteScalarAsync(ct);
        }

        var waiting = journal.AdmitAsync(claim, route, payload, now, TimeSpan.FromSeconds(1), ct);
        await using var observerScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var observer = observerScope.Connection;
        await using (var observe = new NpgsqlCommand("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))", observer))
        {
            PgParamBuilder.For(observe.Parameters).Int(blocker.ProcessID);
            while (!Equals(await observe.ExecuteScalarAsync(ct), true)) await Task.Delay(10, ct);
        }

        ScheduleDeliveryClaim next;
        try
        {
            await using (var probe = new NpgsqlCommand("SELECT id FROM bifrost_schedule.occurrence WHERE id=$1 FOR UPDATE NOWAIT", observer))
            {
                PgParamBuilder.For(probe.Parameters).Text(claim.Occurrence.Id);
                await Assert.That((string?)await probe.ExecuteScalarAsync(ct)).IsEqualTo(claim.Occurrence.Id);
            }

            next = (await journal.ClaimAsync(spec.Scope.Service, now.AddSeconds(11), TimeSpan.FromMinutes(1), ct))!;
            await Assert.That(next.Token).IsNotEqualTo(claim.Token);
        }
        finally
        {
            await tx.RollbackAsync(CancellationToken.None);
        }

        await Assert.That(await waiting).IsNull();
        var prior = await journal.ReadOccurrenceAsync(spec.Scope, claim.Occurrence.Id, ct);
        await Assert.That(prior!.WorkId).IsNull();
        await Assert.That(prior.Status).IsEqualTo(WorkflowOccurrenceStatus.Pending);
        var admitted = (await journal.AdmitAsync(next, route, payload, now.AddSeconds(11), TimeSpan.FromSeconds(1), ct))!;
        await Assert.That(admitted.Value.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await journal.ReadOccurrenceAsync(spec.Scope, claim.Occurrence.Id, ct))!.WorkId).IsEqualTo(admitted.Value.Receipt!.WorkId);
    }
}
