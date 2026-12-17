using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Wolverine.Runtime;
using System.Net;
using System.Net.Sockets;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task LostClaimReplyIsReconciled()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        await using var fixture = await Fixture.StartAsync(allocationLimits: new() { Pool = 1, PerTenant = 1 });
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
        var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        Guid lost = Guid.Empty;
        await CutTransactionAsync(true, async (tx, _) =>
        {
            var lease = await new PostgresAllocator().ClaimAsync(tx, run.Tenant, work, TimeSpan.FromSeconds(2), ct);
            lost = lease!.LeaseId;
        }, ct);
        await Assert.That(lost).IsNotEqualTo(Guid.Empty);
        await Assert.That(await fixture.ClaimAsync(run.Tenant, work)).IsNull();
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT lease_id FROM bifrost_allocation.intent WHERE work_id = $1", work)).IsEqualTo(lost);
        await Task.Delay(TimeSpan.FromMilliseconds(2050), ct);
        var races = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => fixture.ClaimAsync(run.Tenant, work)));
        var owner = races.Single(x => x is not null)!;
        await Assert.That(owner.LeaseId).IsNotEqualTo(lost);
        var stale = await fixture.Writer.CompleteAsync(intent.Address, work, lost,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(-1)), ct);
        await Assert.That(stale.Status).IsEqualTo(OutcomeStatus.Stale);
        var committed = await fixture.Writer.CompleteAsync(intent.Address, work, owner.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(6)), ct);
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT lease_id IS NULL FROM bifrost_allocation.intent WHERE work_id = $1", work) is true).IsTrue();
        var peer = await LeaseNewVisitAsync(fixture, 8);
        await Assert.That(peer.LeaseId).IsNotEqualTo(Guid.Empty);
    }

    // A fresh read and an exact duplicate prove that the original caller may flush its outbox.
    [Test]
    public async Task CompletionRecoversContinuation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        foreach (bool afterCommit in new[] { false, true })
        {
            await using var fixture = await Fixture.StartAsync(listen: true);
            var run = fixture.NewRun();
            var intent = (await fixture.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
            var work = await fixture.WaitForAsync("admission", async () =>
                (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId, ct);
            var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
            var outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
            var result = new DurableTypedResult(Schema, Json(13));
            PostgresOutcomeCompletion? staged = null;
            await CutTransactionAsync(afterCommit, async (tx, store) =>
            {
                await using var scope = fixture.OpenEffectScope();
                var services = scope.ServiceProvider;
                var transactions = new WorkflowTransactions(store, fixture.Documents, services.GetRequiredService<IWolverineRuntime>(),
                    NullLogger<WorkflowTransactions>.Instance);
                var writer = new DurableOutcomeWriter(transactions, services.GetRequiredService<PostgresAllocator>(),
                    services.GetRequiredService<IDurableResultReader>());
                staged = await writer.CompleteAsync(tx, intent.Address, work, lease.LeaseId, outcome, result, ct);
                await Assert.That(staged.Outcome.Status).IsEqualTo(OutcomeStatus.Applied);
            }, ct);
            await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, work, 1) is not null).IsEqualTo(afterCommit);
            if (!afterCommit)
            {
                await Assert.That(await CountOutcomeNoticesAsync(fixture, hosted: true)).IsEqualTo(0L);
                await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
            }

            var retry = await fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId, outcome, result, ct);
            await Assert.That(retry.Status).IsEqualTo(afterCommit ? OutcomeStatus.Duplicate : OutcomeStatus.Applied);
            if (afterCommit)
            {
                await Assert.That(retry.Receipt).IsEqualTo(staged!.Outcome.Receipt);
                await staged.Commit.AfterCommitAsync();
                await staged.Commit.AfterCommitAsync();
            }

            var next = await fixture.WaitForAsync("delivered continuation", async () =>
                await fixture.CountIntentsAsync(run) == 2 ? (await fixture.ReadRunAsync(run))?.CurrentInvocation : null, ct);
            await Assert.That(next).IsNotEqualTo(intent.InvocationId);
            await fixture.WaitForAsync("notice settled", async () => await CountOutcomeNoticesAsync(fixture, hosted: true) == 0 ? next : null, ct);
            await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(1);
            await Assert.That((await fixture.Coordinator.ResumeAsync(new(intent.Address, work, 1))).Disposition)
                .IsEqualTo(ContinuationDisposition.Ignored);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
            await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, work, 2)).IsNull();
        }
    }

    private static async Task CutTransactionAsync(bool afterCommit, Func<NpgsqlTransaction, NpgsqlDataSource, Task> stage, CancellationToken ct)
    {
        var database = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)) { Pooling = false };
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var cut = new DropCommitReply(Guid.Empty);
        var relay = afterCommit ? cut.RelayAsync(listener, database.Host!, database.Port, ct) : Task.CompletedTask;
        if (afterCommit)
        {
            database.Host = IPAddress.Loopback.ToString();
            database.Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        }

        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await using var connection = await source.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await stage(tx, source);
        if (afterCommit)
        {
            cut.Arm();
        }
        else
        {
            await using var control = new NpgsqlConnection(database.ConnectionString);
            await control.OpenAsync(ct);
            await using var terminate = new NpgsqlCommand("SELECT pg_terminate_backend($1, 5000)", control);
            terminate.Parameters.AddWithValue(connection.ProcessID);
            await Assert.That(await terminate.ExecuteScalarAsync(ct) is true).IsTrue();
        }

        try
        {
            await tx.CommitAsync(ct);
            throw new InvalidOperationException("The commit reply was delivered.");
        }
        catch (NpgsqlException)
        {
            await relay;
        }
    }
}
