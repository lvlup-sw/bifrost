using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

internal static class KeyedRenewal
{
    internal static async Task VerifyAsync(string database, JobHandle<int,int> retained, JobHandle<int,int> plain,
        Func<bool,IHost> dispatcher, Func<int,Task> started, Action<int> release, CancellationToken ct)
    {
        using var producer = dispatcher(true);
        await producer.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await producer.StartAsync(ct);
        await using var origin = producer.Services.CreateAsyncScope();
        var client = origin.ServiceProvider.GetRequiredService<IJobClient>();
        async Task<ReceiptV1> Submit(IJobClient ingress, JobHandle<int,int> job, int input) =>
            ((JobStartResult<int>.Accepted)await ingress.StartJobAsync(job, input, "renew-" + input, ct)).Receipt;
        var keyedReceipt = await Submit(client, retained, 7000);
        var plainReceipt = await Submit(client, plain, 7001);
        await producer.StopAsync(ct);
        using var current = dispatcher(false);
        await current.StartAsync(ct);
        await using var scope = current.Services.CreateAsyncScope();
        var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        async Task<SupervisedClaim> Issue(ReceiptV1 receipt,int input)
        {
            var invocation = Guid.Parse(receipt.InvocationId);
            var claim = (await supervisor.ClaimAsync(new(receipt.TenantId, $"standalone-{invocation:N}", receipt.Generation, invocation), Guid.Parse(receipt.WorkId), ct))!;
            await supervisor.AdvanceAsync(claim, ct);
            await started(input);
            return claim;
        }
        var keyed = await Issue(keyedReceipt,7000);
        var other = await Issue(plainReceipt,7001);
        await using var readScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var read = readScope.Connection;
        async Task<DateTime> Expiry(SupervisedClaim claim)
        {
            await using var cmd = new NpgsqlCommand("SELECT lease_expires_at FROM bifrost_allocation.intent WHERE work_id=$1 AND lease_id=$2",read);
            PgParamBuilder.For(cmd.Parameters)
                .Uuid(claim.WorkId)
                .Uuid(claim.LeaseId);
            return (DateTime)(await cmd.ExecuteScalarAsync(ct))!;
        }
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var connection = connectionScope.Connection;
        async Task<NpgsqlTransaction> Lock()
        {
            var tx=await connection.BeginTransactionAsync(ct);
            await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('renderer',76332))",connection,tx);
            await mutex.ExecuteNonQueryAsync(ct);
            return tx;
        }
        var originalExpiry=await Expiry(keyed);
        var otherExpiry=await Expiry(other);
        await using (var held = await Lock())
        {
            var active=supervisor.AdvanceAsync(keyed,ct);
            await Task.Delay(150,ct);
            if(active.IsCompleted || await Expiry(keyed)!=originalExpiry) throw new InvalidOperationException("Busy keyed renewal extended its fence.");
            if((await supervisor.AdvanceAsync(other,ct).WaitAsync(TimeSpan.FromSeconds(3),ct)).Disposition!=SupervisorDisposition.Waiting ||
                await Expiry(other)<=otherExpiry)throw new InvalidOperationException("Unrelated work could not renew independently.");
            using var cancel=CancellationTokenSource.CreateLinkedTokenSource(ct);
            cancel.CancelAfter(TimeSpan.FromMilliseconds(150));
            try
            {
                await supervisor.AdvanceAsync(keyed,cancel.Token);
                throw new InvalidOperationException("Cancelled keyed renewal unexpectedly advanced.");
            }
            catch(OperationCanceledException) when(cancel.IsCancellationRequested && !ct.IsCancellationRequested) {}
            await held.RollbackAsync(ct);
            if((await active.WaitAsync(TimeSpan.FromSeconds(3),ct)).Disposition!=SupervisorDisposition.Waiting ||
                await Expiry(keyed)<=originalExpiry)throw new InvalidOperationException("The live original owner did not renew after release.");
        }
        await using (var held = await Lock())
        {
            var old=supervisor.AdvanceAsync(keyed,ct);
            await Task.Delay(150,ct);
            await using var expire=new NpgsqlCommand("UPDATE bifrost_allocation.intent SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE work_id=$1 AND lease_id=$2",read);
            PgParamBuilder.For(expire.Parameters)
                .Uuid(keyed.WorkId)
                .Uuid(keyed.LeaseId);
            if(await expire.ExecuteNonQueryAsync(ct)!=1 ||
                (await old.WaitAsync(TimeSpan.FromSeconds(3),ct)).Disposition!=SupervisorDisposition.LeaseLost)
                throw new InvalidOperationException("The expired owner waited for release or resurrected its lease.");
            await held.RollbackAsync(ct);
        }
        var replacement=await supervisor.ClaimAsync(keyed.Address,keyed.WorkId,ct) ?? throw new InvalidOperationException("Expired work could not be reclaimed.");
        if(replacement.LeaseId==keyed.LeaseId)throw new InvalidOperationException("Replacement reused the old lease.");
        async Task Settle(SupervisedClaim claim)
        {
            while ((await supervisor.AdvanceAsync(claim, ct)).Disposition == SupervisorDisposition.Waiting)
                await Task.Delay(10, ct);
        }
        release(7000);
        release(7001);
        await Settle(replacement);
        await Settle(other);
        var fresh=await Submit(scope.ServiceProvider.GetRequiredService<IJobClient>(),retained,7002);
        var independent=await Issue(fresh,7002);
        var before=await Expiry(independent);
        await using(var held=await Lock())
        {
            if((await supervisor.AdvanceAsync(independent,ct).WaitAsync(TimeSpan.FromSeconds(3),ct)).Disposition!=SupervisorDisposition.Waiting ||
                await Expiry(independent)<=before)throw new InvalidOperationException("The default route lost independent renewal.");
            await held.RollbackAsync(ct);
        }
        release(7002);
        await Settle(independent);
        await current.StopAsync(ct);
        Console.WriteLine("PASS pinned historical keyed renewal waits behind quota, releases unrelated work, respects cancellation and expires before release; takeover fences the old owner and a newly issued default route renews independently.");
    }
}
