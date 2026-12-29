using Bifrost.Contracts;
using Bifrost.Durable;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

internal static class SubmissionPolicyProof
{
    internal static async Task VerifyImportAsync(IJobClient client, JobHandle<int, int> job,
        System.Collections.Concurrent.ConcurrentQueue<BatchRequest<int>> requests, CancellationToken ct)
    {
        int[] inputs = [1, 2, 3, 4, 101];
        foreach (int row in inputs)
            if (await client.StartJobAsync(job, row, $"row-{row}", ct) is not JobStartResult<int>.Accepted { Replayed: false })
                throw new InvalidOperationException("Bulk importer rejected an eligible row.");

        foreach (int row in inputs)
        {
            var recovered = (JobStartResult<int>.Accepted)await client.RecoverAsync(job, $"row-{row}", ct);
            var ticket = recovered.Ticket;
            while (await client.GetResultAsync(ticket, ct) is null)
                await Task.Delay(25, ct);
            var item = await client.GetBatchItemAsync(ticket, ct);
            if ((await client.GetResultAsync(ticket, ct))!.Value != row || item is not { Attempts: 1 } ||
                item.FlushReason != (row <= 3 ? "Count" : "Age"))
                throw new InvalidOperationException("One row did not recover its original group and result.");
        }

        if (requests.Count != 3 || requests.SelectMany(batch => batch.Members).Select(member => member.Id).Distinct().Count() != 5)
            throw new InvalidOperationException("Unexpected supplier requests or duplicate members.");
        Console.WriteLine("PASS bulk importer, five independent receipts from three metered requests.");
    }

    internal static async Task VerifyAsync(string database, string pool, string graph, JobHandle<int,int> job,
        Func<DurableSubmissionBinding,IHost> host, IReadOnlyDictionary<int, DurableSubmittedWork> seenWork,
        Func<int,bool> seen, CancellationToken ct)
    {
        int projections = 0;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(2);
        DateTimeOffset firstGrant = default;
        var binding = DurableSubmissionBinding.Create(graph, job, WorkerJson.Default.Int32, input =>
        {
            projections++;
            return new(input == 9002 ? DateTimeOffset.UnixEpoch : deadline,
                input == 9000 ? firstGrant : null, input == 9000 ? WorkflowWorkClass.Batch : WorkflowWorkClass.Interactive,
                input switch { 9000 => 2, 9003 => 4, _ => 1 }, ReplayExpiredClaims: input == 9004);
        });
        using var first = host(binding);
        await first.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await first.StartAsync(ct);
        await using var scope = first.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        var demand = scope.ServiceProvider.GetRequiredService<IWorkerDemandSource>();
        await using var dbScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var db = dbScope.Connection;
        await using var clock = new NpgsqlCommand("SELECT clock_timestamp()", db);
        firstGrant = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(ct))!).AddSeconds(7).AddTicks(3);
        async Task<ReceiptV1> Submit(int value) =>
            ((JobStartResult<int>.Accepted)await client.StartJobAsync(job, value, "submission-" + value, ct)).Receipt;
        static DispatchAddress Address(ReceiptV1 receipt)
        {
            var invocation = Guid.Parse(receipt.InvocationId);
            return new(receipt.TenantId, $"standalone-{invocation:N}", receipt.Generation, invocation);
        }
        var delayed = await Submit(9000);
        if (await supervisor.ClaimAsync(Address(delayed), Guid.Parse(delayed.WorkId),ct) is not null ||
            await demand.GetDemandAsync(pool, 16, ct) != new WorkerDemand(0, 0, 0))
            throw new InvalidOperationException("Delayed work was granted or counted before database eligibility.");
        await using (var tx = await db.BeginTransactionAsync(ct))
        {
            if (await new PostgresAllocator().ClaimAsync(tx, delayed.TenantId, Guid.Parse(delayed.WorkId), TimeSpan.FromSeconds(3), ct) is not null)
                throw new InvalidOperationException("The raw allocator bypassed first-grant time.");
            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        if (await client.StartJobAsync(job, 9002, "expired", ct) is not JobStartResult<int>.Rejected { Reason: JobStartFailure.Expired } ||
            await client.StartJobAsync(job, 9003, "over", ct) is not JobStartResult<int>.Rejected { Reason: JobStartFailure.InvalidRequest } ||
            await client.StartJobAsync(job, 9001, "submission-9000", ct) is not JobStartResult<int>.Rejected { Reason: JobStartFailure.Conflict })
            throw new InvalidOperationException("Exclusive deadline, immutable inputs or authored retry ceiling was bypassed.");
        var declined = await Submit(9001);
        var allowed = await Submit(9004);
        var before = projections;
        foreach (var receipt in new[] { declined, allowed })
        {
            var claim = await supervisor.ClaimAsync(Address(receipt), Guid.Parse(receipt.WorkId), ct)
                ?? throw new InvalidOperationException("Initial immediate grant missing.");
            await using var expire = new NpgsqlCommand("UPDATE bifrost_allocation.intent SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE work_id=$1 AND lease_id=$2",db);
            PgParamBuilder.For(expire.Parameters)
                .Uuid(claim.WorkId)
                .Uuid(claim.LeaseId);
            if (await expire.ExecuteNonQueryAsync(ct) != 1) throw new InvalidOperationException("Failed to expire test grant.");
        }
        await first.StopAsync(ct);
        using var second = host(DurableSubmissionBinding.Create(graph, job, WorkerJson.Default.Int32,
            _ => throw new InvalidOperationException("Issued submission consulted a changed deployment.")));
        await second.StartAsync(ct);
        await using var resumed = second.Services.CreateAsyncScope();
        var client2 = resumed.ServiceProvider.GetRequiredService<IJobClient>();
        var supervisor2 = resumed.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        if (await client2.StartJobAsync(job, 9000, "submission-9000", ct) is not JobStartResult<int>.Accepted { Replayed: true } replay ||
            replay.Receipt != delayed || before != projections) throw new InvalidOperationException("Restart changed issued policy.");
        foreach (var (receipt, expected) in new[] { (declined, JobStateV1.ReviewRequired), (allowed, JobStateV1.Succeeded), (delayed, JobStateV1.Succeeded) })
        {
            SupervisedClaim? claim;
            while ((claim = await supervisor2.ClaimAsync(Address(receipt), Guid.Parse(receipt.WorkId), ct)) is null) await Task.Delay(80, ct);
            if (receipt == delayed && new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(ct))!) < firstGrant)
                throw new InvalidOperationException("Delayed grant preceded original timestamp after restart.");
            while ((await client2.GetStatusAsync(job.Ticket(receipt), ct))?.State != expected)
            {
                await supervisor2.AdvanceAsync(claim, ct);
                await Task.Delay(40, ct);
            }
        }
        if (seen(9001) || seenWork[9004] is not { ReplayExpiredClaims: true, MaximumFailures: 1, WorkClass: PoolWorkClass.Interactive } ||
            seenWork[9000] is not { Tenant: "tenant", DeliveryKey: "submission-9000", WorkClass: PoolWorkClass.Batch,
                MaximumFailures: 2, HandlerId: "plain.execute", HandlerVersion: 1, ReplayExpiredClaims: false } delayedWork ||
            delayedWork.NotBefore != firstGrant || delayedWork.AdmissionDeadline != deadline)
            throw new InvalidOperationException("Recovered worker lost the exact original submitted envelope.");
        await second.StopAsync(ct);
        Console.WriteLine("PASS same-job bound immediate deadline, not-before at both claim ports and in demand, class and failure budget, rejected elevation and changed delivery, retained replay across host restart, expired-claim denied/authorized recovery and exact typed handler metadata.");
    }
}
