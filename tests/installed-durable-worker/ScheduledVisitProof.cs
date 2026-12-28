using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

internal static class ScheduledVisitProof
{
    internal sealed record HostOptions(PostgresScheduleBindings Bindings, bool Deliver, JournalFault Fault);
    internal sealed class JournalFault : ITransactionObserver
    {
        public bool Armed { get; set; }

        public ValueTask ReachAsync(TransactionCheckpoint point, CancellationToken cancellationToken = default)
        {
            if (Armed && point is { Write: "scheduled-visit", Moment: TransactionMoment.AfterWrite })
            {
                Armed = false;
                throw new IOException("scheduled-visit-rollback");
            }
            return ValueTask.CompletedTask;
        }
    }

    // Public legacy storage-only caller stages a deferred allocation with original JSON and no execution document.
    // retained issued visit must not call this changed projection
    internal static async Task VerifyAsync(string database, string pool, CompiledService compiled, JobHandle<int,int> job,
        DurableJobRoute[] routes, Func<HostOptions,IHost> host, IReadOnlyDictionary<int,DurableSubmittedWork> invoked, CancellationToken ct)
    {
        var fault = new JournalFault();
        var service = compiled.Dispatcher.Header.ServiceKey;
        PostgresScheduleBindings Bind(Func<ScheduleOccurrence,int> projection) => new(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("test.schedule", new Schema<int>("number"), WorkerJson.Default.Int32, projection)], routes);
        var installed = Bind(DependencyJobs.ScheduledInput);
        var foreign = Bind(_ => throw new InvalidOperationException("Unregistered schedule binding executed."));
        using var first = host(new(installed, false, fault));
        await first.Services.MigrateBifrostWorkflowStorageAsync(ct);
        var journal = first.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await journal.InitializeAsync(ct);
        await first.StartAsync(ct);
        await using var scope = first.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var blocker = ((JobStartResult<int>.Accepted)await client.StartJobAsync(job, 9199, "schedule-blocker", ct)).Receipt;
        var delay = TimeSpan.FromSeconds(3);
        var live = TimeSpan.FromSeconds(30);
        var epoch = DateTimeOffset.UtcNow;
        async Task<ScheduleDeliveryClaim> Trigger(string key, bool finalize)
        {
            var definition = compiled.Dispatcher.Schedules.Single(s => s.Key == key);
            var spec = new WorkflowSchedule(new(service,"tenant",key), definition, compiled.Digest, epoch,
                TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(2)) { RejectOnFull = finalize };
            if (await journal.RegisterAsync(spec, ct) != ScheduleRegistrationOutcome.Registered) throw new InvalidOperationException("Schedule registration failed.");
            var trigger = await journal.TriggerAsync(spec.Scope, new(1,0), "manual-" + key, DateTimeOffset.UtcNow, ct);
            var claim = await journal.ClaimCompatibleAsync(service,[compiled.Digest],DateTimeOffset.UtcNow,live,ct);
            if (claim is null || claim.Occurrence.Id != trigger.OccurrenceId) throw new InvalidOperationException("Missing original manual occurrence.");
            return claim;
        }
        var rejected = await Trigger("scheduled-reject", true);
        var refused = await installed.DeliverAsync(journal, rejected, DateTimeOffset.UtcNow, delay, ct);
        if (refused?.Status != AdmissionStatus.Full ||
            (await journal.ReadOccurrenceAsync(rejected.Occurrence.Scope, rejected.Occurrence.Id, ct))?.Status != WorkflowOccurrenceStatus.Rejected)
            throw new InvalidOperationException("Definitive capacity rejection was lost.");
        var pending = await Trigger("scheduled-retry", false);
        if (await foreign.DeliverAsync(journal,pending,DateTimeOffset.UtcNow,delay,ct) is not null ||
            await installed.DeliverAsync(journal,pending with { Token = Guid.NewGuid() },DateTimeOffset.UtcNow,delay,ct) is not null)
            throw new InvalidOperationException("Unregistered projection or stale claim issued work.");
        fault.Armed = true;
        try
        {
            await installed.DeliverAsync(journal,pending,DateTimeOffset.UtcNow,delay,ct);
            throw new InvalidOperationException("Scheduled visit failure injection did not fire.");
        }
        catch (IOException failure) when (failure.Message == "scheduled-visit-rollback") {}
        await using var readScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var read = readScope.Connection;
        var invocation = new Guid(Convert.FromHexString(pending.Occurrence.Id[..32]));
        await using var check = new NpgsqlCommand("""
            SELECT NOT EXISTS(SELECT FROM bifrost_allocation.visit_record WHERE service_schema=$2 AND invocation_id=$1)
                AND NOT EXISTS(SELECT FROM bifrost_allocation.intent WHERE invocation_id=$1)
            """,read);
        PgParamBuilder.For(check.Parameters)
            .Uuid(invocation)
            .Text(pool + "doc");
        if (await check.ExecuteScalarAsync(ct) is not true) throw new InvalidOperationException("Failed schedule settlement left an issuance or allocation.");
        if ((await installed.DeliverAsync(journal,pending,DateTimeOffset.UtcNow,delay,ct))?.Status != AdmissionStatus.Full)
            throw new InvalidOperationException("Expected reversible schedule capacity rejection.");
        var older = await Trigger("scheduled-old", false);
        await using (var legacySource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database))
        {
            var legacyJournal = new PostgresWorkflowScheduleJournal(legacySource);
            var legacyRoute = routes.Single(route => route.Job.Name == job.Key.Job);
            if ((await legacyJournal.AdmitAsync(older,legacyRoute,System.Text.Json.JsonSerializer.SerializeToElement(9102),
                DateTimeOffset.UtcNow,delay,ct))?.Status != AdmissionStatus.Full)
                throw new InvalidOperationException("Legacy occurrence did not retain a pending raw intent.");
        }
        var recovery = PostgresWorkflowScheduleJournal.GetRecoveryScope(pending.Occurrence.Scope);
        var address = new DispatchAddress(recovery.Tenant,recovery.Scope,pending.Occurrence.Generation,invocation);
        if ((await scope.ServiceProvider.GetRequiredService<DurableDispatcher>().AdmitAsync(new(address),cancellationToken:ct)).Status != AdmissionStatus.UnknownInvocation)
            throw new InvalidOperationException("Generic admission bypassed the pending occurrence lease.");

        var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        var blockerId = Guid.Parse(blocker.InvocationId);
        var held = await supervisor.ClaimAsync(new(blocker.TenantId,$"standalone-{blockerId:N}",1,blockerId),Guid.Parse(blocker.WorkId),ct);
        await supervisor.AdvanceAsync(held!,ct);
        await first.StopAsync(ct);
        using var second = host(new(foreign, true, fault));
        await second.StartAsync(ct);
        var recovered = second.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await using var restarted = second.Services.CreateAsyncScope();
        var newClient = restarted.ServiceProvider.GetRequiredService<IJobClient>();
        WorkflowOccurrenceReceipt? receipt;
        while ((receipt = await recovered.ReadOccurrenceAsync(pending.Occurrence.Scope,pending.Occurrence.Id,ct))?.WorkId is null)
            await Task.Delay(80,ct);
        var work = receipt.WorkId.Value;
        while ((await newClient.GetStatusAsync(job.Ticket(work), ct))?.State != JobStateV1.Succeeded) await Task.Delay(80,ct);
        if (receipt.Status != WorkflowOccurrenceStatus.Delivered || (await newClient.GetResultAsync(job.Ticket(work), ct))?.Value != 9100 ||
            invoked[9100] is not { ScheduleKey: "scheduled-retry", FinalizeOnFull: false, HandlerId: "plain.execute", Tenant: "tenant" } meta ||
            meta.DeliveryKey != pending.Occurrence.Id || meta.AdmissionDeadline != pending.Occurrence.AdmissionDeadline || invoked.ContainsKey(9101))
            throw new InvalidOperationException("Hosted scheduled receipt, result or actual handler authority differed from recorded occurrence.");
        WorkflowOccurrenceReceipt? oldReceipt;
        while ((oldReceipt = await recovered.ReadOccurrenceAsync(older.Occurrence.Scope,older.Occurrence.Id,ct))?.WorkId is null)
            await Task.Delay(80,ct);
        var oldWork = oldReceipt.WorkId.Value;
        while ((await newClient.GetStatusAsync(job.Ticket(oldWork), ct))?.State != JobStateV1.Succeeded) await Task.Delay(80,ct);
        if ((await newClient.GetResultAsync(job.Ticket(oldWork), ct))?.Value != 9102 || invoked[9102].ScheduleKey != "scheduled-old")
            throw new InvalidOperationException("Historical pending work lost the originally recorded projection.");
        if (await installed.DeliverAsync(recovered,pending,DateTimeOffset.UtcNow,delay,ct) is not null)
            throw new InvalidOperationException("A stale delivery created a second receipt.");
        await second.StopAsync(ct);
        Console.WriteLine("PASS registered schedule and fenced occurrence issued one visit, rollback after visit write removed intent and document, terminal Full prevented execution, pending Full resumed under original projection after restart, pre-issuance raw pending work retained its original JSON, stale and unregistered claims refused, typed worker and authenticated result used the original scheduled receipt.");
    }
}
