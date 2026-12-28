using System.Text.Json;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Services.Scheduling;

using static Bifrost.Samples.RuntimeParity.RuntimeParityCatalog;

namespace Bifrost.Samples.RuntimeParity;

internal sealed partial class ParityScenario
{
    internal async Task RunPostgresAsync(string connection, CancellationToken ct)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator);
        await journal.InitializeAsync(ct);
        var stored = await journal.ReadScheduleAsync(this.scope, ct);
        var anchor = stored?.Schedule.Anchor ?? ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var graph = RuntimeParityCatalog.Compile(installationAnchor: anchor);
        var job = Report.ToTypedJob();
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, Report.HandlerKey,
            (_, input, _) => ValueTask.FromResult(Hash(input))).Build();
        var limits = new AllocationLimits { Pool = 1, PerTenant = 1 };
        var route = new DurableJobRoute(graph.Digest, job.Key, $"runtime-parity:{this.scope.Tenant}",
            limits with { RelaxedPriority = new(1) });
        var routes = new DurableDispatchRoutes([graph.Dispatcher], [route]);
        PrintTopology(routes.GetRelaxedTopology(route.Pool));
        var builder = CreateHost();
        builder.Services.AddSingleton(journal);
        builder.Services.AddBifrostPostgresScheduleDelivery(
            [new(graph.Dispatcher, graph.Digest, [ScheduleProjection.Create(Projection, job.Input, ParityJson.Default.String, Project)], [route])],
            options =>
            {
                options.Service = ServiceId;
                options.PollInterval = TimeSpan.FromMilliseconds(50);
            });
        using var host = builder.Build();
        await host.StartAsync(ct);
        try
        {
            var expired = await AdmitDirectAsync("expired", DateTimeOffset.UtcNow.AddSeconds(-1));
            Require(expired.Status == AdmissionStatus.Expired && expired.Receipt is null,
                "The PostgreSQL allocator gave an expired request a work ID.");

            var direct = await AdmitDirectAsync("direct", DateTimeOffset.UtcNow.AddMinutes(5));
            var directReceipt = direct.Receipt ?? throw new InvalidOperationException($"Direct PostgreSQL admission ended as {direct.Status}.");
            Require(await CompleteAsync(directReceipt, "direct") == Hash("direct"), "The direct PostgreSQL job failed.");

            await RunScheduleAsync();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }

        async Task RunScheduleAsync()
        {
            var version = await this.InstallAsync(journal, journal, graph, anchor, ct);
            WorkflowOccurrenceReceipt? held = null;
            try
            {
                if (full)
                {
                    string blocker = requestId == "full-blocker" ? "full-blocker-2" : "full-blocker";
                    held = await this.TriggerAsync(journal, version, blocker, reject: false, report: false, ct);
                }

                var occurrence = await this.TriggerAsync(journal, version, requestId, reject: full, report: true, ct);
                if (occurrence.WorkId is null)
                {
                    return;
                }

                var receipt = await FindScheduledReceiptAsync(occurrence);
                PrintSuccess(await CompleteAsync(receipt, occurrence.Occurrence.Id));
            }
            finally
            {
                await ReleaseResourcesAsync(ct, source, allocator, job, worker, route, held);
            }
        }

        async Task<AllocationReceipt> FindScheduledReceiptAsync(WorkflowOccurrenceReceipt occurrence)
        {
            var scopeKey = PostgresWorkflowScheduleJournal.GetRecoveryScope(this.scope);
            var receipt = await InTransactionAsync(tx =>
                allocator.FindReceiptAsync(tx, scopeKey.Tenant, scopeKey.Scope, route.Pool, occurrence.Occurrence.Id, ct));
            return receipt is not null && receipt.WorkId == occurrence.WorkId
                ? receipt : throw new InvalidOperationException("The occurrence did not retain the original scoped allocation receipt.");
        }

        Task<AdmissionResult> AdmitDirectAsync(string input, DateTimeOffset deadline) =>
            InTransactionAsync(async tx =>
            {
                var invocation = Guid.NewGuid();
                var request = new AllocationRequest(this.scope.Tenant, $"probe:{invocation:N}", 1, invocation,
                    $"runtime-parity-probe:{this.scope.Tenant}", input, JsonSerializer.Serialize(input, ParityJson.Default.String), deadline);
                await allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation, ct);
                Require(await allocator.RecordIntentAsync(tx, request, ct) == IntentStatus.Recorded,
                    "The direct PostgreSQL intent could not be recorded.");
                return await allocator.AdmitAsync(tx, request, limits, ct);
            });

        async Task<string> CompleteAsync(AllocationReceipt receipt, string operation)
        {
            var retained = await InTransactionAsync(tx => allocator.FindOutcomeAsync(tx, this.scope.Tenant, receipt.WorkId, 1, ct));
            if (retained is null)
            {
                var lease = await InTransactionAsync(tx => allocator.ClaimAsync(tx, this.scope.Tenant, receipt.WorkId, TimeSpan.FromSeconds(10), ct))
                    ?? throw new InvalidOperationException("The sample worker could not claim its allocated work.");
                var context = new JobAttemptContext(this.scope.Tenant, receipt.InvocationId, lease.LeaseId, receipt.InvocationId, new(operation))
                {
                    WorkId = receipt.WorkId,
                };
                string input = JsonSerializer.Deserialize(lease.Payload, ParityJson.Default.String)
                    ?? throw new InvalidOperationException("The allocated document was missing.");
                string result = await worker.InvokeAsync(job, context, input, ct);
                var recorded = await InTransactionAsync(tx => allocator.CompleteAsync(tx, this.scope.Tenant, receipt.WorkId,
                    lease.LeaseId, new(AllocationOutcomeKind.Succeeded, result), ct));
                Require(recorded.Status is OutcomeStatus.Applied or OutcomeStatus.Duplicate, $"Work settlement ended as {recorded.Status}.");
                retained = await InTransactionAsync(tx => allocator.FindOutcomeAsync(tx, this.scope.Tenant, receipt.WorkId, 1, ct));
            }

            return retained?.Outcome is { Kind: AllocationOutcomeKind.Succeeded, ResultReference: { } output }
                ? output : throw new InvalidOperationException("The authoritative job result was not successful.");
        }

        async Task<T> InTransactionAsync<T>(Func<NpgsqlTransaction, Task<T>> action)
        {
            await using var dbScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var db = dbScope.Connection;
            await using var tx = await db.BeginTransactionAsync(ct);
            var result = await action(tx);
            await FencedCommit.CommitOnceAsync(tx, ct);
            return result;
        }

        async ValueTask ReleaseResourcesAsync(
            CancellationToken ct,
            NpgsqlDataSource? source,
            PostgresAllocator? allocator,
            TypedJob<string, string>? job,
            BoundWorker? worker,
            DurableJobRoute? route,
            WorkflowOccurrenceReceipt? held)
        {
            if (held is null)
            {
                return;
            }

            var receipt = await FindScheduledReceiptAsync(held);
            await CompleteAsync(receipt, held.Occurrence.Id);
        }
    }
}
