using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Scheduling;
using Strategos.Execution;
using Strategos.Services.Scheduling;

namespace Strategos.Samples.RuntimeParity;

internal sealed partial class ParityScenario
{
    internal async Task RunPostgresAsync(string connection, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(connection);
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator);
        await journal.InitializeAsync(ct);
        var stored = await journal.ReadScheduleAsync(this.scope, ct);
        var anchor = stored?.Schedule.Anchor ?? ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var (graph, job) = Compile(anchor);
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, Handler,
            (_, input, _) => ValueTask.FromResult(Hash(input))).Build();
        var route = new DurableJobRoute(graph.Digest, job.Key, $"runtime-parity:{this.scope.Tenant}", new(1, 1));
        var builder = CreateHost();
        builder.Services.AddSingleton(journal);
        builder.Services.AddStrategosPostgresScheduleDelivery(new(ServiceId) { PollInterval = TimeSpan.FromMilliseconds(50) },
            [new(graph.Dispatcher, graph.Digest, [ScheduleProjection.Create(Projection, Input, ParityJson.Default.String, Project)], [route])]);
        using var host = builder.Build();
        await host.StartAsync(ct);
        try
        {
            var expired = await AdmitDirectAsync("expired", DateTimeOffset.UtcNow.AddSeconds(-1));
            Require(expired.Status == AdmissionStatus.Expired && expired.Receipt is null,
                "The PostgreSQL allocator gave an expired request a work ID.");

            var direct = await AdmitDirectAsync("direct", DateTimeOffset.UtcNow.AddMinutes(5));
            var blocker = direct.Receipt ?? throw new InvalidOperationException($"Direct PostgreSQL admission ended as {direct.Status}.");
            if (!full)
            {
                Require(await CompleteAsync(blocker, "direct") == Hash("direct"), "The direct PostgreSQL job failed.");
            }

            WorkflowOccurrenceReceipt occurrence;
            try
            {
                occurrence = await this.TriggerAsync(journal, journal, graph, anchor, ct);
            }
            finally
            {
                if (full)
                {
                    await CompleteAsync(blocker, "direct");
                }
            }

            if (occurrence.WorkId is { } workId)
            {
                var scopeKey = PostgresWorkflowScheduleJournal.GetRecoveryScope(this.scope);
                var receipt = await InTransactionAsync(tx =>
                    allocator.FindReceiptAsync(tx, scopeKey.Tenant, scopeKey.Scope, route.Pool, occurrence.Occurrence.Id, ct));
                Require(receipt?.WorkId == workId, "The occurrence did not reference the original scoped allocation receipt.");
                PrintSuccess(await CompleteAsync(receipt!, occurrence.Occurrence.Id));
            }
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }

        Task<AdmissionResult> AdmitDirectAsync(string input, DateTimeOffset deadline) =>
            InTransactionAsync(async tx =>
            {
                var invocation = Guid.NewGuid();
                var request = new AllocationRequest(this.scope.Tenant, $"probe:{invocation:N}", 1, invocation, route.Pool, input,
                    JsonSerializer.Serialize(input, ParityJson.Default.String), deadline);
                await allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation, ct);
                Require(await allocator.RecordIntentAsync(tx, request, ct) == IntentStatus.Recorded,
                    "The direct PostgreSQL intent could not be recorded.");
                return await allocator.AdmitAsync(tx, request, route.Limits, ct);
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
            await using var db = await source.OpenConnectionAsync(ct);
            await using var tx = await db.BeginTransactionAsync(ct);
            var result = await action(tx);
            await tx.CommitAsync(ct);
            return result;
        }
    }
}
