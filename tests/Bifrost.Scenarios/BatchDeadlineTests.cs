using System.Collections.Immutable;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Scenarios;

[Service("deadline-importer")]
internal static partial class DeadlineImporter
{
    public static Pool Work { get; } = new("work") { PerTenantConcurrency = 2 };

    public static Job<string, string> Import { get; } = new("import", 1)
    {
        Pool = Work,
        Batch = new()
        {
            KeySelector = "account.v1", MaxItems = 5, MaxAge = TimeSpan.FromMinutes(1),
            MaxBytes = 256, MaxAttempts = 2, FlushBeforeDeadline = TimeSpan.FromSeconds(2),
        },
    };
}

public sealed class BatchDeadlineTests
{
    [Test]
    public async Task GeneratedBatchAdvancesItsTimerAndRequiresCapableRoles()
    {
        var clock = new FakeTimeProvider();
        var service = DeadlineImporter.CompiledService;
        var job = DeadlineImporter.Import.ToTypedJob();
        await Assert.That((service.Dispatcher.Jobs.Single().Batch ?? throw new InvalidOperationException("Expected non-null value.")).FlushBeforeDeadline).IsEqualTo(TimeSpan.FromSeconds(2));
        await Assert.That(service.Dispatcher.Header.RequiredCapabilities.Contains(BatchPolicy.DeadlineCapability)).IsTrue();
        await Assert.That(service.Worker.Header.RequiredCapabilities.Contains(BatchPolicy.DeadlineCapability)).IsTrue();
        var capabilities = new HashSet<string> { BatchPolicy.Capability, BatchPolicy.DeadlineCapability };
        var worker = new WorkerBindings(service.Worker, service.Digest, capabilities)
            .AddBatchHandler(job, DeadlineImporter.Import.HandlerKey, (_, batch, _) =>
                ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>(
                    [.. batch.Members.Select(m => new BatchOutcome<string>(m.Id, BatchDisposition.Succeeded, m.Input))])).Build();
        await using var host = new LocalDispatcher(service.Dispatcher, worker, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new() { Concurrency = 2, Pending = 16, PendingPerTenant = 16 },
        }, clock, capabilities);
        var producer = host.AddBatchProducer(job, new()
        {
            KeySelector = "account.v1", Select = input => input[..1], Input = SyncApiJson.Default.String,
            Pending = 16, PendingPerKey = 8,
        }, 32);
        var first = producer.TrySubmit("a", "scope", "1", "A1", clock.GetUtcNow().AddMinutes(3)) ?? throw new InvalidOperationException("Expected non-null value.");
        clock.Advance(TimeSpan.FromSeconds(10));
        var urgent = producer.TrySubmit("a", "scope", "2", "A2", clock.GetUtcNow().AddSeconds(5)) ?? throw new InvalidOperationException("Expected non-null value.");
        clock.Advance(TimeSpan.FromMilliseconds(2999));
        await Assert.That((producer.Find("a", "scope", "1") ?? throw new InvalidOperationException("Expected non-null value.")).BatchId).IsNull();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        var results = await Task.WhenAll(first.Completion, urgent.Completion).WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(results.All(r => r.Disposition == BatchDisposition.Succeeded)).IsTrue();
        await Assert.That(producer.Find("a", "scope", "1")!.FlushReason).IsEqualTo(BatchFlushReason.Deadline);
    }
}
