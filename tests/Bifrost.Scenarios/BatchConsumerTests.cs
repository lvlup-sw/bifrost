using System.Collections.Concurrent;
using System.Collections.Immutable;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Scenarios;

[Service("bulk-importer")]
internal static partial class Importer
{
    public static Pool Work { get; } = new("work") { PerTenantConcurrency = 2 };

    public static Job<string, string> Import { get; } = new("import", 1)
    {
        Pool = Work,
        Batch = new() { KeySelector = "account.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 16, MaxAttempts = 2 },
        OperationDependencies = ["supplier"],
    };
}

public sealed class BatchConsumerTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly TypedJob<string, string> Job = Importer.Import.ToTypedJob();

    [Test]
    public async Task FourHotAndOneQuietSubmitThreeMeteredRequestsWithIndependentReceipts()
    {
        var clock = new FakeTimeProvider();
        var log = new ConcurrentQueue<BatchRequest<string>>();
        await using var host = Host(clock, async (context, batch, token) =>
        {
            await context.RunAsync("bulk", new OperationDependency("supplier"), SyncApiJson.Default.String, _ =>
            {
                log.Enqueue(batch);
                return ValueTask.FromResult("ack");
            }, "bulk.ack.v1", token);
            return [.. batch.Members.Select(member => Success(member))];
        });
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(1);
        var receipts = new[] { "A1", "A2", "A3", "A4", "B1" }
            .Select(item => (producer.TrySubmit("tenant", "actor", item, item, due) ?? throw new InvalidOperationException("Expected non-null value."))).ToArray();
        await Task.WhenAll(receipts.Take(3).Select(item => item.Completion)).WaitAsync(Timeout);
        await Assert.That(log.Single().Members.Select(member => member.Input).SequenceEqual(["A1", "A2", "A3"])).IsTrue();
        await Assert.That((producer.Find("tenant", "actor", "A1") ?? throw new InvalidOperationException("Expected non-null value.")).FlushReason).IsEqualTo(BatchFlushReason.Count);
        clock.Advance(TimeSpan.FromMilliseconds(4999));
        await Assert.That((producer.Find("tenant", "actor", "A4") ?? throw new InvalidOperationException("Expected non-null value.")).BatchId).IsNull();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        var results = await Task.WhenAll(receipts.Select(item => item.Completion)).WaitAsync(Timeout);
        await Assert.That(results.Select(item => item.Value).SequenceEqual(["A1", "A2", "A3", "A4", "B1"])).IsTrue();
        await Assert.That(results.Select(item => item.Id).Distinct().Count()).IsEqualTo(5);
        await Assert.That(log.Count).IsEqualTo(3);
        await Assert.That(log.All(batch => batch.Members.All(member => member.Input.StartsWith(batch.Key, StringComparison.Ordinal)))).IsTrue();
        foreach (string item in new[] { "A4", "B1" })
            await Assert.That((producer.Find("tenant", "actor", item) ?? throw new InvalidOperationException("Expected non-null value.")).FlushReason).IsEqualTo(BatchFlushReason.Age);
        await Assert.That((producer.TrySubmit("tenant", "actor", "A1", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo(receipts[0].Id);
        await Assert.That(log.Count).IsEqualTo(3);
    }

    [Test]
    public async Task DeduplicateBeforeBufferingAndRetryOnlyAProvenRejection()
    {
        var clock = new FakeTimeProvider();
        var requests = new ConcurrentQueue<BatchRequest<string>>();
        await using var host = Host(clock, (_, batch, _) =>
        {
            requests.Enqueue(batch);
            return ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>([.. batch.Members.Reverse().Select(member =>
                member.Input == "A2" && batch.Members.Length == 3 ? new(member.Id, BatchDisposition.Retry) : Success(member))]);
        });
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(1);
        var duplicates = await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(() =>
            (producer.TrySubmit("tenant", "actor", "first", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.")))));
        await Assert.That(duplicates.Select(item => item.Id).Distinct().Count()).IsEqualTo(1);
        await Assert.That(() => producer.TrySubmit("tenant", "actor", "first", "A2", due)).Throws<InvalidOperationException>();
        var second = producer.TrySubmit("tenant", "actor", "second", "A2", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var third = producer.TrySubmit("tenant", "actor", "third", "A3", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var outcomes = await Task.WhenAll(duplicates[0].Completion, second.Completion, third.Completion).WaitAsync(Timeout);
        await Assert.That(outcomes.Select(item => item.Value).SequenceEqual(["A1", "A2", "A3"])).IsTrue();
        await Assert.That(requests.Count).IsEqualTo(2);
        await Assert.That(requests.Last().Members.Single().Id).IsEqualTo(second.Id);
        await Assert.That(requests.Last().Id).IsNotEqualTo(requests.First().Id);
        var replay = producer.Find("tenant", "actor", "second") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(replay.Attempts).IsEqualTo(2);
        await Assert.That(replay.FlushReason).IsEqualTo(BatchFlushReason.Retry);
        await Assert.That(producer.Find("other", "actor", "second")).IsNull();
        await Assert.That(producer.Find("tenant", "foreign", "second")).IsNull();
    }

    [Test]
    public async Task RecheckExpiryCancellationAndBytesWithoutMixingScopes()
    {
        var clock = new FakeTimeProvider();
        var calls = new ConcurrentQueue<(string Tenant, BatchRequest<string> Request)>();
        await using var host = Host(clock, (context, batch, _) =>
        {
            calls.Enqueue((context.Tenant, batch));
            return ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>([.. batch.Members.Select(Success)]);
        });
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(1);
        await Assert.That(() => producer.TrySubmit("a", "scope", "oversize", new string('a', 15), due)).Throws<ArgumentException>();
        var one = producer.TrySubmit("a", "scope", "1", "1234567", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var two = producer.TrySubmit("a", "scope", "2", "1234567", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var foreign = producer.TrySubmit("b", "scope", "2", "12", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var separate = producer.TrySubmit("a", "other", "2", "12", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var cancelled = producer.TrySubmit("a", "scope", "3", "13", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var expired = producer.TrySubmit("a", "scope", "4", "14", clock.GetUtcNow().AddSeconds(1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((producer.Cancel("a", "scope", "3") ?? throw new InvalidOperationException("Expected non-null value.")).CancellationRequested).IsTrue();
        await Assert.That((producer.Find("a", "scope", "1") ?? throw new InvalidOperationException("Expected non-null value.")).FlushReason).IsEqualTo(BatchFlushReason.Bytes);
        clock.Advance(TimeSpan.FromSeconds(5));
        var results = await Task.WhenAll(one.Completion, two.Completion, foreign.Completion, separate.Completion, cancelled.Completion,
            expired.Completion).WaitAsync(Timeout);
        await Assert.That(results[4].Disposition).IsEqualTo(BatchDisposition.Cancelled);
        await Assert.That(results[5].Disposition).IsEqualTo(BatchDisposition.Expired);
        await Assert.That(calls.Count).IsEqualTo(4);
        await Assert.That(calls.All(call => call.Request.Members.Length == 1)).IsTrue();
        await Assert.That(calls.Single(call => call.Tenant == "b").Request.Members.Single().Id).IsEqualTo(foreign.Id);
    }

    [Test]
    public async Task CancellationAfterSealSuppressesOnlyUnsentMembersAndDrainsAPausedPool()
    {
        var clock = new FakeTimeProvider();
        var calls = new ConcurrentQueue<BatchRequest<string>>();
        await using var host = Host(clock, (_, batch, _) =>
        {
            calls.Enqueue(batch);
            return ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>([.. batch.Members.Select(Success)]);
        });
        host.SetPoolConcurrencyTarget("work", 0);
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(1);
        var one = producer.TrySubmit("a", "scope", "1", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var two = producer.TrySubmit("a", "scope", "2", "A2", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var three = producer.TrySubmit("a", "scope", "3", "A3", clock.GetUtcNow().AddSeconds(1)) ?? throw new InvalidOperationException("Expected non-null value.");
        var cancelled = producer.Cancel("a", "scope", "2") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(cancelled.BatchId).IsEqualTo(three.BatchId);
        clock.Advance(TimeSpan.FromSeconds(2));
        await host.DisposeAsync().AsTask().WaitAsync(Timeout);
        await Assert.That(calls.Single().Members.Single().Id).IsEqualTo(one.Id);
        await Assert.That((await two.Completion.WaitAsync(Timeout)).Disposition).IsEqualTo(BatchDisposition.Cancelled);
        await Assert.That((await three.Completion.WaitAsync(Timeout)).Disposition).IsEqualTo(BatchDisposition.Expired);
    }

    [Test]
    public async Task ClosingDrainsAcceptedBatchesAndRejectsNewDispatch()
    {
        var clock = new FakeTimeProvider();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = Host(clock, async (_, batch, ct) =>
        {
            started.TrySetResult();
            await release.Task.WaitAsync(Timeout, ct);
            return [.. batch.Members.Select(Success)];
        });
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(1);
        await Assert.That(() => producer.TrySubmit("a", "scope", "bad", null!, due)).Throws<ArgumentNullException>();
        var item = producer.TrySubmit("a", "scope", "first", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var drain = host.DisposeAsync().AsTask();
        try
        {
            await started.Task.WaitAsync(Timeout);
            var request = new LocalDispatchRequest<string>("a", Guid.NewGuid(), new("late"), due, "A2");
            await Assert.That(host.TryDispatch(Job, request).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
            await Assert.That(host.TryDispatchValue(Job, request).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
            await Assert.That((await host.DispatchAsync(Job, request)).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
            await Assert.That((await host.DispatchValueAsync(Job, request)).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
        }
        finally
        {
            release.TrySetResult();
        }

        await drain.WaitAsync(Timeout);
        await Assert.That((await item.Completion.WaitAsync(Timeout)).Disposition).IsEqualTo(BatchDisposition.Succeeded);
    }

    [Test]
    public async Task ConcurrentSizeAndTimerFlushPreserveEveryAcceptedMember()
    {
        var clock = new FakeTimeProvider();
        var sends = new ConcurrentQueue<Guid>();
        await using var host = Host(clock, (_, batch, _) =>
        {
            foreach (var member in batch.Members) sends.Enqueue(member.Id);
            return ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>([.. batch.Members.Select(Success)]);
        });
        var producer = Producer(host);
        var due = clock.GetUtcNow().AddMinutes(5);
        for (int round = 0; round < 12; round++)
        {
            var first = producer.TrySubmit("a", "scope", $"{round}-1", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.");
            var second = producer.TrySubmit("a", "scope", $"{round}-2", "A2", due) ?? throw new InvalidOperationException("Expected non-null value.");
            var race = Task.Run(() => clock.Advance(TimeSpan.FromSeconds(5)));
            var third = producer.TrySubmit("a", "scope", $"{round}-3", "A3", due) ?? throw new InvalidOperationException("Expected non-null value.");
            await race;
            clock.Advance(TimeSpan.FromSeconds(5));
            await Task.WhenAll(first.Completion, second.Completion, third.Completion).WaitAsync(Timeout);
        }

        await Assert.That(sends.Count).IsEqualTo(36);
        await Assert.That(sends.Distinct().Count()).IsEqualTo(36);
    }

    [Test]
    [Arguments("missing")]
    [Arguments("duplicate")]
    [Arguments("unknown")]
    [Arguments("uncertain")]
    public async Task MalformedOrUncertainResponsesCannotPublishPartialSuccess(string fault)
    {
        var clock = new FakeTimeProvider();
        await using var host = Host(clock, (_, batch, _) =>
        {
            var success = Success(batch.Members[0]);
            return ValueTask.FromResult<ImmutableArray<BatchOutcome<string>>>(fault switch
            {
                "missing" => [success],
                "duplicate" => [success, success],
                "unknown" => [success, success with { Id = Guid.NewGuid() }],
                _ => throw new IOException("No provider acknowledgement."),
            });
        });
        var producer = Producer(host, pending: 2);
        var due = clock.GetUtcNow().AddMinutes(1);
        var first = producer.TrySubmit("a", "scope", "1", "A1", due) ?? throw new InvalidOperationException("Expected non-null value.");
        var second = producer.TrySubmit("a", "scope", "2", "A2", due) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(producer.TrySubmit("a", "scope", "3", "A3", due)).IsNull();
        clock.Advance(TimeSpan.FromSeconds(5));
        var results = await Task.WhenAll(first.Completion, second.Completion).WaitAsync(Timeout);
        await Assert.That(results.All(item => item.Disposition == BatchDisposition.ReviewRequired && item.Reason is not null)).IsTrue();
    }

    private static BatchOutcome<string> Success(BatchMember<string> member) =>
        new(member.Id, BatchDisposition.Succeeded, member.Input);

    private static LocalBatchProducer<string, string> Producer(LocalDispatcher host, int pending = 32) =>
        host.AddBatchProducer(Job, new()
        {
            KeySelector = "account.v1", Select = input => input[..1], Input = SyncApiJson.Default.String,
            Pending = pending, PendingPerKey = pending,
        }, 32);

    private static LocalDispatcher Host(FakeTimeProvider clock,
        Func<JobAttemptContext, BatchRequest<string>, CancellationToken, ValueTask<ImmutableArray<BatchOutcome<string>>>> handler)
    {
        var service = Importer.CompiledService;
        var capabilities = new HashSet<string> { BatchPolicy.Capability, OperationDependency.Capability };
        var worker = new WorkerBindings(service.Worker, service.Digest, capabilities)
            .AddBatchHandler(Job, Importer.Import.HandlerKey, handler).Build();
        return new LocalDispatcher(service.Dispatcher, worker, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new()
            {
                Concurrency = 2, Pending = 16, PendingPerTenant = 16,
                OperationQuotas = new Dictionary<string, LocalOperationQuota>
                {
                    ["supplier"] = new() { MaximumConcurrent = 2, StartsPerSecond = 2, Burst = 2 },
                },
            },
        }, clock, capabilities);
    }
}
