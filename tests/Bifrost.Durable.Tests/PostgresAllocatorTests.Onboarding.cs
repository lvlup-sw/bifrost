using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task CapacityPollBeforeFirstAdmissionIsEmpty()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = new AllocationLimits
        {
            Pool = 4, PerTenant = 4, Capacity = new TenantCapacityPolicy(1, CapacityMode.Protected, 4, [new("system", 1, 1)]),
        };
        var pool = "before-" + Guid.NewGuid().ToString("N");
        var early = await this.allocator.GrantBatchAsync(connection, pool, 1, limits, TimeSpan.FromMinutes(1));
        await Assert.That(early.Count).IsZero();
        await this.SeedFifoRowsAsync(connection, pool, 1, _ => false);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            this.allocator.GrantBatchAsync(connection, pool, 1, limits, TimeSpan.FromMinutes(1)));
    }

    // Reserve one physical lane and one worker so system admission never queues on the onboarding pool row.
    // Persist the schedule in one transaction. System workers never wait on a per-tick producer commit.
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "416")]
    public async Task OnboardingDoesNotDelaySystemJobs()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(6));
        var ct = timeout.Token;
        await using var template = await StudyDatabaseAsync(ct);
        const int ticks = 64;
        const int warm = 8;
        const int interval = 25;
        const string pool = "onboarding";
        static AllocationLimits LimitsFor(string tenant) => new()
        {
            Pool = tenant == "system" ? 1 : 3, PerTenant = tenant == "system" ? 1 : 3, FirstInFirstOut = true,
        };
        var pending = new WorkflowPendingLimits { Pool = 1024, PerTenant = 1024 };
        var cell = await PairedStudy.RunAsync("scheduled system ticks", async load =>
        {
            await using var db = await template.CloneAsync();
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString)
            {
                Pooling = true, MaxPoolSize = 8,
            }.ConnectionString);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var connection = connectionScope.Connection;
            var epoch = DateTimeOffset.UtcNow;
            var ids = new Dictionary<Guid, int>();
            var due = new long[ticks + warm];
            var starts = new ConcurrentDictionary<Guid, double>();
            var completed = new ConcurrentDictionary<Guid, byte>();
            var busy = 0;
            var overlap = 0;
            int flood = load ? 360 : 0;
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                await this.allocator.SetGenerationAsync(tx, "system", pool, 1, ct);
                await this.allocator.SetGenerationAsync(tx, "setup", pool, 1, ct);
                for (int i = 0; i < flood; i++) await EnqueueAsync(tx, "setup", Guid.NewGuid());
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            for (int i = 0; i < due.Length; ++i) ids.Add(Guid.NewGuid(), i);
            const int leadMs = 300;
            var first = DateTimeOffset.UtcNow.AddMilliseconds(leadMs);
            var start = Stopwatch.GetTimestamp() + (long)((first - DateTimeOffset.UtcNow).TotalSeconds * Stopwatch.Frequency);
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                foreach (var (id, index) in ids)
                {
                    due[index] = start + (long)index * interval * Stopwatch.Frequency / 1000;
                    await EnqueueAsync(tx, "system", id, first.AddMilliseconds(index * interval));
                }

                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            double committedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            var before = await PairedStudy.SnapshotAsync(source, ct);
            double launchMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            double readyMs = double.NaN;
            var clients = Enumerable.Range(0, load ? 4 : 1).Select(i => WorkerAsync(i == 0 ? "system" : "setup")).ToArray();
            await Task.WhenAll(clients);
            var cost = (await PairedStudy.SnapshotAsync(source, ct)).Since(before);
            var ordered = ids.OrderBy(static pair => pair.Value).Select(pair => starts[pair.Key]).ToArray();
            var samples = ordered[warm..];
            var dispatchOnly = samples.Select((elapsed, index) =>
                elapsed - Math.Max(0, readyMs - ((index + warm) * interval))).ToArray();
            await Assert.That(double.IsFinite(readyMs)).IsTrue();
            await Assert.That(samples.Min()).IsGreaterThanOrEqualTo(0);
            await Assert.That(completed.Count).IsEqualTo(flood + due.Length);
            await Assert.That(starts.Count).IsEqualTo(due.Length);
            if (load) await Assert.That(overlap).IsGreaterThan(ticks / 2);
            return new
            {
                load, flood, interval, overlap, samples, cost, leadMs, committedMs, launchMs, readyMs, warmup = ordered[..warm],
                dispatchOnly, dispatchP95 = PairedStudy.Percentile(dispatchOnly, .95), p50 = PairedStudy.Percentile(samples, .5),
                p95 = PairedStudy.Percentile(samples, .95), p99 = PairedStudy.Percentile(samples, .99),
            };

            async Task EnqueueAsync(NpgsqlTransaction tx, string tenant, Guid id, DateTimeOffset? after = null)
            {
                var request = new AllocationRequest(tenant, pool, 1, id, pool + tenant, id.ToString("N"), "{}", epoch.AddMinutes(5))
                {
                    FirstGrantAfter = after,
                };
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, pending, 0, LimitsFor(tenant), ct);
                if (status != IntentStatus.Recorded) throw new InvalidOperationException(status.ToString());
            }

            async Task WorkerAsync(string lane)
            {
                await using var clientScope = await WorkflowConnectionScope.OpenAsync(source, ct);
                var client = clientScope.Connection;
                if (lane == "system") readyMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                AllocatedWorkGrant? successor = null;
                while (lane == "system" ? starts.Count < due.Length : completed.Count < flood + due.Length)
                {
                    var item = successor;
                    if (item is null)
                    {
                        var grants = await this.allocator.GrantBatchAsync(client, pool + lane, 1, LimitsFor(lane), TimeSpan.FromMinutes(1), ct);
                        if (await ApplyWorkerAsync(grants, ct))
                        {
                            continue;
                        }

                        item = grants.Single();
                    }

                    if (item.Tenant == "system")
                    {
                        HandleRead(busy);
                        starts[item.InvocationId] = Stopwatch.GetElapsedTime(due[ids[item.InvocationId]]).TotalMilliseconds;
                    }
                    else
                    {
                        Interlocked.Increment(ref busy);
                        await Task.Delay(20, ct);
                        Interlocked.Decrement(ref busy);
                    }

                    var result = await this.allocator.HandoffBatchAsync(client,
                        [new(item.Tenant, item.WorkId, item.Lease!.LeaseId, Success)], pool + lane, 1,
                        LimitsFor(lane), TimeSpan.FromMinutes(1), cancellationToken: ct);
                    successor = result.Granted.SingleOrDefault();
                    if (result.Completed.Count != 1 || !completed.TryAdd(item.InvocationId, 0))
                        throw new InvalidOperationException("Lost or duplicate grant.");
                }

                void HandleRead(int busy)
                {
                    if (Volatile.Read(ref busy) > 0) Interlocked.Increment(ref overlap);
                }

                static async ValueTask<bool> ApplyWorkerAsync(IReadOnlyList<AllocatedWorkGrant> grants, CancellationToken ct)
                {
                    if (grants.Count != 0)
                    {
                        return false;
                    }

                    await Task.Delay(3, ct);
                    return true;
                }
            }
        });
        await PairedStudy.SaveAsync("416", cell);
        await Assert.That(cell.Pairs.All(p => p.B.p95 <= Math.Max(100, 2 * p.A.p95))).IsTrue();
    }
}
