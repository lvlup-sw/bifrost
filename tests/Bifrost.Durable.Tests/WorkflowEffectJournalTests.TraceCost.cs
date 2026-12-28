using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Interleave short blocks to pair periods of high WAL flush latency across both arms.
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "422")]
    public async Task LargeTracePayloadCostIsVisible()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(20));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 8 };
        await using var host = await Fixture.StartAsync(effects: true, connectionString: settings.ConnectionString);
        await using var setup = host.Database.CreateCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
        await setup.ExecuteNonQueryAsync(ct);
        var actor = CommandPrincipal();
        var journal = host.Effects;
        const int iterations = 8;
        var cells = new List<PairedStudy.Cell<ResultCost>>();
        foreach (int size in new[] { 1024, 65536, 1048576 })
        {
            await MeasurePayloadAsync(size);
        }

        async Task MeasurePayloadAsync(int size)
        {
            var bytes = new byte[size];
            new Random(422).NextBytes(bytes);
            const string prefix = "{\"secret\":\"trace-private-";
            var payload = Encoding.UTF8.GetBytes(prefix + Convert.ToBase64String(bytes)[..(size - prefix.Length - 2)] + "\"}");
            await Assert.That(payload.Length).IsEqualTo(size);
            using var valid = JsonDocument.Parse(payload);
            var cell = new PairedStudy.Cell<ResultCost>(size.ToString(), []);
            for (int pair = 0; pair < 6; pair++)
            {
                await MeasurePairAsync(ct, host, cell, pair, MeasureAsync);
            }

            cells.Add(cell);

            async Task<ResultCost> MeasureAsync(bool capture)
            {
                var command = RoomCommand();
                var claims = new List<SharedCommandReceipt>();
                for (int i = 0; i < iterations + 1; i++)
                    claims.Add(await TryProviderAsync(journal, command with { BusinessKey = $"json-{i}" }));
                var tags = new ConcurrentDictionary<string, KeyValuePair<string, object?>[]>();
                using var root = new Activity("result-cost").Start();
                using var listener = new ActivityListener
                {
                    ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
                    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
                    ActivityStopped = span =>
                    {
                        if (span.TraceId == root.TraceId && span.OperationName == "bifrost.durable.effect.result")
                            tags[span.SpanId.ToString()] = span.TagObjects.ToArray();
                    },
                };
                if (capture) ActivitySource.AddActivityListener(listener);
                foreach (var warm in claims.Take(1))
                    await journal.CompleteSharedAsync(actor, command.Queue, warm, payload, ct);
                tags.Clear();
                var samples = new List<double>();
                var before = await PairedStudy.SnapshotAsync(host.Database, ct);
                foreach (var owner in claims.Skip(1))
                {
                    var tick = Stopwatch.GetTimestamp();
                    var result = await journal.CompleteSharedAsync(actor, command.Queue, owner, payload, ct);
                    samples.Add(Stopwatch.GetElapsedTime(tick).TotalMilliseconds);
                    await Assert.That(result.Status).IsEqualTo(SharedCommandStatus.Succeeded);
                }

                var cost = (await PairedStudy.SnapshotAsync(host.Database, ct)).Since(before);
                await Assert.That(tags.Count).IsEqualTo(capture ? iterations : 0);
                foreach (var span in tags.Values)
                {
                    await Assert.That(span.Length).IsEqualTo(2);
                    await Assert.That(span.Single(t => t.Key == "bifrost.result.bytes").Value as int?).IsEqualTo(size);
                    await Assert.That(Guid.TryParse(span.Single(t => t.Key == "bifrost.command.id").Value?.ToString(), out _)).IsTrue();
                    await Assert.That(JsonSerializer.SerializeToUtf8Bytes(span).Length).IsLessThan(256);
                }

                foreach (var claim in claims.Skip(1))
                {
                    var result = await journal.ReadBoundedResultAsync(actor, command.Queue, claim.CommandId, size, ct);
                    await Assert.That(result!.SequenceEqual(payload)).IsTrue();
                }

                var id = claims[0].CommandId;
                await Assert.ThrowsAsync<InvalidDataException>(() => journal.ReadBoundedResultAsync(actor, command.Queue, id, size - 1, ct));
                await Assert.That(await journal.ReadBoundedResultAsync(CommandPrincipal("blue"), command.Queue, id, size, ct)).IsNull();
                return new ResultCost(size, capture, tags.Count, samples.ToArray(), cost);
            }
        }

        await PairedStudy.SaveAsync("422", cells.ToArray());
        foreach (var cell in cells)
        {
            await PairedStudy.BoundAsync(cell, t => t.Cost.Wal, 1.1);
            await PairedStudy.BoundAsync(cell, t => t.Cost.Sql, 1.1);
            await PairedStudy.BoundAsync(cell, t => 1 / t.Rate, 1 / .95);
            await PairedStudy.BoundAsync(cell, t => t.P95, 1.1);
        }

        static async ValueTask MeasurePairAsync(
            CancellationToken ct,
            Fixture host,
            PairedStudy.Cell<ResultCost> cell,
            int pair,
            Func<bool, Task<ResultCost>> measureAsync)
        {
            static ResultCost Combine(List<ResultCost> blocks) =>
                new(blocks[0].Size, blocks[0].Capture, blocks.Sum(b => b.Spans), blocks.SelectMany(b => b.Samples).ToArray(),
                    new(blocks.Sum(b => b.Cost.Sql), blocks.Sum(b => b.Cost.Wal), blocks.Sum(b => b.Cost.SqlMs),
                        blocks.Sum(b => b.Cost.WorkerCpuMs), blocks.Max(b => b.Cost.Waiting)));

            await using var reset = host.Database.CreateCommand("TRUNCATE bifrost_effects.shared_command CASCADE");
            await reset.ExecuteNonQueryAsync(ct);
            var start = Stopwatch.GetTimestamp();
            var wall = DateTimeOffset.UtcNow;
            var off = new List<ResultCost>();
            var on = new List<ResultCost>();
            for (int block = 0; block < 32; block++)
            {
                bool first = (pair + block) % 2 != 0;
                (first ? on : off).Add(await measureAsync(first));
                (first ? off : on).Add(await measureAsync(!first));
            }

            if (Math.Abs((DateTimeOffset.UtcNow - wall - Stopwatch.GetElapsedTime(start)).TotalSeconds) > 1)
                throw new InvalidOperationException("Clock changed during trace measurement.");
            cell.Pairs.Add(new(pair % 2 == 0 ? "AB" : "BA", Combine(off), Combine(on)));
        }
    }

    private sealed record ResultCost(int Size, bool Capture, int Spans, double[] Samples, PairedStudy.Counters Cost)
    {
        public double P50 => PairedStudy.Percentile(this.Samples, .5);

        public double P95 => PairedStudy.Percentile(this.Samples, .95);

        public double P99 => PairedStudy.Percentile(this.Samples, .99);

        public double WalPerResult => (double)this.Cost.Wal / this.Samples.Length;

        public double Rate => this.Samples.Length * 1000 / this.Samples.Sum();
    }
}
