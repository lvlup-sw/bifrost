using System.Data.Common;
using System.Diagnostics;

using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "128")]
    public async Task EfActivityWritesBatchAtScale()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromHours(1));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            Pooling = true, MaxPoolSize = 4,
        }.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var setup = source.CreateCommand("""
            CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
            CREATE TABLE runs(id int PRIMARY KEY);
            INSERT INTO runs SELECT generate_series(1,100000);
            CREATE TABLE history("Run" int NOT NULL REFERENCES runs(id), "Revision" int NOT NULL,
                "Event" text NOT NULL, PRIMARY KEY ("Run","Revision"));
            """);
        await setup.ExecuteNonQueryAsync(ct);
        static ActivityRow Row(int run) => new() { Run = run, Revision = 1, Event = $"started/{run}" };
        var events = Enumerable.Range(1, 100000).Select(Row).ToArray();
        var failed = Guid.NewGuid();
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteAsync("red", failed, async session =>
        {
            await using var context = new ActivityDb(session.Connection, new CommandDelay());
            await Assert.ThrowsAsync<DbUpdateException>(() =>
                session.SaveActivitiesAsync(context, events.Take(256).Append(Row(1)), 128, ct));
        }, ct));
        await using var empty = source.CreateCommand("SELECT NOT EXISTS(SELECT FROM history) AND NOT EXISTS(SELECT FROM bifrost_producer.command)");
        await Assert.That((bool)((await empty.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();

        var cell = await PairedStudy.RunAsync("activity-inserts", async batched =>
        {
            var delay = new CommandDelay();
            int size = batched ? 256 : 1;
            async Task InsertAsync(IEnumerable<ActivityRow> rows)
            {
                await store.ExecuteAsync("red", Guid.NewGuid(), async session =>
                {
                    await using var context = new ActivityDb(session.Connection, delay);
                    await session.SaveActivitiesAsync(context, rows, size, ct);
                }, ct);
            }

            await using var reset = source.CreateCommand("TRUNCATE history");
            await reset.ExecuteNonQueryAsync(ct);
            await InsertAsync(events.Take(256));
            await reset.ExecuteNonQueryAsync(ct);
            delay.Samples.Clear();
            var before = await PairedStudy.SnapshotAsync(source, ct);
            var start = Stopwatch.GetTimestamp();
            await InsertAsync(events);
            double duration = Stopwatch.GetElapsedTime(start).TotalSeconds;
            var cost = (await PairedStudy.SnapshotAsync(source, ct)).Since(before);
            await using var validate = source.CreateCommand("""
                SELECT count(*)=100000 AND bool_and("Revision"=1 AND "Event"='started/'||"Run")
                FROM history JOIN runs ON id="Run"
                """);
            await Assert.That((bool)((await validate.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
            var samples = delay.Samples;
            await Assert.That(samples.Count).IsGreaterThan(0);
            Console.WriteLine($"Batch {size}, {samples.Count} commands, {duration:F3} s");
            return new
            {
                size, samples, duration, cost, delayMs = 1, roundTrips = samples.Count, rate = events.Length / duration,
                p50 = PairedStudy.Percentile(samples, .5), p95 = PairedStudy.Percentile(samples, .95),
                p99 = PairedStudy.Percentile(samples, .99),
            };
        });
        await PairedStudy.SaveAsync("128", cell);
        await Assert.That(cell.Pairs.All(p => p.A.roundTrips == 100000 && p.B.roundTrips * 2 <= p.A.roundTrips)).IsTrue();
        await PairedStudy.BoundAsync(cell, t => t.duration, 1);
    }

    private sealed class ActivityRow
    {
        public int Run { get; init; }

        public int Revision { get; init; }

        public required string Event { get; init; }
    }

    private sealed class ActivityDb(NpgsqlConnection connection, CommandDelay delay)
        : DbContext(new DbContextOptionsBuilder().UseNpgsql(connection, o => o.MaxBatchSize(256)).AddInterceptors(delay).Options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.Entity<ActivityRow>().ToTable("history").HasKey(x => new { x.Run, x.Revision });
    }

    private sealed class CommandDelay : DbCommandInterceptor
    {
        internal List<double> Samples { get; } = [];

        public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command, CommandEventData eventData,
            InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            await Task.Delay(1, cancellationToken);
            return result;
        }

        public override ValueTask<DbDataReader> ReaderExecutedAsync(DbCommand command, CommandExecutedEventData eventData,
            DbDataReader result, CancellationToken cancellationToken = default)
        {
            this.Samples.Add(eventData.Duration.TotalMilliseconds);
            return ValueTask.FromResult(result);
        }
    }
}
