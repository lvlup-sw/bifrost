using Microsoft.Agents.AI;
using Microsoft.EntityFrameworkCore;

namespace Strategos.ManagedWork;

public sealed record Document(string OperationId, string Text);

public sealed record Effect(string OperationId, string Input, string Output);

public sealed class SampleStore(DbContextOptions<SampleStore> options) : DbContext(options)
{
    public DbSet<Document> Documents => Set<Document>();

    public DbSet<Effect> Effects => Set<Effect>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Document>().HasKey(document => document.OperationId);
        modelBuilder.Entity<Effect>().HasKey(effect => effect.OperationId);
    }

    /// <summary>Initializes the application schema independently of Wolverine's provider tables.</summary>
    internal static async Task InitializeAsync(string connection)
    {
        var options = new DbContextOptionsBuilder<SampleStore>().UseSqlite(connection).Options;
        await using var store = new SampleStore(options);

        await store.Database.ExecuteSqlRawAsync("""
            CREATE TABLE IF NOT EXISTS Documents (OperationId TEXT PRIMARY KEY, Text TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS Effects (OperationId TEXT PRIMARY KEY, Input TEXT NOT NULL, Output TEXT NOT NULL);
            """);
    }
}

public sealed class StoreEffect(SampleStore store, AIAgent agent, FaultInjection fault)
{
    /// <summary>Commits the effect or waits for the process cut when testing the pre-execution boundary.</summary>
    public async ValueTask<string> HandleAsync(DurableWork work, CancellationToken cancellationToken)
    {
        if (fault.Point == "before")
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        var existing = await store.Effects.FindAsync([work.OperationId], cancellationToken);
        if (existing is null)
        {
            var reply = await agent.RunAsync(work.Text, cancellationToken: cancellationToken);
            await store.Database.ExecuteSqlInterpolatedAsync($"""
                INSERT INTO Effects (OperationId, Input, Output) VALUES ({work.OperationId}, {work.Text}, {reply.Text})
                ON CONFLICT (OperationId) DO NOTHING
                """, cancellationToken);
            existing = await store.Effects.FindAsync([work.OperationId], cancellationToken);
        }

        if (existing?.Input != work.Text)
        {
            throw new InvalidOperationException($"Operation ID {work.OperationId} was reused with a different input.");
        }

        return existing.OperationId;
    }
}
