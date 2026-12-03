using System.Net;

using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.ErrorHandling;
using Wolverine.Sqlite;

namespace Strategos.Durable.Tests;

internal static class SqliteOutboxProducer
{
    internal static async Task<IHost> BuildAsync(string connection, HttpClient http, CancellationToken ct)
    {
        var settings = new DbContextOptionsBuilder<ProducerStore>().UseSqlite(connection).Options;
        await using var store = new ProducerStore(settings);
        await store.Database.EnsureCreatedAsync(ct);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .ConfigureServices(services =>
            {
                services.AddDbContext<ProducerStore>(options => options.UseSqlite(connection));
                services.AddSingleton(new BifrostClient(http));
            })
            .UseWolverine(options =>
            {
                options.UseRuntimeCompilation();
                options.Discovery.DisableConventionalDiscovery();
                options.Discovery.IncludeType<ProducerDeliveryHandler>();
                options.PersistMessagesWithSqlite(connection);
                options.UseEntityFrameworkCoreTransactions();
                options.Policies.UseDurableLocalQueues();
                options.Durability.Mode = DurabilityMode.Solo;
                options.Durability.ScheduledJobPollingTime = TimeSpan.FromMilliseconds(250);
                options.PublishMessage<DeliverIssuedJob>().ToLocalQueue("issued-jobs");
                options.OnException<BifrostSubmissionUncertainException>().ScheduleRetry(
                    TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15));
                options.OnException<HttpRequestException>(error =>
                        error.StatusCode is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests)
                    .ScheduleRetry(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15));
                options.OnException<HttpRequestException>().MoveToErrorQueue();
            }).Build();
    }

    internal static async Task EnqueueAsync(IServiceProvider services, JobRequestV1 request, CancellationToken ct)
    {
        await using var scope = services.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<ProducerStore>>();
        byte[] body = WireJson.Serialize(request);
        outbox.DbContext.Documents.Add(new(request.InvocationId, body));
        await outbox.SendAsync(new DeliverIssuedJob(body));
        await outbox.SaveChangesAndFlushMessagesAsync(ct);
    }
}

public sealed record DeliverIssuedJob(byte[] Request);

public sealed record ProducerDocument(string InvocationId, byte[] Request)
{
    public string? WorkId { get; set; }
}

public sealed class ProducerStore(DbContextOptions<ProducerStore> options) : DbContext(options)
{
    public DbSet<ProducerDocument> Documents => this.Set<ProducerDocument>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<ProducerDocument>().HasKey(document => document.InvocationId);
}

public sealed class ProducerDeliveryHandler
{
    public static async Task Handle(DeliverIssuedJob delivery, ProducerStore store, BifrostClient client, CancellationToken ct)
    {
        var request = WireJson.Deserialize<JobRequestV1>(delivery.Request);
        var document = await store.Documents.FindAsync([request.InvocationId], ct);
        if (document is null || !document.Request.AsSpan().SequenceEqual(delivery.Request))
        {
            throw new InvalidOperationException("The durable delivery must match its exact committed business request.");
        }

        if (document.WorkId is null)
        {
            var receipt = await client.SubmitAsync(request, ct);
            document.WorkId = receipt.WorkId;
            await store.SaveChangesAsync(ct);
        }
    }
}
