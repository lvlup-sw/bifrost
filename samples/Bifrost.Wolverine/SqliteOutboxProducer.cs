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

namespace Bifrost.Wolverine;

public static class SqliteOutboxProducer
{
    public static async Task<IHost> BuildAsync(string connection, HttpClient http, CancellationToken ct)
    {
        var settings = new DbContextOptionsBuilder<ProducerStore>().UseSqlite(connection).Options;
        await using var store = new ProducerStore(settings);
        await store.Database.EnsureCreatedAsync(ct);
        await store.Database.ExecuteSqlRawAsync("""
            CREATE TABLE IF NOT EXISTS ApprovedInvoices (
                InvocationId TEXT NOT NULL PRIMARY KEY,
                Request BLOB NOT NULL,
                WorkId TEXT NULL,
                Revision INTEGER NOT NULL,
                CheckNumber INTEGER NOT NULL,
                Phase INTEGER NOT NULL
            )
            """, ct);

        await store.Database.ExecuteSqlRawAsync("""
            CREATE TABLE IF NOT EXISTS ApprovedInvoiceAdoptions (
                InvocationId TEXT NOT NULL PRIMARY KEY REFERENCES ApprovedInvoices (InvocationId),
                OriginalReceipt BLOB NOT NULL,
                ReplacementReceipt BLOB NOT NULL
            )
            """, ct);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .ConfigureServices(services =>
            {
                services.AddDbContext<ProducerStore>(options => options.UseSqlite(connection));
                services.AddSingleton(new BifrostClient(http));
                services.AddSingleton(new BifrostWorkRerunLineageClient(http));
            })
            .UseWolverine(options =>
            {
                options.UseRuntimeCompilation();
                options.Discovery.DisableConventionalDiscovery();
                options.Discovery.IncludeType<ProducerDeliveryHandler>();
                options.Discovery.IncludeType<ApprovedInvoiceHandler>();
                options.PersistMessagesWithSqlite(connection);
                options.UseEntityFrameworkCoreTransactions();
                options.Policies.UseDurableLocalQueues();
                options.Durability.Mode = DurabilityMode.Solo;
                options.Durability.ScheduledJobPollingTime = TimeSpan.FromMilliseconds(250);
                options.PublishMessage<DeliverIssuedJob>().ToLocalQueue("issued-jobs");
                options.PublishMessage<DeliverApprovedInvoice>().ToLocalQueue("approved-invoices");
                options.PublishMessage<CheckApprovedInvoice>().ToLocalQueue("approved-invoices");
                options.LocalQueue("approved-invoices").Sequential();
                options.OnException<DbUpdateConcurrencyException>().RetryTimes(2);
                options.OnException<BifrostSubmissionUncertainException>().ScheduleRetry(
                    TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15));
                options.OnException<HttpRequestException>(error =>
                        error.StatusCode is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests ||
                        (int?)error.StatusCode >= 500)
                    .ScheduleRetry(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15));
                options.OnException<HttpRequestException>().MoveToErrorQueue();
            }).Build();
    }

    public static async Task EnqueueAsync(IServiceProvider services, JobRequestV1 request, CancellationToken ct)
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

    public DbSet<ApprovedInvoice> ApprovedInvoices => this.Set<ApprovedInvoice>();

    public DbSet<ApprovedInvoiceAdoption> ApprovedInvoiceAdoptions => this.Set<ApprovedInvoiceAdoption>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProducerDocument>().HasKey(document => document.InvocationId);
        var invoice = modelBuilder.Entity<ApprovedInvoice>();
        invoice.HasKey(record => record.InvocationId);
        invoice.Property(record => record.CheckNumber).IsConcurrencyToken();
        var adoption = modelBuilder.Entity<ApprovedInvoiceAdoption>();
        adoption.HasKey(record => record.InvocationId);
        adoption.HasOne<ApprovedInvoice>().WithOne().HasForeignKey<ApprovedInvoiceAdoption>(record => record.InvocationId);
    }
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

        if (document.WorkId is not null)
        {
            return;
        }

        var receipt = await client.SubmitAsync(request, ct);
        document.WorkId = receipt.WorkId;
        await store.SaveChangesAsync(ct);
    }
}
