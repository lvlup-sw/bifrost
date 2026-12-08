// =============================================================================
// <copyright file="DurableDataSourceFactoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using Wolverine;
using Wolverine.Persistence.Durability;
using Wolverine.Postgresql;
using Wolverine.Postgresql.Transport;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies durable workflow storage registered on a caller-built <see cref="NpgsqlDataSource"/>.</summary>
public sealed class DurableDataSourceFactoryTests
{
    private const string SampleConnectionString = "Host=localhost;Port=5432;Database=bifrost_factory;Username=postgres";
    private const string DocumentSchema = "factory_docs";
    private const string MessageSchema = "factory_messages";
    private const string QueueSchema = "factory_queues";

    /// <summary>Verifies that one factory-built data source backs Bifrost's stores and Wolverine's message store.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_DataSourceFactory_SharesOneDataSourceWithWolverine()
    {
        int built = 0;
        NpgsqlDataSource? supplied = null;
        using var host = new HostBuilder()
            .UseWolverine(options => options.UseBifrostWorkflowPostgresql(
                _ =>
                {
                    built++;
                    return supplied = NpgsqlDataSource.Create(SampleConnectionString);
                },
                DocumentSchema,
                MessageSchema,
                QueueSchema))
            .Build();

        var workflowSource = DurableWorkflowRegistration.DataSource(host.Services);
        var memoizer = host.Services.GetRequiredService<PostgresAttemptStepMemoizer>();
        var messages = (IMessageDatabase)host.Services.GetRequiredService<IMessageStore>();
        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);

        await Assert.That(workflowSource).IsSameReferenceAs(supplied);
        await Assert.That(memoizer.DataSource).IsSameReferenceAs(supplied);
        await Assert.That(messages.DataSource).IsSameReferenceAs(supplied);
        await Assert.That(messages.SchemaName).IsEqualTo(MessageSchema);
        await Assert.That(transport.TransportSchemaName).IsEqualTo(QueueSchema);
        await Assert.That(built).IsEqualTo(1);
    }

    /// <summary>Verifies that the durable workflow overload routes its queues through a factory-built data source.</summary>
    [Test]
    public async Task UseBifrostDurableWorkflow_DataSourceFactory_RegistersRoleQueues()
    {
        var compiled = DurableDefaultAlignmentTests.CompileSampleService();
        var coordinator = DurableDefaultAlignmentTests.CheckRole(compiled.Coordinator, compiled.Digest);
        var dispatcher = DurableDefaultAlignmentTests.CheckRole(compiled.Dispatcher, compiled.Digest);
        NpgsqlDataSource? supplied = null;
        using var host = Host.CreateDefaultBuilder()
            .UseWolverine(options => options.UseBifrostDurableWorkflow(
                _ => supplied = NpgsqlDataSource.Create(SampleConnectionString),
                DocumentSchema,
                MessageSchema,
                QueueSchema,
                coordinator,
                dispatcher))
            .Build();

        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        var messages = (IMessageDatabase)host.Services.GetRequiredService<IMessageStore>();

        await Assert.That(transport.TransportSchemaName).IsEqualTo(QueueSchema);
        await Assert.That(transport.Queues.Contains(DurableWorkflowRegistration.OutcomeQueue)).IsTrue();
        await Assert.That(transport.Queues.Contains(DurableWorkflowRegistration.AdmissionQueue)).IsTrue();
        await Assert.That(messages.DataSource).IsSameReferenceAs(supplied);
        await Assert.That(DurableWorkflowRegistration.DataSource(host.Services)).IsSameReferenceAs(supplied);
    }

    /// <summary>Verifies the guards on the data-source factory overload.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_DataSourceFactory_GuardsArgumentsAndSingleRegistration()
    {
        var options = new WolverineOptions();

        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                (Func<IServiceProvider, NpgsqlDataSource>)null!, DocumentSchema, MessageSchema, QueueSchema))
            .Throws<ArgumentNullException>();
        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                _ => NpgsqlDataSource.Create(SampleConnectionString), "Bad Schema", MessageSchema, QueueSchema))
            .Throws<ArgumentException>();

        options.UseBifrostWorkflowPostgresql(_ => NpgsqlDataSource.Create(SampleConnectionString), DocumentSchema, MessageSchema, QueueSchema);

        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                SampleConnectionString, DocumentSchema, MessageSchema, QueueSchema))
            .Throws<InvalidOperationException>();
    }

    /// <summary>Verifies that a factory returning null fails with a clear message.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_DataSourceFactoryReturnsNull_Throws()
    {
        using var host = new HostBuilder()
            .UseWolverine(options => options.UseBifrostWorkflowPostgresql(
                _ => null!, DocumentSchema, MessageSchema, QueueSchema))
            .Build();

        await Assert.That(() => DurableWorkflowRegistration.DataSource(host.Services))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("returned null");
    }

    /// <summary>Verifies that the builder defaults match the connection-string normalization.</summary>
    [Test]
    public async Task UseBifrostWorkflowDefaults_OmittedAutoPrepare_EnablesAutoPrepareDefaults()
    {
        var builder = new NpgsqlDataSourceBuilder(SampleConnectionString).UseBifrostWorkflowDefaults();

        await Assert.That(builder.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(builder.ConnectionStringBuilder.AutoPrepareMinUsages).IsEqualTo(2);
    }

    /// <summary>Verifies that auto-prepare settings already on the builder are preserved.</summary>
    [Test]
    public async Task UseBifrostWorkflowDefaults_ExplicitAutoPrepare_PreservesCallerSettings()
    {
        var fromString = new NpgsqlDataSourceBuilder(SampleConnectionString + ";Max Auto Prepare=0").UseBifrostWorkflowDefaults();
        var fromProperties = new NpgsqlDataSourceBuilder(SampleConnectionString);
        fromProperties.ConnectionStringBuilder.MaxAutoPrepare = 16;
        fromProperties.ConnectionStringBuilder.AutoPrepareMinUsages = 5;
        fromProperties.UseBifrostWorkflowDefaults();

        await Assert.That(fromString.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(0);
        await Assert.That(fromProperties.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(16);
        await Assert.That(fromProperties.ConnectionStringBuilder.AutoPrepareMinUsages).IsEqualTo(5);
    }

    /// <summary>Verifies that NoResetOnClose leaves auto-prepare disabled on the builder.</summary>
    [Test]
    public async Task UseBifrostWorkflowDefaults_NoResetOnClose_LeavesAutoPrepareDisabled()
    {
        var builder = new NpgsqlDataSourceBuilder(SampleConnectionString + ";No Reset On Close=true").UseBifrostWorkflowDefaults();

        await Assert.That(builder.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(0);
    }
}

/// <summary>Runs a durable host whose only credential comes from a periodic password provider.</summary>
[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class DurableDataSourceFactoryDatabaseTests
{
    private const string DocumentSchema = "factory_db_docs";
    private const string MessageSchema = "factory_db_messages";
    private const string QueueSchema = "factory_db_queues";
    private const string NoticeQueue = "factory_db_notice";

    /// <summary>
    /// Verifies that migration, Marten, the allocator and a Wolverine queue round trip all run on a data source whose
    /// connection string carries no password, as with a Microsoft Entra token refreshed by the caller.
    /// </summary>
    [Test]
    public async Task PeriodicPasswordDataSource_MigratesAndDeliversThroughTheQueue()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var shutdown = timeout.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(shutdown);
        var credentials = new NpgsqlConnectionStringBuilder(database.ConnectionString);
        string password = credentials.Password
            ?? throw new InvalidOperationException("The test database connection string needs a password.");
        int tokenRequests = 0;
        var probe = new WorkflowTransactionDeliveryProbe();

        var root = new HostBuilder()
            .ConfigureServices(services => services.AddSingleton(probe))
            .UseWolverine(options =>
            {
                options.Durability.Mode = DurabilityMode.Solo;
                options.UseBifrostWorkflowPostgresql(
                    _ =>
                    {
                        var builder = new NpgsqlDataSourceBuilder(database.ConnectionString);
                        builder.ConnectionStringBuilder.Password = null;
                        builder.UsePeriodicPasswordProvider(
                            (_, _) =>
                            {
                                Interlocked.Increment(ref tokenRequests);
                                return ValueTask.FromResult(password);
                            },
                            TimeSpan.FromMinutes(30),
                            TimeSpan.FromSeconds(1));
                        return builder.UseBifrostWorkflowDefaults().Build();
                    },
                    DocumentSchema,
                    MessageSchema,
                    QueueSchema,
                    documents => documents.Schema.For<WorkflowTransactionVisit>());
                options.Discovery.DisableConventionalDiscovery();
                options.Discovery.IncludeType(typeof(WorkflowTransactionNoticeProbeHandler));
                options.ListenToPostgresqlQueue(NoticeQueue).UseDurableInbox();
                options.PublishMessage<WorkflowTransactionNotice>().ToPostgresqlQueue(NoticeQueue).UseDurableOutbox();
            })
            .Build();
        await using var host = (IAsyncDisposable)root;

        await root.Services.MigrateBifrostWorkflowStorageAsync(shutdown);
        await root.StartAsync(shutdown);
        try
        {
            var sent = new WorkflowTransactionNotice(Guid.NewGuid(), Guid.NewGuid());
            await root.Services.GetRequiredService<IMessageBus>().PublishAsync(sent);
            var received = await probe.Notice.WaitAsync(TimeSpan.FromSeconds(30), shutdown);

            await using (var session = root.Services.GetRequiredService<IDocumentStore>().LightweightSession())
            {
                session.Store(new WorkflowTransactionVisit { Id = sent.InvocationId });
                await session.SaveChangesAsync(shutdown);
            }

            await using var connection = await DurableWorkflowRegistration.DataSource(root.Services).OpenConnectionAsync(shutdown);
            await using var queueTable = new NpgsqlCommand(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = @schema", connection);
            queueTable.Parameters.AddWithValue("schema", QueueSchema);
            long queueTables = (long)(await queueTable.ExecuteScalarAsync(shutdown))!;

            await Assert.That(received).IsEqualTo(sent);
            await Assert.That(queueTables).IsGreaterThan(0);
            await Assert.That(Volatile.Read(ref tokenRequests)).IsGreaterThanOrEqualTo(1);
            var used = new NpgsqlConnectionStringBuilder(connection.ConnectionString);
            await Assert.That(used.Password).IsNull();
            await Assert.That(used.MaxAutoPrepare).IsEqualTo(64);
        }
        finally
        {
            await root.StopAsync(CancellationToken.None);
        }
    }
}
