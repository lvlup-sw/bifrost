// =============================================================================
// <copyright file="DurableDataSourceFactoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Wolverine;
using Wolverine.Persistence.Durability;
using Wolverine.Postgresql;
using Wolverine.Postgresql.Transport;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies durable workflow storage registered on a configured or supplied <see cref="NpgsqlDataSource"/>.</summary>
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
                    return supplied = BifrostNpgsqlDataSourceDefaults.CreatePooled(SampleConnectionString);
                },
                new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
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
                _ => supplied = BifrostNpgsqlDataSourceDefaults.CreatePooled(SampleConnectionString),
                new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema },
                coordinator,
                dispatcher))
            .Build();

        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        var messages = (IMessageDatabase)host.Services.GetRequiredService<IMessageStore>();

        await Assert.That(transport.TransportSchemaName).IsEqualTo(QueueSchema);
        await Assert.That(transport.Queues.Contains(DurableWorkflowRegistration.AdmissionQueue)).IsTrue();
        await Assert.That(messages.DataSource).IsSameReferenceAs(supplied);
        await Assert.That(DurableWorkflowRegistration.DataSource(host.Services)).IsSameReferenceAs(supplied);
    }

    /// <summary>Verifies that the durable workflow builder overload shares its data source with Wolverine.</summary>
    [Test]
    public async Task UseBifrostDurableWorkflow_ConfigureDataSource_SharesDataSourceWithWolverine()
    {
        var compiled = DurableDefaultAlignmentTests.CompileSampleService();
        var coordinator = DurableDefaultAlignmentTests.CheckRole(compiled.Coordinator, compiled.Digest);
        using var host = Host.CreateDefaultBuilder()
            .UseWolverine(options => options.UseBifrostDurableWorkflow(
                SampleConnectionString,
                static (_, _) => { },
                new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema },
                coordinator))
            .Build();

        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        var messages = (IMessageDatabase)host.Services.GetRequiredService<IMessageStore>();

        await Assert.That(transport.Queues.Contains(DurableWorkflowRegistration.AdmissionQueue)).IsTrue();
        await Assert.That(messages.DataSource).IsSameReferenceAs(DurableWorkflowRegistration.DataSource(host.Services));
    }

    /// <summary>Verifies the guards on the data-source factory overload.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_DataSourceFactory_GuardsArgumentsAndSingleRegistration()
    {
        var options = new WolverineOptions();

        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                (Func<IServiceProvider, NpgsqlDataSource>)null!, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<ArgumentNullException>();
        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                _ => BifrostNpgsqlDataSourceDefaults.CreatePooled(SampleConnectionString), new DurableWorkflowSchemas { Documents = "Bad Schema", Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<ArgumentException>();

        options.UseBifrostWorkflowPostgresql(_ => BifrostNpgsqlDataSourceDefaults.CreatePooled(SampleConnectionString), new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema });

        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                SampleConnectionString, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<InvalidOperationException>();
    }

    /// <summary>Verifies that a factory returning null fails with a clear message.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_DataSourceFactoryReturnsNull_Throws()
    {
        using var host = new HostBuilder()
            .UseWolverine(options => options.UseBifrostWorkflowPostgresql(
                _ => null!, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Build();

        await Assert.That(() => DurableWorkflowRegistration.DataSource(host.Services))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("returned null");
    }

    /// <summary>Verifies that the builder overload applies the auto-prepare defaults before the caller's callback.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_ConfigureDataSource_AppliesDefaultsThenCallback()
    {
        IServiceProvider? seen = null;
        using var host = new HostBuilder()
            .UseWolverine(options => options.UseBifrostWorkflowPostgresql(
                SampleConnectionString,
                (services, builder) =>
                {
                    seen = services;
                    builder.ConnectionStringBuilder.AutoPrepareMinUsages = 7;
                },
                new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Build();

        var workflowSource = DurableWorkflowRegistration.DataSource(host.Services);
        var messages = (IMessageDatabase)host.Services.GetRequiredService<IMessageStore>();
        var settings = new NpgsqlConnectionStringBuilder(workflowSource.ConnectionString);

        await Assert.That(settings.NoResetOnClose).IsTrue();
        await Assert.That(settings.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(settings.AutoPrepareMinUsages).IsEqualTo(7);
        await Assert.That(seen).IsNotNull();
        await Assert.That(messages.DataSource).IsSameReferenceAs(workflowSource);
    }

    /// <summary>Verifies that explicit auto-prepare and NoResetOnClose settings in the connection string are preserved.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_ConfigureDataSource_PreservesExplicitAndPooledSettings()
    {
        static NpgsqlConnectionStringBuilder BuiltSettings(string connectionString)
        {
            using var host = new HostBuilder()
                .UseWolverine(options => options.UseBifrostWorkflowPostgresql(
                    connectionString, static (_, _) => { }, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
                .Build();
            return new NpgsqlConnectionStringBuilder(DurableWorkflowRegistration.DataSource(host.Services).ConnectionString);
        }

        var explicitZero = BuiltSettings(SampleConnectionString + ";Max Auto Prepare=0");
        var explicitNoReset = BuiltSettings(SampleConnectionString + ";No Reset On Close=true");
        var explicitReset = BuiltSettings(SampleConnectionString + ";No Reset On Close=false");

        await Assert.That(explicitZero.MaxAutoPrepare).IsEqualTo(0);
        await Assert.That(explicitZero.NoResetOnClose).IsTrue();
        await Assert.That(explicitNoReset.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(explicitNoReset.NoResetOnClose).IsTrue();
        await Assert.That(explicitReset.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(explicitReset.NoResetOnClose).IsFalse();
    }

    /// <summary>Verifies that the public helper applies the defaults that Bifrost uses on the data sources it builds.</summary>
    [Test]
    [Arguments("", 64, 2)]
    [Arguments(";Max Auto Prepare=16", 16, 2)]
    [Arguments(";Auto Prepare Min Usages=5", 64, 5)]
    [Arguments(";Max Auto Prepare=0", 0, 5)]
    [Arguments(";No Reset On Close=true", 64, 2)]
    public async Task ApplyBifrostDefaults_HostBuilder_MatchesTheBuiltDataSource(string suffix, int maxAutoPrepare, int minUsages)
    {
        var builder = BifrostNpgsqlDataSourceDefaults.CreateBuilder(SampleConnectionString);
        builder.ConnectionStringBuilder.ConnectionString = SampleConnectionString + suffix;
        await Assert.That(builder.ConnectionStringBuilder.NoResetOnClose).IsEqualTo(suffix.Contains("No Reset", StringComparison.Ordinal))
            .Because("the host builder must start without the Bifrost defaults");

        var returned = builder.ApplyBifrostDefaults();

        await Assert.That(returned).IsSameReferenceAs(builder);
        await Assert.That(builder.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(maxAutoPrepare);
        await Assert.That(builder.ConnectionStringBuilder.AutoPrepareMinUsages).IsEqualTo(minUsages);
        await using var source = BifrostNpgsqlDataSourceDefaults.BuildConfigured(builder);
        var built = new NpgsqlConnectionStringBuilder(source.ConnectionString);
        var expected = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(SampleConnectionString + suffix);
        await Assert.That(built.MaxAutoPrepare).IsEqualTo(expected.MaxAutoPrepare);
        await Assert.That(built.AutoPrepareMinUsages).IsEqualTo(expected.AutoPrepareMinUsages);
    }

    /// <summary>Verifies the guard on the public helper.</summary>
    [Test]
    public async Task ApplyBifrostDefaults_NullBuilder_Throws() =>
        await Assert.That(() => DurableWorkflowRegistration.ApplyBifrostDefaults(null!)).Throws<ArgumentNullException>();

    /// <summary>Verifies the guards on the builder overload.</summary>
    [Test]
    public async Task UseBifrostWorkflowPostgresql_ConfigureDataSource_GuardsArguments()
    {
        var options = new WolverineOptions();

        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                SampleConnectionString, (Action<IServiceProvider, NpgsqlDataSourceBuilder>)null!, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<ArgumentNullException>();
        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                " ", static (_, _) => { }, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<ArgumentException>();
        await Assert.That(() => options.UseBifrostWorkflowPostgresql(
                "Not A Setting=1", static (_, _) => { }, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema }))
            .Throws<ArgumentException>();
    }
}

/// <summary>Runs a durable host whose only credential comes from a periodic password provider.</summary>
[PasswordAuthentication.Required]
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
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(PasswordAuthentication.Bootstrap, shutdown);
        await Assert.That(await PasswordAuthentication.RefusesWithoutPasswordAsync(database.ConnectionString, shutdown)).IsTrue()
            .Because("the fixture must require a password, or the provider is never proven to sign in");
        var credentials = new NpgsqlConnectionStringBuilder(database.ConnectionString);
        string password = credentials.Password!;
        credentials.Password = null;
        string passwordless = credentials.ConnectionString;
        int tokenRequests = 0;
        var probe = new WorkflowTransactionDeliveryProbe();

        var root = new HostBuilder()
            .ConfigureServices(services => services.AddSingleton(probe))
            .UseWolverine(options =>
            {
                options.Durability.Mode = DurabilityMode.Solo;
                options.UseBifrostWorkflowPostgresql(
                    passwordless,
                    (_, builder) => builder.UsePeriodicPasswordProvider(
                        (_, _) =>
                        {
                            Interlocked.Increment(ref tokenRequests);
                            return ValueTask.FromResult(password);
                        },
                        TimeSpan.FromMinutes(30),
                        TimeSpan.FromSeconds(1)),
                    new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema });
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

            await using (var session = root.Services.GetRequiredService<VisitAndResultStore>().LightweightSession())
            {
                session.Store(new WorkflowResultDocument(
                    sent.WorkId.ToString("N") + ":1",
                    new DispatchAddress("tenant", "scope", 1, sent.InvocationId),
                    "act",
                    "test.v1",
                    "digest",
                    Bifrost.Buffers.DetachedJson.ParseElement("{}"u8)));
                await session.SaveChangesAsync(shutdown);
            }

            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(DurableWorkflowRegistration.DataSource(root.Services), shutdown);
            var connection = connectionScope.Connection;
            await using var queueTable = new NpgsqlCommand(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = @schema", connection);
            PgParamBuilder.For(queueTable.Parameters).Text("schema", QueueSchema);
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

/// <summary>
/// The password-authenticated PostgreSQL fixture in <c>BIFROST_PASSWORD_AUTH_TEST_CONN</c>, which
/// <c>scripts/ci/durable-validation.sh</c> starts with SCRAM required. The workload fixture trusts every login,
/// so a test of password sign-in passes there without the password ever being read (bifrost#434).
/// </summary>
internal static class PasswordAuthentication
{
    internal const string Variable = "BIFROST_PASSWORD_AUTH_TEST_CONN";

    internal static string Bootstrap =>
        Environment.GetEnvironmentVariable(Variable) ?? throw new InvalidOperationException($"Set {Variable}.");

    /// <summary>Returns whether the server refuses a login that carries no password.</summary>
    internal static async Task<bool> RefusesWithoutPasswordAsync(string connectionString, CancellationToken cancellationToken)
    {
        var passwordless = new NpgsqlConnectionStringBuilder(connectionString) { Password = null, Pooling = false };
        try
        {
            await using var connection = await WorkflowConnectionScope.OpenDedicatedAsync(passwordless.ConnectionString, cancellationToken);
            return false;
        }
        catch (PostgresException error) when (error.SqlState is PostgresErrorCodes.InvalidPassword or PostgresErrorCodes.InvalidAuthorizationSpecification)
        {
            return true;
        }
        catch (NpgsqlException error) when (error.Message.Contains("password", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
    }

    /// <summary>Skips a test unless the password-authenticated fixture is configured.</summary>
    internal sealed class RequiredAttribute()
        : SkipAttribute($"Set {Variable} to a password-authenticated PostgreSQL fixture")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(Variable)));
    }
}
