// =============================================================================
// <copyright file="PostgresDurableAgentSessionStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;

using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using TUnit.Core;

namespace Bifrost.Agents.AgentFramework.Npgsql.Tests;

public sealed class PostgresDurableAgentSessionStoreTests
{
    private const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    public async Task LeaseDurationBelowMinimumThrowsAndRegistrationInvokesConfigureOnce()
    {
        const string unusedConnectionString = "Host=127.0.0.1;Database=bifrost_unused;Pooling=false";
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(unusedConnectionString);

        await Assert.That(() => new PostgresDurableAgentSessionStore(
                dataSource,
                options => options.LeaseDuration = TimeSpan.FromMilliseconds(29)))
            .Throws<ArgumentOutOfRangeException>();

        await Assert.That(() => new ServiceCollection().AddPostgresDurableAgentSessionStore(
                unusedConnectionString,
                options => options.LeaseDuration = TimeSpan.FromMilliseconds(29)))
            .Throws<ArgumentOutOfRangeException>();

        int configureCalls = 0;
        var services = new ServiceCollection()
            .AddSingleton<IDurableAgentSessionStore>(new InMemoryDurableAgentSessionStore())
            .AddSingleton<IDurableAgentSessionStore>(new InMemoryDurableAgentSessionStore())
            .AddPostgresDurableAgentSessionStore(
                unusedConnectionString,
                options =>
                {
                    configureCalls++;
                    options.LeaseDuration = TimeSpan.FromMilliseconds(30);
                });

        await using var provider = services.BuildServiceProvider();
        var resolved = provider.GetRequiredService<IDurableAgentSessionStore>();
        var allStores = provider.GetServices<IDurableAgentSessionStore>().ToArray();

        await Assert.That(configureCalls).IsEqualTo(1);
        await Assert.That(resolved).IsTypeOf<PostgresDurableAgentSessionStore>();
        await Assert.That(allStores.Length).IsEqualTo(1);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task AgentSessionsSurviveHostRestartAcrossDistinctServiceProvidersAndDataSources()
    {
        await using var testDb = await DisposableDatabase.CreateAsync();

        await using (var hostOneServices = new ServiceCollection()
            .AddPostgresDurableAgentSessionStore(testDb.ConnectionString)
            .AddBifrostDurableAgent(_ => new HistoryEchoChatClient().CreateDurableAIAgent(
                instructions: "Keep concise conversation history.",
                name: "support-agent"))
            .BuildServiceProvider())
        {
            await MigrateAllocatorAndSessionsAsync(testDb.ConnectionString, hostOneServices.GetRequiredService<PostgresDurableAgentSessionStore>());
            var runnerOne = hostOneServices.GetRequiredService<DurableAgentRunner>();
            var turnOne = await runnerOne.RunTurnAsync(
                NewAttemptContext("contoso"),
                new AgentTurnEnvelope("restart-session-1", "First question: invoice #101"));

            await Assert.That(turnOne.ResponseText).IsEqualTo("[1] Echo: First question: invoice #101");
        }

        await using (var hostTwoServices = new ServiceCollection()
            .AddBifrostDurableAgent(_ => new HistoryEchoChatClient().CreateDurableAIAgent(
                instructions: "Keep concise conversation history.",
                name: "support-agent"))
            .AddPostgresDurableAgentSessionStore(testDb.ConnectionString)
            .BuildServiceProvider())
        {
            var runnerTwo = hostTwoServices.GetRequiredService<DurableAgentRunner>();
            var turnTwo = await runnerTwo.RunTurnAsync(
                NewAttemptContext("contoso"),
                new AgentTurnEnvelope("restart-session-1", "Follow-up: did you credit it?"));

            await Assert.That(turnTwo.ResponseText).IsEqualTo("[2] Echo: Follow-up: did you credit it?");

            var storeTwo = hostTwoServices.GetRequiredService<PostgresDurableAgentSessionStore>();
            var (version, snapshot) = await storeTwo.ReadSnapshotAsync(new AgentSessionIdentity { Tenant = "contoso", SessionId = "restart-session-1" });
            await Assert.That(version).IsEqualTo(2L);
            await Assert.That(snapshot).IsNotNull();
        }
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task CommitRejectsEmptyContainersBeyondReadableDepth()
    {
        await using var testDb = await DisposableDatabase.CreateAsync();
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(testDb.ConnectionString);
        await using var store = new PostgresDurableAgentSessionStore(dataSource);
        await MigrateAllocatorAndSessionsAsync(testDb.ConnectionString, store);
        var session = new AgentSessionIdentity { Tenant = "contoso", SessionId = "depth" };
        var lease = await store.CheckOutAsync(session);
        string prefix = new('[', 64);
        string suffix = new(']', 64);
        foreach (string child in new[] { "[]", "{}" })
        {
            using var invalid = JsonDocument.Parse(prefix + child + suffix, new JsonDocumentOptions { MaxDepth = 65 });
            await Assert.ThrowsAsync<ArgumentException>(async () => await store.CommitAsync(lease, invalid.RootElement));
        }

        using var valid = JsonDocument.Parse(prefix + "1" + suffix);
        await store.CommitAsync(lease, valid.RootElement);
        await store.ReleaseAsync(lease);
        var (version, saved) = await store.ReadSnapshotAsync(session);
        await Assert.That(version).IsEqualTo(1L);
        await Assert.That(saved?.GetRawText()).IsEqualTo(valid.RootElement.GetRawText());
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task StaleWriterFailsRevisionCheckAndLeavesNewerCommittedSessionIntact()
    {
        await using var testDb = await DisposableDatabase.CreateAsync();
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(testDb.ConnectionString);
        await Assert.That(() => new PostgresDurableAgentSessionStore(
                dataSource,
                options => options.LeaseDuration = TimeSpan.FromMilliseconds(29)))
            .Throws<ArgumentOutOfRangeException>();

        await using var fastExpiryStore = new PostgresDurableAgentSessionStore(
            dataSource,
            options => options.LeaseDuration = TimeSpan.FromSeconds(30));
        await using var takeoverStore = new PostgresDurableAgentSessionStore(
            dataSource,
            options => options.LeaseDuration = TimeSpan.FromSeconds(30));

        await MigrateAllocatorAndSessionsAsync(testDb.ConnectionString, takeoverStore);

        var session = new AgentSessionIdentity { Tenant = "contoso", SessionId = "fenced-session" };
        var leaseA = await fastExpiryStore.CheckOutAsync(session);
        await Assert.That(leaseA.Version).IsEqualTo(0L);
        await Assert.That(leaseA.SerializedSession).IsNull();

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await takeoverStore.CheckOutAsync(session);
        });

        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        await using (var expire = new NpgsqlCommand(
            "UPDATE bifrost_effects.agent_session SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND session_id = $2",
            connectionScope.Connection))
        {
            PgParamBuilder.For(expire.Parameters)
                .Text(session.Tenant)
                .Text(session.SessionId);
            int expiredRows = await expire.ExecuteNonQueryAsync();
            await Assert.That(expiredRows).IsEqualTo(1);
        }

        var leaseB = await takeoverStore.CheckOutAsync(session);
        await Assert.That(leaseB.Version).IsEqualTo(0L);

        using var docB = JsonDocument.Parse("""{"winner":"writer-b","turn":1}""");
        await takeoverStore.CommitAsync(leaseB, docB.RootElement);

        using var staleDocA = JsonDocument.Parse("""{"winner":"stale-writer-a","turn":1}""");
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await fastExpiryStore.CommitAsync(leaseA, staleDocA.RootElement);
        });

        var leaseC = await takeoverStore.CheckOutAsync(session);
        await Assert.That(leaseC.Version).IsEqualTo(1L);
        await Assert.That(leaseC.SerializedSession?.GetProperty("winner").GetString()).IsEqualTo("writer-b");

        using var docC = JsonDocument.Parse("""{"winner":"writer-c","turn":2}""");
        var forgedStaleRevisionLease = leaseC with { Version = 0L };
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await takeoverStore.CommitAsync(forgedStaleRevisionLease, docC.RootElement);
        });

        await takeoverStore.CommitAsync(leaseC, docC.RootElement);
        var (finalVersion, finalSnapshot) = await takeoverStore.ReadSnapshotAsync(session);
        await Assert.That(finalVersion).IsEqualTo(2L);
        await Assert.That(finalSnapshot?.GetProperty("winner").GetString()).IsEqualTo("writer-c");
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task BifrostSchemaCliMigratesEffectsStoreWithAgentSessionTable()
    {
        await using var testDb = await DisposableDatabase.CreateAsync();
        string toolDll = LocateSchemaToolDll();

        await RunBifrostSchemaAsync(toolDll, testDb.ConnectionString, "apply", "allocator", SchemaMigrator.CurrentTarget("allocator"));
        await RunBifrostSchemaAsync(toolDll, testDb.ConnectionString, "apply", "effects", SchemaMigrator.CurrentTarget("effects"));

        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(testDb.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using (var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var plan = await SchemaMigrator.PlanAsync("effects", tx);
            await Assert.That(plan.State).IsEqualTo("current");
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using (var checkTable = new NpgsqlCommand("SELECT pg_catalog.to_regclass('bifrost_effects.agent_session') IS NOT NULL", connection))
        {
            var exists = (bool)((await checkTable.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(exists).IsTrue();
        }

        var services = new ServiceCollection()
            .AddSingleton(dataSource)
            .AddPostgresDurableAgentSessionStore(sp => sp.GetRequiredService<NpgsqlDataSource>());
        await using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IDurableAgentSessionStore>();

        var identity = new AgentSessionIdentity { Tenant = "cli-tenant", SessionId = "cli-session" };
        var lease = await store.CheckOutAsync(identity);
        using var payload = JsonDocument.Parse("""{"migratedBy":"bifrost-schema"}""");
        await store.CommitAsync(lease, payload.RootElement);
        await store.ReleaseAsync(lease);

        var concrete = provider.GetRequiredService<PostgresDurableAgentSessionStore>();
        var (version, saved) = await concrete.ReadSnapshotAsync(identity);
        await Assert.That(version).IsEqualTo(1L);
        await Assert.That(saved?.GetProperty("migratedBy").GetString()).IsEqualTo("bifrost-schema");
    }

    private static async Task MigrateAllocatorAndSessionsAsync(string connectionString, PostgresDurableAgentSessionStore sessionStore)
    {
        await using var adminSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(adminSource);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await new PostgresAllocator().InitializeAsync(tx);
        await sessionStore.InitializeAsync(tx);
        await FencedCommit.CommitOnceAsync(tx);
    }

    private static JobAttemptContext NewAttemptContext(string tenant)
    {
        Guid invocationId = Guid.CreateVersion7();
        return new JobAttemptContext(
            tenant,
            invocationId,
            Guid.CreateVersion7(),
            Guid.CreateVersion7(),
            new OperationKey(invocationId.ToString("N")))
        {
            StepMemoizer = new InMemoryAttemptStepMemoizer(),
        };
    }

    private static string LocateSchemaToolDll()
    {
        string baseDir = AppContext.BaseDirectory;
        string candidate = Path.GetFullPath(
            Path.Combine(baseDir, "..", "..", "..", "..", "..", "src", "Bifrost.Schema.Tool", "bin", "Release", "net10.0", "Bifrost.Schema.Tool.dll"));
        if (File.Exists(candidate))
        {
            return candidate;
        }

        string debugCandidate = Path.GetFullPath(
            Path.Combine(baseDir, "..", "..", "..", "..", "..", "src", "Bifrost.Schema.Tool", "bin", "Debug", "net10.0", "Bifrost.Schema.Tool.dll"));
        if (File.Exists(debugCandidate))
        {
            return debugCandidate;
        }

        throw new FileNotFoundException("Could not locate Bifrost.Schema.Tool.dll.", candidate);
    }

    private static async Task RunBifrostSchemaAsync(string toolDll, string connectionString, params string[] arguments)
    {
        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add(toolDll);
        foreach (string arg in arguments)
        {
            psi.ArgumentList.Add(arg);
        }

        psi.Environment["BIFROST_SCHEMA_CONNECTION"] = connectionString;
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi) ?? throw new InvalidOperationException("Failed to start bifrost-schema.");
        string stdout = await process.StandardOutput.ReadToEndAsync();
        string stderr = await process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException($"bifrost-schema exited with {process.ExitCode}: {stderr} {stdout}");
        }
    }

    internal sealed class SkipIfNoPostgresAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }

    private sealed class DisposableDatabase(string adminConnectionString, string databaseName, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString { get; } = connectionString;

        public static async Task<DisposableDatabase> CreateAsync()
        {
            string baseConn = Environment.GetEnvironmentVariable(DatabaseVariable) ?? throw new InvalidOperationException("Expected non-null value.");
            var adminBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = "postgres", Pooling = false };
            string dbName = $"agent_sess_{Guid.NewGuid():N}";
            await using (var adminConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminBuilder.ConnectionString))
            {
                var adminConn = adminConnScope.Connection;
                await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), adminConn);
                await create.ExecuteNonQueryAsync();
            }

            var targetBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
            return new DisposableDatabase(adminBuilder.ConnectionString, dbName, targetBuilder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            await using var adminConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnectionString);
            var adminConn = adminConnScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(databaseName)} WITH (FORCE)", adminConn);
            await drop.ExecuteNonQueryAsync();
        }
    }

    private sealed class HistoryEchoChatClient : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            var users = messages.Where(m => m.Role == ChatRole.User).ToArray();
            string latest = users.Length == 0 ? string.Empty : users[^1].Text;
            string turnNumber = users.Length.ToString(CultureInfo.InvariantCulture);
            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, $"[{turnNumber}] Echo: {latest}")));
        }

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            var response = await this.GetResponseAsync(messages, options, cancellationToken);
            foreach (var update in response.ToChatResponseUpdates())
            {
                yield return update;
            }
        }

        public object? GetService(Type serviceType, object? serviceKey = null) =>
            serviceKey is null && serviceType.IsInstanceOfType(this) ? this : null;

        public void Dispose()
        {
        }
    }
}
