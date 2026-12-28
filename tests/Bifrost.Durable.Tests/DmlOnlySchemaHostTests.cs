using System.Text.RegularExpressions;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using TUnit.Core;

using Wolverine;
using Wolverine.Postgresql;
using Wolverine.Postgresql.Transport;

namespace Bifrost.Durable.Tests;

[InstalledSchemaFixture]
public sealed class DmlOnlySchemaHostTests
{
    // The operator provisions Marten and Wolverine before their DML identity starts.
    [Test]
    public async Task ProvisionedHostStartsAdmitsAndRecoversWithNoDdlPrivileges()
    {
        var source = Environment.GetEnvironmentVariable("SCHEMA_TEST_OWNER_CONN")!;
        var restricted = Environment.GetEnvironmentVariable("SCHEMA_TEST_RUNTIME_CONN")!;
        var role = new NpgsqlConnectionStringBuilder(restricted).Username!;
        if (!Regex.IsMatch(role, "^bifrost_schema_dml_[0-9_]+$", RegexOptions.CultureInvariant))
        {
            throw new InvalidOperationException("Expected the disposable schema test role.");
        }

        using var ct = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        using (var owner = Build(source))
        {
            await owner.Services.MigrateBifrostWorkflowStorageAsync(ct.Token);
        }

        await using (var setupScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(source, ct.Token))
        {
            var setup = setupScope.Connection;
            foreach (var schema in new[] { "schema_test_docs", "schema_test_messages", "schema_test_queues", "bifrost_allocation" })
            {
                await using var grant = new NpgsqlCommand($"""
                    GRANT USAGE ON SCHEMA {PgIdentifier.Quote(schema)} TO {PgIdentifier.Quote(role)};
                    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {PgIdentifier.Quote(schema)} TO {PgIdentifier.Quote(role)};
                    GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {PgIdentifier.Quote(schema)} TO {PgIdentifier.Quote(role)};
                    """, setup);
                await grant.ExecuteNonQueryAsync(ct.Token);
            }

            await using var historyProtection = new NpgsqlCommand($"REVOKE INSERT, UPDATE, DELETE ON bifrost_allocation.migration FROM {PgIdentifier.Quote(role)}", setup);
            await historyProtection.ExecuteNonQueryAsync(ct.Token);
        }

        using var runtime = Build(restricted);
        await runtime.StartAsync(ct.Token);
        try
        {
            await using var scope = runtime.Services.CreateAsyncScope();
            var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(restricted, ct.Token);
            var conn = connScope.Connection;
            await using var deny = new NpgsqlCommand("CREATE TABLE bifrost_allocation.must_reject(i integer)", conn);
            var rejected = await Assert.ThrowsAsync<PostgresException>(() => deny.ExecuteNonQueryAsync(ct.Token));
            await Assert.That(rejected!.SqlState).IsEqualTo(PostgresErrorCodes.InsufficientPrivilege);
            var request = new AllocationRequest("app", "test", 1, Guid.NewGuid(), "work", "stable",
                "{}", DateTimeOffset.UtcNow.AddHours(1));
            await using (var first = await conn.BeginTransactionAsync(ct.Token))
            {
                await allocator.SetGenerationAsync(first, request.Tenant, request.Scope, request.Generation, ct.Token);
                await allocator.RecordIntentAsync(first, request, ct.Token);
                var accepted = await allocator.AdmitAsync(first, request, new() { Pool = 2, PerTenant = 1 }, ct.Token);
                await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);
                await FencedCommit.CommitOnceAsync(first, ct.Token);
            }

            await using var retry = await conn.BeginTransactionAsync(ct.Token);
            var duplicate = await allocator.AdmitAsync(retry, request, new() { Pool = 2, PerTenant = 1 }, ct.Token);
            await Assert.That(duplicate.Status).IsEqualTo(AdmissionStatus.Duplicate);
            await FencedCommit.CommitOnceAsync(retry, ct.Token);
        }
        finally
        {
            await runtime.StopAsync(ct.Token);
        }
    }

    private static IHost Build(string connection) => new HostBuilder().UseWolverine(options =>
    {
        options.Discovery.DisableConventionalDiscovery();
        options.Durability.Mode = DurabilityMode.Solo;
        options.UseBifrostWorkflowPostgresql(connection, new DurableWorkflowSchemas { Documents = "schema_test_docs", Messages = "schema_test_messages", Queues = "schema_test_queues" });
        options.ListenToPostgresqlQueue("schema_test_ingress").UseDurableInbox();
    }).Build();

    internal sealed class InstalledSchemaFixtureAttribute() : SkipAttribute("Run scripts/ci/schema-migrations.sh to provision the isolated schema fixture.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("SCHEMA_TEST_RUNTIME_CONN")));
    }
}
