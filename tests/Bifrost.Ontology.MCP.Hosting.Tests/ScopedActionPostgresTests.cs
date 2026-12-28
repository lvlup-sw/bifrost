using System.Security.Claims;

using Bifrost.Postgres;
using global::Npgsql;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.Npgsql;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

public sealed partial class ProviderBoundDispatchTests
{
    // The host preflights the grant, then the canonical store revokes it before binding.
    [Test]
    [SkipIfNoPostgres]
    public async Task ScopedMcpActionRechecksLiveGrantAndTargetInTheMutationTransaction()
    {
        string connection = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionVariable)!;
        string schema = $"mcp_action_{Guid.NewGuid():N}";
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        await using var create = admin.CreateCommand($"CREATE SCHEMA {PgIdentifier.Quote(schema)}");
        await create.ExecuteNonQueryAsync();

        try
        {
            var options = new NpgsqlConnectionStringBuilder(connection) { SearchPath = schema };
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(options.ConnectionString);
            await using var seed = source.CreateCommand("""
                CREATE TABLE grant_state (
                    tenant text, actor text, grant_id text, active boolean,
                    PRIMARY KEY (tenant, actor, grant_id)
                );
                CREATE TABLE position (
                    tenant text, id text, owner text, trades integer NOT NULL DEFAULT 0,
                    PRIMARY KEY (tenant, id)
                );
                INSERT INTO grant_state VALUES
                    ('north', 'reviewer', 'act', true), ('north', 'second', 'act', true),
                    ('south', 'reviewer', 'act', true);
                INSERT INTO position (tenant, id, owner) VALUES
                    ('north', 'P-1', 'reviewer'), ('south', 'P-1', 'second'),
                    ('north', 'P-2', 'second');
                """);
            await seed.ExecuteNonQueryAsync();

            var graph = TestOntologyGraphFactory.CreateTradingGraph();
            var projection = new InMemoryObjectSetProvider(graph);
            projection.Seed(new TestPosition { Tenant = "north", Id = "P-1", Owner = "reviewer" }, "north");
            projection.Seed(new TestPosition { Tenant = "south", Id = "P-1", Owner = "reviewer" }, "stale south");
            projection.Seed(new TestPosition { Tenant = "north", Id = "P-2", Owner = "reviewer" }, "stale owner");

            var domain = new TransactionalTradingFixture(source, graph);
            var services = new ServiceCollection();
            services.AddSingleton(graph);
            services.AddSingleton<IObjectSetProvider>(projection);
            services.AddSingleton<IKnowledgeAccessPolicy>(new RowVisibility());
            services.AddKnowledgeQueries<RowVisibility>();
            services.AddSingleton<IScopedOntologyToolAuthorizer>(domain);
            services.AddSingleton<IPostgresScopedOntologyActionBinder>(domain);
            services.AddSingleton(source);
            services.AddSingleton<IScopedOntologyActionDispatcher, PostgresScopedOntologyActionDispatcher>();
            ClaimsPrincipal current = Principal("north", "act", "old-grant");
            RegisterTools(services, graph, () => current);

            var (client, disposables, _) = await ConnectAsync(services);
            try
            {
                await VerifyActionCatalogAsync(client);
                UpdateAfterStaging(source, domain);
                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-1"))).StructuredContent!.Value.GetRawText())
                    .Contains("P-1");
                domain.AfterStaging = null;
                await Assert.That(await CountTransactionsAsync()).IsEqualTo(1);

                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-2"))).StructuredContent!.Value.GetRawText())
                    .Contains("Action target unavailable.");
                current = Principal("south", "act");
                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-1"))).StructuredContent!.Value.GetRawText())
                    .Contains("Action target unavailable.");
                current = ScopedPrincipal("north", "second", "act");
                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-1"))).StructuredContent!.Value.GetRawText())
                    .Contains("Action target unavailable.");
                current = Principal("north", "act");

                domain.FailAfterWrite = true;
                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-1"))).StructuredContent!.Value.GetRawText())
                    .Contains("Domain action refused after staging.");
                domain.FailAfterWrite = false;
                await Assert.That(await CountTransactionsAsync()).IsEqualTo(1);

                UpdateBeforeBinding(source, domain);
                await Assert.That((await client.CallToolAsync("ontology_action", ActionArgs("P-1"))).StructuredContent!.Value.GetRawText())
                    .Contains("Action target unavailable.");
                await Assert.That(await CountTransactionsAsync()).IsEqualTo(1);
            }
            finally
            {
                await ProcessDisposablesAsync(disposables);
            }

            async Task<int> CountTransactionsAsync()
            {
                await using var count = source.CreateCommand("SELECT sum(trades)::int FROM position");
                return (int)(await count.ExecuteScalarAsync())!;
            }
        }
        finally
        {
            await using var drop = admin.CreateCommand($"DROP SCHEMA {PgIdentifier.Quote(schema)} CASCADE");
            await drop.ExecuteNonQueryAsync();
        }

        static void RegisterTools(IServiceCollection services, OntologyGraph graph, Func<ClaimsPrincipal> principal)
        {
            services.AddMcpServer()
                .AddScopedOntologyTools(graph, new Dictionary<string, string> { ["ontology_action"] = "act" },
                    static (provider, _, _) => provider)
                .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
                {
                    request.User = principal();
                    return next(request, token);
                }));
        }

        static void UpdateBeforeBinding(NpgsqlDataSource source, TransactionalTradingFixture domain)
        {
            domain.BeforeBinding = async () =>
            {
                await using var revoke = source.CreateCommand("""
                    UPDATE grant_state SET active = false
                    WHERE tenant = 'north' AND actor = 'reviewer' AND grant_id = 'act'
                    """);
                await revoke.ExecuteNonQueryAsync();
            };
        }

        static void UpdateAfterStaging(NpgsqlDataSource source, TransactionalTradingFixture domain)
        {
            domain.AfterStaging = async () =>
            {
                await using var revokeConnectionScope = await WorkflowConnectionScope.OpenAsync(source);
                var revokeConnection = revokeConnectionScope.Connection;
                await using var revokeTransaction = await revokeConnection.BeginTransactionAsync();
                await using var revoke = new NpgsqlCommand("""
                    SET LOCAL lock_timeout = '100ms';
                    UPDATE grant_state SET active = false
                    WHERE tenant = 'north' AND actor = 'reviewer' AND grant_id = 'act'
                    """, revokeConnection, revokeTransaction);
                var error = await Assert.ThrowsAsync<PostgresException>(() => revoke.ExecuteNonQueryAsync());
                await Assert.That(error!.SqlState).IsEqualTo(PostgresErrorCodes.LockNotAvailable);
            };
        }

        static async ValueTask VerifyActionCatalogAsync(ModelContextProtocol.Client.McpClient client)
        {
            await Assert.That((await client.ListToolsAsync()).Select(tool => tool.Name)).IsEquivalentTo(new[] { "ontology_action" });
        }

        static async ValueTask ProcessDisposablesAsync(IAsyncDisposable[] disposables)
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    private sealed class TransactionalTradingFixture(NpgsqlDataSource source, OntologyGraph graph)
        : IScopedOntologyToolAuthorizer, IPostgresScopedOntologyActionBinder
    {
        public bool FailAfterWrite { get; set; }

        public Func<Task>? BeforeBinding { get; set; }

        public Func<Task>? AfterStaging { get; set; }

        public async ValueTask<bool> HasGrantAsync(KnowledgeScope scope, string grant, CancellationToken cancellationToken)
        {
            await using var command = source.CreateCommand("""
                SELECT active FROM grant_state WHERE tenant = $1 AND actor = $2 AND grant_id = $3
                """);
            BindGrant(command, scope, grant);
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }

        public async ValueTask<PostgresScopedOntologyActionBinding?> BindAsync(NpgsqlTransaction transaction, KnowledgeScope scope,
            string grant, ActionContext context, CancellationToken cancellationToken)
        {
            if (this.BeforeBinding is { } before)
            {
                this.BeforeBinding = null;
                await before();
            }

            if (grant != "act" || scope.Actor.PrincipalType != "User" || (context.Domain, context.ObjectType, context.ActionName) != ("trading", "TestPosition", "execute_trade"))
            {
                return null;
            }

            await using var authorization = new NpgsqlCommand("""
                SELECT p.id FROM grant_state g JOIN position p ON p.tenant = g.tenant AND p.owner = g.actor
                WHERE g.tenant = $1 AND g.actor = $2 AND g.grant_id = $3 AND p.id = $4 AND g.active
                FOR SHARE OF g FOR NO KEY UPDATE OF p
                """, transaction.Connection, transaction);
            BindGrant(authorization, scope, grant);
            PgParamBuilder.For(authorization.Parameters).Text(context.ObjectId);
            if (await authorization.ExecuteScalarAsync(cancellationToken) is not string)
            {
                return null;
            }

            var principal = scope.Actor with { GrantedAuthorities = [grant] };
            return new(principal, new AuthorityAuthorizationActionDispatcher(
                new TransactionalTrade(transaction, scope.TenantId, this.FailAfterWrite, this.AfterStaging), graph));
        }

        private static void BindGrant(NpgsqlCommand command, KnowledgeScope scope, string grant)
        {
            PgParamBuilder.For(command.Parameters)
                .Text(scope.TenantId)
                .Text(scope.Actor.PrincipalId)
                .Text(grant);
        }
    }

    private sealed class TransactionalTrade(NpgsqlTransaction transaction, string tenant, bool failAfterWrite,
        Func<Task>? afterStaging) : IActionDispatcher
    {
        public async Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            if (context.Principal.GrantedAuthorities.Contains("old-grant"))
            {
                return new(false, Error: "A stale authority reached the mutation.");
            }

            await using var update = new NpgsqlCommand("""
                UPDATE position SET trades = trades + 1
                WHERE tenant = $1 AND id = $2 AND owner = $3
                RETURNING id
                """, transaction.Connection, transaction);
            PgParamBuilder.For(update.Parameters)
                .Text(tenant)
                .Text(context.ObjectId)
                .Text(context.Principal.PrincipalId);
            var id = (string?)await update.ExecuteScalarAsync(ct);
            if (afterStaging is not null)
            {
                await afterStaging();
            }

            if (failAfterWrite)
            {
                return new(false, Error: "Domain action refused after staging.");
            }

            return id is not null
                ? new(true, new TestTradeExecutionResult { Success = true, TradeId = id })
                : new(false, Error: "Action target unavailable.");
        }
    }
}
