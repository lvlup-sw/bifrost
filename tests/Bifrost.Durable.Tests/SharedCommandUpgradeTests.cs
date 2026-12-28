using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class SharedCommandUpgradeTests
{
    [Test]
    [Arguments("20261215000008_SharedCommands")]
    [Arguments("20261215000009_CommandTiming")]
    public async Task OlderPendingCommandKeepsItsAttemptBudgetAfterTimingUpgrade(string previous)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var connection = connectionScope.Connection;
        await using (var old = await connection.BeginTransactionAsync(token))
        {
            await new PostgresAllocator().InitializeAsync(old, token);
            await SchemaMigrator.ApplyAsync("effects", previous, old, token);
            await using var seed = new NpgsqlCommand("""
                INSERT INTO bifrost_effects.shared_command
                    (tenant,queue,business_key,command_id,partition_key,deployment,request_digest,attempt_limit,attempts,retention)
                VALUES ('red','rooms','setup',gen_random_uuid(),'a','v1',sha256('request'),3,1,interval '1 day')
                """, connection, old);
            await seed.ExecuteNonQueryAsync(token);
            await FencedCommit.CommitOnceAsync(old, token);
        }

        await using var tx = await connection.BeginTransactionAsync(token);
        await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), tx, token);
        await using var check = new NpgsqlCommand("""
            SELECT attempt_limit-attempts FROM bifrost_effects.shared_command
            WHERE business_key='setup' AND policy_revision=0 AND latest_start IS NULL
              AND execution_cutoff IS NULL AND status='ready' AND stop_reason IS NULL
              AND provider_authority IS NULL AND provider_keys IS NULL AND NOT interactive
              AND (SELECT count(*) FROM bifrost_effects.provider_authority)=1
            """, connection, tx);
        await Assert.That((int)((await check.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(2);
        await FencedCommit.CommitOnceAsync(tx, token);
    }

    [Test]
    public async Task EffectsUpgradeRetainsExistingStateAndEnforcesTenantResultReference()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var connection = connectionScope.Connection;
        await using (var old = await connection.BeginTransactionAsync(token))
        {
            await new PostgresAllocator().InitializeAsync(old, token);
            await SchemaMigrator.ApplyAsync("effects", "20261204000007_DurableAgentSessions", old, token);
            await using var seed = new NpgsqlCommand("""
                INSERT INTO bifrost_effects.agent_session(tenant,session_id,revision,payload) VALUES ('red','old',1,'{}')
                """, connection, old);
            await seed.ExecuteNonQueryAsync(token);
            await FencedCommit.CommitOnceAsync(old, token);
        }

        var target = SchemaMigrator.CurrentTarget("effects");
        await using (var upgrade = await connection.BeginTransactionAsync(token))
        {
            await SchemaMigrator.ApplyAsync("effects", target, upgrade, token);
            await FencedCommit.CommitOnceAsync(upgrade, token);
        }

        await using var check = await connection.BeginTransactionAsync(token);
        await Assert.That((await SchemaMigrator.PlanAsync("effects", check, token)).State).IsEqualTo("current");
        await using var previous = new NpgsqlCommand("SELECT revision FROM bifrost_effects.agent_session WHERE session_id='old'", connection, check);
        await Assert.That((long)((await previous.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
        await using var insert = new NpgsqlCommand("""
            INSERT INTO bifrost_effects.shared_command(tenant,queue,business_key,command_id,partition_key,deployment,request_digest,attempt_limit,retention)
            VALUES ('red','rooms','setup',gen_random_uuid(),'a','v1',sha256('request'),3,interval '1 day') RETURNING command_id
            """, connection, check);
        var id = (Guid)((await insert.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var foreign = new NpgsqlCommand("""
            INSERT INTO bifrost_effects.shared_result VALUES ('blue',$1,sha256('result'),'result')
            """, connection, check);
        PgParamBuilder.For(foreign.Parameters).Uuid(id);
        var error = await Assert.ThrowsAsync<PostgresException>(() => foreign.ExecuteNonQueryAsync(token));
        await Assert.That(error!.SqlState).IsEqualTo(PostgresErrorCodes.ForeignKeyViolation);
    }
}
