// =============================================================================
// <copyright file="WorkflowKernelProtocolSqlTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// SQL-level tests of the kernel protocol of migration <c>PortableWorkflows</c>. Each test installs the stores in a
/// private database and calls the functions as a host does, with no host code between the test and PostgreSQL.
/// </summary>
/// <remarks>
/// Each new function has one test here or more. The cases with a held lock prove the ownership protocol: the function
/// locks first and samples the clock after the lock, so a lease or a deadline that ends during the lock wait gives a
/// stale result and no write. The deep cases (the lock-wait harness, broken copies, forced interleavings and counts)
/// belong to the tasks that move the hosts.
/// </remarks>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class WorkflowKernelProtocolSqlTests
{
    /// <summary>
    /// Helper functions in a schema of the test. <c>kt.u</c> makes a fixed id. <c>kt.start</c> starts run
    /// <c>flow@1</c> of tenant <c>t</c> with run id <c>u(n)</c>, invocation <c>u(n+1)</c>, work <c>u(n+2)</c> and lease
    /// <c>u(n+3)</c>. The other helpers call one lane function for that run and return its result codes as text.
    /// </summary>
    private const string Fixture = """
        CREATE SCHEMA kt;
        INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
        VALUES ('p1', 10, 10, 'fifo:1'), ('p2', 10, 10, 'fifo:1');

        CREATE FUNCTION kt.u(n integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS
        $$ SELECT ('00000000-0000-0000-0000-' || lpad(n::text, 12, '0'))::uuid $$;

        CREATE FUNCTION kt.start(p_scope text, p_n integer, p_lease interval DEFAULT interval '1 minute', p_format smallint DEFAULT 0,
                                 p_digest text DEFAULT 'digest')
        RETURNS text LANGUAGE sql AS $$
            SELECT string_agg(o_kind || ':' || (o_admitted_at IS NOT NULL), ',')
            FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[kt.u(p_n)],
                ARRAY['dep'], ARRAY[p_digest], ARRAY['Running'], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                ARRAY[kt.u(p_n + 1)], ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)],
                'p1', 10, 10, 8, 8, p_lease, 1, false, '', NULL, 'fifo:1', true, true, ARRAY[p_format]) $$;

        CREATE FUNCTION kt.hand_off(p_scope text, p_n integer, p_rev integer, p_wait boolean) RETURNS text LANGUAGE sql AS $$
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.hand_off_lease_v2(
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[1]::bigint[], ARRAY[p_rev],
                ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'],
                ARRAY['{}'], ARRAY[kt.u(p_n + 4)], interval '1 minute', false, p_wait) $$;

        CREATE FUNCTION kt.finish(p_scope text, p_n integer, p_rev integer, p_wait boolean) RETURNS text LANGUAGE sql AS $$
            SELECT COALESCE(string_agg(o_ord || ':' || o_kind, ',' ORDER BY o_ord), '')
            FROM bifrost_server.advance_leases_v2(
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[1]::bigint[], ARRAY[p_rev],
                ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)], ARRAY['Completed'], ARRAY['{"s":"done"}'], ARRAY['{}'],
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                'p1', 10, 10, 8, 8, interval '1 minute', 0, false, '', NULL, 'fifo:1', true, p_wait) $$;

        CREATE FUNCTION kt.approval(p_scope text, p_n integer, p_rev integer, p_delay interval DEFAULT NULL, p_grant text DEFAULT '')
        RETURNS text LANGUAGE sql AS $$
            SELECT o_code || ':' || COALESCE(o_revision::text, '')
            FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope],
                ARRAY[1]::bigint[], ARRAY[p_rev], ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)],
                ARRAY[5::smallint], ARRAY[kt.u(p_n + 5)], ARRAY['approve'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[p_delay], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[p_grant], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true) $$;

        CREATE FUNCTION kt.decide(p_scope text, p_n integer, p_rev integer, p_decision integer, p_outcome text, p_grant text DEFAULT NULL,
                                  p_next text DEFAULT 'Completed')
        RETURNS text LANGUAGE sql AS $$
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope],
                ARRAY[1]::bigint[], ARRAY[p_rev], ARRAY[1::smallint], ARRAY[kt.u(p_n + 5)], ARRAY[kt.u(p_decision)::text],
                ARRAY[p_outcome], p_actor => ARRAY['amy'],
                p_grant_ord => CASE WHEN p_grant IS NULL THEN NULL ELSE ARRAY[0] END,
                p_grant => CASE WHEN p_grant IS NULL THEN NULL ELSE ARRAY[p_grant] END,
                p_next_status => CASE WHEN p_rev IS NULL THEN NULL ELSE ARRAY[p_next] END,
                p_state => CASE WHEN p_rev IS NULL THEN NULL ELSE ARRAY['{"s":3}'] END) $$;
        """;

    /// <summary>The schema has the tables, columns and indexes that the plan names for task 3.1.</summary>
    [Test]
    public async Task SchemaHoldsTheRegistryTheFormatColumnAndTheTwoDueIndexes()
    {
        await using var db = await KernelDatabase.CreateAsync();

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(c.relname, ',' ORDER BY c.relname)
            FROM pg_class AS c
            WHERE c.relnamespace = 'bifrost_server'::regnamespace AND c.relkind = 'r'
              AND c.relname IN ('portable_program', 'portable_program_pointer', 'portable_workflow_owner', 'portable_schema_adapter',
                                'catalog_epoch', 'workflow_arm_outcome', 'workflow_timer', 'workflow_decision_failure')
            """)).IsEqualTo("catalog_epoch,portable_program,portable_program_pointer,portable_schema_adapter,portable_workflow_owner," +
                "workflow_arm_outcome,workflow_decision_failure,workflow_timer");
        await Assert.That(await db.TextAsync("""
            SELECT format_type(a.atttypid, a.atttypmod) || ':' || a.attnotnull
            FROM pg_attribute AS a
            WHERE a.attrelid = 'bifrost_server.workflow_run'::regclass AND a.attname = 'format'
            """)).IsEqualTo("smallint:true");
        await Assert.That(await db.TextAsync("""
            SELECT count(*)::text
            FROM pg_index AS i
            JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = 'bifrost_server.workflow_run'::regclass AND a.attname = 'format'
            """)).IsEqualTo("0");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(indexname || ' ' || substring(indexdef FROM 'WHERE .*$'), ' | ' ORDER BY indexname)
            FROM pg_indexes
            WHERE schemaname = 'bifrost_server' AND tablename = 'workflow_queue' AND indexname LIKE 'workflow_queue_due%'
            """)).IsEqualTo(
                "workflow_queue_due_start_idx WHERE ((not_before IS NOT NULL) AND (queue_kind = ANY (ARRAY[0, 1, 3]))) | " +
                "workflow_queue_due_wait_idx WHERE ((not_before IS NOT NULL) AND (queue_kind = ANY (ARRAY[2, 4, 5, 6])))");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(a.attname, ',' ORDER BY a.attname)
            FROM pg_attribute AS a
            WHERE a.attrelid = 'bifrost_server.workflow_emission_receipt'::regclass AND a.attname LIKE 'relay%'
            """)).IsEqualTo("relay_attempts,relay_claimed_until,relay_owner,relay_state,relayed_at");
    }

    /// <summary>
    /// Each function of the store is PL/pgSQL and pins <c>enable_seqscan</c> and <c>jit</c>. Each versioned function
    /// that takes an array forces a generic plan. The two exceptions are a released helper and a function of the wait
    /// path that leaves with its callers.
    /// </summary>
    [Test]
    public async Task EveryStoreFunctionIsPlpgsqlAndPinsItsPlannerSettings()
    {
        await using var db = await KernelDatabase.CreateAsync();

        await Assert.That(await db.TextAsync("""
            SELECT COALESCE(string_agg(p.proname, ',' ORDER BY p.proname), '')
            FROM pg_proc AS p
            WHERE p.pronamespace = 'bifrost_server'::regnamespace
              AND p.prolang <> (SELECT l.oid FROM pg_language AS l WHERE l.lanname = 'plpgsql')
            """)).IsEqualTo(string.Empty);
        await Assert.That(await db.TextAsync("""
            SELECT COALESCE(string_agg(p.proname, ',' ORDER BY p.proname), '')
            FROM pg_proc AS p
            WHERE p.pronamespace = 'bifrost_server'::regnamespace
              AND p.prorettype <> 'trigger'::regtype
              AND NOT (COALESCE(p.proconfig, '{}') @> ARRAY['enable_seqscan=off', 'jit=off'])
            """)).IsEqualTo(string.Empty);
        await Assert.That(await db.TextAsync("""
            SELECT COALESCE(string_agg(p.proname, ',' ORDER BY p.proname), '')
            FROM pg_proc AS p
            WHERE p.pronamespace = 'bifrost_server'::regnamespace
              AND p.proname ~ '_v[0-9]+$'
              AND EXISTS (
                  SELECT 1 FROM unnest(p.proargtypes::oid[]) AS a(type_id)
                  JOIN pg_type AS t ON t.oid = a.type_id WHERE t.typcategory = 'A')
              AND NOT (COALESCE(p.proconfig, '{}') @> ARRAY['plan_cache_mode=force_generic_plan'])
            """)).IsEqualTo(string.Empty);
    }

    /// <summary>Bytes that do not hash to their key are refused by the function and by the table.</summary>
    [Test]
    public async Task ProgramBytesThatDoNotMatchTheirKeyAreRefused()
    {
        await using var db = await KernelDatabase.CreateAsync();

        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.publish_program_v1(
                't', repeat('0', 64), 'program'::bytea, 4::smallint, 1, 'amy', NULL, 1000, 10, interval '1 hour')
            """)).IsEqualTo("3");
        await Assert.That(await db.TextAsync("SELECT count(*)::text FROM bifrost_server.portable_program")).IsEqualTo("0");

        var error = await Assert.ThrowsAsync<PostgresException>(async () => await db.ExecuteAsync("""
            INSERT INTO bifrost_server.portable_program (tenant, graph_digest, program, format, semantics_version, publisher)
            VALUES ('t', repeat('0', 64), 'program'::bytea, 4, 1, 'amy')
            """));
        await Assert.That(error!.ConstraintName).IsEqualTo("portable_program_digest_check");

        var adapter = await Assert.ThrowsAsync<PostgresException>(async () => await db.ExecuteAsync("""
            INSERT INTO bifrost_server.portable_schema_adapter (tenant, source_digest, target_digest, adapter, adapter_digest, publisher)
            VALUES ('t', 'a', 'b', 'adapter'::bytea, repeat('0', 64), 'amy')
            """));
        await Assert.That(adapter!.ConstraintName).IsEqualTo("portable_schema_adapter_digest_check");
    }

    /// <summary>
    /// Publication keeps the limits of a tenant and lists unproved action references. Two activations with one
    /// expected digest give one success and one conflict. A second service cannot take an owned workflow name.
    /// </summary>
    [Test]
    public async Task RegistryPublishesActivatesByCompareAndSetAndKeepsOneOwnerForAName()
    {
        await using var db = await KernelDatabase.CreateAsync();
        const string digest = "encode(sha256('program-1'::bytea), 'hex')";

        await Assert.That(await db.TextAsync($"""
            SELECT o_code || ':' || o_proof_status || ':' || array_to_string(o_unproved_actions, '+')
            FROM bifrost_server.publish_program_v1('t', {digest}, 'program-1'::bytea, 4::smallint, 1, 'amy',
                ARRAY['orders.pay'], 1000, 2, interval '1 hour')
            """)).IsEqualTo("1:1:orders.pay");
        await Assert.That(await db.TextAsync($"""
            SELECT o_code::text FROM bifrost_server.publish_program_v1('t', {digest}, 'program-1'::bytea, 4::smallint, 1, 'amy',
                NULL, 1000, 2, interval '1 hour')
            """)).IsEqualTo("2");
        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.publish_program_v1('t', encode(sha256('a-large-program'::bytea), 'hex'),
                'a-large-program'::bytea, 4::smallint, 1, 'amy', NULL, 12, 2, interval '1 hour')
            """)).IsEqualTo("4");
        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.publish_program_v1('t', encode(sha256('p2'::bytea), 'hex'),
                'p2'::bytea, 4::smallint, 1, 'amy', NULL, 1000, 2, interval '1 hour')
            """)).IsEqualTo("1");
        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.publish_program_v1('t', encode(sha256('p3'::bytea), 'hex'),
                'p3'::bytea, 4::smallint, 1, 'amy', NULL, 1000, 2, interval '1 hour')
            """)).IsEqualTo("5");

        string activate = $"""
            SELECT o_code::text FROM bifrost_server.activate_program_v1('t', '', 'orders', {digest}, $1, NULL, 'amy', ARRAY['invoice'])
            """;
        await using var firstScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var first = firstScope.Connection;
        await using var secondScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var second = secondScope.Connection;
        await using var tx = await first.BeginTransactionAsync();
        await using var one = new NpgsqlCommand(activate, first, tx);
        PgParamBuilder.For(one.Parameters).Text("activation-1");
        await Assert.That((string)(await one.ExecuteScalarAsync())!).IsEqualTo("1");
        await using var two = new NpgsqlCommand(activate, second);
        PgParamBuilder.For(two.Parameters).Text("activation-2");
        var pending = two.ExecuteScalarAsync();
        await db.WaitUntilBlockedAsync(first, second, pending);
        await FencedCommit.CommitOnceAsync(tx);
        await Assert.That((string)(await pending)!).IsEqualTo("3");

        await Assert.That(await db.TextAsync($"""
            SELECT o_code || ':' || o_conflict_name || ':' || o_owner_key
            FROM bifrost_server.activate_program_v1('t', '', 'billing', {digest}, 'activation-3', NULL, 'amy', ARRAY['invoice'])
            """)).IsEqualTo("6:invoice:orders");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_workflow_name || ':' || o_owned, ',' ORDER BY o_workflow_name)
            FROM bifrost_server.claim_workflow_names_v1('t', '', 'billing', ARRAY['invoice', 'refund'])
            """)).IsEqualTo("invoice:false,refund:false");
        await Assert.That(await db.TextAsync(
            "SELECT string_agg(workflow_name || '=' || service_key, ',') FROM bifrost_server.portable_workflow_owner"))
            .IsEqualTo("invoice=orders");
        var owner = await Assert.ThrowsAsync<PostgresException>(async () => await db.ExecuteAsync("""
            INSERT INTO bifrost_server.portable_workflow_owner (tenant, workflow_name, service_key) VALUES ('t', 'invoice', 'billing')
            """));
        await Assert.That(owner!.SqlState).IsEqualTo(PostgresErrorCodes.UniqueViolation);

        await Assert.That(await db.TextAsync($"SELECT o_code::text FROM bifrost_server.retire_program_v1('t', {digest})")).IsEqualTo("7");
        await Assert.That(await db.TextAsync(
            "SELECT o_code::text FROM bifrost_server.retire_program_v1('t', encode(sha256('p2'::bytea), 'hex'))")).IsEqualTo("1");
        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.activate_program_v1('t', '', 'other', encode(sha256('p2'::bytea), 'hex'),
                'activation-4', NULL, 'amy', NULL)
            """)).IsEqualTo("5");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_code::text, ',') FROM (
                SELECT o_code FROM bifrost_server.publish_adapter_v1('t', 'a', 'b', 'adapter'::bytea, encode(sha256('adapter'::bytea), 'hex'), 'amy')
                UNION ALL
                SELECT o_code FROM bifrost_server.publish_adapter_v1('t', 'a', 'b', 'adapter'::bytea, encode(sha256('adapter'::bytea), 'hex'), 'amy')
                UNION ALL
                SELECT o_code FROM bifrost_server.publish_adapter_v1('t', 'a', 'b', 'other'::bytea, encode(sha256('other'::bytea), 'hex'), 'amy')
                UNION ALL
                SELECT o_code FROM bifrost_server.publish_adapter_v1('t', 'a', 'c', 'other'::bytea, repeat('0', 64), 'amy')) AS r
            """)).IsEqualTo("1,2,8,3");
        await Assert.That(await db.TextAsync($"""
            SELECT string_agg(o_active || ':' || (o_graph_digest = {digest}) || ':' || o_activation_id || ':' || (o_program IS NULL), ',')
            FROM bifrost_server.read_program_catalog_v1('t', '', 'orders', NULL, ARRAY[{digest}])
            """)).IsEqualTo("true:true:activation-1:true");
    }

    /// <summary>Each write of a deployment, program, pointer, owner or adapter raises the epoch of its tenant only.</summary>
    [Test]
    public async Task EachCatalogWriteRaisesTheEpochOfItsTenantInTheSameTransaction()
    {
        await using var db = await KernelDatabase.CreateAsync();
        const string epochs = "SELECT COALESCE(string_agg(tenant || '=' || epoch, ',' ORDER BY tenant), '') FROM bifrost_server.catalog_epoch";

        await db.ExecuteAsync("""
            INSERT INTO bifrost_server.deployment (tenant, deployment_id, deployment_name, base_uri, protocol_version, graph_digest, manifest)
            VALUES ('a', 'dep-1', 'orders', 'https://worker.test', '1', 'digest', '{}'::jsonb)
            """);
        await Assert.That(await db.TextAsync(epochs)).IsEqualTo("a=1");
        await db.ExecuteAsync("UPDATE bifrost_server.deployment SET draining = false WHERE tenant = 'a'");
        await Assert.That(await db.TextAsync(epochs)).IsEqualTo("a=1");
        await db.ExecuteAsync("UPDATE bifrost_server.deployment SET draining = true WHERE tenant = 'a'");
        await Assert.That(await db.TextAsync(epochs)).IsEqualTo("a=2");

        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Source))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync())
        {
            var connection = connectionScope.Connection;
            await using var publish = new NpgsqlCommand("""
                SELECT o_epoch FROM bifrost_server.publish_program_v1('b', encode(sha256('p'::bytea), 'hex'), 'p'::bytea, 4::smallint, 1,
                    'amy', NULL, NULL, NULL, interval '1 hour')
                """, connection, tx);
            await Assert.That((long)(await publish.ExecuteScalarAsync())!).IsEqualTo(2L);
            await tx.RollbackAsync();
        }

        await Assert.That(await db.TextAsync(epochs)).IsEqualTo("a=2");
        await db.ExecuteAsync("""
            SELECT bifrost_server.publish_program_v1('b', encode(sha256('p'::bytea), 'hex'), 'p'::bytea, 4::smallint, 1, 'amy', NULL, NULL, NULL, interval '1 hour');
            SELECT bifrost_server.activate_program_v1('b', '', 'svc', encode(sha256('p'::bytea), 'hex'), 'act', NULL, 'amy', ARRAY['flow']);
            SELECT bifrost_server.publish_adapter_v1('b', 'x', 'y', 'q'::bytea, encode(sha256('q'::bytea), 'hex'), 'amy');
            DELETE FROM bifrost_server.deployment WHERE tenant = 'a';
            """);
        await Assert.That(await db.TextAsync(epochs)).IsEqualTo("a=3,b=5");
    }

    /// <summary>The embedded caller maps one-based results to work IDs and rejects stale tokens and generations.</summary>
    [Test]
    public async Task EmbeddedLeaseRenewalReturnsOnlyTheWorkThatStillBelongsToTheHost()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('stale', 100);
            SELECT kt.start('live', 200);
            SELECT kt.start('stopped', 300);
            UPDATE bifrost_server.workflow_run SET service_schema = 'svc';
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ('t', 'stale', 1), ('t', 'live', 1), ('t', 'stopped', 2)
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = EXCLUDED.generation;
            """);
        var live = Guid.Parse(await db.TextAsync("SELECT kt.u(202)::text"));
        var renewed = await Bifrost.Durable.Workflow.EmbeddedWorkflowKernelStore.RenewKernelLeasesAsync(
            db.Source,
            ["t", "t", "t"],
            ["flow", "flow", "flow"],
            [1, 1, 1],
            ["stale", "live", "stopped"],
            [Guid.Parse(await db.TextAsync("SELECT kt.u(102)::text")), live, Guid.Parse(await db.TextAsync("SELECT kt.u(302)::text"))],
            [Guid.Empty, Guid.Parse(await db.TextAsync("SELECT kt.u(203)::text")), Guid.Parse(await db.TextAsync("SELECT kt.u(303)::text"))],
            TimeSpan.FromHours(2),
            CancellationToken.None);

        await Assert.That(renewed.Count).IsEqualTo(1);
        await Assert.That(renewed.Contains(live)).IsTrue();
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(scope, ',') FROM bifrost_server.workflow_run
            WHERE lease_expires_at > clock_timestamp() + interval '1 hour'
            """)).IsEqualTo("live");
    }

    /// <summary>A start stores the format of its program, and a start without a format stores 0.</summary>
    [Test]
    public async Task StartStoresTheFormatOfThePinnedProgram()
    {
        await using var db = await KernelDatabase.CreateAsync();

        await Assert.That(await db.TextAsync("SELECT kt.start('portable', 100, p_format => 4::smallint)")).IsEqualTo("2:true");
        await db.ExecuteAsync("""
            SELECT * FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['legacy'], ARRAY[kt.u(200)],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true], ARRAY[kt.u(201)], ARRAY[kt.u(202)], ARRAY[kt.u(203)],
                'p1', 10, 10, 8, 8, interval '1 minute', 1)
            """);
        await Assert.That(await db.TextAsync(
            "SELECT string_agg(scope || '=' || format, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("legacy=0,portable=4");
    }

    /// <summary>
    /// The lane functions lock first and sample the clock after the lock. A lease that is live when the call starts
    /// and ends while the call waits for the run row gives a stale result, and the stored rows do not change.
    /// </summary>
    /// <param name="function">The function under test.</param>
    /// <param name="write">The call. It asks the function to wait for the locked run.</param>
    /// <param name="stale">The result of a call that lost its lease.</param>
    [Test]
    [Arguments("hand_off_lease_v2", "SELECT kt.hand_off('x', 100, 1, true)", "0:6")]
    [Arguments("advance_leases_v2", "SELECT kt.finish('x', 100, 1, true)", "")]
    [Arguments("register_waits_batch_v1", "SELECT kt.approval('x', 100, 1)", "6:1")]
    [Arguments("renew_leases_v1", """
        SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.renew_leases_v1(
            ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[kt.u(102)], ARRAY[kt.u(103)], interval '1 minute', false, true)
        """, "1:6")]
    [Arguments("hand_off_cross_pool_v1", """
        SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.hand_off_cross_pool_v1(
            ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
            ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'], ARRAY[true],
            ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8], interval '1 minute',
            true, true)
        """, "0:6")]
    [Arguments("materialize_carrier_v2", "SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103))::text", "false")]
    [Arguments("start_children_batch_v1", """
        SELECT o_code || ':' || o_started FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
            ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[7::smallint], ARRAY[kt.u(120)],
            ARRAY['call'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text],
            ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid], NULL, NULL,
            ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['child'], ARRAY[1], ARRAY['x/child'], ARRAY[kt.u(130)],
            ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{}'], ARRAY[''], ARRAY[''],
            ARRAY[kt.u(131)], ARRAY['p1'], ARRAY[''], ARRAY[''], NULL, true, true)
        """, "6:0")]
    [Arguments("park_timed_wait_v1", """
        SELECT count(*)::text FROM bifrost_server.park_timed_wait_v1(
            ARRAY[0], ARRAY['p1'], ARRAY[1::smallint], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1],
            ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[kt.u(101)], ARRAY[NULL::timestamptz], ARRAY[''], ARRAY[''], ARRAY['{}'],
            ARRAY['{}'], ARRAY[''], false, ARRAY[interval '1 hour'])
        """, "0")]
    public async Task LeaseThatEndsDuringTheLockWaitGivesAStaleResultAndNoWrite(string function, string write, string stale)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100, interval '1500 milliseconds')");
        string before = await db.TextAsync(RunFacts);

        string result = await db.WriteBehindLockAsync(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE",
            write,
            "SELECT clock_timestamp() > lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'x'");

        await Assert.That(result).IsEqualTo(stale).Because(function);
        await Assert.That(await db.TextAsync(RunFacts)).IsEqualTo(before).Because(function);
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT count(*) FROM bifrost_server.workflow_checkpoint) || ':' || (SELECT count(*) FROM bifrost_server.workflow_slot)
                || ':' || (SELECT count(*) FROM bifrost_server.workflow_queue) || ':' || (SELECT count(*) FROM bifrost_allocation.intent)
                || ':' || (SELECT count(*) FROM bifrost_server.workflow_approval) || ':' || (SELECT count(*) FROM bifrost_server.workflow_run)
                || ':' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
            """)).IsEqualTo("1:1:0:0:0:1:1").Because(function);
    }

    /// <summary>
    /// The broken control of the lock-wait schedule: a renewal that tests the lease in the scan, before the row lock,
    /// extends a lease that ended during the wait. The schedule therefore fails a function that reads the clock first.
    /// </summary>
    [Test]
    public async Task RenewalThatReadsTheClockBeforeItsLockExtendsAnExpiredLeaseOnTheSameSchedule()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('x', 100, interval '1500 milliseconds');
            CREATE FUNCTION kt.renew_clock_first() RETURNS text LANGUAGE sql AS $$
                WITH renewed AS (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET lease_expires_at = clock_timestamp() + interval '1 minute'
                    WHERE wr.tenant = 't' AND wr.workflow_name = 'flow' AND wr.workflow_version = 1 AND wr.scope = 'x'
                      AND wr.lease_id = kt.u(103)
                      AND wr.lease_expires_at > clock_timestamp()
                    RETURNING 1)
                SELECT count(*)::text FROM renewed $$;
            """);
        string before = await db.TextAsync(RunFacts);

        string result = await db.WriteBehindLockAsync(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE",
            "SELECT kt.renew_clock_first()",
            "SELECT clock_timestamp() > lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'x'");

        await Assert.That(result).IsEqualTo("1");
        await Assert.That(await db.TextAsync(RunFacts)).IsNotEqualTo(before);
    }

    /// <summary>The same calls apply when the lease is live after the lock wait, so the stale result is not a fault of the call.</summary>
    /// <param name="write">The call.</param>
    /// <param name="applied">The result of an applied call.</param>
    [Test]
    [Arguments("SELECT kt.hand_off('x', 100, 1, true)", "0:1")]
    [Arguments("SELECT kt.finish('x', 100, 1, true)", "0:1")]
    [Arguments("SELECT kt.approval('x', 100, 1)", "1:2")]
    [Arguments("SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103))::text", "true")]
    public async Task LeaseThatIsLiveAfterTheLockWaitApplies(string write, string applied)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100, interval '1 minute')");

        string result = await db.WriteBehindLockAsync(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE", write, expiry: null);

        await Assert.That(result).IsEqualTo(applied);
    }

    /// <summary>
    /// The carrier lanes lock the intent row of the lease before they sample the clock. A carrier lease that ends while
    /// the call waits for the intent row gives no applied row, and the run and the intent do not change.
    /// </summary>
    /// <param name="function">The function under test.</param>
    /// <param name="write">The call.</param>
    [Test]
    [Arguments("hand_off_v2", """
        SELECT count(*)::text FROM bifrost_server.hand_off_v2(
            ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
            ARRAY['second'], ARRAY['{}'], ARRAY['{}'], ARRAY['eff'], ARRAY['{}'], ARRAY[kt.u(104)],
            ARRAY[clock_timestamp() + interval '1 hour'], interval '1 minute')
        """)]
    [Arguments("finish_carriers_v2", """
        SELECT count(*)::text FROM bifrost_server.finish_carriers_v2(
            ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
            ARRAY[''], ARRAY['Completed'], ARRAY['{}'], ARRAY['{}'])
        """)]
    public async Task CarrierLeaseThatEndsDuringTheLockWaitGivesNoAppliedRow(string function, string write)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100, interval '1500 milliseconds')");
        await Assert.That(await db.TextAsync(
            "SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103))::text")).IsEqualTo("true");
        const string facts = """
            SELECT (SELECT status || '/' || revision || '/' || active_work_id FROM bifrost_server.workflow_run)
                || ' ' || (SELECT lease_id || '/' || lease_expires_at || '/' || (outcome_kind IS NULL) FROM bifrost_allocation.intent)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_checkpoint)
            """;
        string before = await db.TextAsync(facts);

        string result = await db.WriteBehindLockAsync(
            "SELECT 1 FROM bifrost_allocation.intent WHERE work_id = kt.u(102) FOR NO KEY UPDATE",
            write,
            "SELECT clock_timestamp() > lease_expires_at FROM bifrost_allocation.intent WHERE work_id = kt.u(102)");

        await Assert.That(result).IsEqualTo("0").Because(function);
        await Assert.That(await db.TextAsync(facts)).IsEqualTo(before).Because(function);
    }

    /// <summary>
    /// A lane call that does not wait skips a run that another session holds and returns Busy for it. The other
    /// item of the same call commits, and the held run does not delay it.
    /// </summary>
    [Test]
    public async Task HeldRunIsBusyAndTheOtherItemsOfTheBatchCommit()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('held', 100); SELECT kt.start('free', 200); SELECT kt.start('fin', 300); SELECT kt.start('fin2', 400)");

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE scope IN ('held', 'fin') FOR NO KEY UPDATE", holder, tx))
        {
            await hold.ExecuteNonQueryAsync();
        }

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.hand_off_lease_v2(
                ARRAY[0, 1], ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['held', 'free'], ARRAY[1, 1]::bigint[], ARRAY[1, 1],
                ARRAY[kt.u(102), kt.u(202)], ARRAY[kt.u(103), kt.u(203)], ARRAY['second', 'second'], ARRAY['{}', '{}'], ARRAY['{}', '{}'],
                ARRAY['eff', 'eff'], ARRAY['{}', '{}'], ARRAY[kt.u(104), kt.u(204)], interval '1 minute')
            """)).IsEqualTo("0:7,1:1");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_kind, ',' ORDER BY o_ord)
            FROM bifrost_server.advance_leases_v2(
                ARRAY[0, 1], ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['fin', 'fin2'], ARRAY[1, 1]::bigint[], ARRAY[1, 1],
                ARRAY[kt.u(302), kt.u(402)], ARRAY[kt.u(303), kt.u(403)], ARRAY['Completed', 'Completed'], ARRAY['{}', '{}'], ARRAY['{}', '{}'],
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                'p1', 10, 10, 8, 8, interval '1 minute', 0)
            """)).IsEqualTo("0:7,1:1");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.renew_leases_v1(ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['held', 'free'],
                ARRAY[kt.u(102), kt.u(202)], ARRAY[kt.u(103), kt.u(204)], interval '2 minutes', false)
            """)).IsEqualTo("1:7,2:1");
        await Assert.That(await db.TextAsync("""
            SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['held'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[2::smallint], ARRAY[kt.u(105)],
                ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, false)
            """)).IsEqualTo("7");
        await tx.RollbackAsync();

        await Assert.That(await db.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("fin=Running/1,fin2=Completed/2,free=Running/2,held=Running/1");
    }

    /// <summary>
    /// A wait commits with its visit, its timer and the release of the pool place. An approval is then decided in two
    /// calls: the first returns the snapshot and records nothing, the second records the decision and advances the run.
    /// </summary>
    [Test]
    public async Task ApprovalWaitRegistersItsVisitAndIsDecidedWithOneCommit()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100)");

        await Assert.That(await db.TextAsync("SELECT kt.approval('x', 100, 1, interval '1 hour', 'ops')")).IsEqualTo("1:2");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT status || '/' || revision || '/' || current_node || '/' || (lease_id IS NULL) FROM bifrost_server.workflow_run)
                || ' ' || (SELECT status || '/' || pool || '/' || (timeout_at > opened_at) FROM bifrost_server.workflow_approval)
                || ' ' || (SELECT queue_kind || '/' || (invocation_id = kt.u(105)) FROM bifrost_server.workflow_queue)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_slot)
                || ' ' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
            """)).IsEqualTo("Waiting/2/approve/true Pending/p1/true 5/true 0 0");

        await Assert.That(await db.TextAsync("SELECT kt.decide('x', 100, NULL, 900, 'Approved')")).IsEqualTo("0:9");
        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_revision || ':' || o_state || ':' || o_status || ':' || (o_visit_id = kt.u(105))
            FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[1::smallint], ARRAY[kt.u(105)], ARRAY[kt.u(900)::text], ARRAY['Approved'],
                p_grant_ord => ARRAY[0], p_grant => ARRAY['ops'])
            """)).IsEqualTo("5:2:{\"s\":2}:Waiting:true");
        await Assert.That(await db.TextAsync("SELECT status FROM bifrost_server.workflow_approval")).IsEqualTo("Pending");

        await Assert.That(await db.TextAsync("SELECT kt.decide('x', 100, 1, 900, 'Approved', 'ops')")).IsEqualTo("0:6");
        await Assert.That(await db.TextAsync("SELECT kt.decide('x', 100, 2, 900, 'Approved', 'ops')")).IsEqualTo("0:1");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run)
                || ' ' || (SELECT status || '/' || (decision_id = kt.u(900)) || '/' || actor FROM bifrost_server.workflow_approval)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("Completed/3 Approved/true/amy 0");

        await Assert.That(await db.TextAsync("SELECT kt.decide('x', 100, NULL, 900, 'Approved', 'ops')")).IsEqualTo("0:2");
        await Assert.That(await db.TextAsync("SELECT kt.decide('x', 100, NULL, 901, 'Rejected', 'ops')")).IsEqualTo("0:8");
    }

    /// <summary>
    /// A deadline that passes while the call waits for the visit row wins: the decision is Expired and is not recorded.
    /// The timeout then advances the run, and a timer that is not due changes nothing.
    /// </summary>
    [Test]
    public async Task ApprovalDeadlineThatPassesDuringTheLockWaitWinsAndTheTimeoutAdvancesTheRun()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100)");
        await Assert.That(await db.TextAsync("SELECT kt.approval('x', 100, 1, interval '1500 milliseconds')")).IsEqualTo("1:2");

        string result = await db.WriteBehindLockAsync(
            "SELECT 1 FROM bifrost_server.workflow_approval WHERE approval_id = kt.u(105) FOR UPDATE",
            "SELECT kt.decide('x', 100, 2, 900, 'Approved')",
            "SELECT clock_timestamp() > timeout_at FROM bifrost_server.workflow_approval WHERE approval_id = kt.u(105)");

        await Assert.That(result).IsEqualTo("0:13");
        await Assert.That(await db.TextAsync(
            "SELECT (SELECT status FROM bifrost_server.workflow_approval) || ' ' || (SELECT status || '/' || revision FROM bifrost_server.workflow_run)"))
            .IsEqualTo("Pending Waiting/2");

        const string timeout = """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[2], ARRAY[3::smallint], ARRAY[kt.u(105)], ARRAY[NULL::text],
                ARRAY['ApprovalTimeout'], p_next_status => ARRAY['Waiting'], p_next_node => ARRAY['nap'], p_state => ARRAY['{"s":4}'],
                p_wait_kind => ARRAY[2::smallint], p_wait_id => ARRAY[kt.u(106)], p_wait_delay => ARRAY[interval '1 hour'])
            """;
        await Assert.That(await db.TextAsync(timeout)).IsEqualTo("0:1");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT status FROM bifrost_server.workflow_approval) || ' ' || (SELECT status || '/' || revision FROM bifrost_server.workflow_run)
                || ' ' || (SELECT status || '/' || (due_at > opened_at + interval '59 minutes') FROM bifrost_server.workflow_timer)
                || ' ' || (SELECT queue_kind FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("TimedOut Waiting/3 Pending/true 2");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[3], ARRAY[3::smallint], ARRAY[kt.u(106)], ARRAY[NULL::text],
                ARRAY['Sleep'], p_next_status => ARRAY['Completed'], p_state => ARRAY['{"s":5}'])
            """)).IsEqualTo("0:14");
        await Assert.That(await db.TextAsync("SELECT status || '/' || revision FROM bifrost_server.workflow_run")).IsEqualTo("Waiting/3");
    }

    /// <summary>
    /// One bad item does not change another item: a batch with a payload that PostgreSQL cannot store, a missing grant,
    /// a stale revision, a duplicate, a conflict, a missing run and a held run commits its good items.
    /// </summary>
    [Test]
    public async Task EachItemOfAWaitInputBatchHasItsOwnResult()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('a', 100); SELECT kt.start('b', 200); SELECT kt.start('c', 300); SELECT kt.start('d', 400); SELECT kt.start('e', 500);
            SELECT kt.approval('a', 100, 1, NULL, 'ops'); SELECT kt.approval('b', 200, 1); SELECT kt.approval('c', 300, 1);
            SELECT kt.approval('e', 500, 1);
            SELECT bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['d'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(402)], ARRAY[kt.u(403)], ARRAY[4::smallint], ARRAY[kt.u(405)],
                ARRAY['wait'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[NULL::interval], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY['go'], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true);
            SELECT bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['d'],
                ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid], ARRAY['stored'], ARRAY['other'],
                p_input_payload => ARRAY['{"k":1}'], p_input_sha => ARRAY['sha-stored']);
            """);

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'e' FOR NO KEY UPDATE", holder, tx))
        {
            await hold.ExecuteNonQueryAsync();
        }

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.apply_wait_inputs_v1('', 'p1',
                ARRAY[0, 1, 2, 3, 4, 5, 6, 7, 8],
                ARRAY['t', 't', 't', 't', 't', 't', 't', 't', 't'],
                ARRAY['flow', 'flow', 'flow', 'flow', 'flow', 'flow', 'flow', 'flow', 'flow'],
                ARRAY[1, 1, 1, 1, 1, 1, 1, 1, 1],
                ARRAY['a', 'b', 'c', 'd', 'd', 'd', 'missing', 'e', 'd'],
                ARRAY[1, 1, 1, 1, 1, 1, 1, 1, 1]::bigint[],
                ARRAY[2, 2, 1, NULL, NULL, NULL, NULL, 2, 2],
                ARRAY[1, 1, 1, 2, 2, 2, 2, 1, 2]::smallint[],
                ARRAY[kt.u(105), kt.u(205), kt.u(305), NULL, NULL, NULL, NULL, kt.u(505), kt.u(405)],
                ARRAY[kt.u(900)::text, kt.u(901)::text, kt.u(902)::text, 'bad', 'stored', 'stored', 'x', kt.u(903)::text, 'good'],
                ARRAY['Approved', 'Approved', 'Approved', 'go', 'other', 'other', 'go', 'Approved', 'go'],
                p_input_payload => ARRAY[NULL, NULL, NULL, E'{"v":"\\u0000"}', '{"k":1}', '{"k":2}', '{}', NULL, '{"k":3}'],
                p_input_sha => ARRAY[NULL, NULL, NULL, 'sha-bad', 'sha-stored', 'sha-other', 'sha-x', NULL, 'sha-good'],
                p_next_status => ARRAY['Completed', 'Completed', 'Completed', NULL, NULL, NULL, NULL, 'Completed', 'Completed'],
                p_state => ARRAY['{"s":3}', '{"s":3}', '{"s":3}', NULL, NULL, NULL, NULL, '{"s":3}', '{"s":3}'])
            """)).IsEqualTo("0:9,1:1,2:6,3:15,4:2,5:8,6:10,7:7,8:1");
        await tx.RollbackAsync();

        await Assert.That(await db.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("a=Waiting/2,b=Completed/3,c=Waiting/2,d=Completed/3,e=Waiting/2");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(deduplication_id || '=' || consumed, ',' ORDER BY deduplication_id) FROM bifrost_server.workflow_signal
            """)).IsEqualTo("good=true,stored=false");
    }

    /// <summary>
    /// A signal for a run that does not wait for it is buffered. The wait that follows returns the buffered signal and
    /// stages a run-ready row, which the due-wait claim serves. A signal that the host stores after lost races keeps
    /// its wake. A decision failure keeps its input and moves the run to review.
    /// </summary>
    [Test]
    public async Task BufferedSignalWakesItsWaitAndADecisionFailureKeepsTheInput()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100)");
        const string send = """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid],
                ARRAY[$1], ARRAY['go'], p_input_payload => ARRAY['{"k":1}'], p_input_sha => ARRAY['sha'], p_store => ARRAY[$2])
            """;

        await Assert.That(await db.TextAsync(send, "early", false)).IsEqualTo("0:4");
        await Assert.That(await db.TextAsync("SELECT count(*)::text FROM bifrost_server.workflow_queue")).IsEqualTo("0");
        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_revision || ':' || o_signal_id || ':' || o_signal_payload
            FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[4::smallint], ARRAY[kt.u(105)],
                ARRAY['wait'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY['go'], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true)
            """)).IsEqualTo("1:2:early:{\"k\":1}");
        await Assert.That(await db.TextAsync(
            "SELECT queue_kind || '/' || (not_before <= clock_timestamp()) FROM bifrost_server.workflow_queue")).IsEqualTo("6/true");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_queue_kind || ':' || o_scope || ':' || o_revision, ',')
            FROM bifrost_server.claim_due_waits_v2('p1', interval '30 seconds', 10, false, '', ARRAY[]::uuid[], ARRAY[]::uuid[])
            WHERE NOT o_is_horizon
            """)).IsEqualTo("6:x:2");

        await Assert.That(await db.TextAsync(send, "late", false)).IsEqualTo("0:4");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code || ':' || o_revision || ':' || COALESCE(o_input_id, ''), ',')
            FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[1]::bigint[], ARRAY[2], ARRAY[2::smallint], ARRAY[kt.u(105)], ARRAY['early'], ARRAY['go'],
                p_input_payload => ARRAY['{"k":1}'], p_input_sha => ARRAY['sha'],
                p_next_status => ARRAY['Waiting'], p_next_node => ARRAY['wait'], p_state => ARRAY['{"s":3}'],
                p_wait_kind => ARRAY[4::smallint], p_wait_id => ARRAY[kt.u(106)], p_wait_name => ARRAY['go'])
            """)).IsEqualTo("0:1:3:late");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT string_agg(deduplication_id || '=' || consumed, ',' ORDER BY deduplication_id) FROM bifrost_server.workflow_signal)
                || ' ' || (SELECT queue_kind FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("early=true,late=false 6");

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',')
            FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[1]::bigint[], ARRAY[3], ARRAY[2::smallint], ARRAY[kt.u(106)], ARRAY['late'], ARRAY['go'],
                p_input_payload => ARRAY['{"k":1}'], p_input_sha => ARRAY['sha'],
                p_next_status => ARRAY['ReviewRequired'], p_next_node => ARRAY['wait'], p_state => ARRAY['{"s":3}'],
                p_side_ord => ARRAY[0], p_side_kind => ARRAY[5::smallint], p_side_uuid1 => ARRAY[NULL::uuid],
                p_side_uuid2 => ARRAY[NULL::uuid], p_side_uuid3 => ARRAY[NULL::uuid], p_side_int => ARRAY[2],
                p_side_big => ARRAY[NULL::bigint], p_side_text1 => ARRAY['limit'], p_side_text2 => ARRAY['wait'],
                p_side_text3 => ARRAY['late'], p_side_text4 => ARRAY[NULL::text], p_side_text5 => ARRAY['{"nodes":16385}'])
            """)).IsEqualTo("0:1");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run)
                || ' ' || (SELECT string_agg(deduplication_id || '=' || consumed, ',' ORDER BY deduplication_id) FROM bifrost_server.workflow_signal)
                || ' ' || (SELECT reason || '/' || node_key || '/' || input_kind || '/' || input_id || '/' || program_digest || '/' || (evidence->>'nodes')
                           FROM bifrost_server.workflow_decision_failure)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("ReviewRequired/4 early=true,late=false limit/wait/2/late/digest/16385 0");
        await Assert.That(await db.TextAsync(send, "in-review", true)).IsEqualTo("0:4");
    }

    /// <summary>
    /// A buffered signal leaves the queue row of a retry delay unchanged, because that row owns its wake time.
    /// </summary>
    [Test]
    public async Task SignalBufferedDuringARetryDelayLeavesTheQueueRowUnchanged()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('x', 100)");
        await Assert.That(await db.TextAsync("""
            SELECT count(*)::text FROM bifrost_server.park_timed_wait_v1(
                ARRAY[0], ARRAY['p1'], ARRAY[1::smallint], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1],
                ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[kt.u(101)], ARRAY[NULL::timestamptz], ARRAY[''], ARRAY[''], ARRAY['{}'],
                ARRAY['{}'], ARRAY[''], false, ARRAY[interval '1 hour'])
            """)).IsEqualTo("1");
        const string row = """
            SELECT queue_kind || '/' || (not_before > queued_at + interval '59 minutes') || '/' || xmin FROM bifrost_server.workflow_queue
            """;
        string before = await db.TextAsync(row);

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid],
                ARRAY['sig'], ARRAY['go'], p_input_payload => ARRAY['{}'], p_input_sha => ARRAY['sha'], p_store => ARRAY[true])
            """)).IsEqualTo("0:4");

        await Assert.That(before).StartsWith("1/true/");
        await Assert.That(await db.TextAsync(row)).IsEqualTo(before);
    }

    /// <summary>
    /// The snapshot read takes no lock: it returns while another session holds the run. Program bytes come one time for
    /// each distinct digest that the host does not hold.
    /// </summary>
    [Test]
    public async Task SnapshotReadTakesNoLockAndReturnsEachMissingProgramOnce()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT bifrost_server.publish_program_v1('t', encode(sha256('one'::bytea), 'hex'), 'one'::bytea, 4::smallint, 1, 'amy', NULL, NULL, NULL, interval '1 hour');
            SELECT bifrost_server.publish_program_v1('t', encode(sha256('two'::bytea), 'hex'), 'two'::bytea, 4::smallint, 1, 'amy', NULL, NULL, NULL, interval '1 hour');
            SELECT kt.start('a', 100, p_format => 4::smallint, p_digest => encode(sha256('one'::bytea), 'hex'));
            SELECT kt.start('b', 200, p_format => 4::smallint, p_digest => encode(sha256('one'::bytea), 'hex'));
            SELECT kt.start('c', 300, p_format => 4::smallint, p_digest => encode(sha256('two'::bytea), 'hex'));
            SELECT kt.approval('a', 100, 1, interval '1 hour', 'ops');
            """);

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run FOR UPDATE", holder, tx))
        {
            await hold.ExecuteNonQueryAsync();
        }

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_kind || ':' || o_ord || ':' || COALESCE(o_status, '') || ':' || COALESCE(o_revision::text, '') || ':'
                              || COALESCE(o_visit_kind::text, '') || ':' || COALESCE(o_visit_status, '') || ':' || COALESCE(o_state, '')
                              || ':' || COALESCE(convert_from(o_program, 'UTF8'), ''), ' ' ORDER BY o_ord, o_kind)
            FROM bifrost_server.read_workflow_snapshots_v1(ARRAY['t', 't', 't', 't'], ARRAY['flow', 'flow', 'flow', 'flow'],
                ARRAY[1, 1, 1, 1], ARRAY['a', 'b', 'missing', 'c'], ARRAY[encode(sha256('two'::bytea), 'hex')])
            """)).IsEqualTo(
                "1:1:Waiting:2:5:Pending:{\"s\":2}: 2:1::::::one 1:2:Running:1:::{\"s\":1}: 1:4:Running:1:::{\"s\":1}:");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_truncated || ':' || (o_state IS NULL) || ':' || (o_updated_at <= o_now), ',' ORDER BY o_ord)
            FROM bifrost_server.read_workflow_snapshots_v1(ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['b', 'c'],
                ARRAY[encode(sha256('one'::bytea), 'hex'), encode(sha256('two'::bytea), 'hex')], 10)
            """)).IsEqualTo("1:false:false:true,2:true:true:true");
        await tx.RollbackAsync();
    }

    /// <summary>
    /// A fork starts its arms in the commit of the parent. The 32 arms settle in one finish call: each writes one small
    /// outcome row, the barrier counts the batch one time, and the parent gets one run-ready row. The parent then joins
    /// from one snapshot and finishes with its terminal message, which the relay claims and settles.
    /// </summary>
    [Test]
    public async Task ThirtyTwoArmsSettleInOneFlushAndTheParentJoinsOnce()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('p', 100);
            UPDATE bifrost_allocation.pool SET workflow_capacity = 100, workflow_tenant_capacity = 100 WHERE pool = 'p1';
            """);

        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_revision || ':' || o_started
            FROM (SELECT array_agg(i ORDER BY i) AS idx FROM generate_series(0, 31) AS i) AS arms,
            LATERAL bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[8::smallint], ARRAY[kt.u(110)],
                ARRAY['fork'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY['join'],
                ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid], NULL, NULL,
                array_fill(0, ARRAY[32]), array_fill(NULL::uuid, ARRAY[32]), arms.idx, array_fill(NULL::text, ARRAY[32]), array_fill('flow'::text, ARRAY[32]),
                array_fill(1, ARRAY[32]), ARRAY(SELECT 'p/' || lpad(i::text, 2, '0') FROM unnest(arms.idx) AS i),
                ARRAY(SELECT kt.u(1000 + i) FROM unnest(arms.idx) AS i), array_fill('dep'::text, ARRAY[32]),
                array_fill('digest'::text, ARRAY[32]), array_fill(0::smallint, ARRAY[32]), array_fill('arm'::text, ARRAY[32]),
                array_fill('e'::text, ARRAY[32]), ARRAY(SELECT '{"arm":' || i || '}' FROM unnest(arms.idx) AS i),
                array_fill(''::text, ARRAY[32]), array_fill(''::text, ARRAY[32]),
                ARRAY(SELECT kt.u(2000 + i) FROM unnest(arms.idx) AS i), array_fill('p1'::text, ARRAY[32]), array_fill(''::text, ARRAY[32]),
                array_fill(''::text, ARRAY[32]), NULL, true, true)
            """)).IsEqualTo("1:2:32");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE 'p/%' AND status = 'Running')
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE queue_kind = 0)
                || ' ' || (SELECT total_arms || '/' || remaining_arms || '/' || pool FROM bifrost_server.workflow_join_barrier)
                || ' ' || (SELECT status FROM bifrost_server.workflow_run WHERE scope = 'p')
            """)).IsEqualTo("32 32 32/32/p1 Waiting");

        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.claim_queued_leases_v2('p1', 100, 100, 64, 64, interval '1 minute', 64, 'fifo:1', false, '')"))
            .IsEqualTo("32");
        await Assert.That(await db.TextAsync("""
            WITH arms AS (
                SELECT array_agg(r.ord ORDER BY r.ord) AS ords, array_agg(r.scope ORDER BY r.ord) AS scopes,
                       array_agg(r.active_work_id ORDER BY r.ord) AS works, array_agg(r.lease_id ORDER BY r.ord) AS leases,
                       array_agg(r.state ORDER BY r.ord) AS states
                FROM (SELECT (substring(scope FROM 3))::integer AS ord, scope, active_work_id, lease_id,
                             '{"done":' || substring(scope FROM 3)::integer || '}' AS state
                      FROM bifrost_server.workflow_run WHERE scope LIKE 'p/%') AS r)
            SELECT count(*) FILTER (WHERE f.o_kind = 1)::text
            FROM arms, LATERAL bifrost_server.advance_leases_v2(
                arms.ords, array_fill('t'::text, ARRAY[32]), array_fill('flow'::text, ARRAY[32]), array_fill(1, ARRAY[32]), arms.scopes,
                array_fill(1::bigint, ARRAY[32]), array_fill(1, ARRAY[32]), arms.works, arms.leases,
                array_fill('Completed'::text, ARRAY[32]), arms.states, array_fill('{}'::text, ARRAY[32]),
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                'p1', 100, 100, 64, 64, interval '1 minute', 0, false, '', NULL, 'fifo:1', true, false, NULL,
                arms.ords, array_fill(3::smallint, ARRAY[32]), array_fill(kt.u(110), ARRAY[32]), array_fill(NULL::uuid, ARRAY[32]),
                array_fill(NULL::uuid, ARRAY[32]), arms.ords, array_fill(NULL::bigint, ARRAY[32]),
                array_fill('Completed'::text, ARRAY[32]), array_fill(NULL::text, ARRAY[32]), array_fill(NULL::text, ARRAY[32]),
                array_fill(NULL::text, ARRAY[32]), array_fill(NULL::text, ARRAY[32])) AS f
            """)).IsEqualTo("32");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT remaining_arms || '/' || joined FROM bifrost_server.workflow_join_barrier)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_arm_outcome)
                || ' ' || (SELECT string_agg(scope || '=' || queue_kind, ',') FROM bifrost_server.workflow_queue)
                || ' ' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
            """)).IsEqualTo("0/false 32 p=6 0");

        await Assert.That(await db.TextAsync("""
            SELECT (count(*) FILTER (WHERE o_kind = 1)) || ':' || (count(*) FILTER (WHERE o_kind = 4))
                || ':' || max(o_visit_status) FILTER (WHERE o_kind = 1)
                || ':' || (array_agg(o_state ORDER BY o_index) FILTER (WHERE o_kind = 4))[32]
            FROM bifrost_server.read_workflow_snapshots_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'])
            """)).IsEqualTo("1:32:Ready:{\"done\":31}");

        const string join = """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY['p'], ARRAY[1]::bigint[], ARRAY[2], ARRAY[4::smallint], ARRAY[kt.u(110)], ARRAY[NULL::text],
                ARRAY['Join'], p_next_status => ARRAY['Completed'], p_state => ARRAY['{"s":"joined"}'],
                p_side_ord => ARRAY[0], p_side_kind => ARRAY[4::smallint], p_side_uuid1 => ARRAY[kt.u(120)],
                p_side_uuid2 => ARRAY[NULL::uuid], p_side_uuid3 => ARRAY[NULL::uuid], p_side_int => ARRAY[1],
                p_side_big => ARRAY[NULL::bigint], p_side_text1 => ARRAY['end'], p_side_text2 => ARRAY['message'],
                p_side_text3 => ARRAY['codec'], p_side_text4 => ARRAY['digest'], p_side_text5 => ARRAY['{"m":1}'])
            """;
        await Assert.That(await db.TextAsync(join)).IsEqualTo("0:1");
        await Assert.That(await db.TextAsync(join)).IsEqualTo("0:2");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'p')
                || ' ' || (SELECT joined FROM bifrost_server.workflow_join_barrier)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue)
                || ' ' || (SELECT relay_state || '/' || revision || '/' || end_node FROM bifrost_server.workflow_emission_receipt)
            """)).IsEqualTo("Completed/3 true 0 0/3/end");

        await Assert.That(await db.TextAsync("""
            SELECT string_agg((o_emission_id = kt.u(120)) || ':' || o_attempt || ':' || o_payload, ',')
            FROM bifrost_server.claim_emission_relays_v1('', kt.u(900), interval '1 minute', 10)
            """)).IsEqualTo("true:1:{\"m\": 1}");
        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.claim_emission_relays_v1('', kt.u(901), interval '1 minute', 10)")).IsEqualTo("0");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.settle_emission_relays_v1('', ARRAY[kt.u(120), kt.u(121)], kt.u(901))
            """)).IsEqualTo("1:6,2:10");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.settle_emission_relays_v1('', ARRAY[kt.u(120)], kt.u(900))
            """)).IsEqualTo("1:1");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.settle_emission_relays_v1('', ARRAY[kt.u(120)], kt.u(900))
            """)).IsEqualTo("1:2");
    }

    /// <summary>
    /// A child that finishes settles its link in the commit of its outcome and wakes its parent. Two compensable steps
    /// of one hand-off batch each keep one ledger entry. The snapshot of the parent that waits for the child returns the
    /// settled child and the ledger entries of the parent, so the planner can choose the fold or the rollback.
    /// </summary>
    [Test]
    public async Task ChildSettlementAndLedgerEntriesCommitWithTheOutcome()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('p', 100); SELECT kt.start('q', 200)");

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord)
            FROM bifrost_server.hand_off_lease_v2(
                ARRAY[0, 1], ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['p', 'q'], ARRAY[1, 1]::bigint[], ARRAY[1, 1],
                ARRAY[kt.u(102), kt.u(202)], ARRAY[kt.u(103), kt.u(203)], ARRAY['second', 'second'], ARRAY['{}', '{}'], ARRAY['{}', '{}'],
                ARRAY['eff', 'eff'], ARRAY['{}', '{}'], ARRAY[kt.u(104), kt.u(204)], interval '1 minute', false, false,
                ARRAY[0, 1, 5], ARRAY[1, 1, 1]::smallint[], ARRAY[kt.u(101), kt.u(201), kt.u(999)], ARRAY[kt.u(102), kt.u(202), kt.u(998)],
                ARRAY[NULL, NULL, NULL]::uuid[], ARRAY[NULL, NULL, NULL]::integer[], ARRAY[NULL, NULL, NULL]::bigint[],
                ARRAY['first', 'first', 'ghost'], ARRAY['effect-p', 'effect-q', 'x'], ARRAY[NULL, NULL, NULL]::text[],
                ARRAY[NULL, NULL, NULL]::text[], ARRAY[NULL, NULL, NULL]::text[])
            """)).IsEqualTo("0:1,1:1");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(r.scope || '/' || l.step_ord || '/' || l.node_key || '/' || l.effect_id || '/' || l.outcome_revision, ','
                              ORDER BY r.scope)
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id
            """)).IsEqualTo("p/1/first/effect-p/2,q/1/first/effect-q/2");

        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_started FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'],
                ARRAY[1]::bigint[], ARRAY[2], ARRAY[kt.u(102)], ARRAY[kt.u(104)], ARRAY[7::smallint], ARRAY[kt.u(120)],
                ARRAY['call'], ARRAY['{"s":3}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text],
                ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid], NULL, NULL,
                ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['child'], ARRAY[1], ARRAY['p/child'], ARRAY[kt.u(130)],
                ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{"c":1}'], ARRAY[''], ARRAY[''],
                ARRAY[kt.u(131)], ARRAY['p1'], ARRAY[''], ARRAY[''], NULL, true, true)
            """)).IsEqualTo("1:1");
        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.claim_queued_leases_v2('p1', 10, 10, 8, 8, interval '1 minute', 8, 'fifo:1', false, '')"))
            .IsEqualTo("1");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_kind, ',')
            FROM bifrost_server.workflow_run AS c, LATERAL bifrost_server.advance_leases_v2(
                ARRAY[0], ARRAY['t'], ARRAY['child'], ARRAY[1], ARRAY['p/child'], ARRAY[1]::bigint[], ARRAY[1],
                ARRAY[c.active_work_id], ARRAY[c.lease_id], ARRAY['Completed'], ARRAY['{"c":"done"}'], ARRAY['{}'],
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                'p1', 10, 10, 8, 8, interval '1 minute', 0, false, '', NULL, 'fifo:1', true, false, NULL,
                ARRAY[0], ARRAY[2::smallint], ARRAY[kt.u(120)], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[NULL::integer],
                ARRAY[NULL::bigint], ARRAY['Completed'], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text])
            WHERE c.scope = 'p/child'
            """)).IsEqualTo("0:1");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT terminal_outcome || '/' || final_revision || '/' || terminal_sequence FROM bifrost_server.workflow_child_link)
                || ' ' || (SELECT scope || '=' || queue_kind FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("Completed/2/1 p=6");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_kind || ':' || COALESCE(o_visit_kind::text, '') || ':' || COALESCE(o_outcome, '') || ':' || COALESCE(o_state, ''),
                              ' ' ORDER BY o_kind)
            FROM bifrost_server.read_workflow_snapshots_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'])
            """)).IsEqualTo("1:7::{\"s\":3} 3::Completed:{\"c\":\"done\"} 5::Recorded:");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code || ':' || o_revision, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'], ARRAY[1]::bigint[], ARRAY[3], ARRAY[4::smallint], ARRAY[kt.u(120)],
                ARRAY[NULL::text], ARRAY['Child'], p_next_status => ARRAY['Completed'], p_state => ARRAY['{"s":4}'])
            """)).IsEqualTo("0:1:4");
    }

    /// <summary>
    /// A cross-pool step is one call. With a reserved place and room it gets the lease of the target pool in the same
    /// commit. Without a reserved place it gets a queue row there. The source place is free in both cases.
    /// </summary>
    [Test]
    public async Task CrossPoolHandOffGrantsTheTargetLeaseOrQueuesInOneCall()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200)");

        await Assert.That(await db.TextAsync("""
            SELECT string_agg(o_ord || ':' || o_code || ':' || o_admitted || ':' || (o_lease_expires_at IS NOT NULL), ',' ORDER BY o_ord)
            FROM bifrost_server.hand_off_cross_pool_v1(
                ARRAY[0, 1], ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY['a', 'b'], ARRAY[1, 1]::bigint[], ARRAY[1, 1],
                ARRAY[kt.u(102), kt.u(202)], ARRAY[kt.u(103), kt.u(203)], ARRAY['second', 'second'], ARRAY['{"s":2}', '{"s":2}'],
                ARRAY['{}', '{}'], ARRAY['eff', 'eff'], ARRAY['', ''], ARRAY['p1', 'p1'], ARRAY['p2', 'p2'], ARRAY[true, false],
                ARRAY[kt.u(112), kt.u(212)], ARRAY[kt.u(113), kt.u(213)], ARRAY[kt.u(111), kt.u(211)], ARRAY[10, 10], ARRAY[10, 10],
                ARRAY[8, 8], ARRAY[8, 8], interval '1 minute')
            """)).IsEqualTo("0:1:true:true,1:1:false:false");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool)
                || ' ' || (SELECT string_agg(scope || '@' || pool, ',') FROM bifrost_server.workflow_slot)
                || ' ' || (SELECT string_agg(scope || '@' || pool || '/' || queue_kind, ',') FROM bifrost_server.workflow_queue)
                || ' ' || (SELECT string_agg(scope || '=' || revision || '/' || (lease_id IS NOT NULL), ',' ORDER BY scope) FROM bifrost_server.workflow_run)
            """)).IsEqualTo("p1=0,p2=1 a@p2 b@p2/3 a=2/true,b=2/false");
    }

    /// <summary>
    /// A run in review moves to a published program with a new generation, or is abandoned. Abandon refuses while an
    /// effect permit is open, and it releases the parent of a child in the same commit.
    /// </summary>
    [Test]
    public async Task RunInReviewMigratesToAFixedProgramOrIsAbandoned()
    {
        await using var db = await KernelDatabase.CreateAsync();
        const string review = """
            SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[$1],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u($2 + 2)], ARRAY[kt.u($2 + 3)],
                ARRAY[9::smallint], ARRAY[kt.u($2 + 5)], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'], ARRAY[''], ARRAY[''],
                ARRAY[NULL::interval], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true,
                p_side_ord => ARRAY[0], p_side_kind => ARRAY[5::smallint], p_side_uuid1 => ARRAY[NULL::uuid],
                p_side_uuid2 => ARRAY[NULL::uuid], p_side_uuid3 => ARRAY[NULL::uuid], p_side_int => ARRAY[0],
                p_side_big => ARRAY[NULL::bigint], p_side_text1 => ARRAY['fault'], p_side_text2 => ARRAY['first'],
                p_side_text3 => ARRAY['result'], p_side_text4 => ARRAY[NULL::text], p_side_text5 => ARRAY[NULL::text])
            """;
        await db.ExecuteAsync("""
            SELECT kt.start('m', 100); SELECT kt.start('a', 200); SELECT kt.start('running', 300);
            SELECT bifrost_server.publish_program_v1('t', encode(sha256('fixed'::bytea), 'hex'), 'fixed'::bytea, 4::smallint, 1, 'amy', NULL, NULL, NULL, interval '1 hour');
            """);
        await Assert.That(await db.TextAsync(review, "m", 100)).IsEqualTo("1");
        await Assert.That(await db.TextAsync(review, "a", 200)).IsEqualTo("1");

        const string migrate = """
            SELECT o_code || ':' || COALESCE(o_generation::text, '') || ':' || COALESCE(o_revision::text, '')
            FROM bifrost_server.migrate_run_v1('', 't', 'flow', 1, $1, 1, $2, $3, 'dep-2', 4::smallint, 'fixed-node', '{"s":"adapted"}',
                '{}', 'adapter-digest', 'ops', 'a fixed program', 'p1', kt.u(150))
            """;
        await Assert.That(await db.TextAsync(migrate, "running", 1, "x")).IsEqualTo("8::");
        await Assert.That(await db.TextAsync(migrate, "m", 1, "x")).IsEqualTo("6::");
        await Assert.That(await db.TextAsync(migrate, "m", 2, "not-published")).IsEqualTo("10::");
        await Assert.That(await db.TextAsync("SELECT generation || '/' || revision || '/' || status FROM bifrost_server.workflow_run WHERE scope = 'm'"))
            .IsEqualTo("1/2/ReviewRequired");
        string digest = await db.TextAsync("SELECT encode(sha256('fixed'::bytea), 'hex')");
        await Assert.That(await db.TextAsync(migrate, "m", 2, digest)).IsEqualTo("1:2:3");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT generation || '/' || revision || '/' || status || '/' || current_node || '/' || format || '/' || deployment_id
                           || '/' || (graph_digest = encode(sha256('fixed'::bytea), 'hex'))
                    FROM bifrost_server.workflow_run WHERE scope = 'm')
                || ' ' || (SELECT generation FROM bifrost_allocation.generation WHERE scope = 'wf:flow@1:m')
                || ' ' || (SELECT queue_kind || '@' || pool FROM bifrost_server.workflow_queue WHERE scope = 'm')
                || ' ' || (SELECT resolution FROM bifrost_server.workflow_decision_failure AS f
                           JOIN bifrost_server.workflow_run AS r ON r.run_id = f.run_id WHERE r.scope = 'm')
                || ' ' || (SELECT action || '/' || actor || '/' || new_generation || '/' || (detail->>'adapterDigest')
                           FROM bifrost_server.workflow_operator_event WHERE scope = 'm')
                || ' ' || (SELECT NULLIF(state_envelope, '')::jsonb->>'s' FROM bifrost_server.workflow_checkpoint AS c
                           JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id AND r.revision = c.revision WHERE r.scope = 'm')
            """)).IsEqualTo("2/3/Running/fixed-node/4/dep-2/true 2 3@p1 Migrated migrate/ops/2/adapter-digest adapted");

        await db.ExecuteAsync("""
            INSERT INTO bifrost_server.workflow_child_link
                (call_id, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version, parent_scope, parent_generation,
                 parent_revision, parent_node, child_workflow_name, child_workflow_version, child_scope, child_state_schema, parent_pool)
            VALUES (kt.u(260), kt.u(100), 't', 'flow', 1, 'm', 2, 3, 'call', 'flow', 1, 'a', '', 'p2');
            INSERT INTO bifrost_allocation.intent (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
            VALUES ('t', kt.u(270), 'wf:flow@1:a', 1, 'p1', 'op', sha256(''::bytea), '', clock_timestamp() + interval '1 hour');
            INSERT INTO bifrost_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, kind, work_id, occurrence_id, item_key, destination, account,
                 adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, last_send_revision)
            VALUES ('t', 'wf:flow@1:a', 1, kt.u(270), kt.u(271), 1, kt.u(272), kt.u(273), 'item', 'bank', 'account', '1', 'digest', 0,
                    clock_timestamp(), clock_timestamp() + interval '1 hour', 1);
            """);
        const string abandon = """
            SELECT o_code || ':' || COALESCE(o_generation::text, '') || ':' || COALESCE(o_revision::text, '') || ':' || o_parent_released
            FROM bifrost_server.abandon_run_v1('', 't', 'flow', 1, 'a', 1, 2, 'ops', 'no fix')
            """;
        await Assert.That(await db.TextAsync(abandon)).IsEqualTo("8:::false");
        await Assert.That(await db.TextAsync("SELECT status FROM bifrost_server.workflow_run WHERE scope = 'a'")).IsEqualTo("ReviewRequired");
        await db.ExecuteAsync("UPDATE bifrost_effects.review_case SET observation = 2, evidence = 'applied' WHERE case_id = kt.u(271)");
        await Assert.That(await db.TextAsync(abandon)).IsEqualTo("1:2:3:true");
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT generation || '/' || revision || '/' || status FROM bifrost_server.workflow_run WHERE scope = 'a')
                || ' ' || (SELECT terminal_outcome || '/' || final_revision FROM bifrost_server.workflow_child_link)
                || ' ' || (SELECT queue_kind || '@' || pool FROM bifrost_server.workflow_queue WHERE scope = 'm')
                || ' ' || (SELECT action || '/' || actor || '/' || reason FROM bifrost_server.workflow_operator_event WHERE scope = 'a')
                || ' ' || (SELECT resolution FROM bifrost_server.workflow_decision_failure AS f
                           JOIN bifrost_server.workflow_run AS r ON r.run_id = f.run_id WHERE r.scope = 'a')
            """)).IsEqualTo("2/3/Cancelled Cancelled/3 3@p1 abandon/ops/no fix Abandoned");
        await Assert.That(await db.TextAsync(abandon)).IsEqualTo("11:::false");
    }

    /// <summary>
    /// A kernel write with a recovery epoch that moved raises, so the call commits nothing. The same call with the epoch
    /// of the installation commits, with no added exchange.
    /// </summary>
    /// <param name="function">The function under test.</param>
    /// <param name="call">A call that applies, with the two recovery arguments as its last named arguments.</param>
    [Test]
    [Arguments("hand_off_lease_v2", """
        SELECT count(*) FROM bifrost_server.hand_off_lease_v2(ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[],
            ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{}'], ARRAY['{}'], ARRAY['eff'], ARRAY['{}'],
            ARRAY[kt.u(104)], interval '1 minute', p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    [Arguments("advance_leases_v2", """
        SELECT count(*) FROM bifrost_server.advance_leases_v2(ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[],
            ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY['Completed'], ARRAY['{}'], ARRAY['{}'],
            '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
            'p1', 10, 10, 8, 8, interval '1 minute', 0, p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    [Arguments("register_waits_batch_v1", """
        SELECT count(*) FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
            ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[2::smallint], ARRAY[kt.u(105)],
            ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
            ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
            ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true,
            p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    [Arguments("renew_leases_v1", """
        SELECT count(*) FROM bifrost_server.renew_leases_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[kt.u(102)],
            ARRAY[kt.u(103)], interval '2 hours', false, p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    [Arguments("release_slot_v2", """
        SELECT bifrost_server.release_slot_v2(ARRAY['t'], ARRAY[kt.u(102)], ARRAY[kt.u(103)], true,
            p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    [Arguments("apply_wait_inputs_v1", """
        SELECT count(*) FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
            ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid], ARRAY['sig'], ARRAY['go'],
            p_input_payload => ARRAY['{}'], p_recovery_installation => 'inst', p_recovery_epoch => $1)
        """)]
    public async Task KernelWriteCommitsNothingWhenTheRecoveryEpochMoved(string function, string call)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('x', 100);
            INSERT INTO bifrost_allocation.managed_epoch
                (installation, epoch, server_address, server_port, system_identifier, acknowledgment, automatic_failover, require_lossless_failover)
            SELECT 'inst', 7, host(inet_server_addr()), inet_server_port(),
                   '/' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8), 0, false, false;
            """);
        const string facts = """
            SELECT (SELECT status || '/' || revision || '/' || lease_id || '/' || lease_expires_at FROM bifrost_server.workflow_run)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_checkpoint) || ' ' || (SELECT count(*) FROM bifrost_server.workflow_slot)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_signal) || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue)
            """;
        string before = await db.TextAsync(facts);

        var error = await Assert.ThrowsAsync<PostgresException>(async () => await db.ExecuteAsync(call, 6L));

        await Assert.That(error!.SqlState).IsEqualTo("BFR01").Because(function);
        await Assert.That(await db.TextAsync(facts)).IsEqualTo(before).Because(function);

        await db.ExecuteAsync(call, 7L);
        await Assert.That(await db.TextAsync(facts)).IsNotEqualTo(before).Because(function);
    }

    /// <summary>
    /// A step that the allocator admitted leaves for a wait with its carrier lease (task 3.7). The server host does not
    /// write the work of such a step on the run row, so <c>kernel_leave_step_v1</c> accepts the carrier lease when the
    /// run row names the same work or no work, and only for an intent of the same generation scope. The run row that
    /// names another work, an intent of another scope and an expired intent each give Stale and write nothing. Two
    /// broken controls replace the function in the private database: the rule from before the fix refuses the run row
    /// with no work, and a rule with no scope check accepts the intent of another scope.
    /// </summary>
    [Test]
    public async Task CarrierLeaseLeavesForAWaitWhenTheRunRowNamesNoWorkAndOnlyInItsOwnScope()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(CarrierWaitHelpers);
        await db.ExecuteAsync("""
            SELECT kt.carrier('none', 100);
            SELECT kt.carrier('same', 200);
            SELECT kt.carrier('other', 300);
            SELECT kt.carrier('foreign', 400);
            SELECT kt.carrier('expired', 500);
            SELECT kt.carrier('ctl-none', 600);
            SELECT kt.carrier('ctl-scope', 700);
            UPDATE bifrost_server.workflow_run SET active_work_id = NULL WHERE scope IN ('none', 'foreign', 'expired', 'ctl-none', 'ctl-scope');
            UPDATE bifrost_server.workflow_run SET active_work_id = kt.u(999) WHERE scope = 'other';
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t', 'wf:flow@1:elsewhere', 1);
            UPDATE bifrost_allocation.intent SET scope = 'wf:flow@1:elsewhere' WHERE work_id IN (kt.u(402), kt.u(702));
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE work_id = kt.u(502);
            """);
        const string facts = """
            SELECT (SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run
                    WHERE scope IN ('other', 'foreign', 'expired'))
                || ' ' || (SELECT string_agg(COALESCE(outcome_kind::text, 'open') || '/' || lease_id, ',' ORDER BY work_id)
                           FROM bifrost_allocation.intent WHERE work_id IN (kt.u(302), kt.u(402), kt.u(502)))
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_timer WHERE scope IN ('other', 'foreign', 'expired'))
            """;
        string staleBefore = await db.TextAsync(facts);

        await Assert.That(await db.TextAsync("SELECT kt.nap('none', 100)")).IsEqualTo("1");
        await Assert.That(await db.TextAsync("SELECT kt.nap('same', 200)")).IsEqualTo("1");
        await Assert.That(await db.TextAsync("SELECT kt.nap('other', 300)")).IsEqualTo("6");
        await Assert.That(await db.TextAsync("SELECT kt.nap('foreign', 400)")).IsEqualTo("6");
        await Assert.That(await db.TextAsync("SELECT kt.nap('expired', 500)")).IsEqualTo("6");
        await Assert.That(await db.TextAsync(facts)).IsEqualTo(staleBefore);
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(wr.scope || '=' || wr.status || '/' || wr.revision || '/' || i.outcome_kind || '/' || (t.status = 'Pending'), ','
                              ORDER BY wr.scope)
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_allocation.intent AS i ON i.scope = 'wf:flow@1:' || wr.scope
            JOIN bifrost_server.workflow_timer AS t ON t.scope = wr.scope
            WHERE wr.scope IN ('none', 'same')
            """)).IsEqualTo("none=Waiting/2/1/true,same=Waiting/2/1/true");

        string fixedRule = await ReplaceFunctionTextAsync(
            db, "kernel_leave_step_v1", "(v_active IS NOT NULL AND v_active <> p_work_id)", "v_active IS DISTINCT FROM p_work_id");
        await Assert.That(await db.TextAsync("SELECT kt.nap('ctl-none', 600)")).IsEqualTo("6")
            .Because("the rule from before the fix refuses each allocator step of the server host");
        await db.ExecuteAsync(fixedRule);
        await ReplaceFunctionTextAsync(db, "kernel_leave_step_v1", "AND i.scope = v_gscope", string.Empty);
        await Assert.That(await db.TextAsync("SELECT kt.nap('ctl-scope', 700)")).IsEqualTo("1")
            .Because("a rule with no scope check takes the lease of another run");
    }

    /// <summary>
    /// The server host stores <c>Succeeded</c> for a completed run, and the wait functions treat it as terminal (task
    /// 3.7): a signal gives Terminal and stores nothing, and a wait registration gives Terminal. The broken control
    /// removes <c>Succeeded</c> from the terminal checks, as before the fix: the signal is then stored for a run that can
    /// never take it, and the registration is Stale instead of Terminal.
    /// </summary>
    [Test]
    public async Task SucceededRunIsTerminalForASignalAndForAWaitRegistration()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(CarrierWaitHelpers);
        await db.ExecuteAsync("""
            SELECT kt.start('done', 100);
            SELECT kt.start('ctl', 200);
            UPDATE bifrost_server.workflow_run SET status = 'Succeeded', lease_id = NULL, lease_expires_at = NULL, active_work_id = NULL;
            """);
        const string facts = """
            SELECT (SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_signal) || ' ' || (SELECT count(*) FROM bifrost_server.workflow_timer)
            """;
        string before = await db.TextAsync(facts);

        await Assert.That(await db.TextAsync("SELECT kt.signal('done')")).IsEqualTo("0:12");
        await Assert.That(await db.TextAsync("SELECT kt.unclaimed_nap('done', 100)")).IsEqualTo("12");
        await Assert.That(await db.TextAsync(facts)).IsEqualTo(before);

        foreach (string function in new[] { "kernel_leave_step_v1", "apply_wait_inputs_v1" })
        {
            await ReplaceFunctionTextAsync(db, function, "'Completed', 'Succeeded', ", "'Completed', ");
        }

        await Assert.That(await db.TextAsync("SELECT kt.signal('ctl')")).IsEqualTo("0:4")
            .Because("without the terminal name the signal is stored for a finished run");
        await Assert.That(await db.TextAsync("SELECT kt.unclaimed_nap('ctl', 200)")).IsEqualTo("6")
            .Because("without the terminal name the host reads Stale, not Terminal, and reads the finished run again");
    }

    /// <summary>
    /// The lock-wait case of the carrier branch of <c>kernel_leave_step_v1</c> (task 3.7, U-10). The run row names no
    /// work, as the server host leaves it. The carrier lease ends while the registration waits for the intent row, so
    /// the registration is Stale and writes nothing. The broken control reads the clock before the lock: it registers
    /// the wait after the lease ended.
    /// </summary>
    /// <param name="clockBeforeTheLock">True for the broken control.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CarrierLeaseThatEndsWhileTheWaitRegistrationWaitsGivesStaleAndNoWrite(bool clockBeforeTheLock)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(CarrierWaitHelpers);
        await db.ExecuteAsync("""
            SELECT kt.start('lw', 100, interval '3 seconds');
            SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103));
            UPDATE bifrost_server.workflow_run SET active_work_id = NULL WHERE scope = 'lw';
            """);
        if (clockBeforeTheLock)
        {
            string definition = await db.TextAsync("SELECT pg_get_functiondef('bifrost_server.kernel_leave_step_v1'::regproc)");
            const string sample = "    v_now := clock_timestamp();\n";
            const string start = "BEGIN\n    IF NOT pg_input_is_valid";
            if (!definition.Contains(sample, StringComparison.Ordinal) || !definition.Contains(start, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("The function text changed, so the control proves nothing.");
            }

            await db.ExecuteAsync(definition.Replace(sample, string.Empty, StringComparison.Ordinal)
                .Replace(start, "BEGIN\n" + sample + "    IF NOT pg_input_is_valid", StringComparison.Ordinal));
        }

        const string facts = """
            SELECT (SELECT status || '/' || revision || '/' || COALESCE(active_work_id::text, '') FROM bifrost_server.workflow_run)
                || ' ' || (SELECT COALESCE(outcome_kind::text, 'open') || '/' || lease_id FROM bifrost_allocation.intent)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_timer) || ' ' || (SELECT count(*) FROM bifrost_server.workflow_checkpoint)
            """;
        string before = await db.TextAsync(facts);

        var result = await Bifrost.Tests.Shared.LockWaitHarness.RunAsync(new Bifrost.Tests.Shared.LockWaitCase<string>
        {
            Name = clockBeforeTheLock ? "server wait registration, carrier lease, clock read before the lock" : "server wait registration, carrier lease",
            ConnectionString = db.Source.ConnectionString,
            HolderSql = "SELECT 1 FROM bifrost_allocation.intent WHERE work_id = kt.u(102) FOR NO KEY UPDATE",
            LeaseExpirySql = "SELECT lease_expires_at FROM bifrost_allocation.intent WHERE work_id = kt.u(102)",
            BlockedStatement = "kt.nap('lw'",
            Write = async token =>
            {
                await using var command = db.Source.CreateCommand("SELECT kt.nap('lw', 100)");
                return (string)(await command.ExecuteScalarAsync(token))!;
            },
        });

        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
        if (clockBeforeTheLock)
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo("1").Because("a clock read before the lock registers the wait after the lease ended");
            await Assert.That(await db.TextAsync(facts)).IsNotEqualTo(before);
        }
        else
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo("6");
            await Assert.That(await db.TextAsync(facts)).IsEqualTo(before);
        }
    }

    private const string CarrierWaitHelpers = """
        CREATE FUNCTION kt.carrier(p_scope text, p_n integer) RETURNS boolean LANGUAGE sql AS $$
            SELECT kt.start(p_scope, p_n) IS NOT NULL
               AND bifrost_server.materialize_carrier_v2('t', kt.u(p_n + 1), 1, kt.u(p_n + 2), kt.u(p_n + 3)) $$;

        CREATE FUNCTION kt.nap(p_scope text, p_n integer) RETURNS text LANGUAGE sql AS $$
            SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)],
                ARRAY[2::smallint], ARRAY[kt.u(p_n + 5)], ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true) $$;

        CREATE FUNCTION kt.unclaimed_nap(p_scope text, p_n integer) RETURNS text LANGUAGE sql AS $$
            SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[NULL::uuid], ARRAY[NULL::uuid],
                ARRAY[2::smallint], ARRAY[kt.u(p_n + 5)], ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true) $$;

        CREATE FUNCTION kt.signal(p_scope text) RETURNS text LANGUAGE sql AS $$
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'],
                ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid],
                ARRAY['sig-' || p_scope], ARRAY['go'], p_input_payload => ARRAY['{}'], p_input_sha => ARRAY['sha'], p_store => ARRAY[true]) $$;
        """;

    /// <summary>
    /// Replaces one part of the text of a store function in the private database of a test, so a broken control runs
    /// the same call against the rule from before a fix. It fails when the text does not contain the part.
    /// </summary>
    /// <returns>The definition from before the change, so the test can install it again.</returns>
    private static async Task<string> ReplaceFunctionTextAsync(KernelDatabase db, string function, string part, string replacement)
    {
        string definition = await db.TextAsync(
            "SELECT pg_get_functiondef(p.oid) FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = 'bifrost_server' AND p.proname = $1",
            function);
        if (!definition.Contains(part, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"The function {function} does not contain '{part}', so the control proves nothing.");
        }

        await db.ExecuteAsync(definition.Replace(part, replacement, StringComparison.Ordinal));
        return definition;
    }

    private const string RunFacts = """
        SELECT status || '/' || generation || '/' || revision || '/' || COALESCE(current_node, '') || '/' || active_work_id || '/'
               || lease_id || '/' || lease_expires_at || '/' || attempt
        FROM bifrost_server.workflow_run WHERE scope = 'x'
        """;

    /// <summary>A private database with the stores, the fixture, and the helpers that run SQL as text.</summary>
    private sealed class KernelDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string name;

        private KernelDatabase(string adminConnectionString, string name, NpgsqlDataSource source)
        {
            this.adminConnectionString = adminConnectionString;
            this.name = name;
            this.Source = source;
        }

        public NpgsqlDataSource Source { get; }

        /// <summary>
        /// Each checkout starts with fresh plans. The setup can cache a sequential scan in an operator trigger
        /// before the measured kernel function pins its plan. Reset on close and no prepared statements let
        /// Npgsql discard those plans when the setup returns its connection.
        /// </summary>
        public static async Task<KernelDatabase> CreateAsync()
        {
            string? baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
            if (string.IsNullOrEmpty(baseConnection))
            {
                throw new InvalidOperationException(
                    "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A kernel protocol case that does not run is a failure.");
            }

            var (name, _, adminConnectionString) = await ServerTemplateDatabase.CreateMigratedAsync(baseConnection, "bifrost_kp");
            var settings = new NpgsqlConnectionStringBuilder(baseConnection)
            {
                Database = name,
                MaxAutoPrepare = 0,
                NoResetOnClose = false,
            };
            var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings);
            var database = new KernelDatabase(adminConnectionString, name, source);
            try
            {
                await database.ExecuteAsync(Fixture);
                return database;
            }
            catch
            {
                await database.DisposeAsync();
                throw;
            }
        }

        public async Task ExecuteAsync(string sql, params object[] arguments)
        {
            await using var command = this.Source.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            await command.ExecuteNonQueryAsync();
        }

        public async Task<string> TextAsync(string sql, params object[] arguments)
        {
            await using var command = this.Source.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            return await command.ExecuteScalarAsync() as string ?? string.Empty;
        }

        /// <summary>
        /// Runs <paramref name="write"/> while another session holds a row lock that it needs. The write must be seen
        /// blocked by the holder. When <paramref name="expiry"/> is given, the holder releases only after database time
        /// passed that instant, so the lease or the deadline ends during the lock wait.
        /// </summary>
        public async Task<string> WriteBehindLockAsync(string holderSql, string write, string? expiry)
        {
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            await using var holderScope = await WorkflowConnectionScope.OpenAsync(this.Source, timeout.Token);
            var holder = holderScope.Connection;
            await using var transaction = await holder.BeginTransactionAsync(timeout.Token);
            await using (var hold = new NpgsqlCommand(holderSql, holder, transaction))
            {
                await hold.ExecuteNonQueryAsync(timeout.Token);
            }

            await using var writerScope = await WorkflowConnectionScope.OpenAsync(this.Source, timeout.Token);
            var writer = writerScope.Connection;
            await using var command = new NpgsqlCommand(write, writer);
            Task<object?> pending = command.ExecuteScalarAsync(timeout.Token);
            await this.WaitUntilBlockedAsync(holder, writer, pending, timeout.Token);
            if (expiry is not null)
            {
                await using var passed = this.Source.CreateCommand(expiry);
                while (await passed.ExecuteScalarAsync(timeout.Token) is not true)
                {
                    await Task.Delay(20, timeout.Token);
                }
            }

            await FencedCommit.CommitOnceAsync(transaction, timeout.Token);
            return await pending as string ?? string.Empty;
        }

        /// <summary>Returns when PostgreSQL reports that the holder blocks the waiter. A waiter that ends first is a failure.</summary>
        public async Task WaitUntilBlockedAsync(
            NpgsqlConnection holder, NpgsqlConnection waiter, Task pending, CancellationToken cancellationToken = default)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
            await using var blocked = this.Source.CreateCommand("SELECT $1 = ANY(pg_blocking_pids($2))");
            PgParamBuilder.For(blocked.Parameters)
                .Int(holder.ProcessID)
                .Int(waiter.ProcessID);
            while (await blocked.ExecuteScalarAsync(timeout.Token) is not true)
            {
                if (pending.IsCompleted)
                {
                    throw new InvalidOperationException("The write ended before it waited for the lock, so the case proves nothing.");
                }

                await Task.Delay(10, timeout.Token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.Source.DisposeAsync();
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var admin = adminScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
