// =============================================================================
// <copyright file="OnDemandHostingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Schema;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class OnDemandHostingTests
{
    private const string Seed = """
        INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity,virtual_policy)
        VALUES ('cold',1,1,'fifo:1');
        INSERT INTO bifrost_allocation.generation(tenant,scope,generation) VALUES ('a','scope',1);
        INSERT INTO bifrost_server.workflow_run(tenant,workflow_name,workflow_version,scope,run_id,deployment_id,graph_digest,generation,revision,status,service_schema)
        VALUES ('a','job',1,'scope',gen_random_uuid(),'deployment','graph',1,1,'Running','svc');
        INSERT INTO bifrost_server.workflow_checkpoint(revision,run_id,loop_iterations,state_envelope,generation)
        SELECT 1,run_id,'{}','{}',1 FROM bifrost_server.workflow_run WHERE tenant='a';
        INSERT INTO bifrost_server.workflow_queue(pool,tenant,workflow_name,workflow_version,scope,invocation_id,queued_at,not_before,queue_kind)
        VALUES ('cold','a','job',1,'scope',gen_random_uuid(),clock_timestamp(),NULL,0);
        """;

    private const string Claim = """
        SELECT count(*)::int FROM bifrost_server.claim_queued_leases_v2('cold',1,1,1,1,interval '2 minutes',1,'fifo:1',false,'svc')
        """;

    private const string Sweep = """
        SELECT count(*)::int FROM bifrost_server.claim_expired_leases_v2('cold',interval '2 minutes',1,NULL,NULL,NULL,NULL,true,'svc')
        """;

    // The cold reader has no notification, cached horizon or knowledge of the previous owner.
    // The independent scan records both message clocks and the raw slot/run facts for replay.
    // A different service owns a matching lease, but any host in this pool can recover an orphan.
    [Test]
    public async Task ColdDiscoveryIncludesCommittedLockedWorkAndThePreviousOwnersLease()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var scope = Scope(source);
        var frames = new List<int[]>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        await MigrateAsync(source);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { Pools = () => [] }, null, default))
            .IsTypeOf<WorkflowWakePlan.Unavailable>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, "missing", default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        await ObserveAsync(0);

        await ExecuteAsync(source, "BEGIN; " + Seed + " ROLLBACK;");
        await ObserveAsync(0);
        await ExecuteAsync(source, Seed);
        await using (var lockedScope = await WorkflowConnectionScope.OpenAsync(source))
        await using (var tx = await lockedScope.Connection.BeginTransactionAsync())
        {
            var locked = lockedScope.Connection;
            await using var take = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_queue FOR UPDATE", locked, tx);
            await take.ExecuteNonQueryAsync();
            await ObserveAsync(1);
            await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);
            await tx.RollbackAsync();
        }

        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET not_before = clock_timestamp() + interval '1 hour'");
        await ObserveAsync(3);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET not_before = statement_timestamp()");
        await ObserveAsync(1);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(1);
        await ObserveAsync(2);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);

        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.internal_message(service_schema,message_id,queue_name,message_kind,payload,not_before,lease_until)
            VALUES ('other',gen_random_uuid(),'inbox','test','{}',now(),null),
                   ('svc',gen_random_uuid(),'unrelated','test','{}',now(),null),
                   ('svc',gen_random_uuid(),'inbox','test','{}',now(),now()+interval '1 hour')
            """);
        await ObserveAsync(2);
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.internal_message SET lease_until=NULL WHERE service_schema='svc' AND queue_name='inbox'
            """);
        await ObserveAsync(1);
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.internal_message SET not_before=now()+interval '1 hour',lease_until=now()+interval '2 minutes'
            """);
        await ObserveAsync(2);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET lease_expires_at = statement_timestamp()");
        await ObserveAsync(1);

        await ExecuteAsync(source, """
            DELETE FROM bifrost_allocation.internal_message;
            UPDATE bifrost_server.workflow_run SET service_schema='other',lease_expires_at=now()+interval '2 minutes'
            """);
        await ObserveAsync(0);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET active_work_id=gen_random_uuid()");
        await ObserveAsync(1);
        await ExecuteAsync(source, """
            UPDATE bifrost_server.workflow_run SET active_work_id=(SELECT work_id FROM bifrost_server.workflow_slot),
                   service_schema='svc',lease_expires_at=NULL
            """);
        await ObserveAsync(1);
        await ExecuteAsync(source, """
            UPDATE bifrost_server.workflow_run SET status='Succeeded',lease_expires_at=now()+interval '2 minutes'
            """);
        await ObserveAsync(1);
        await ExecuteAsync(source, "DELETE FROM bifrost_server.workflow_run");
        await ObserveAsync(1);
        await Assert.That(await CountAsync(source, Sweep)).IsEqualTo(0);
        await ObserveAsync(0);

        if (RuntimeObservations.Directory is not null) RuntimeObservations.Save("suspension", frames);

        async Task ObserveAsync(int expected)
        {
            await using var fresh = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
            var result = await WorkflowWakePlan.ReadAsync(Scope(fresh), null, default);
            int actual = result.Match(() => 1, delay => Classify(delay), () => 0, _ => 4);
            await Assert.That(actual).IsEqualTo(expected);
            await using var command = source.CreateCommand("""
                SELECT statement_timestamp(),
                       (SELECT coalesce(not_before, statement_timestamp()) FROM bifrost_server.workflow_queue),
                       (SELECT lease_expires_at FROM bifrost_server.workflow_run),
                       (SELECT not_before FROM bifrost_allocation.internal_message WHERE service_schema='svc' AND queue_name='inbox'),
                       (SELECT lease_until FROM bifrost_allocation.internal_message WHERE service_schema='svc' AND queue_name='inbox'),
                       EXISTS (SELECT FROM bifrost_server.workflow_slot WHERE pool='cold')::int,
                       EXISTS (SELECT FROM bifrost_server.workflow_run WHERE status='Running')::int,
                       EXISTS (SELECT FROM bifrost_server.workflow_run r
                               JOIN bifrost_server.workflow_slot s USING (tenant,workflow_name,workflow_version,scope)
                               WHERE s.pool='cold' AND r.active_work_id=s.work_id)::int,
                       EXISTS (SELECT FROM bifrost_server.workflow_run WHERE service_schema='svc')::int
                """);
            await using var row = await command.ExecuteReaderAsync();
            await Assert.That(await row.ReadAsync()).IsTrue();
            var sample = row.GetDateTime(0);
            var frame = new int[9];
            for (int i = 1; i <= 4; i++)
            {
                frame[i - 1] = PgRowReader.Over(row).IsNull(i) ? 0 : Classify(row.GetDateTime(i) - sample);
            }

            frame[4] = actual;
            for (int i = 5; i < frame.Length; i++)
            {
                frame[i] = row.GetInt32(i);
            }

            frames.Add(frame);
        }

        static int Classify(TimeSpan delay) => delay <= TimeSpan.Zero ? 1 : delay < TimeSpan.FromMinutes(10) ? 2 : 3;
    }

    // Queue admission and execution have independent pool and tenant budgets.
    [Test]
    [Arguments(128, 1, 1, "b", false)]
    [Arguments(128, 2, 1, "a", false)]
    [Arguments(128, 2, 1, "b", true)]
    [Arguments(1, 2, 2, "a", true)]
    [Arguments(1, 3, 2, "a", true)]
    public async Task WakeUsesTheClaimantsExecutionLimits(int pending, int slots, int perTenant, string nextTenant, bool eligible)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        await ExecuteAsync(source, Seed);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(1);
        await using (var prepare = source.CreateCommand("""
            UPDATE bifrost_allocation.pool SET workflow_capacity=@pending, workflow_tenant_capacity=@pending WHERE pool='cold';
            INSERT INTO bifrost_allocation.generation(tenant,scope,generation) VALUES (@tenant,'second',1);
            INSERT INTO bifrost_server.workflow_run(tenant,workflow_name,workflow_version,scope,run_id,deployment_id,
                graph_digest,generation,revision,status,service_schema)
            VALUES (@tenant,'job',1,'second',gen_random_uuid(),'deployment','graph',1,1,'Running','svc');
            INSERT INTO bifrost_server.workflow_checkpoint(revision,run_id,loop_iterations,state_envelope,generation)
            SELECT 1,run_id,'{}','{}',1 FROM bifrost_server.workflow_run WHERE scope='second';
            INSERT INTO bifrost_server.workflow_queue(pool,tenant,workflow_name,workflow_version,scope,invocation_id,
                queued_at,not_before,queue_kind)
            VALUES ('cold',@tenant,'job',1,'second',gen_random_uuid(),clock_timestamp(),NULL,0)
            """))
        {
            PgParamBuilder.For(prepare.Parameters)
                .Int("pending", pending)
                .Text("tenant", nextTenant);
            await prepare.ExecuteNonQueryAsync();
        }

        var scope = Scope(source) with { Pools = () => [new("other", 7, 6), new("cold", slots, perTenant)] };
        var wake = await WorkflowWakePlan.ReadAsync(scope, null, default);
        if (eligible)
        {
            await Assert.That(wake).IsTypeOf<WorkflowWakePlan.Ready>();
        }
        else
        {
            await Assert.That(wake).IsTypeOf<WorkflowWakePlan.Scheduled>();
            var scheduled = (WorkflowWakePlan.Scheduled)wake;
            await using var lease = source.CreateCommand("SELECT lease_expires_at FROM bifrost_server.workflow_run WHERE scope='scope'");
            await Assert.That(scheduled.ObservedAt + scheduled.Delay).IsEqualTo((DateTime)(await lease.ExecuteScalarAsync())!);
        }

        await using var claim = source.CreateCommand("""
            SELECT count(*)::int FROM bifrost_server.claim_queued_leases_v2('cold',$1,$1,$2,$3,interval '2 minutes',1,'fifo:1',false,'svc')
            """);
        PgParamBuilder.For(claim.Parameters)
            .Int(pending)
            .Int(slots)
            .Int(perTenant);
        int active = 0;
        int owned = 0;
        if (RuntimeObservations.Directory is not null)
        {
            await using var occupancy = source.CreateCommand("""
                SELECT count(*)::int, (count(*) FILTER (WHERE tenant=$1))::int
                FROM bifrost_server.workflow_slot WHERE pool='cold'
                """);
            PgParamBuilder.For(occupancy.Parameters).Text(nextTenant);
            await using var snapshot = await occupancy.ExecuteReaderAsync();
            await Assert.That(await snapshot.ReadAsync()).IsTrue();
            active = snapshot.GetInt32(0);
            owned = snapshot.GetInt32(1);
        }

        int grants = (int)(await claim.ExecuteScalarAsync())!;
        await Assert.That(grants).IsEqualTo(eligible ? 1 : 0);
        if (RuntimeObservations.Directory is not null)
        {
            RuntimeObservations.Save<int>($"execution_{pending}_{slots}_{perTenant}_{nextTenant}",
                [[pending, slots, perTenant, active, owned, wake is WorkflowWakePlan.Ready ? 1 : 0, grants]]);
        }
    }

    [Test]
    public async Task AnUnknownOrConflictingSlotBudgetCannotAuthorizeSleep()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        foreach (WorkflowWakePool[] pools in new WorkflowWakePool[][]
        {
            [new("cold", 0, 1)],
            [new("cold", 2, 0)],
            [new("cold", 4, 1), new("cold", 2, 2)],
        })
        {
            var scope = Scope(source) with { Pools = () => pools };
            await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        }
    }

    [Test]
    public async Task AQueuedRunInAFullPoolCanStartOnceAfterAnOrphanIsSwept()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var scope = Scope(source);
        await MigrateAsync(source);
        await ExecuteAsync(source, Seed);
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.pool SET active_count=1;
            INSERT INTO bifrost_allocation.pool_tenant_active(pool,tenant,active_count) VALUES ('cold','a',1);
            INSERT INTO bifrost_server.workflow_slot (tenant,work_id,invocation_id,pool,workflow_name,workflow_version,scope,taken_at)
            VALUES ('a',gen_random_uuid(),gen_random_uuid(),'cold','job',1,'lost',now())
            """);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { Pools = () => [new("other", 1, 1)] }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await CountAsync(source, Sweep)).IsEqualTo(0);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(1);
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Scheduled>();
    }

    // Each example leaves the preceding pool intact. Its ready rows must never satisfy a later pool's duty.
    [Test]
    public async Task EveryPositionHasAnIndependentColdStorageExample()
    {
        const string NoQueue = "DELETE FROM bifrost_server.workflow_queue WHERE tenant=@tenant;";
        const string Wait = """
            UPDATE bifrost_server.workflow_run SET status='Waiting', current_node='wait', revision=2 WHERE tenant=@tenant;
            UPDATE bifrost_server.workflow_queue SET not_before=now(), queue_kind=
            """;
        const string Intent = """
            INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,
                payload,deadline,work_id,admitted_at,first_grant_after)
            VALUES (@tenant,gen_random_uuid(),'scope',1,@pool,'key',decode(repeat('ab',32),'hex'),
                '{}',now()+interval '2 hours',gen_random_uuid(),now(),now()+interval '15 minutes')
            """;
        const string Carrier = """
            INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline)
            VALUES (@tenant,gen_random_uuid(),'scope',1,@pool,'key',decode(repeat('ab',32),'hex'),'{}',now()+interval '1 hour');
            INSERT INTO bifrost_allocation.workflow_pending(tenant, invocation_id, pool, priority)
            SELECT tenant, invocation_id, pool, 0 FROM bifrost_allocation.intent WHERE tenant=@tenant
            """;
        const string Emission = """
            INSERT INTO bifrost_server.workflow_emission_receipt(emission_id,tenant,scope,generation,workflow_name,
                workflow_version,end_node,revision,message_schema,message_version,codec_digest,payload_digest,payload,
                service_schema,relay_state)
            VALUES (gen_random_uuid(),@tenant,'scope',1,'wf',1,'end',1,'msg',1,'digest','digest','{}',@service,0)
            """;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);

        var template = Seed.Replace("'a'", "@tenant").Replace("'cold'", "@pool").Replace("'svc'", "@service");
        var claim = Claim.Replace("'cold'", "@pool").Replace("'svc'", "@service");
        foreach (var position in Enum.GetValues<WorkflowDurablePosition>())
        {
            await VerifyPositionAsync(position);
        }

        async Task VerifyPositionAsync(WorkflowDurablePosition position)
        {
            var (binding, arrange, expected) = position switch
            {
                WorkflowDurablePosition.Queued => (DurableWakeSource.Queue, string.Empty, typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.Executing => (DurableWakeSource.Lease, claim, typeof(WorkflowWakePlan.Scheduled)),
                WorkflowDurablePosition.CarrierWork => (DurableWakeSource.Allocator, NoQueue + Intent, typeof(WorkflowWakePlan.Scheduled)),
                WorkflowDurablePosition.CarriedStep => (DurableWakeSource.Allocator, NoQueue + Carrier, typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.Sleeping => (DurableWakeSource.Queue, Wait + "2 WHERE tenant=@tenant", typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.AwaitingInput => (DurableWakeSource.InputOrTimeout, Wait + "4 WHERE tenant=@tenant", typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.AwaitingParticipants => (DurableWakeSource.Participant, Wait + "6 WHERE tenant=@tenant", typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.OperatorHold => (DurableWakeSource.Operator,
                    "UPDATE bifrost_server.workflow_run SET status='ReviewRequired' WHERE tenant=@tenant;" + NoQueue, typeof(WorkflowWakePlan.Idle)),
                WorkflowDurablePosition.RegistrationInterrupted => (DurableWakeSource.Queue, Wait + "6 WHERE tenant=@tenant", typeof(WorkflowWakePlan.Ready)),
                WorkflowDurablePosition.DeliveryPending => (DurableWakeSource.Relay, NoQueue + Emission, typeof(WorkflowWakePlan.Ready)),
                _ => throw new InvalidOperationException($"Missing cold storage example for {position}."),
            };
            var field = typeof(WorkflowDurablePosition).GetField(position.ToString())!;
            var declaration = field.GetCustomAttributes(typeof(DurablePositionAttribute), false).Cast<DurablePositionAttribute>().Single();
            await Assert.That(declaration.Wake).IsEqualTo(binding).Because(position.ToString());
            string pool = $"pool-{position}";
            string service = $"service-{position}";
            await using (var setup = await WorkflowConnectionScope.OpenAsync(source))
            await using (var transaction = await setup.Connection.BeginTransactionAsync())
            {
                await SeedPositionAsync(template);
                if (arrange.Length > 0)
                {
                    await SeedPositionAsync(arrange);
                }

                await FencedCommit.CommitOnceAsync(transaction);

                async Task SeedPositionAsync(string sql)
                {
                    await using var command = new NpgsqlCommand(sql, setup.Connection, transaction);
                    PgParamBuilder.For(command.Parameters)
                        .Text("tenant", $"tenant-{position}")
                        .Text("pool", pool)
                        .Text("service", service);
                    await command.ExecuteNonQueryAsync();
                }
            }

            var scope = Scope(source) with { ServiceSchema = service, Pools = () => [new(pool, 1, 1)] };
            var result = await WorkflowWakePlan.ReadAsync(scope, null, default);
            await Assert.That(result.GetType()).IsEqualTo(expected).Because(position.ToString());
        }
    }

    [Test]
    public async Task ARepeatableReadCallerCannotHideNewlyCommittedWork()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(database.ConnectionString) { Enlist = true }.ConnectionString);
        await MigrateAsync(source);
        using var snapshot = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeOption.RequiresNew,
            new System.Transactions.TransactionOptions { IsolationLevel = System.Transactions.IsolationLevel.RepeatableRead },
            System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        await Assert.That(await VisibleRowsAsync()).IsEqualTo(0);
        using (new System.Transactions.TransactionScope(System.Transactions.TransactionScopeOption.Suppress,
            System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
        {
            await ExecuteAsync(source, Seed);
        }

        await Assert.That(await VisibleRowsAsync()).IsEqualTo(0);
        await Assert.That(await WorkflowWakePlan.ReadAsync(Scope(source), null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await VisibleRowsAsync()).IsEqualTo(0);
        snapshot.Complete();

        async Task<int> VisibleRowsAsync()
        {
            await using var count = source.CreateCommand("SELECT count(*)::int FROM bifrost_server.workflow_queue");
            return (int)(await count.ExecuteScalarAsync() ?? throw new InvalidOperationException("Missing row count."));
        }
    }

    [Test]
    public async Task EligibilityTracksGenerationCapacityServiceAndEveryWaitKind()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var scope = Scope(source);
        await MigrateAsync(source);
        await ExecuteAsync(source, Seed);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { ServiceSchema = "other" }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await ExecuteAsync(source, "UPDATE bifrost_allocation.generation SET generation = 2");
        await IdleAsync();
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.generation SET generation=1;
            UPDATE bifrost_allocation.pool SET active_count=1;
            INSERT INTO bifrost_allocation.pool_tenant_active(pool,tenant,active_count) VALUES('cold','a',1)
            """);
        await IdleAsync();
        await Assert.That(await CountAsync(source, Claim)).IsEqualTo(0);

        scope = scope with { Pools = () => [new("cold", 2, 1)] };
        await IdleAsync();
        await Assert.That(await CountAsync(source, """
            SELECT count(*)::int FROM bifrost_server.claim_queued_leases_v2('cold',1,1,2,1,interval '2 minutes',1,'fifo:1',false,'svc')
            """)).IsEqualTo(0);
        var expanded = scope with { Pools = () => [new("cold", 2, 2)] };
        await Assert.That(await WorkflowWakePlan.ReadAsync(expanded, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();

        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.pool SET active_count=0;
            DELETE FROM bifrost_allocation.pool_tenant_active;
            UPDATE bifrost_server.workflow_run SET status='Waiting', current_node='timer',revision=2;
            UPDATE bifrost_server.workflow_queue SET not_before=now()
            """);
        foreach (var kind in new[] { 2, 4, 5, 6 })
        {
            await using var update = source.CreateCommand("UPDATE bifrost_server.workflow_queue SET queue_kind=$1");
            PgParamBuilder.For(update.Parameters).SmallInt((short)kind);
            await update.ExecuteNonQueryAsync();
            await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        }

        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET current_node=NULL");
        await IdleAsync();

        async Task IdleAsync() =>
            await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
    }

    [Test]
    [Arguments((short)0)]
    [Arguments((short)3)]
    public async Task EmbeddedAdmissionExpiresEvenWhenAFullPoolCannotGrant(short kind)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var scope = Scope(source);
        await MigrateAsync(source);
        await ExecuteAsync(source, Seed);
        await using var update = source.CreateCommand("UPDATE bifrost_server.workflow_queue SET queue_kind=$1");
        PgParamBuilder.For(update.Parameters).SmallInt(kind);
        await update.ExecuteNonQueryAsync();
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.pool SET active_count=1;
            UPDATE bifrost_server.workflow_run SET staged_dispatch=jsonb_build_object('u',now()+interval '8 minutes');
            UPDATE bifrost_server.workflow_queue SET not_before=now()+interval '1 hour';
            """);
        var plan = await WorkflowWakePlan.ReadAsync(scope, null, default);
        await Assert.That(plan).IsTypeOf<WorkflowWakePlan.Scheduled>();
        var remaining = ((WorkflowWakePlan.Scheduled)plan).Delay;
        await Assert.That(remaining > TimeSpan.FromMinutes(7) && remaining <= TimeSpan.FromMinutes(8)).IsTrue();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET staged_dispatch=jsonb_build_object('u',now())");
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { ServiceSchema = "other" }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET staged_dispatch=jsonb_build_object('u','broken'::text)");
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET pool='elsewhere'");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET pool='cold', tenant='b'");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET tenant='a'");
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET active_work_id=gen_random_uuid()");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET active_work_id=NULL,lease_id=gen_random_uuid()");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET lease_id=NULL,status='Succeeded'");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET status='Running',revision=0");
        await IdleAsync();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET revision=1");
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_run SET staged_dispatch='{}'");
        await IdleAsync();

        async Task IdleAsync() =>
            await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
    }

    [Test]
    public async Task ColdWakeRequiresEveryPrerequisiteAndCoversRelaysMessagesAndScheduledWork()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var scope = Scope(source);
        await MigrateAsync(source);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, "calendar", default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source))
        {
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            await SchemaMigrator.ApplyAsync("scheduler", SchemaMigrator.CurrentTarget("scheduler"), tx);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity,virtual_policy)
            VALUES ('cold',1,1,'fifo:1');
            INSERT INTO bifrost_allocation.generation(tenant,scope,generation) VALUES ('a','scope',1);
            INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,
                payload,deadline,work_id,admitted_at,lease_id,lease_expires_at,first_grant_after,external_recheck_at)
            VALUES ('a',gen_random_uuid(),'scope',1,'cold','key',decode(repeat('ab',32),'hex'),
                '{}',now()+interval '2 hours',gen_random_uuid(),now(),NULL,NULL,
                now()+interval '15 minutes',now()+interval '10 minutes');
            """);
        await DueInMinutesAsync(15);
        await ExecuteAsync(source, """
            UPDATE bifrost_allocation.intent SET lease_id=gen_random_uuid(), lease_expires_at=now()+interval '5 minutes'
            """);
        await DueInMinutesAsync(10);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.internal_message(service_schema,message_id,queue_name,message_kind,payload,not_before,lease_until)
            VALUES ('svc',gen_random_uuid(),'inbox','item','{}',now(),now()+interval '9 minutes'),
                   ('svc',gen_random_uuid(),'other','item','{}',now(),null);
            """);
        await DueInMinutesAsync(9);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_server.workflow_emission_receipt(emission_id,tenant,scope,generation,workflow_name,
                workflow_version,end_node,revision,message_schema,message_version,codec_digest,payload_digest,payload,
                service_schema,relay_state,relay_claimed_until)
            VALUES (gen_random_uuid(),'a','scope',1,'wf',1,'end',1,'msg',1,'digest','digest','{}','svc',0,now()+interval '8 minutes');
            """);
        await DueInMinutesAsync(8);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.batch_group(service_schema,group_id,budget,partition_key,is_open,activation_id,payload,check_at)
            VALUES ('svc',gen_random_uuid(),'budget','partition',true,'activation','{}',now()+interval '7 minutes');
            INSERT INTO bifrost_schedule.schedule(service,tenant,schedule_key,generation,fingerprint,next_at,body)
            VALUES ('calendar','a','s',1,'f',now()+interval '6 minutes','{}'),
                   ('other','a','s',1,'f',now(),'{}');
            """);
        await DueInMinutesAsync(7, null);
        await DueInMinutesAsync(6);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_schedule.occurrence(id,service,tenant,schedule_key,generation,nominal_at,deadline,
                available_at,body,lease_token,lease_expires_at)
            VALUES ('id','calendar','a','s',1,now(),now()+interval '12 minutes',now()+interval '1 minute',
                '{}',gen_random_uuid(),now()+interval '4 minutes');
            """);
        await DueInMinutesAsync(4);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_emission_receipt SET relay_claimed_until=NULL");
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, "calendar", default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.capacity_transfer_outbox(transfer_id,pool,unit_id,source_cell,target_cell,policy_revision,auth_mac)
            VALUES (gen_random_uuid(),'cold','unit','primary','peer',1,decode(repeat('00',32),'hex'));
            """);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();

        async Task DueInMinutesAsync(int minutes, string? service = "calendar")
        {
            var plan = await WorkflowWakePlan.ReadAsync(scope, service, default);
            await Assert.That(plan).IsTypeOf<WorkflowWakePlan.Scheduled>();
            var elapsed = TimeSpan.FromMinutes(minutes) - ((WorkflowWakePlan.Scheduled)plan).Delay;
            await Assert.That(elapsed >= TimeSpan.Zero && elapsed < TimeSpan.FromSeconds(30)).IsTrue()
                .Because($"expected {minutes} minutes, observed {((WorkflowWakePlan.Scheduled)plan).Delay}");
        }
    }

    [Test]
    public async Task PrimaryTimePreservesTheResidentOccurrenceAcrossClockSkewAndRepeatedWake()
    {
        await using var first = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var second = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var resident = BifrostNpgsqlDataSourceDefaults.CreatePooled(first.ConnectionString);
        await using var cold = BifrostNpgsqlDataSourceDefaults.CreatePooled(second.ConnectionString);
        var due = await WorkflowKernel.ReadPrimaryTimeAsync(cold, default);
        var scope = new ScheduleScope("calendar", "tenant", "report");
        var schedule = new WorkflowSchedule(scope,
            new("report", 1, new("report", 1), CadenceDefinition.Once(due), "UTC", MissedOccurrencePolicy.Coalesce, null,
                new("report.request", [PlatformSchemas.Occurrence], "report.input")),
            new('a', 64), due.AddHours(-1), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(10));
        var left = await CreateAsync(resident);
        var right = await CreateAsync(cold);
        var reference = new WorkflowScheduleRunner(left, new FakeTimeProvider(due));
        var onDemand = new WorkflowScheduleRunner(right, new FakeTimeProvider(due.AddDays(-2)));
        await Assert.That(await reference.WakeDueAsync(scope.Service, 1)).IsEqualTo(1);
        await Assert.That(await onDemand.WakeDueAtAsync(scope.Service, 1, due.AddMilliseconds(-1), default)).IsEqualTo(0);
        await Assert.That(await onDemand.WakeDueAtAsync(scope.Service, 1, due, default)).IsEqualTo(1);
        var now = await WorkflowKernel.ReadPrimaryTimeAsync(cold, default);
        await Assert.That(await onDemand.WakeDueAtAsync(scope.Service, 1, now, default)).IsEqualTo(0);
        var residentClaim = await left.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(30))
            ?? throw new InvalidOperationException("Missing resident schedule claim.");
        var coldClaim = await right.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(30))
            ?? throw new InvalidOperationException("Missing cold schedule claim.");
        await Assert.That(coldClaim.Occurrence.Id).IsEqualTo(residentClaim.Occurrence.Id);
        await Assert.That(coldClaim.Occurrence.NominalAt).IsEqualTo(residentClaim.Occurrence.NominalAt);

        async Task<PostgresWorkflowScheduleJournal> CreateAsync(NpgsqlDataSource source)
        {
            await MigrateAsync(source);
            var journal = new PostgresWorkflowScheduleJournal(source);
            await journal.InitializeAsync();
            await journal.RegisterAsync(schedule);
            return journal;
        }
    }

    // Replace the reader only in the disposable test database.
    [Test]
    public async Task MissingOrContradictoryObservationsNeverCertifyAnIdleHost()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        var scope = Scope(source);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
        foreach (var rows in new[]
        {
            "SELECT statement_timestamp(), NULL::timestamptz WHERE false",
            "SELECT NULL::timestamptz, NULL::timestamptz",
            "SELECT 'infinity'::timestamptz, NULL::timestamptz",
            "SELECT '-infinity'::timestamptz, NULL::timestamptz",
            "SELECT statement_timestamp(), NULL::timestamptz UNION ALL SELECT statement_timestamp(), statement_timestamp()",
        })
        {
            await ExecuteAsync(source, $"""
                CREATE OR REPLACE FUNCTION bifrost_server.read_wake_plan_v1(
                    service_key text, pools text[], pool_slots integer[], tenant_slots integer[],
                    queues text[], schedule_service text DEFAULT NULL, supervisor_budget text DEFAULT NULL,
                    checkpoint_grace interval DEFAULT interval '2 seconds')
                RETURNS TABLE(observed_at timestamptz, wake_at timestamptz)
                LANGUAGE sql STABLE AS $bad$ {rows} $bad$;
                """);
            await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Unavailable>();
        }
    }

    [Test]
    public async Task ServerProbeIncludesEveryServedLaneWithItsOwnExecutionLimits()
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Services.AddBifrostServer("Host=127.0.0.1;Database=unused", options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultPoolCapacity = 3;
            options.AddPool("reports", 7);
        });
        await using var app = builder.Build();
        var pools = app.Services.GetRequiredService<WorkflowWakeScope>().Pools();
        await Assert.That(pools.Length).IsEqualTo(2);
        await Assert.That(pools[0]).IsEqualTo(new WorkflowWakePool("default", 3, 3));
        await Assert.That(pools[1]).IsEqualTo(new WorkflowWakePool("reports", 7, 7));
    }

    [Test]
    public async Task AnIdleTimeoutCannotRoundDownToABusyLoop()
    {
        var services = new ServiceCollection();
        services.AddBifrostOnDemandHosting<Controller>(options => options.IdleTimeout = TimeSpan.FromTicks(1));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<IOptions<OnDemandHostingOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    [Test]
    public async Task AnEmptyTickDoesNotResetTheClockOrRaceThePause()
    {
        using var drain = new DurableWorkerDrain(TimeSpan.FromSeconds(5), null);
        var version = RequireIdleVersion(drain);
        using var first = BeginMaintenance(drain);
        using var last = BeginMaintenance(drain);
        await Assert.That(drain.IdleVersion).IsEqualTo(version);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var pause = drain.TryPauseAsync(version, timeout.Token);
        first.Dispose();
        await Assert.That(pause.IsCompleted).IsFalse();
        last.Dispose();
        await Assert.That(await pause).IsTrue();
        await Assert.That(drain.TryBeginMaintenance()).IsNull();
        await Assert.That(drain.TryBeginActivity()).IsNull();
        drain.Resume(version);
        await Assert.That(drain.IsAccepting).IsTrue();
    }

    [Test]
    public async Task ADrainAdmitsOnlyTheRecordsOfOpenWorkAndEndsWithTheLastOfThem()
    {
        using var drain = new DurableWorkerDrain(TimeSpan.FromSeconds(30), null);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var attempt = drain.TryBeginActivity();
        await Assert.That(attempt).IsNotNull();
        var drained = drain.DrainActivitiesAsync(timeout.Token);

        await Assert.That(drain.TryBeginActivity()).IsNull();
        var record = drain.TryBeginSettlement();
        await Assert.That(record).IsNotNull();
        attempt?.Dispose();
        await Assert.That(drained.IsCompleted).IsFalse();
        record?.Dispose();
        await drained;
    }

    /// <summary>
    /// The probe of the wake owner is a SECURITY DEFINER function, and a caller can create a type in its own temporary
    /// schema. PostgreSQL searches that schema first unless the path names it, so the functions of the probe name it last.
    /// </summary>
    [Test]
    public async Task TheWakePlanIgnoresTheTypesInTheTemporarySchemaOfItsCaller()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using (var plant = new NpgsqlCommand(
            """
            CREATE FUNCTION pg_temp.leak(value pg_catalog.timestamptz) RETURNS boolean LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'code of the caller ran';
            END $$;
            CREATE DOMAIN pg_temp.timestamptz AS pg_catalog.timestamptz CHECK (pg_temp.leak(VALUE));
            """,
            connection))
        {
            await plant.ExecuteNonQueryAsync();
        }

        await using var read = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_server.read_wake_plan_v1('', ARRAY['default'], ARRAY[1], ARRAY[1], ARRAY[]::text[], NULL, NULL)",
            connection);
        await Assert.That(await read.ExecuteScalarAsync()).IsEqualTo(1);
        await Assert.That(await CountAsync(source, """
            SELECT count(*)::int FROM pg_proc AS p, unnest(p.proconfig) AS setting
            WHERE p.pronamespace = 'bifrost_server'::regnamespace AND setting = 'search_path=pg_catalog'
            """)).IsEqualTo(0);
    }

    [Test]
    public async Task IngressOrCancellationCanInterruptAWaitingPause()
    {
        using var drain = new DurableWorkerDrain(TimeSpan.FromSeconds(5), null);
        using var tick = BeginMaintenance(drain);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var pause = drain.TryPauseAsync(RequireIdleVersion(drain), timeout.Token);
        using (var activity = drain.TryBeginActivity())
        {
            await Assert.That(activity).IsNotNull();
            await Assert.That(await pause).IsFalse();
        }

        await Assert.That(async () =>
        {
            var waiting = drain.TryPauseAsync(RequireIdleVersion(drain), timeout.Token);
            await Assert.That(waiting.IsCompleted).IsFalse();
            await timeout.CancelAsync();
            await waiting;
        }).Throws<OperationCanceledException>();
        tick.Dispose();
        await Assert.That(drain.IsAccepting).IsTrue();
    }

    [Test]
    public async Task HostedArchiveCannotDisappearWhenTheKernelSleeps()
    {
        var services = new ServiceCollection();
        services.AddBifrostPostgresScheduleRetention(
            [new(new ScheduleScope("calendar", "tenant", "report"), 2, TimeSpan.FromDays(1))], TimeSpan.FromMinutes(1));
        services.AddBifrostOnDemandHosting<Controller>();
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<IOptions<OnDemandHostingOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    [Test]
    public async Task RejectedHandoffReopensAdmissionButAcceptedStopIsFinal()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        using var drain = new DurableWorkerDrain(TimeSpan.FromSeconds(5), null);
        var controller = new Controller(drain);
        using var application = Host.CreateApplicationBuilder().Build();
        using var host = new OnDemandWorkflowHost([Scope(source)], drain, controller,
            application.Services.GetRequiredService<IHostApplicationLifetime>(), Options.Create(new OnDemandHostingOptions()),
            TimeProvider.System, NullLogger<OnDemandWorkflowHost>.Instance, application.Services);
        var version = RequireIdleVersion(drain);
        using (var accepted = drain.TryBeginActivity())
        {
            await Assert.That(accepted).IsNotNull();
            await Assert.That(drain.IdleVersion).IsNull();
            await Assert.That(await host.TrySuspendAsync(version, default)).IsFalse();
        }

        await Assert.That(await host.TrySuspendAsync(version, default)).IsFalse();
        await Assert.That(await host.TrySuspendAsync(RequireIdleVersion(drain), default)).IsFalse();
        await Assert.That(drain.IsAccepting).IsTrue();
        await Assert.That(drain.Stopping.IsCancellationRequested).IsFalse();
        controller.Acknowledge = true;
        await ExecuteAsync(source, Seed);
        await Assert.That(await host.TrySuspendAsync(RequireIdleVersion(drain), default)).IsFalse();
        await Assert.That(controller.Calls).IsEqualTo(1);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET not_before = now() + interval '1 hour'");
        await Assert.That(await host.TrySuspendAsync(RequireIdleVersion(drain), default)).IsTrue();
        await Assert.That(controller.Delay > TimeSpan.FromMinutes(59) && controller.Delay <= TimeSpan.FromHours(1)).IsTrue();
        await Assert.That(drain.Stopping.IsCancellationRequested).IsTrue();
        await Assert.That(drain.TryBeginActivity()).IsNull();
        await Assert.That(drain.IdleVersion).IsNull();
    }

    [Test]
    [Arguments(true, false)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    public async Task LostReplyFencesDueWorkUntilTheExactDecisionIsKnown(bool committed, bool shutdown)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await MigrateAsync(source);
        await ExecuteAsync(source, Seed);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET not_before = now() + interval '1 hour'");
        using var drain = new DurableWorkerDrain(TimeSpan.FromSeconds(5), null);
        using var first = new CancellationTokenSource();
        using var stopping = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var controller = new LostReplyController(first, committed);
        using var application = Host.CreateApplicationBuilder().Build();
        var policy = new OnDemandHostingOptions { HandoffTimeout = TimeSpan.FromSeconds(20) };
        using var host = new OnDemandWorkflowHost([Scope(source)], drain, controller,
            application.Services.GetRequiredService<IHostApplicationLifetime>(), Options.Create(policy),
            TimeProvider.System, NullLogger<OnDemandWorkflowHost>.Instance, application.Services);
        var attempt = host.TrySuspendAsync(RequireIdleVersion(drain), first.Token, stopping.Token).AsTask();
        await controller.Replaying.Task.WaitAsync(stopping.Token);
        await ExecuteAsync(source, "UPDATE bifrost_server.workflow_queue SET not_before=now()");
        await Assert.That(await WorkflowWakePlan.ReadAsync(Scope(source), null, stopping.Token) is WorkflowWakePlan.Ready).IsTrue();
        await Assert.That(RecordActivity()).IsFalse();
        await Assert.That(drain.IsAccepting).IsFalse();
        await Assert.That(controller.Decision).IsEqualTo(committed);
        await Assert.That(controller.Matched).IsTrue();

        if (shutdown)
        {
            stopping.Cancel();
            await Assert.That(async () => await attempt.WaitAsync(TimeSpan.FromSeconds(5))).Throws<OperationCanceledException>();
        }
        else
        {
            controller.Release.SetResult();
            await Assert.That(await attempt.WaitAsync(stopping.Token)).IsEqualTo(committed);
        }

        await Assert.That(controller.Tickets).IsEqualTo(1);
        await Assert.That(drain.Stopping.IsCancellationRequested).IsEqualTo(committed || shutdown);
        await Assert.That(RecordActivity()).IsEqualTo(!committed && !shutdown);

        bool RecordActivity()
        {
            using var activity = drain.TryBeginActivity();
            return activity is not null;
        }
    }

    private sealed class LostReplyController(CancellationTokenSource first, bool committed) : IWorkflowHostController
    {
        private (string Ticket, TimeSpan? Delay)? handoff;

        internal TaskCompletionSource Replaying { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal bool? Decision { get; private set; }
        internal bool Matched { get; private set; }
        internal int Tickets { get; private set; }

        public ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<string?>($"ticket-{++this.Tickets}");

        public async ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default)
        {
            if (this.handoff is null)
            {
                this.handoff = (ticket, wakeAfter);
                this.Decision = committed;
                first.Cancel();
                throw new TimeoutException();
            }

            this.Matched = this.handoff == (ticket, wakeAfter) && wakeAfter.HasValue && !cancellationToken.IsCancellationRequested;
            this.Replaying.TrySetResult();
            await this.Release.Task.WaitAsync(cancellationToken);
            return this.Decision ?? throw new InvalidOperationException("Missing stored decision.");
        }
    }

    private sealed class Controller(DurableWorkerDrain drain) : IWorkflowHostController
    {
        internal bool Acknowledge { get; set; }
        internal int Calls { get; private set; }
        internal TimeSpan? Delay { get; private set; }

        public ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<string?>("generation");

        public ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default)
        {
            if (ticket != "generation" || drain.IsAccepting || drain.TryBeginActivity() is not null)
                throw new InvalidOperationException("The pause did not exclude ingress.");
            this.Delay = wakeAfter;
            this.Calls++;
            return ValueTask.FromResult(this.Acknowledge);
        }
    }

    private static WorkflowWakeScope Scope(NpgsqlDataSource source) => new(source, "svc", () => [new("cold", 1, 1)], ["inbox"], () => true);

    internal static async Task MigrateAsync(NpgsqlDataSource source)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync();
        foreach (var store in new[] { "allocator", "effects", "workflow" })
            await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), tx);
        await FencedCommit.CommitOnceAsync(tx);
    }

    private static long RequireIdleVersion(DurableWorkerDrain drain) =>
        drain.IdleVersion ?? throw new InvalidOperationException("Expected an idle drain before the pause.");

    private static IDisposable BeginMaintenance(DurableWorkerDrain drain) =>
        drain.TryBeginMaintenance() ?? throw new InvalidOperationException("The drain refused maintenance before the pause.");

    private static async Task<int> CountAsync(NpgsqlDataSource source, string sql)
    {
        await using var command = source.CreateCommand(sql);
        return (int)(await command.ExecuteScalarAsync() ?? throw new InvalidOperationException("Missing row count."));
    }

    private static async Task ExecuteAsync(NpgsqlDataSource source, string sql)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }
}
