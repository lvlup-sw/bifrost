// =============================================================================
// <copyright file="ProgramRegistryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// PostgreSQL tests of the program registry and the one resolver (task 3.11, DR-9, DR-5, DR-10): publication with its
/// limits, activation by compare-and-set, retirement, the pinned resume of a fresh host, the sweeper with an unknown
/// program, and the signal payload that fits neither its schema nor an adapter.
/// </summary>
/// <remarks>
/// Each test installs the stores in a private database. The programs are the shared format 4 fixtures. The exchange
/// counts come from the driver log of a counted data source, not from the code under test.
/// </remarks>
[NotInParallel]
public sealed class ProgramRegistryTests
{
    private const string Fixture = """
        CREATE SCHEMA kt;
        INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
        VALUES ('p1', 400, 400, 'fifo:1');

        CREATE FUNCTION kt.u(n integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS
        $$ SELECT ('00000000-0000-0000-0000-' || lpad(n::text, 12, '0'))::uuid $$;

        CREATE FUNCTION kt.start(p_scope text, p_n integer) RETURNS text LANGUAGE sql AS $$
            SELECT string_agg(o_kind || ':' || (o_admitted_at IS NOT NULL), ',')
            FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[kt.u(p_n)],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                ARRAY[kt.u(p_n + 1)], ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)],
                'p1', 400, 400, 200, 200, interval '1 minute', 1, false, '', NULL, 'fifo:1', true, true) $$;

        DO $do$
        DECLARE
            v_real text := pg_get_functiondef('bifrost_server.activate_program_v1'::regproc);
            v_broken text;
        BEGIN
            v_broken := replace(v_real, 'IF v_current IS DISTINCT FROM p_expected_digest THEN', 'IF false THEN');
            IF v_broken = v_real THEN
                RAISE EXCEPTION 'The broken copy has the compare-and-set of the real function, so the control proves nothing.';
            END IF;

            EXECUTE replace(v_broken, 'FUNCTION bifrost_server.activate_program_v1(', 'FUNCTION kt.activate_without_compare(');
        END
        $do$;
        """;

    private static readonly RemoteJobPrincipal Publisher = new() { TenantId = "t", ActorId = "amy" };

    private static readonly AuthorizeProgramOperation AllowAll = static (_, _, _) => ValueTask.FromResult(true);

    private static readonly ProgramService Orders = new(string.Empty, "orders");

    private static readonly SignalFingerprint Sha = SignalFingerprint.From("sha-1");

    /// <summary>
    /// Two activations with one expected digest give one <c>Activated</c> and one <c>Conflict</c>, and the conflict
    /// names the pointer of the winner. A copy of the function without the compare-and-set fails the same check.
    /// </summary>
    /// <param name="broken">True to run the broken copy as the control.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TwoActivationsWithOneExpectedDigestGiveOneSuccessAndOneConflict(bool broken)
    {
        await using var bench = await Bench.CreateAsync();
        var registry = bench.Registry(AllowAll);
        var first = await PublishAsync(registry, "signal-reducer/valid");
        var second = await PublishAsync(registry, "branch-case/valid");
        var third = await PublishAsync(registry, "loop-guard/valid");
        var initial = await registry.ActivateAsync(Publisher, Activation(first, "act-1", null), CancellationToken.None);
        await Assert.That(Kind(initial)).IsEqualTo("Activated");

        string[] outcomes;
        if (broken)
        {
            outcomes = await Task.WhenAll(
                bench.TextAsync("SELECT o_code::text FROM kt.activate_without_compare('t', '', 'orders', $1, 'act-2', $2, 'amy', ARRAY['parent'])", second.Value, first.Value),
                bench.TextAsync("SELECT o_code::text FROM kt.activate_without_compare('t', '', 'orders', $1, 'act-3', $2, 'amy', ARRAY['parent'])", third.Value, first.Value));
            outcomes = [.. outcomes.Select(static code => code switch { "1" => "Activated", "3" => "Conflict", _ => code })];
        }
        else
        {
            var results = await Task.WhenAll(
                registry.ActivateAsync(Publisher, Activation(second, "act-2", first), CancellationToken.None).AsTask(),
                registry.ActivateAsync(Publisher, Activation(third, "act-3", first), CancellationToken.None).AsTask());
            outcomes = [.. results.Select(static result => Kind(result))];
            string winner = await bench.TextAsync("SELECT activation_id FROM bifrost_server.portable_program_pointer");
            var conflict = results.Single(result => Kind(result) == "Conflict");
            await Assert.That(conflict.Match<string?>(static _ => null, static _ => null, static pointer => pointer?.ActivationId, static () => null, static () => null, static _ => null, static () => null))
                .IsEqualTo(winner);
        }

        bool oneWinner = outcomes.Count(static kind => kind == "Activated") == 1 && outcomes.Count(static kind => kind == "Conflict") == 1;
        await Assert.That(oneWinner).IsEqualTo(!broken).Because(string.Join(",", outcomes));
    }

    /// <summary>
    /// Publication refuses a tenant over its rate or its stored-byte limit and stores nothing, lists the action
    /// references that have no build-time proof, refuses bytes that are not a format 4 program, and fails closed
    /// without a policy.
    /// </summary>
    [Test]
    public async Task PublishRefusesATenantOverItsRateOrStoredByteLimitAndListsUnprovedActions()
    {
        await using var bench = await Bench.CreateAsync();
        var actions = Program("dispatch-request/valid");
        var other = Program("branch-case/valid");

        var rated = bench.Registry(AllowAll, new ProgramPublicationLimits(1L << 30, 1, TimeSpan.FromHours(1)));
        var published = await rated.PublishAsync(Publisher, actions, null, CancellationToken.None);
        var overRate = await rated.PublishAsync(Publisher, other, null, CancellationToken.None);
        var repeated = await rated.PublishAsync(Publisher, actions, null, CancellationToken.None);

        var sized = bench.Registry(AllowAll, new ProgramPublicationLimits(actions.Length + 10, 100, TimeSpan.FromHours(1)));
        var overBytes = await sized.PublishAsync(Publisher with { TenantId = "t" }, other, null, CancellationToken.None);

        var proved = await bench.Registry(AllowAll).PublishAsync(Publisher with { TenantId = "u" }, actions, UnprovedOf(actions).ToHashSet(), CancellationToken.None);
        var invalid = await bench.Registry(AllowAll).PublishAsync(Publisher, [.. actions, (byte)' '], null, CancellationToken.None);
        var closed = await bench.Registry(policy: null).PublishAsync(Publisher, other, null, CancellationToken.None);

        await Assert.That(Kind(published)).IsEqualTo("Published");
        await Assert.That(Stored(published).UnprovedActions).IsEquivalentTo(UnprovedOf(actions));
        await Assert.That(Stored(published).UnprovedActions.Length).IsGreaterThan(0);
        await Assert.That(Kind(overRate)).IsEqualTo("OverRateLimit");
        await Assert.That(Kind(repeated)).IsEqualTo("Duplicate");
        await Assert.That(Kind(overBytes)).IsEqualTo("OverByteLimit");
        await Assert.That(Kind(proved)).IsEqualTo("Published");
        await Assert.That(Stored(proved).UnprovedActions).IsEmpty();
        await Assert.That(Kind(invalid)).IsEqualTo("Invalid");
        await Assert.That(Kind(closed)).IsEqualTo("Forbidden");
        await Assert.That(await bench.TextAsync("""
            SELECT string_agg(tenant || ':' || proof_status || ':' || cardinality(unproved_actions), ',' ORDER BY tenant)
            FROM bifrost_server.portable_program
            """)).IsEqualTo($"t:1:{Stored(published).UnprovedActions.Length},u:0:0");
    }

    /// <summary>
    /// A retired program refuses new starts and cannot become active again, and a run that pinned it still resolves to
    /// it. An active program cannot be retired.
    /// </summary>
    [Test]
    public async Task ARetiredProgramRefusesNewStartsAndItsPinnedRunsStillResolve()
    {
        await using var bench = await Bench.CreateAsync();
        var registry = bench.Registry(AllowAll);
        var active = await PublishAsync(registry, "signal-reducer/valid");
        var old = await PublishAsync(registry, "branch-case/valid");
        await registry.ActivateAsync(Publisher, Activation(active, "act-1", null), CancellationToken.None);
        var resolver = new WorkflowProgramResolver(null, registry);
        var before = await resolver.ResolveStartAsync("t", old, "act-0", CancellationToken.None);

        var retired = await registry.RetireAsync(Publisher, old, CancellationToken.None);
        var activeRefused = await registry.RetireAsync(Publisher, active, CancellationToken.None);
        resolver.Invalidate("t");
        var start = await resolver.ResolveStartAsync("t", old, "act-0", CancellationToken.None);
        var reactivate = await registry.ActivateAsync(Publisher, Activation(old, "act-9", active), CancellationToken.None);
        var pinned = await new WorkflowProgramResolver(null, registry).ResolvePinnedAsync("t", "act-0", old.Value, CancellationToken.None);
        var current = await resolver.ResolveStartAsync("t", Orders, CancellationToken.None);

        await Assert.That(StartKind(before)).IsEqualTo("Ready");
        await Assert.That(retired.Match(static _ => "Retired", static _ => "Duplicate", static () => "NotFound", static () => "Active", static () => "Forbidden")).IsEqualTo("Retired");
        await Assert.That(activeRefused.Match(static _ => "Retired", static _ => "Duplicate", static () => "NotFound", static () => "Active", static () => "Forbidden")).IsEqualTo("Active");
        await Assert.That(StartKind(start)).IsEqualTo("Retired");
        await Assert.That(Kind(reactivate)).IsEqualTo("Retired");
        await Assert.That(pinned?.GraphDigest).IsEqualTo(old.Value);
        await Assert.That(StartKind(current)).IsEqualTo("Ready");
    }

    /// <summary>
    /// A fresh host resumes a run pinned to version 1 after version 2 became active, in two exchanges: the snapshot read,
    /// which brings the bytes of version 1, and the registration of the next wait. The resolver sends no catalog read,
    /// and it never gives the current program for the pinned run.
    /// </summary>
    [Test]
    public async Task AFreshHostResumesAPinnedVersionInTwoRoundTripsAfterANewerOneIsActive()
    {
        await using var bench = await Bench.CreateAsync();
        var registry = bench.Registry(AllowAll);
        var v1 = await PublishAsync(registry, "signal-reducer/valid");
        var v2 = await PublishAsync(registry, "branch-case/valid");
        await registry.ActivateAsync(Publisher, Activation(v1, "act-1", null), CancellationToken.None);
        RunIds run = await bench.StartAsync("pinned");
        await bench.ExecuteAsync(
            "UPDATE bifrost_server.workflow_run SET graph_digest = $1, deployment_id = 'act-1', format = 4 WHERE scope = 'pinned'", v1.Value);
        var moved = await registry.ActivateAsync(Publisher, Activation(v2, "act-2", v1), CancellationToken.None);
        await Assert.That(Kind(moved)).IsEqualTo("Activated");

        await using var counted = ExchangeCounter.Open(bench.ConnectionString);
        var freshRegistry = new ProgramRegistry(counted.DataSource, AllowAll);
        var resolver = new WorkflowProgramResolver(null, freshRegistry);
        var kernel = new ProbeKernel(counted.DataSource);
        long before = counted.Exchanges;

        string? digest = null;
        string? activation = null;
        ResolvedProgram? program = null;
        await ReadSnapshotAsync();

        async Task ReadSnapshotAsync()
        {
            await using var read = counted.DataSource.CreateCommand(ReadSnapshotsCallSql);
            PgParamBuilder.For(read.Parameters)
                .TextArray(new[] { "t" })
                .TextArray(new[] { "flow" });
            PgParamBuilder.For(read.Parameters).Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(new[] { 1 }));
            PgParamBuilder.For(read.Parameters)
                .TextArray(new[] { "pinned" })
                .TextArray(resolver.HeldDigests("t"))
                .Int(16 * 1024 * 1024);
            await using var reader = await read.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                short kind = await reader.GetFieldValueAsync<short>(0);
                if (kind == SnapshotKindRun)
                {
                    activation = await reader.GetFieldValueAsync<string>(10);
                    digest = await reader.GetFieldValueAsync<string>(11);
                }
                else if (kind == SnapshotKindProgram)
                {
                    program = resolver.Admit("t", await reader.GetFieldValueAsync<string>(11), await reader.GetFieldValueAsync<byte[]>(28));
                }
            }
        }

        bool resolved = resolver.TryResolvePinned("t", activation!, digest!, out var pinned);
        var registration = await kernel.RegisterWaitAsync(bench.Registration(run, WaitTarget.Approval(VisitId.From(U(run.N + 5)), wakeToken: null), "approve"), CancellationToken.None);
        long exchanges = counted.Exchanges - before;

        await Assert.That(program?.GraphDigest).IsEqualTo(v1.Value);
        await Assert.That(resolved).IsTrue();
        await Assert.That(pinned!.GraphDigest).IsEqualTo(v1.Value);
        await Assert.That(registration.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(exchanges).IsEqualTo(2L);
        await Assert.That(resolver.CatalogReads).IsEqualTo(0L);
        await Assert.That(resolver.TryResolvePinned("t", "act-2", v2.Value, out _)).IsFalse();
    }

    /// <summary>
    /// A catalog write of one replica drops the start view of its tenant on another replica before the refresh window
    /// ends: the listener on <c>bifrost_catalog_changed</c> invalidates the resolver, and the next start reads the new
    /// pointer.
    /// </summary>
    /// <remarks>
    /// The clock of both resolvers never advances, so the refresh window never ends. Control: a resolver with no listener
    /// keeps its view and still starts on version 1, so a listener that dropped nothing fails the first check.
    /// </remarks>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ACatalogNotificationDropsTheStartViewOfItsTenantBeforeTheRefreshWindowEnds(bool dedicated)
    {
        await using var bench = await Bench.CreateAsync();
        var registry = bench.Registry(AllowAll);
        var v1 = await PublishAsync(registry, "signal-reducer/valid");
        var v2 = await PublishAsync(registry, "branch-case/valid");
        await registry.ActivateAsync(Publisher, Activation(v1, "act-1", null), CancellationToken.None);
        var clock = new FrozenClock();
        var listened = new WorkflowProgramResolver(null, registry, clock);
        var unlistened = new WorkflowProgramResolver(null, registry, clock);
        var primaryProbe = new CatalogConnectionProbe();
        var dedicatedProbe = new CatalogConnectionProbe();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(bench.ConnectionString, primaryProbe.Configure);
        await using var listenerSource = dedicated
            ? BifrostNpgsqlDataSourceDefaults.CreateDedicated(bench.ConnectionString, dedicatedProbe.Configure)
            : null;
        if (listenerSource is not null)
        {
            PostgresWakeNotifier.BindDedicatedListenerDataSource(source, listenerSource);
        }

        using var listener = new WorkflowCatalogChangeListener(listened, source);
        var invalidated = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.Invalidated += tenant => invalidated.TrySetResult(tenant);
        await listener.StartAsync(CancellationToken.None);
        try
        {
            await listener.WhenListening().WaitAsync(TimeSpan.FromSeconds(30));
            await Assert.That(primaryProbe.Opened).IsEqualTo(!dedicated);
            await Assert.That(dedicatedProbe.Opened).IsEqualTo(dedicated);
            var listenedBefore = StartDigest(await listened.ResolveStartAsync("t", Orders, CancellationToken.None));
            var unlistenedBefore = StartDigest(await unlistened.ResolveStartAsync("t", Orders, CancellationToken.None));

            var moved = await bench.Registry(AllowAll).ActivateAsync(Publisher, Activation(v2, "act-2", v1), CancellationToken.None);
            string tenant = await invalidated.Task.WaitAsync(TimeSpan.FromSeconds(30));
            long readsBefore = listened.CatalogReads;
            var listenedAfter = StartDigest(await listened.ResolveStartAsync("t", Orders, CancellationToken.None));
            var unlistenedAfter = StartDigest(await unlistened.ResolveStartAsync("t", Orders, CancellationToken.None));

            await Assert.That(listenedBefore).IsEqualTo(v1.Value);
            await Assert.That(unlistenedBefore).IsEqualTo(v1.Value);
            await Assert.That(Kind(moved)).IsEqualTo("Activated");
            await Assert.That(tenant).IsEqualTo("t");
            await Assert.That(listenedAfter).IsEqualTo(v2.Value);
            await Assert.That(listened.CatalogReads - readsBefore).IsEqualTo(1L);
            await Assert.That(unlistenedAfter).IsEqualTo(v1.Value);
        }
        finally
        {
            await listener.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>A listener built from a source's redacted connection string would lose this callback.</summary>
    private sealed class CatalogConnectionProbe
    {
        private bool opened;

        internal bool Opened => Volatile.Read(ref this.opened);

        internal void Configure(NpgsqlDataSourceBuilder builder) =>
            builder.UsePhysicalConnectionInitializer(this.Observe, this.ObserveAsync);

        private void Observe(NpgsqlConnection connection) => Volatile.Write(ref this.opened, true);

        private Task ObserveAsync(NpgsqlConnection connection)
        {
            this.Observe(connection);
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// The overdue-queue sweeper leaves a run alone when the host does not know its pinned program: the run stays
    /// <c>Running</c> with its queue row, and nothing is written (defect B-3). Before task 3.11 it marked the run
    /// <c>Failed</c>.
    /// </summary>
    [Test]
    public async Task TheSweeperLeavesARunOfAnUnknownProgramAlone()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("orphan");
        await bench.ExecuteAsync("""
            UPDATE bifrost_server.workflow_run
            SET active_work_id = NULL, lease_id = NULL, lease_expires_at = NULL, deployment_id = 'unknown-activation',
                graph_digest = repeat('a', 64),
                staged_dispatch = jsonb_build_object('u', to_char((clock_timestamp() - interval '1 minute') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))
            WHERE scope = 'orphan';
            DELETE FROM bifrost_server.workflow_slot WHERE scope = 'orphan';
            INSERT INTO bifrost_server.workflow_queue (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, queue_kind)
            VALUES ('p1', 't', 'flow', 1, 'orphan', kt.u(4242), clock_timestamp(), 0);
            """);
        string before = await bench.TextAsync(RunState, "orphan");
        var known = Known();
        var resolver = new WorkflowProgramResolver(known.Catalog, null);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(bench.ConnectionString);

        int swept = await WorkflowPendingDeadlineSweeper.SweepOverdueKernelQueueAsync(
            source, string.Empty, DateTimeOffset.UtcNow.AddMinutes(1), known.Catalog, resolver, known.Routes, null, CancellationToken.None);

        await Assert.That(before).StartsWith("Running/");
        await Assert.That(swept).IsEqualTo(0);
        await Assert.That(await bench.TextAsync(RunState, "orphan")).IsEqualTo(before);
    }

    /// <summary>
    /// A signal for a run of a published program: a payload in the schema of an adapter is moved to the pinned schema
    /// and the signal row records the adapter. A payload that fits neither is refused at delivery and nothing is
    /// stored; a buffered one is discarded with its row kept as the receipt. The run keeps waiting in both cases.
    /// </summary>
    [Test]
    public async Task ASignalPayloadThatFitsNeitherTheSchemaNorAnAdapterIsRefusedOrDiscardedAndTheRunKeepsWaiting()
    {
        await using var bench = await Bench.CreateAsync();
        var registry = bench.Registry(AllowAll);
        var digest = await PublishAsync(registry, "signal-reducer/valid");
        byte[] adapterBytes = AdapterDocument();
        var adapterOutcome = await registry.PublishAdapterAsync(Publisher, adapterBytes, PortableDeclarationFixtures.Shapes(), CancellationToken.None);
        var conflicting = await registry.PublishAdapterAsync(Publisher, AdapterDocument(customer: "x"), null, CancellationToken.None);
        var resolver = new WorkflowProgramResolver(null, registry);
        var program = (ResolvedProgram.Published)(await resolver.ResolvePinnedAsync("t", "act-1", digest.Value, CancellationToken.None))!;
        var cache = new PortableProgramCache(PortableProgramCacheLimits.Default);
        using var lease = program.AcquireFunctions(cache);
        string schemaDigest = program.Service.Graph.Schemas.Single(schema => schema.Id == "order.v1").Digest;
        var stored = await registry.ReadAdapterAsync("t", RouteSchemaDigest, schemaDigest, CancellationToken.None);
        SchemaAdapterDocument.TryRead(stored!.Document, null, out var adapter, out _);

        RunIds run = await bench.StartAsync("waits");
        VisitId visit = VisitId.From(U(run.N + 5));
        await bench.Kernel.RegisterWaitAsync(bench.Registration(run, WaitTarget.Signal(visit, "confirmed", payloadSchema: "order.v1", wakeToken: null), "wait"), CancellationToken.None);

        var adapted = SignalPayloadAdmission.Decide(lease.Functions, "order.v1", schemaDigest, Encoding.UTF8.GetBytes("""{"tenant":"t","customer":"c"}"""), adapter, buffered: false);
        var refused = SignalPayloadAdmission.Decide(lease.Functions, "order.v1", schemaDigest, Encoding.UTF8.GetBytes("""{"other":1}"""), adapter, buffered: false);
        var refusedInput = refused.ToInput(run.Key, SignalDeliveryId.From("bad"), "confirmed", Sha, "order.v1", "amy");
        var buffered = await bench.Kernel.ApplyWaitInputsAsync(
            [WaitInput.Signal(run.Key, SignalDeliveryId.From("old"), "confirmed", """{"other":2}""", Sha, payloadSchema: "order.v1", expectedGeneration: null).StoreRequest()],
            new WaitInputBatchOptions(),
            CancellationToken.None);
        var discard = SignalPayloadAdmission.Decide(lease.Functions, "order.v1", schemaDigest, Encoding.UTF8.GetBytes("""{"other":2}"""), adapter, buffered: true);
        var discarded = await bench.Kernel.ApplyWaitInputsAsync(
            [discard.ToInput(run.Key, SignalDeliveryId.From("old"), "confirmed", Sha, "order.v1", "amy")!],
            new WaitInputBatchOptions(),
            CancellationToken.None);
        string waiting = await bench.TextAsync(RunState, "waits");

        var first = await bench.Kernel.ApplyWaitInputsAsync(
            [adapted.ToInput(run.Key, SignalDeliveryId.From("good"), "confirmed", Sha, "order.v1", "amy")!],
            new WaitInputBatchOptions(),
            CancellationToken.None);
        var snapshot = first[0].Match<WaitSnapshot?>(
            static _ => null, static _ => null, static _ => null, static _ => null, static snapshot => snapshot, static _ => null, static _ => null,
            static _ => null, static _ => null, static _ => null, static _ => null, static _ => null, static _ => null, static _ => null, static _ => null);
        var applied = await bench.Kernel.ApplyWaitInputsAsync(
            [adapted.ToInput(run.Key, SignalDeliveryId.From("good"), "confirmed", Sha, "order.v1", "amy")!.WithProposal(
                new WaitProposal(snapshot!.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":3}"))],
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(adapterOutcome.Match(static _ => "Published", static _ => "Duplicate", static reason => reason, static () => "Conflict", static () => "Forbidden")).IsEqualTo("Published");
        await Assert.That(conflicting.Match(static _ => "Published", static _ => "Duplicate", static reason => reason, static () => "Conflict", static () => "Forbidden")).IsEqualTo("Conflict");
        await Assert.That(Verdict(adapted)).IsEqualTo("Accepted:" + ProgramDigest.Of(adapterBytes).Value);
        await Assert.That(Verdict(refused)).StartsWith("Refused:");
        await Assert.That(refusedInput).IsNull();
        await Assert.That(buffered[0].Code).IsEqualTo(WaitInputCode.Buffered);
        await Assert.That(Verdict(discard)).StartsWith("Discard:");
        await Assert.That(discarded[0].Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(waiting).StartsWith("Waiting/");
        await Assert.That(first[0].Code).IsEqualTo(WaitInputCode.WaitingForDecision);
        await Assert.That(applied[0].Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(await bench.TextAsync("""
            SELECT string_agg(deduplication_id || '=' || consumed || '/' || disposition || '/' || COALESCE(adapter_digest, '-'), ',' ORDER BY deduplication_id)
            FROM bifrost_server.workflow_signal
            """)).IsEqualTo($"good=true/0/{ProgramDigest.Of(adapterBytes).Value},old=true/1/-");
    }

    private const string RunState = """
        SELECT status || '/' || revision || '/' || COALESCE(current_node, '-') || '/' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = $1)
        FROM bifrost_server.workflow_run WHERE scope = $1
        """;

    private const string RouteSchemaDigest = "6a25195c1b8faa3e03c8f0fe8addeb5d5ea79d24d13e105cd6707148d20b91ed";

    private const string OrderSchemaDigest = "daf8dbe9cdc4b0b690b3f1d166b1c759f612ab321cadff88f14042553a78f114";

    private static Guid U(int n) => new($"00000000-0000-0000-0000-{n:D12}");

    private static byte[] Program(string name) => PortableDeclarationFixtures.Load().Single(fixture => fixture.Name == name).Canonical;

    private static ImmutableArray<string> UnprovedOf(byte[] program) => ProgramRegistry.UnprovedActions(ProgramRegistry.CompileProgram(program)!, null);

    private static async Task<ProgramDigest> PublishAsync(ProgramRegistry registry, string fixture)
    {
        var outcome = await registry.PublishAsync(Publisher, Program(fixture), null, CancellationToken.None);
        return Kind(outcome) == "Published"
            ? Stored(outcome).Digest
            : throw new InvalidOperationException($"The fixture '{fixture}' was not published: {Kind(outcome)}.");
    }

    private static ProgramActivation Activation(ProgramDigest digest, string activationId, ProgramDigest? expected) =>
        new(Orders, digest, activationId, expected, ["child", "parent"]);

    private static string Kind(ProgramPublishOutcome outcome) => outcome.Match(
        static _ => "Published", static _ => "Duplicate", static _ => "Invalid", static _ => "OverByteLimit", static _ => "OverRateLimit", static () => "Forbidden");

    private static ProgramPublishOutcome.Stored Stored(ProgramPublishOutcome outcome) => outcome.Match(
        static stored => stored, static stored => stored, static reason => throw new InvalidOperationException(reason),
        static _ => throw new InvalidOperationException("over bytes"), static _ => throw new InvalidOperationException("over rate"),
        static () => throw new InvalidOperationException("forbidden"));

    private static string Kind(ProgramActivationOutcome outcome) => outcome.Match(
        static _ => "Activated", static _ => "Duplicate", static _ => "Conflict", static () => "NotFound", static () => "Retired", static _ => "NameOwned", static () => "Forbidden");

    private static string? StartDigest(ProgramStartResolution resolution) =>
        resolution.Match<string?>(static (program, _) => program.GraphDigest, static () => null, static () => null);

    private static string StartKind(ProgramStartResolution resolution) => resolution.Match(static (_, _) => "Ready", static () => "NoProgram", static () => "Retired");

    private static string Verdict(SignalPayloadVerdict verdict) => verdict.Match(
        static (_, adapter) => "Accepted:" + (adapter?.Value ?? "-"), static fault => "Refused:" + fault, static fault => "Discard:" + fault);

    /// <summary>An adapter from <c>route.v1</c> to <c>order.v1</c> of the fixtures, in canonical bytes.</summary>
    private static byte[] AdapterDocument(string? customer = null)
    {
        string customerExpression = customer is null
            ? "{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"customer\"]}"
            : "{\"kind\":\"literal\",\"value\":{\"type\":\"string\",\"value\":" + JsonSerializer.Serialize(customer) + "}}";
        string text = "{\"source\":{\"id\":\"route.v1\",\"digest\":" + JsonSerializer.Serialize(RouteSchemaDigest)
            + "},\"target\":{\"id\":\"order.v1\",\"digest\":" + JsonSerializer.Serialize(OrderSchemaDigest)
            + "},\"expression\":{\"kind\":\"object\",\"members\":{\"total\":{\"kind\":\"literal\",\"value\":{\"type\":\"decimal\",\"value\":\"0\"}},"
            + "\"count\":{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":0}},\"tenant\":{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"tenant\"]},"
            + "\"customer\":" + customerExpression + "}}}";
        return CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(text), out byte[] canonical, out _)
            ? canonical
            : throw new InvalidOperationException("The adapter document is not valid JSON.");
    }

    private static (WorkflowActivationCatalog Catalog, DurableDispatchRoutes Routes) Known()
    {
        var service = Service.Create("known-svc");
        var pool = service.Pool("workers");
        var schema = new Schema<JsonElement>("known.state.v1");
        var job = service.Job("compute", 1, schema, schema).In(pool).Handler("known.compute");
        service.Workflow("pipeline", 1, schema)
            .Dispatch("step-1", job, d => d.Request("known.req", PassThrough).Deadline("known.deadline", NoDeadline).OnSuccess("known.reduce", TakeResult, "done"))
            .End("done");
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var bindings = new KnownBindings(compiled.Coordinator);
        var worker = compiled.Worker.Jobs.Single();
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, Hash("w"), Hash("h"), Hash("i"), Hash("known.state.v1"))],
            JsonSerializer.SerializeToElement(new { }));
        return (new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings)), new DurableDispatchRoutes([], []));
    }

    private static JsonElement PassThrough(JsonElement state) => state;

    private static DateTimeOffset NoDeadline(JsonElement state) => DateTimeOffset.UnixEpoch;

    private static JsonElement TakeResult(JsonElement state, JsonElement result) => result;

    private static string Hash(string text) => Utf8Sha256.HexLower(text);

    /// <summary>The ids of one started run.</summary>
    private sealed record RunIds(RunKey Key, StepLeaseClaim Claim, int N);

    /// <summary>The bindings of the known service. The sweeper of an unknown run must call none of them.</summary>
    private sealed class KnownBindings(CoordinatorManifest coordinator) : IActivatedContinuationBindings
    {
        public string ArtifactDigest { get; } = Hash("known-coordinator");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(b => new ActivationComponent(b.Id, Hash(b.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(s => new ActivationComponent(s, Hash(s)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            throw new InvalidOperationException($"The binding '{binding.Id}' ran for a run of an unknown program.");
    }

    /// <summary>A kernel over one data source, with the settings of the server host: an empty service schema.</summary>
    private sealed class ProbeKernel(NpgsqlDataSource dataSource) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => "p1";

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(1);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";
    }

    /// <summary>A private database with the stores and the fixture.</summary>
    /// <summary>A clock whose timestamp never advances, so a start view never goes stale by time.</summary>
    private sealed class FrozenClock : TimeProvider
    {
        public override long GetTimestamp() => 1;
    }

    private sealed class Bench : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string name;
        private readonly NpgsqlDataSource observer;
        private int nextRun = 1000;

        private Bench(string adminConnectionString, string connectionString, string name)
        {
            this.adminConnectionString = adminConnectionString;
            this.ConnectionString = connectionString;
            this.name = name;
            this.observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            this.Kernel = new ProbeKernel(this.observer);
        }

        public string ConnectionString { get; }

        public ProbeKernel Kernel { get; }

        public static async Task<Bench> CreateAsync()
        {
            string? baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
            if (string.IsNullOrEmpty(baseConnection))
            {
                throw new InvalidOperationException(
                    "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A registry case that does not run is a failure.");
            }

            string name = $"bifrost_reg_{Guid.NewGuid():N}";
            string admin = new NpgsqlConnectionStringBuilder(baseConnection) { Database = "postgres" }.ConnectionString;
            await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(admin))
            {
                var connection = connectionScope.Connection;
                await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), connection);
                await create.ExecuteNonQueryAsync();
            }

            var bench = new Bench(admin, new NpgsqlConnectionStringBuilder(baseConnection) { Database = name }.ConnectionString, name);
            try
            {
                await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(bench.observer))
                {
                    await ProcessConnectionAsync(connectionScope);
                }

                await bench.ExecuteAsync(Fixture);
                return bench;
            }
            catch
            {
                await bench.DisposeAsync();
                throw;
            }

            static async ValueTask ProcessConnectionAsync(WorkflowConnectionScope connectionScope)
            {
                var connection = connectionScope.Connection;
                await using (var transaction = await connection.BeginTransactionAsync())
                {
                    await new PostgresAllocator().InitializeAsync(transaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(transaction);
                }

                foreach (string store in (string[])["effects", "workflow"])
                {
                    await using var transaction = await connection.BeginTransactionAsync();
                    await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), transaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(transaction);
                }
            }
        }

        public ProgramRegistry Registry(AuthorizeProgramOperation? policy, ProgramPublicationLimits? limits = null) => new(this.observer, policy, limits);

        public async Task ExecuteAsync(string sql, params object[] arguments)
        {
            await using var command = this.observer.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            await command.ExecuteNonQueryAsync();
        }

        public async Task<string> TextAsync(string sql, params object[] arguments)
        {
            await using var command = this.observer.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            return await command.ExecuteScalarAsync() as string ?? string.Empty;
        }

        public async Task<RunIds> StartAsync(string scope)
        {
            int n = Interlocked.Add(ref this.nextRun, 100);
            string started = await this.TextAsync("SELECT kt.start($1, $2)", scope, n);
            if (started != "2:true")
            {
                throw new InvalidOperationException($"The run '{scope}' did not start with a lease: {started}.");
            }

            return new RunIds(RunKey.From("t", "flow", 1, scope), new StepLeaseClaim(WorkId.From(U(n + 2)), LeaseId.From(U(n + 3))), n);
        }

        public WaitRegistration Registration(RunIds run, WaitTarget wait, string node) => new()
        {
            Run = run.Key,
            Generation = RunGeneration.From(1),
            Revision = RunRevision.From(1),
            Claim = run.Claim,
            Wait = wait,
            Node = node,
            StateJson = "{\"s\":2}",
        };

        public async ValueTask DisposeAsync()
        {
            await this.observer.DisposeAsync();
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var connection = connectionScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", connection);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
