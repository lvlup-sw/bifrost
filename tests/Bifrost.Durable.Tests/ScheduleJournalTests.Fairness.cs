using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    // The common allocator already has the exact receipt when this delivery transaction starts.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedKeyedSchedulesShareCapacityAndRecoverTheOriginalReceipt()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var epoch = await gate.InitializeAsync($"keyed-schedule-{Guid.NewGuid():N}");
        var protectedSession = new RecoveryRuntimeSession(gate, epoch);
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator, recovery: protectedSession);
        await journal.InitializeAsync();

        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "reject", "retry", "other");
        var rejected = await fixture.StartAsync(journal, "reject", rejectOnFull: true);
        var blocker = await fixture.BlockAsync(source, allocator);
        var refused = await fixture.Bindings.DeliverAsync(journal, rejected, now, Lease);
        await Assert.That(refused?.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await journal.ReadOccurrenceAsync(rejected.Occurrence.Scope, rejected.Occurrence.Id))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Rejected);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(0L);

        var original = await fixture.StartAsync(journal, "retry");
        var deferred = await fixture.Bindings.DeliverAsync(journal, original, now, Lease);
        await Assert.That(deferred?.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(1L);

        var other = await fixture.StartAsync(journal, "other");
        var independent = await fixture.Bindings.DeliverAsync(journal, other, now, Lease);
        await Assert.That(independent?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(1L);

        var restarted = new PostgresWorkflowScheduleJournal(source, allocator, recovery: protectedSession);
        var retry = (await restarted.ClaimCompatibleAsync(fixture.ServiceKey, [fixture.Route.GraphDigest], now + Lease, Lease))!;
        await Assert.That(retry.Occurrence.Id).IsEqualTo(original.Occurrence.Id);
        await Assert.That(retry.Occurrence.AdmissionDeadline).IsEqualTo(original.Occurrence.AdmissionDeadline);
        await Assert.That(retry.Token).IsNotEqualTo(original.Token);
        await Assert.That(await fixture.Bindings.DeliverAsync(journal, original, now + Lease, Lease)).IsNull();

        var expected = await fixture.CommitOriginalReceiptAsync(source, allocator, retry, blocker);
        var replay = await fixture.Bindings.DeliverAsync(restarted, retry, now + Lease, Lease);
        await Assert.That(replay?.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(replay?.Receipt).IsEqualTo(expected);
        var occurrence = (await restarted.ReadOccurrenceAsync(retry.Occurrence.Scope, retry.Occurrence.Id))!;
        await Assert.That(occurrence.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        await Assert.That(occurrence.WorkId).IsEqualTo(expected.WorkId);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(0L);
        await Assert.That(await fixture.Bindings.DeliverAsync(restarted, retry, now + Lease, Lease)).IsNull();
    }

    // A replacement fences a live old-generation claim and removes its pending reservation.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ExpiryAndGenerationReplacementReleaseOnlyTheOriginalKeyedScheduleReservations(bool protectedDelivery)
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var epoch = await gate.InitializeAsync($"keyed-schedule-expiry-{Guid.NewGuid():N}");
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator, recovery: protectedDelivery ? new(gate, epoch) : null);
        await journal.InitializeAsync();

        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "expire", "replace");
        await fixture.BlockAsync(source, allocator);
        var expiring = await fixture.StartAsync(journal, "expire");
        await Assert.That((await fixture.Bindings.DeliverAsync(journal, expiring, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Full);

        var competing = await fixture.StartAsync(journal, "replace");
        await Assert.That((await fixture.Bindings.DeliverAsync(journal, competing, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(1L);
        await Assert.That(await ReadScalarAsync(source, """
            SELECT fairness_key FROM bifrost_allocation.intent WHERE operation_key = $1
            """, competing.Occurrence.Id)).IsEqualTo("schedule/α");

        var next = (await journal.ClaimCompatibleAsync(fixture.ServiceKey, [fixture.Route.GraphDigest], now + Lease, Lease))!;
        await Assert.That(next.Occurrence.Id).IsEqualTo(expiring.Occurrence.Id);
        await Assert.That((await fixture.Bindings.DeliverAsync(journal, next, now + Lease, Lease))?.Status).IsEqualTo(AdmissionStatus.Full);
        var deadline = expiring.Occurrence.AdmissionDeadline;
        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, deadline, Lease)).IsNull();
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(0L);
        await Assert.That((await journal.ReadOccurrenceAsync(expiring.Occurrence.Scope, expiring.Occurrence.Id))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.NeedsReview);

        var nextFixture = KeyedScheduleFixture.Create(now, "replace");
        await nextFixture.BlockAsync(source, allocator);
        var old = await nextFixture.StartAsync(journal, "replace");
        await Assert.That((await nextFixture.Bindings.DeliverAsync(journal, old, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Full);
        var oldRetry = (await journal.ClaimAsync(nextFixture.ServiceKey, now + Lease, Lease))!;
        var originalSpec = nextFixture.Spec("replace");
        var replacement = originalSpec with { Definition = originalSpec.Definition with { Generation = 2 } };
        await Assert.That(await journal.RegisterAsync(replacement)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await nextFixture.PendingAsync(source)).IsEqualTo(0L);
        await Assert.That(await nextFixture.Bindings.DeliverAsync(journal, oldRetry, now + Lease, Lease)).IsNull();
        await Assert.That((await journal.ReadOccurrenceAsync(old.Occurrence.Scope, old.Occurrence.Id))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Superseded);
    }

    private sealed record KeyedScheduleFixture(CompiledService Compiled, DurableJobRoute Route, PostgresScheduleBindings Bindings,
        string Tenant, DateTimeOffset Now)
    {
        public string ServiceKey => this.Compiled.Dispatcher.Header.ServiceKey;

        public static KeyedScheduleFixture Create(DateTimeOffset now, params string[] names) =>
            CreateNamed($"keyed-{Guid.NewGuid():N}", now, names);

        public static KeyedScheduleFixture CreateNamed(string service, DateTimeOffset now, params string[] names)
        {
            var definition = Service.Create(service);
            var schema = new Schema<string>("scheduled-text");
            var pool = definition.Pool("keyed").FairnessKey("schedule.group", schema, ReadKey);
            var job = definition.Job("deliver", 1, schema, schema).In(pool).Handler("schedule.deliver");
            foreach (var name in names)
            {
                definition.Schedule(name, 1, job, CadenceDefinition.Once(now)).Input("schedule.input", Project);
            }

            var compiled = ServiceCompiler.Compile(definition.Build()).Service
                ?? throw new InvalidOperationException("The keyed schedule fixture must compile.");
            var route = new DurableJobRoute(compiled.Digest, job.Key, $"pool-{Guid.NewGuid():N}", new() { Pool = 4, PerTenant = 3, FairnessKey = new() { Pending = 1, Concurrency = 1 } });
            var codec = ScheduleFairnessJson.Default.String;
            var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
                [ScheduleProjection.Create("schedule.input", schema, codec, Project)], [route],
                [DurableFairnessBinding.Create(compiled.Digest, pool.Key, "schedule.group", schema, codec, ReadKey)]);
            return new(compiled, route, bindings, $"tenant-{Guid.NewGuid():N}", now);
        }

        public WorkflowSchedule Spec(string name) => new(new(this.ServiceKey, this.Tenant, name),
            this.Compiled.Dispatcher.Schedules.Single(schedule => schedule.Key == name), this.Route.GraphDigest,
            this.Now.AddMinutes(-1), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));

        public async Task<ScheduleDeliveryClaim> StartAsync(PostgresWorkflowScheduleJournal journal, string name, bool rejectOnFull = false)
        {
            var spec = this.Spec(name) with { RejectOnFull = rejectOnFull };
            await Assert.That(await journal.RegisterAsync(spec)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            var wake = (await journal.ReadDueAsync(this.ServiceKey, this.Now, 1)).Single();
            await Assert.That(await journal.ReconcileAsync(wake, this.Now)).IsEqualTo(1);
            var claim = await journal.ClaimCompatibleAsync(this.ServiceKey, [this.Route.GraphDigest], this.Now, Lease);
            await Assert.That((claim ?? throw new InvalidOperationException("Expected non-null value.")).Occurrence.Scope.Key).IsEqualTo(name);
            return claim;
        }

        public async Task<AllocationReceipt> BlockAsync(NpgsqlDataSource source, PostgresAllocator allocator)
        {
            var request = new AllocationRequest(this.Tenant, "workflow-scope", 1, Guid.NewGuid(), this.Route.Pool,
                "workflow-op", "{}", this.Now.AddMinutes(5)) { FairnessKey = ReadKey("retry") };
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            await allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            await Assert.That(await allocator.RecordIntentAsync(tx, request)).IsEqualTo(IntentStatus.Recorded);
            var admitted = await allocator.AdmitAsync(tx, request, this.Route.Limits);
            await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
            await FencedCommit.CommitOnceAsync(tx);
            return admitted.Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        }

        public async Task<AllocationReceipt> CommitOriginalReceiptAsync(NpgsqlDataSource source, PostgresAllocator allocator,
            ScheduleDeliveryClaim claim, AllocationReceipt blocker)
        {
            var occurrence = claim.Occurrence;
            var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(occurrence.Scope);
            var invocation = new Guid(Convert.FromHexString(occurrence.Id.AsSpan(0, 32)));
            string payload = JsonSerializer.Serialize(Project(occurrence.Projection), ScheduleFairnessJson.Default.String);
            var request = new AllocationRequest(scope.Tenant, scope.Scope, occurrence.Generation, invocation, this.Route.Pool,
                occurrence.Id, payload, occurrence.AdmissionDeadline) { FairnessKey = ReadKey(Project(occurrence.Projection)) };
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            var settled = await allocator.DecideAsync(tx, this.Tenant, blocker.WorkId,
                new(Guid.NewGuid(), 0, "operator", "free capacity", new(AllocationOutcomeKind.Cancelled, Reason: "free capacity")));
            await Assert.That(settled.Status).IsEqualTo(OutcomeStatus.Applied);
            await Assert.That(await allocator.RecordIntentAsync(tx, request)).IsEqualTo(IntentStatus.Duplicate);
            var receipt = await allocator.AdmitAsync(tx, request, this.Route.Limits);
            await Assert.That(receipt.Status).IsEqualTo(AdmissionStatus.Accepted);
            await FencedCommit.CommitOnceAsync(tx);
            return receipt.Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        }

        public async Task<long> PendingAsync(NpgsqlDataSource source) => (long)((await ReadScalarAsync(source,
            "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", this.Route.Pool)) ?? throw new InvalidOperationException("Expected non-null value."));

        private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

        private static string ReadKey(string name) => name == "other" ? "schedule/β" : "schedule/α";
    }
}

[JsonSerializable(typeof(string))]
internal sealed partial class ScheduleFairnessJson : JsonSerializerContext;
