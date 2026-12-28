using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed partial class PostgresAllocatorTests
{
    private const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";
    private static readonly AllocationLimits Limits = new() { Pool = 10, PerTenant = 2 };
    private static readonly AllocationOutcome Success = new(AllocationOutcomeKind.Succeeded, "immutable/result");

    private readonly PostgresAllocator allocator = new();

    [Test]
    public async Task PersistedFairnessKeyCannotBeRemovedOrChangedOnReplay()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var keyed = NewRequest() with { FairnessKey = "project/ω" };
        var limits = Limits with { FairnessKey = new() { Pending = 1, Concurrency = 1 } };
        await InTransactionAsync(connection, tx => this.RecordAsync(tx, keyed));
        var accepted = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, keyed, limits));
        await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);

        var changed = keyed with { FairnessKey = "another/key" };
        await Assert.That(await InTransactionAsync(connection, tx => this.allocator.RecordIntentAsync(tx, changed)))
            .IsEqualTo(IntentStatus.Conflict);
        var removed = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, keyed with { FairnessKey = null }, Limits));
        await Assert.That(removed.Status).IsEqualTo(AdmissionStatus.Conflict);
        var exact = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, keyed, limits));
        await Assert.That(exact.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(exact.Receipt).IsEqualTo(accepted.Receipt);

        var unkeyed = NewRequest() with { Tenant = keyed.Tenant, Pool = keyed.Pool, Scope = "other-scope" };
        await InTransactionAsync(connection, tx => this.RecordAsync(tx, unkeyed));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, unkeyed, Limits)));
    }

    [Test]
    public async Task ReceiptAndCallerLinkFollowCallerCommitAndRollback()
    {
        await using var dataSource = await this.StartAsync();
        var request = NewRequest();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var owner = ownerScope.Connection;
        await using var readerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var reader = readerScope.Connection;
        await ExecuteAsync(owner, null, """
            CREATE TABLE IF NOT EXISTS public.bifrost_test_links (invocation_id uuid PRIMARY KEY, work_id uuid NOT NULL)
            """);
        await using (var rolledBackRequest = await owner.BeginTransactionAsync())
        {
            await this.RecordAsync(rolledBackRequest, request);
            await rolledBackRequest.RollbackAsync();
        }

        await using (var committedRequest = await owner.BeginTransactionAsync())
        {
            await this.RecordAsync(committedRequest, request);
            await FencedCommit.CommitOnceAsync(committedRequest);
        }

        var rolledBackReceipt = await StageLinkAsync(commit: false);
        await Assert.That(await LinkAsync()).IsNull();
        var committedReceipt = await StageLinkAsync(commit: true);
        await Assert.That(rolledBackReceipt.WorkId).IsNotEqualTo(committedReceipt.WorkId);
        await Assert.That(await LinkAsync()).IsEqualTo(committedReceipt.WorkId);

        var duplicate = await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, request, Limits));
        await Assert.That(duplicate.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(committedReceipt);

        Task<object?> LinkAsync() => ExecuteAsync(
            reader, null, "SELECT work_id FROM public.bifrost_test_links WHERE invocation_id = $1", request.InvocationId);

        async Task<AllocationReceipt> StageLinkAsync(bool commit)
        {
            await using var transaction = await owner.BeginTransactionAsync();
            var admitted = await this.allocator.AdmitAsync(transaction, request, Limits);
            await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
            var receipt = TestValue.Required(admitted.Receipt);
            await ExecuteAsync(owner, transaction,
                "INSERT INTO public.bifrost_test_links (invocation_id, work_id) VALUES ($1, $2)", request.InvocationId, receipt.WorkId);
            await Assert.That(await LinkAsync()).IsNull();
            if (commit)
            {
                await FencedCommit.CommitOnceAsync(transaction);
            }
            else
            {
                await transaction.RollbackAsync();
            }

            return receipt;
        }
    }

    [Test]
    public async Task ConcurrentAdmissionRecoversOriginalReceiptAndRejectsPayloadOrOperationConflicts()
    {
        await using var dataSource = await this.StartAsync();
        var request = NewRequest();
        await using var firstScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var first = firstScope.Connection;
        await using var secondScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var second = secondScope.Connection;
        await using var auditScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var audit = auditScope.Connection;
        await InTransactionAsync(first, tx => this.RecordAsync(tx, request));
        await using var firstTx = await first.BeginTransactionAsync();
        var accepted = await this.allocator.AdmitAsync(firstTx, request, Limits);
        await using var secondTx = await second.BeginTransactionAsync();
        var competing = this.allocator.AdmitAsync(secondTx, request, Limits);
        await WaitUntilBlockedAsync(audit, second.ProcessID);
        await FencedCommit.CommitOnceAsync(firstTx);

        var duplicate = await competing;
        await FencedCommit.CommitOnceAsync(secondTx);
        await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(duplicate.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(accepted.Receipt);

        var changed = await InTransactionAsync(first, tx => this.allocator.AdmitAsync(tx, request with { Payload = "different" }, Limits));
        await Assert.That(changed.Status).IsEqualTo(AdmissionStatus.Conflict);
        var collision = await InTransactionAsync(first,
            tx => this.allocator.RecordIntentAsync(tx, request with { InvocationId = Guid.NewGuid() }));
        await Assert.That(collision).IsEqualTo(IntentStatus.Conflict);

        var independent = request with { Tenant = Guid.NewGuid().ToString("N") };
        await InTransactionAsync(first, tx => this.RecordAsync(tx, independent));
        var otherTenant = await InTransactionAsync(first, tx => this.allocator.AdmitAsync(tx, independent, Limits));
        await Assert.That(otherTenant.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(TestValue.Required(otherTenant.Receipt).WorkId).IsNotEqualTo(TestValue.Required(accepted.Receipt).WorkId);
    }

    [Test]
    public async Task AdmissionChecksDeadlineAfterPoolLockAndRecoversPreviousReceiptAfterExpiry()
    {
        await using var dataSource = await this.StartAsync();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var owner = ownerScope.Connection;
        await using var workerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var worker = workerScope.Connection;
        await using var auditScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var audit = auditScope.Connection;
        var deadline = await DatabaseNowAsync(audit) + TimeSpan.FromSeconds(3);
        var first = NewRequest() with { Deadline = deadline };
        var second = first with { InvocationId = Guid.NewGuid(), OperationKey = "second" };
        await InTransactionAsync(owner, tx => this.RecordAsync(tx, first));
        var recorded = await InTransactionAsync(owner, tx => this.allocator.RecordIntentAsync(tx, second));
        await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
        var accepted = await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, first, Limits));
        await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);

        await using var heldPool = await owner.BeginTransactionAsync();
        await ExecuteAsync(owner, heldPool, "SELECT pool FROM bifrost_allocation.pool WHERE pool = $1 FOR UPDATE", first.Pool);
        await using var waiting = await worker.BeginTransactionAsync();
        var admission = this.allocator.AdmitAsync(waiting, second, Limits);
        await WaitUntilBlockedAsync(audit, worker.ProcessID);
        await ExecuteAsync(audit, null, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM ($1 - clock_timestamp())), 0))", deadline);
        await FencedCommit.CommitOnceAsync(heldPool);
        await Assert.That((await admission).Status).IsEqualTo(AdmissionStatus.Expired);
        await FencedCommit.CommitOnceAsync(waiting);

        await InTransactionAsync(owner, tx => this.allocator.SetGenerationAsync(tx, first.Tenant, first.Scope, first.Generation + 1));
        var recovered = await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, first, Limits));
        await Assert.That(recovered.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(recovered.Receipt).IsEqualTo(accepted.Receipt);
        var lookup = await InTransactionAsync(owner,
            tx => this.allocator.FindReceiptAsync(tx, first.Tenant, first.Scope, first.Pool, first.OperationKey));
        await Assert.That(lookup).IsEqualTo(accepted.Receipt);
        var concealed = await InTransactionAsync(owner,
            tx => this.allocator.FindReceiptAsync(tx, "other-tenant", first.Scope, first.Pool, first.OperationKey));
        await Assert.That(concealed).IsNull();
    }

    [Test]
    public async Task ExpiredLeaseCannotWriteBeforeOrAfterReplacementAndOutcomeCanRollBack()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var request = NewRequest();
        var work = await this.AdmitAsync(connection, request);
        var expired = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        await ExecuteAsync(connection, null,
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() WHERE tenant = $1 AND work_id = $2",
            request.Tenant, work);
        var frames = new List<int[]>();
        await ObserveLeaseAsync(frames, connection, request, work, (expired ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId);
        var tooLate = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, (expired ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, Success));
        await Assert.That(tooLate.Status).IsEqualTo(OutcomeStatus.Stale);
        await ObserveLeaseAsync(frames, connection, request, work, (expired ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId);
        var active = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        await Assert.That((active ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId).IsNotEqualTo((expired ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId);
        await ObserveLeaseAsync(frames, connection, request, work, expired!.LeaseId);
        var replaced = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, expired.LeaseId, Success));
        await Assert.That(replaced.Status).IsEqualTo(OutcomeStatus.Stale);

        await ObserveLeaseAsync(frames, connection, request, work, expired!.LeaseId);
        await using (var rolledBack = await connection.BeginTransactionAsync())
        {
            var staged = await this.allocator.CompleteAsync(rolledBack, request.Tenant, work, active.LeaseId, Success);
            await Assert.That(staged.Status).IsEqualTo(OutcomeStatus.Applied);
            await rolledBack.RollbackAsync();
        }

        await ObserveLeaseAsync(frames, connection, request, work, expired!.LeaseId);
        var missing = await InTransactionAsync(connection, tx => this.allocator.FindOutcomeAsync(tx, request.Tenant, work, 1));
        await Assert.That(missing).IsNull();
        var committed = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, active.LeaseId, Success));
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        await ObserveLeaseAsync(frames, connection, request, work, expired!.LeaseId);
        var replay = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, active.LeaseId, Success));
        await Assert.That(replay.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(replay.Receipt).IsEqualTo(committed.Receipt);
        await ObserveLeaseAsync(frames, connection, request, work, expired!.LeaseId);
        if (RuntimeObservations.Directory is not null)
        {
            RuntimeObservations.Save("lease", frames);
        }

        var concealed = await InTransactionAsync(connection, tx => this.allocator.FindOutcomeAsync(tx, "other-tenant", work, 1));
        await Assert.That(concealed).IsNull();
    }

    [Test]
    public async Task FullDirectPoolDefersWithoutWaitingForAnotherOwner()
    {
        await using var source = await this.StartAsync();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(source);
        var owner = ownerScope.Connection;
        await using var peerScope = await WorkflowConnectionScope.OpenAsync(source);
        var peer = peerScope.Connection;
        var request = NewRequest();
        var other = request with { InvocationId = Guid.NewGuid(), OperationKey = "blocked" };
        await this.AdmitAsync(owner, request);
        await InTransactionAsync(owner, tx => this.allocator.RecordIntentAsync(tx, other));
        await using var held = await owner.BeginTransactionAsync();
        await ExecuteAsync(owner, held, "SELECT pool FROM bifrost_allocation.pool WHERE pool=$1 FOR UPDATE", request.Pool);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var attempt = await peer.BeginTransactionAsync(timeout.Token);
        var result = await this.allocator.AdmitAsync(attempt, other, new() { Pool = 1, PerTenant = 1 }, timeout.Token);
        await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Full);
    }

    [Test]
    public async Task CapacityIsPerPoolAndTenantAndCancellationReleasesIt()
    {
        await using var dataSource = await this.StartAsync();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var owner = ownerScope.Connection;
        var request = NewRequest();
        var second = request with { InvocationId = Guid.NewGuid(), OperationKey = "second" };
        var third = second with { Tenant = Guid.NewGuid().ToString("N") };
        var work = await this.AdmitAsync(owner, request);
        await InTransactionAsync(owner, tx => this.allocator.RecordIntentAsync(tx, second));
        await InTransactionAsync(owner, tx => this.RecordAsync(tx, third));
        var limits = new AllocationLimits { Pool = 2, PerTenant = 1 };
        await Assert.That((await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, second, limits))).Status)
            .IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, third, limits))).Status)
            .IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, second, new() { Pool = 2, PerTenant = 2 }))).Status)
            .IsEqualTo(AdmissionStatus.Full);

        var decision = new AllocationDecision(Guid.NewGuid(), 0, "operator", "operator request",
            new(AllocationOutcomeKind.Cancelled, Reason: "operator request"));
        var cancellation = await InTransactionAsync(owner, tx => this.allocator.DecideAsync(tx, request.Tenant, work, decision));
        await Assert.That(cancellation.Status).IsEqualTo(OutcomeStatus.Applied);
        var duplicate = await InTransactionAsync(owner, tx => this.allocator.DecideAsync(tx, request.Tenant, work, decision));
        await Assert.That(duplicate.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(cancellation.Receipt);
        var conflict = await InTransactionAsync(owner,
            tx => this.allocator.DecideAsync(tx, request.Tenant, work, decision with { Actor = "other" }));
        await Assert.That(conflict.Status).IsEqualTo(OutcomeStatus.Conflict);
        var stale = await InTransactionAsync(owner,
            tx => this.allocator.DecideAsync(tx, request.Tenant, work, decision with { DecisionId = Guid.NewGuid() }));
        await Assert.That(stale.Status).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That((await InTransactionAsync(owner, tx => this.allocator.AdmitAsync(tx, second, limits))).Status)
            .IsEqualTo(AdmissionStatus.Accepted);
    }

    [Test]
    public async Task CancellationSerializesAgainstExpiredLeaseReplacement()
    {
        await using var dataSource = await this.StartAsync();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var owner = ownerScope.Connection;
        await using var claimantScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var claimant = claimantScope.Connection;
        await using var auditScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var audit = auditScope.Connection;
        var request = NewRequest();
        var work = await this.AdmitAsync(owner, request);
        var old = await InTransactionAsync(owner, tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        await ExecuteAsync(owner, null,
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() WHERE tenant = $1 AND work_id = $2",
            request.Tenant, work);

        await using var cancellation = await owner.BeginTransactionAsync();
        var outcome = await this.allocator.DecideAsync(cancellation, request.Tenant, work,
            new(Guid.NewGuid(), 0, "operator", "stop requested", new(AllocationOutcomeKind.Cancelled, Reason: "stop requested")));
        await using var replacement = await claimant.BeginTransactionAsync();
        var claim = this.allocator.ClaimAsync(replacement, request.Tenant, work, TimeSpan.FromMinutes(1));
        await WaitUntilBlockedAsync(audit, claimant.ProcessID);
        await FencedCommit.CommitOnceAsync(cancellation);

        await Assert.That(await claim).IsNull();
        await FencedCommit.CommitOnceAsync(replacement);
        var oldResult = await InTransactionAsync(owner, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, (old ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, Success));
        await Assert.That(oldResult.Status).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That((outcome.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Cancelled);
    }

    [Test]
    public async Task ADeadlockedCallerCanRollBackAndRetryInScopeOrder()
    {
        await using var dataSource = await this.StartAsync();
        await using var leftScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var left = leftScope.Connection;
        await using var rightScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var right = rightScope.Connection;
        var tenant = NewRequest().Tenant;
        await using var leftTx = await left.BeginTransactionAsync();
        await using var rightTx = await right.BeginTransactionAsync();
        await ExecuteAsync(left, leftTx, "SET LOCAL deadlock_timeout = '100ms'");
        await ExecuteAsync(right, rightTx, "SET LOCAL deadlock_timeout = '100ms'");
        await this.allocator.SetGenerationAsync(leftTx, tenant, "a", 1);
        await this.allocator.SetGenerationAsync(rightTx, tenant, "b", 1);

        var settled = await Task.WhenAll(ResolveAsync(leftTx, "b"), ResolveAsync(rightTx, "a"));

        await Assert.That(settled.Count(static success => success)).IsEqualTo(1);
        await using var retry = await left.BeginTransactionAsync();
        var first = await this.allocator.SetGenerationAsync(retry, tenant, "a", 2);
        var second = await this.allocator.SetGenerationAsync(retry, tenant, "b", 2);
        await FencedCommit.CommitOnceAsync(retry);
        await Assert.That(first && second).IsTrue();

        async Task<bool> ResolveAsync(NpgsqlTransaction owner, string scope)
        {
            try
            {
                await this.allocator.SetGenerationAsync(owner, tenant, scope, 1);
                await FencedCommit.CommitOnceAsync(owner);
                return true;
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.DeadlockDetected)
            {
                await owner.RollbackAsync();
                return false;
            }
        }
    }

    private static AllocationRequest NewRequest() =>
        new(Guid.NewGuid().ToString("N"), "scope", 1, Guid.NewGuid(), Guid.NewGuid().ToString("N"), "operation",
            """{"example":true}""", DateTimeOffset.UtcNow.AddMinutes(5));

    private static async Task<DateTimeOffset> DatabaseNowAsync(NpgsqlConnection connection)
    {
        var value = await ExecuteAsync(connection, null, "SELECT clock_timestamp()");
        return new((DateTime)TestValue.Required(value), TimeSpan.Zero);
    }

    private static async Task WaitUntilBlockedAsync(NpgsqlConnection connection, int processId)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(8)));
        while (await ExecuteAsync(connection, null, "SELECT cardinality(pg_blocking_pids($1)) > 0", processId) is false)
        {
            await Task.Delay(10, timeout.Token);
        }
    }

    private static async Task<T> InTransactionAsync<T>(NpgsqlConnection connection, Func<NpgsqlTransaction, Task<T>> action)
    {
        await using var transaction = await connection.BeginTransactionAsync();
        var result = await action(transaction);
        await FencedCommit.CommitOnceAsync(transaction);
        return result;
    }

    private static async Task<object?> ExecuteAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        foreach (var parameter in parameters)
        {
            PgParamBuilder.For(command.Parameters).Dynamic(parameter);
        }

        return await command.ExecuteScalarAsync();
    }

    private async Task<NpgsqlDataSource> StartAsync(int minimumPoolSize = 0)
    {
        var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(TestDatabases.WithMinimumPoolSize(Environment.GetEnvironmentVariable(DatabaseVariable) ?? throw new InvalidOperationException("Expected non-null value."), minimumPoolSize));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        await this.allocator.InitializeAsync(transaction);
        await FencedCommit.CommitOnceAsync(transaction);
        return dataSource;
    }

    private async Task<IntentStatus> RecordAsync(NpgsqlTransaction transaction, AllocationRequest request)
    {
        await Assert.That(await this.allocator.SetGenerationAsync(transaction, request.Tenant, request.Scope, request.Generation)).IsTrue();
        var result = await this.allocator.RecordIntentAsync(transaction, request);
        await Assert.That(result).IsEqualTo(IntentStatus.Recorded);
        return result;
    }

    private async Task<Guid> AdmitAsync(NpgsqlConnection connection, AllocationRequest request)
    {
        await InTransactionAsync(connection, tx => this.RecordAsync(tx, request));
        var result = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, Limits));
        await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
        return (result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;
    }

    internal sealed class SkipIfNoAllocationDatabaseAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }
}
