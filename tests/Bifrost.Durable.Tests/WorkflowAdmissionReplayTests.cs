using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging.Abstractions;
using Wolverine.Runtime;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AdmissionReplayPoliciesUseOneConnectionAndLeaveTheCallerInControl()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."))
        {
            MaxPoolSize = 1,
            Timeout = 5,
        };
        await using var pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        var transactions = new WorkflowTransactions(pool, fixture.Documents, services,
            NullLogger<WorkflowTransactions>.Instance);
        var catalog = services.GetRequiredService<WorkflowActivationCatalog>();
        var coordinator = new DurableCoordinator(transactions, services.GetRequiredService<PostgresAllocator>(),
            catalog, services.GetRequiredService<DurableDispatchRoutes>());
        var principal = new RemoteJobPrincipal { TenantId = Guid.NewGuid().ToString("N"), ActorId = "author" };
        var policy = new TransactionPolicy();
        var producer = new DurableWorkflowClient(coordinator, policy, principal, JsonSerializerOptions.Web);
        var access = new WorkflowRunAccess(fixture.Documents, transactions, catalog, principal, async (_, _, _, token) =>
        {
            await using var cmd = pool.CreateCommand("select true");
            return await cmd.ExecuteScalarAsync(token) is true;
        });
        var client = new DurableWorkflowRuns(producer, access, coordinator, JsonSerializerOptions.Web);
        var handle = RunHandle(service);
        var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 42, "key");
        var replay = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 42, "key");
        await Assert.That(replay.Receipt).IsEqualTo(first.Receipt);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(pool);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        var staged = (StagedWorkflowStart<int>.Accepted)await producer.StageStartAsync(handle, 42, "key", transaction);
        await Assert.That(staged.Receipt).IsEqualTo(first.Receipt);
        await Assert.That(policy.Seen).IsSameReferenceAs(transaction);
        await transaction.RollbackAsync();
    }

    [Test]
    public async Task AdmissionReplayWithChangedGrantScopeReturnsConflictWithoutCreatingRun()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        string tenant = Guid.NewGuid().ToString("N");
        string? configuredScope = null;
        var policy = new MutableScopePolicy(() => configuredScope);
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" };
        var producer = new DurableWorkflowClient(fixture.Coordinator, policy, principal, JsonSerializerOptions.Web);
        var access = new WorkflowRunAccess(
            fixture.Documents,
            scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
            scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>(),
            principal,
            static (_, _, _, _) => ValueTask.FromResult(true));
        var typed = new DurableWorkflowRuns(producer, access, fixture.Coordinator, JsonSerializerOptions.Web);
        var handle = RunHandle(service);

        var first = (WorkflowStartResult<int>.Accepted)await typed.StartAsync(handle, 42, "same-delivery");
        configuredScope = "same-delivery";
        var typedConflict = (WorkflowStartResult<int>.Rejected)await typed.StartAsync(handle, 42, "same-delivery");
        await Assert.That(typedConflict.Reason).IsEqualTo(JobStartFailure.Conflict);
        var receiptConflict = (WorkflowStartResult.Rejected)await producer.StartWorkflowAsync(handle, 42, "same-delivery");
        await Assert.That(receiptConflict.Reason).IsEqualTo(JobStartFailure.Conflict);
        var alternateIdentity = new WorkflowRunIdentity(
            tenant,
            "same-delivery",
            1,
            new(handle.Workflow, handle.Version),
            first.Receipt.GraphDigest)
        {
            ActivationId = first.Receipt.ActivationId,
        };
        await Assert.That(await fixture.ReadRunAsync(alternateIdentity)).IsNull();
    }

    private sealed class MutableScopePolicy(Func<string?> currentScope) : IDurableWorkflowStartPolicy
    {
        public async ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken)
        {
            var grant = await new ProducerPolicy().AuthorizeAsync(
                principal,
                service,
                workflow,
                stateSchema,
                initialState,
                deliveryKey,
                cancellationToken);
            return grant with { Scope = currentScope() };
        }
    }

    [Test]
    public async Task ReadDeliveryRecoversOriginalInitialStateAcrossDeliveryInlineAndSeedStorage()
    {
        var service = Compile();
        var handle = RunHandle(service);
        await using var fixture = await Fixture.StartAsync(service: service);
        var tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "actor-1" };
        var client = new DurableWorkflowClient(fixture.Coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web);

        await Assert.That(await client.ReadDeliveryAsync(handle, "missing-key")).IsNull();

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync();
        var (stagedResult, commit) = await client.StartWorkflowAsync(handle, 42, "staged-replay", tx);
        await FencedCommit.CommitOnceAsync(tx);
        await commit.AfterCommitAsync();

        var accepted = (WorkflowStartResult.Accepted)stagedResult;

        var recovered = await client.ReadDeliveryAsync(handle, "staged-replay");
        await Assert.That(recovered).IsNotNull();
        await Assert.That(recovered!.Receipt).IsEqualTo(accepted.Receipt);
        await Assert.That(recovered.InitialState).IsEqualTo(42);

        await using (var replayTx = await connection.BeginTransactionAsync())
        {
            var inTx = await client.ReadDeliveryAsync(handle, "staged-replay", replayTx);
            await Assert.That(inTx).IsNotNull();
            await Assert.That(inTx!.InitialState).IsEqualTo(42);
            var (replaySame, _) = await client.StartWorkflowAsync(handle, inTx.InitialState, "staged-replay", replayTx);
            await Assert.That(((WorkflowStartResult.Accepted)replaySame).Replayed).IsTrue();
            var (replayChanged, _) = await client.StartWorkflowAsync(handle, 99, "staged-replay", replayTx);
            await Assert.That(((WorkflowStartResult.Rejected)replayChanged).Reason).IsEqualTo(JobStartFailure.Conflict);
            await FencedCommit.CommitOnceAsync(replayTx);
        }

        var otherTenantClient = new DurableWorkflowClient(fixture.Coordinator, new ProducerPolicy(),
            new RemoteJobPrincipal { TenantId = "other-tenant", ActorId = "actor-2" }, JsonSerializerOptions.Web);
        await Assert.That(await otherTenantClient.ReadDeliveryAsync(handle, "staged-replay")).IsNull();
    }

    private sealed class TransactionPolicy : ITransactionalWorkflowStartPolicy
    {
        internal NpgsqlTransaction? Seen { get; private set; }

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service,
            VersionedKey workflow, string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken) =>
            new ProducerPolicy().AuthorizeAsync(principal, service, workflow, stateSchema, initialState, deliveryKey, cancellationToken);

        public async ValueTask<DurableWorkflowStartGrant> AuthorizeInTransactionAsync(NpgsqlTransaction transaction,
            RemoteJobPrincipal principal, string service, VersionedKey workflow, string stateSchema, JsonElement initialState,
            string deliveryKey, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand("select true", transaction.Connection, transaction);
            this.Seen = transaction;
            return await command.ExecuteScalarAsync(cancellationToken) is true
                ? await this.AuthorizeAsync(principal, service, workflow, stateSchema, initialState, deliveryKey, cancellationToken)
                : new DurableWorkflowStartGrant(JobStartAccess.Forbidden);
        }
    }
}
