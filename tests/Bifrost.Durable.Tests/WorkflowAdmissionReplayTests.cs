using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Microsoft.Extensions.Logging.Abstractions;
using Wolverine.Runtime;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Marten;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("approval")]
    [Arguments("sleep")]
    [Arguments("signal")]
    [Arguments("child")]
    [Arguments("dispatch")]
    public async Task AdmissionReplayKeepsTheOriginalReceiptAfterProgress(string entry)
    {
        var service = entry switch
        {
            "approval" => Compile(approvalFirst: true),
            "sleep" => CompileDurableSleepAndSignalWorkflow(false),
            "signal" => CompileDurableSleepAndSignalWorkflow(true),
            "child" => CompileChildWorkflow(),
            _ => Compile(terminalFirst: true),
        };
        await using var fixture = await Fixture.StartAsync(service: service,
            customBindings: entry is "sleep" or "signal" ? InvokeSleepAndSignalBindings : null);
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var handle = RunHandle(service);
        var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 2, "delivery");
        var r = first.Receipt;
        var run = new WorkflowRunIdentity(r.Tenant, r.Scope, r.Generation, new(r.Workflow, r.Version), r.GraphDigest) { ActivationId = r.ActivationId };
        var open = (await fixture.ReadRunAsync(run))!;
        if (entry == "approval")
        {
            await Assert.That(r.FirstInvocation).IsNull();
            await fixture.Coordinator.DecideApprovalAsync(run, open.CursorId!.Value,
                new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" }));
        }
        else if (entry == "sleep")
        {
            await Assert.That(r.FirstInvocation).IsNull();
            var ticket = (await ReadSleepAsync(fixture, open.CursorId!.Value))!;
            await StoreDocumentAsync(fixture, ticket with { WakeAt = ticket.OpenedAt - TimeSpan.FromMinutes(1) });
            await fixture.Coordinator.CompleteSleepAsync(new DurableSleepWake(run, open.CursorId.Value, ticket.WakeToken));
        }
        else
        {
            var intent = (await fixture.ReadVisitAsync(r.FirstInvocation!.Value))!.Visit.Intent;
            await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, intent, true, 7));
            if (entry == "child")
            {
                await fixture.Coordinator.ResumeChildAsync(new DurableChildOutcomeMessage(run, open.CursorId!.Value));
            }
            else if (entry == "signal")
            {
                await fixture.Coordinator.DeliverSignalAsync(run,
                    new WorkflowSignal { Name = "payment.captured", DeliveryKey = "event", PayloadSchema = Schema }, Json(25));
            }
        }

        var progressed = (await fixture.ReadRunAsync(run))!;
        if (entry != "dispatch")
        {
            await Assert.That(progressed.CurrentInvocation).IsNotNull();
            var next = (await fixture.ReadVisitAsync(progressed.CurrentInvocation!.Value))!.Visit.Intent;
            await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, next, true, 9));
        }

        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        var replay = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 2, "delivery");
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(replay.Receipt).IsEqualTo(first.Receipt);
        await Assert.That(replay.Run.Id).IsEqualTo(first.Run.Id);
    }

    [Test]
    public async Task AdmissionReplayReauthorizesTheWinnerOutsideTheDeliveryLock()
    {
        var service = Compile();
        var handle = RunHandle(service);
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var left = fixture.OpenEffectScope();
        await using var right = fixture.OpenEffectScope();
        var tenant = Guid.NewGuid().ToString("N");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int checks = 0;
        var loser = RunClient(left.ServiceProvider, tenant, async (_, _, _, token) =>
        {
            if (Interlocked.Increment(ref checks) != 1)
            {
                return false;
            }

            observed.SetResult();
            await release.Task.WaitAsync(token);
            return true;
        });
        var pending = loser.StartAsync(handle, 1, "race", timeout.Token).AsTask();
        await observed.Task.WaitAsync(timeout.Token);
        var winner = RunClient(right.ServiceProvider, tenant);
        var admitted = (WorkflowStartResult<int>.Accepted)await winner.StartAsync(handle, 1, "race", timeout.Token);
        release.SetResult();
        await Assert.That(admitted.Replayed).IsFalse();
        var denied = (WorkflowStartResult<int>.Rejected)await pending;
        await Assert.That(denied.Reason).IsEqualTo(JobStartFailure.NotFound);
        await Assert.That(checks).IsEqualTo(2);
        var conflict = (WorkflowStartResult<int>.Rejected)await winner.StartAsync(handle, 2, "race", timeout.Token);
        await Assert.That(conflict.Reason).IsEqualTo(JobStartFailure.Conflict);
        await using var query = fixture.Documents.QuerySession();
        await Assert.That(await query.Query<WorkflowDeliveryDocument>().CountAsync()).IsEqualTo(1);
        await Assert.That(await query.Query<WorkflowRunDocument>().CountAsync()).IsEqualTo(1);
        await Assert.That(await query.Query<WorkflowVisitDocument>().CountAsync()).IsEqualTo(1);
    }

    [Test]
    public async Task AdmissionReplayRefusesMissingOrUnknownEvidenceWithoutReplacingTheRun()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var handle = RunHandle(service);
        var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "key");
        await using var query = fixture.Documents.QuerySession();
        var saved = await query.Query<WorkflowDeliveryDocument>().SingleAsync();
        await Assert.That(saved.AdmissionReceipt).IsEqualTo(first.Receipt);
        foreach (var invalid in new[]
        {
            new WorkflowDeliveryDocument(saved.Id, saved.Run, saved.DeliveryKey, saved.StateSchema, saved.Service),
            saved with { AdmissionVersion = 2 },
            saved with { AdmissionReceipt = first.Receipt with { ActivationId = "wrong" } },
        })
        {
            await StoreDocumentAsync(fixture, invalid);
            var rejected = (WorkflowStartResult<int>.Rejected)await client.StartAsync(handle, 1, "key");
            await Assert.That(rejected.Reason).IsEqualTo(JobStartFailure.Conflict);
            await Assert.That(await fixture.CountIntentsAsync(saved.Run)).IsEqualTo(1L);
        }
    }

    [Test]
    public async Task AdmissionReplayPoliciesUseOneConnectionAndLeaveTheCallerInControl()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!)
        {
            MaxPoolSize = 1,
            Timeout = 5,
        };
        await using var pool = NpgsqlDataSource.Create(settings.ConnectionString);
        var transactions = new WorkflowTransactions(pool, fixture.Documents, services.GetRequiredService<IWolverineRuntime>(),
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
        await using var connection = await pool.OpenConnectionAsync();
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

        await using var connection = await fixture.Database.OpenConnectionAsync();
        await using var tx = await connection.BeginTransactionAsync();
        var (stagedResult, commit) = await client.StartWorkflowAsync(handle, 42, "staged-replay", tx);
        await tx.CommitAsync();
        await commit.AfterCommitAsync();

        var accepted = (WorkflowStartResult.Accepted)stagedResult;
        var run = new WorkflowRunIdentity(accepted.Receipt.Tenant, accepted.Receipt.Scope, accepted.Receipt.Generation,
            new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version), accepted.Receipt.GraphDigest)
        { ActivationId = accepted.Receipt.ActivationId };
        var firstVisit = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, firstVisit, true, 7));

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
            await replayTx.CommitAsync();
        }

        var deliveryId = DurableStandaloneJobStore.DeliveryId(tenant, "workflow",
            new Bifrost.Contracts.JobKeyV1(handle.Service, handle.Workflow, handle.Version), "staged-replay");
        WorkflowDeliveryDocument deliveryDoc;
        await using (var query = fixture.Documents.QuerySession())
        {
            deliveryDoc = (await query.LoadAsync<WorkflowDeliveryDocument>(deliveryId))!;
        }

        await StoreDocumentAsync(fixture, deliveryDoc with { InitialState = null });
        var runDoc = (await fixture.ReadRunAsync(run))!;
        await StoreDocumentAsync(fixture, runDoc with { InitialState = "42" });

        var fromRunInline = await client.ReadDeliveryAsync(handle, "staged-replay");
        await Assert.That(fromRunInline).IsNotNull();
        await Assert.That(fromRunInline!.InitialState).IsEqualTo(42);

        await StoreDocumentAsync(fixture, runDoc with { InitialState = string.Empty });
        await StoreDocumentAsync(fixture, new WorkflowRunSeedDocument(runDoc.Id, run, Json(42)));

        var fromSeparateSeed = await client.ReadDeliveryAsync(handle, "staged-replay");
        await Assert.That(fromSeparateSeed).IsNotNull();
        await Assert.That(fromSeparateSeed!.InitialState).IsEqualTo(42);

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
