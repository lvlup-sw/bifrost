// =============================================================================
// <copyright file="WorkflowCoordinatorTests.ContinuationFusion.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Verifies that co-located workflow execution fuses each step outcome with its continuation and direct-leased
    /// successor, emitting zero <see cref="DurableAdmissionMessage"/> queue envelopes.
    /// </summary>
    [Test]
    public async Task CoLocatedFusedContinuationEmitsZeroOutcomeOrAdmissionQueueMessages()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int executedSteps = 0;

        await using var fixture = await Fixture.StartAsync(
            productionFastPath: true,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref executedSteps);
                return ValueTask.FromResult(input + 5);
            });

        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(10), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);

        await fixture.WaitForAsync("fused two-step completion", async () =>
        {
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        string schemaPrefix = fixture.Documents.Options.DatabaseSchemaName[..^3];
        long outgoingCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}msg.wolverine_outgoing_envelopes"))!;
        long outcomeTableCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(to_regclass('{schemaPrefix}queue.wolverine_queue_bifrost_workflow_outcome'))"))!;
        long admitQueueCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_admit"))!;

        await Assert.That(outgoingCount).IsEqualTo(0L);
        await Assert.That(outcomeTableCount).IsEqualTo(0L);
        await Assert.That(admitQueueCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    public async Task CoLocatedFusedContinuationWithValidateScopesCompletesOrdinaryWork(bool keepDefaultEvidence, bool registerScopedOverride)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int executedSteps = 0;

        await using var fixture = await Fixture.StartAsync(
            productionFastPath: true,
            validateScopes: true,
            exactEvidence: true,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            configureHost: !keepDefaultEvidence
                ? options => options.Services.RemoveAll<IDurableCompensationEvidence>()
                : null,
            configureProducer: registerScopedOverride
                ? services => services.AddScoped<IDurableCompensationEvidence, TrackingScopedCompensationEvidence>()
                : null,
            inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref executedSteps);
                return ValueTask.FromResult(input + 5);
            });

        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(10), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);

        await fixture.WaitForAsync("validated-scopes fused two-step completion", async () =>
        {
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        string schemaPrefix = fixture.Documents.Options.DatabaseSchemaName[..^3];
        var outgoingCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}msg.wolverine_outgoing_envelopes");
        var outcomeTableCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(to_regclass('{schemaPrefix}queue.wolverine_queue_bifrost_workflow_outcome'))");
        var admitQueueCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_admit");

        await Assert.That(outgoingCount).IsEqualTo(0L);
        await Assert.That(outcomeTableCount).IsEqualTo(0L);
        await Assert.That(admitQueueCount).IsEqualTo(0L);
    }

    [Test]
    public async Task ScopedCompensationEvidenceIsolatesAndDisposesParallelScopes()
    {
        var tracker = new ScopeEvidenceTracker();
        var services = new ServiceCollection();
        services.AddSingleton(tracker);
        services.AddScoped<IDurableCompensationEvidence, ParallelTrackingCompensationEvidence>();
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        var evidenceProvider = new ScopedCompensationEvidenceProvider(provider);
        var notice = new OutcomeNotification(
            new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
            Guid.NewGuid(),
            1);

        var t1 = InvokeWithoutTransactionAsync(evidenceProvider, notice, CancellationToken.None).AsTask();
        var t2 = InvokeWithoutTransactionAsync(evidenceProvider, notice, CancellationToken.None).AsTask();
        await tracker.BothEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        tracker.Release.SetResult();
        var results = await Task.WhenAll(t1, t2);

        await Assert.That(results[0].Registered).IsTrue();
        await Assert.That(results[1].Registered).IsTrue();
        await Assert.That(results[0].EffectId).IsNotEqualTo(results[1].EffectId);
        await Assert.That(tracker.CreatedCount).IsEqualTo(2);
        await Assert.That(tracker.DisposedCount).IsEqualTo(2);
    }

    /// <summary>
    /// Invokes <see cref="ScopedCompensationEvidenceProvider.ResolveAndFindAsync"/> without an open PostgreSQL transaction
    /// because the in-memory <see cref="ParallelTrackingCompensationEvidence"/> test double does not dereference the transaction.
    /// </summary>
    private static ValueTask<(bool Registered, string? EffectId)> InvokeWithoutTransactionAsync(
        ScopedCompensationEvidenceProvider evidenceProvider,
        OutcomeNotification notice,
        CancellationToken cancellationToken) =>
        evidenceProvider.ResolveAndFindAsync(null!, notice, cancellationToken);

    private sealed class ScopeEvidenceTracker
    {
        private int created;
        private int entered;
        private int disposed;

        public TaskCompletionSource BothEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int CreatedCount => Volatile.Read(ref this.created);

        public int DisposedCount => Volatile.Read(ref this.disposed);

        public int NextId() => Interlocked.Increment(ref this.created);

        public async Task WaitPairAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref this.entered) == 2)
            {
                this.BothEntered.TrySetResult();
            }

            await this.Release.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        }

        public void RecordDisposed() => Interlocked.Increment(ref this.disposed);
    }

    private sealed class ParallelTrackingCompensationEvidence(ScopeEvidenceTracker tracker) : IDurableCompensationEvidence, IDisposable
    {
        private readonly int id = tracker.NextId();
        private bool disposed;

        public async ValueTask<string?> FindAppliedEffectAsync(
            NpgsqlTransaction transaction,
            OutcomeNotification proof,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            await tracker.WaitPairAsync(cancellationToken);
            return $"effect-{this.id}";
        }

        public void Dispose()
        {
            this.disposed = true;
            tracker.RecordDisposed();
        }
    }

    private sealed class TrackingScopedCompensationEvidence : IDurableCompensationEvidence, IDisposable
    {
        public bool Disposed { get; private set; }

        public ValueTask<string?> FindAppliedEffectAsync(
            NpgsqlTransaction transaction,
            OutcomeNotification proof,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(this.Disposed, this);
            return ValueTask.FromResult<string?>(null);
        }

        public void Dispose() => this.Disposed = true;
    }

    /// <summary>
    /// Gate G1-L. The outcome, successor intent, run and checkpoint must all exist and have
    /// the same PostgreSQL transaction ID after one supervised step.
    /// </summary>
    [Test]
    public async Task UnbatchedFusedStepCommitsInAtMostOneCommitPerStep()
    {
        await using var fixture = await StartFusedHostAsync();
        var run = fixture.NewRun();
        var (first, claim) = await StartFusedStepAsync(fixture, run);
        await SettleFusedStepAsync(fixture, claim);
        var advanced = (await fixture.ReadRunAsync(run))!;
        await Assert.That(advanced.Revision).IsEqualTo(2L);
        await Assert.That(advanced.CurrentInvocation).IsNotNull();
        await Assert.That(advanced.CurrentInvocation).IsNotEqualTo(first.InvocationId);

        var atomic = await fixture.ExecuteEffectFixtureSqlAsync(
            """
            SELECT count(*) = 4 AND count(DISTINCT txid) = 1 FROM (
                SELECT xmin::text AS txid FROM bifrost_allocation.intent
                WHERE tenant = $1 AND work_id = $2 AND outcome_kind = 1
                UNION ALL
                SELECT xmin::text FROM bifrost_server.workflow_run WHERE run_id = $3 AND revision = 2
                UNION ALL
                SELECT xmin::text FROM bifrost_server.workflow_checkpoint WHERE run_id = $3 AND revision = 2
                UNION ALL
                SELECT xmin::text FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $4
            ) AS fused_writes
            """,
            run.Tenant,
            claim.WorkId,
            WorkflowRunDocument.Key(run),
            advanced.CurrentInvocation!.Value);
        await Assert.That(atomic is true).IsTrue();
    }

    /// <summary>
    /// Verifies that <see cref="DurableCompletionBatch"/> coalesces concurrent callers with distinct
    /// <see cref="CancellationToken"/> instances into a single PostgreSQL commit.
    /// </summary>
    [Test]
    public async Task CompletionBatchCoalescesConcurrentCallersWithDistinctCancellationTokens()
    {
        var barrier = new CompletionBarrier(null);
        var service = Compile();
        var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
        await using var fixture = await Fixture.StartAsync(
            service: service,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            pending: new() { Pool = 16, PerTenant = 16 },
            transactionObserver: barrier,
            configureProducer: services =>
            {
                services.AddSingleton(role);
                services.AddSingleton(static _ => new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 8 }));
            });

        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var startedA = await StageEffectIntentAsync(fixture, fixture.NewRun(), deadline);
        var startedB = await StageEffectIntentAsync(fixture, fixture.NewRun(), deadline);
        var receiptA = (await fixture.Dispatcher.DispatchNextAsync(new(startedA.Address), null, default)).Receipt!;
        var receiptB = (await fixture.Dispatcher.DispatchNextAsync(new(startedB.Address), null, default)).Receipt!;
        var leaseA = (await fixture.ClaimAsync(startedA.Run.Tenant, receiptA.WorkId))!;
        var leaseB = (await fixture.ClaimAsync(startedB.Run.Tenant, receiptB.WorkId))!;

        using var ctsA = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        using var ctsB = new CancellationTokenSource(TimeSpan.FromMinutes(1));

        var taskA = fixture.Writer.CompleteAsync(
            startedA.Address,
            receiptA.WorkId,
            leaseA.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(11)),
            ctsA.Token);
        await barrier.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var taskB = fixture.Writer.CompleteAsync(
            startedB.Address,
            receiptB.WorkId,
            leaseB.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(22)),
            ctsB.Token);
        barrier.Continue.TrySetResult();

        var outcomes = await Task.WhenAll(taskA, taskB);
        await Assert.That(outcomes[0].Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(outcomes[1].Status).IsEqualTo(OutcomeStatus.Applied);

        bool sameTransaction = (bool)(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) = 2 AND count(DISTINCT xmin::text) = 1 FROM bifrost_allocation.intent WHERE work_id = ANY($1)",
            new[] { receiptA.WorkId, receiptB.WorkId }))!;
        await Assert.That(sameTransaction).IsTrue();
    }

    /// <summary>
    /// Verifies that <see cref="WorkflowPendingDeadlineSweeper"/> transitions overdue batch-pool pending visits into
    /// reconciliation without relying on per-visit scheduled admission outbox messages.
    /// </summary>
    [Test]
    public async Task PendingDeadlineSweeperSettlesOverdueBatchPendingVisitsIntoReconciliation()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 1, PerTenant = 1 });
        var sweeper = fixture.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .OfType<WorkflowPendingDeadlineSweeper>()
            .Single();
        await sweeper.StopAsync(CancellationToken.None);

        var longDeadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var intent = await StageEffectIntentAsync(fixture, fixture.NewRun(), longDeadline, reservePending: true);

        object? expiredRaw = await fixture.ExecuteEffectFixtureSqlAsync(
            """
            WITH overdue AS MATERIALIZED (
                SELECT clock_timestamp() - interval '1 second' AS deadline
            ),
            updated_pending AS (
                UPDATE bifrost_allocation.workflow_pending
                SET dispatch_deadline = (SELECT deadline FROM overdue)
                WHERE tenant = $1 AND invocation_id = $2
                RETURNING dispatch_deadline
            ),
            updated_intent AS (
                UPDATE bifrost_allocation.intent
                SET deadline = (SELECT deadline FROM overdue)
                WHERE tenant = $1 AND invocation_id = $2
                RETURNING deadline
            )
            SELECT (SELECT dispatch_deadline FROM updated_pending)
            """,
            intent.Run.Tenant,
            intent.InvocationId);
        await Assert.That(expiredRaw).IsNotNull();
        DateTimeOffset expiredDeadline = expiredRaw switch
        {
            DateTimeOffset dto => dto,
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            _ => throw new InvalidOperationException("Unexpected timestamp representation."),
        };
        await using (var session = fixture.Documents.LightweightSession())
        {
            var pendingVisit = (await session.LoadAsync<WorkflowVisitDocument>(intent.InvocationId))!;
            session.Store(pendingVisit with
            {
                Visit = pendingVisit.Visit with
                {
                    Intent = pendingVisit.Visit.Intent with { AdmissionDeadline = expiredDeadline },
                },
                WakeAt = expiredDeadline,
            });
            await session.SaveChangesAsync();
        }

        int settled = await sweeper.SweepOverdueAsync(fixture.Database, fixture.Documents, CancellationToken.None);
        await Assert.That(settled).IsGreaterThanOrEqualTo(1);

        var visit = (await fixture.ReadVisitAsync(intent.InvocationId))!;
        await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
    }

    /// <summary>
    /// A database fault at each write of the supervised hand-off must roll back the entire
    /// step. Retrying the claim advances once. Replaying it cannot issue a third intent.
    /// </summary>
    [Test]
    [Arguments("successor")]
    [Arguments("outcome")]
    [Arguments("run")]
    [Arguments("checkpoint")]
    public async Task FusedOutcomeContinuationKillAtEveryCheckpointLeavesNoLostDuplicatedOrOrphanedStep(string cutWrite)
    {
        string database = await ManagedRecoveryFixture.CreateDatabaseAsync(ManagedRecoveryFixture.Primary);
        try
        {
            await using var fixture = await StartFusedHostAsync(database);
            var run = fixture.NewRun();
            var (first, claim) = await StartFusedStepAsync(fixture, run);
            var (operation, table) = cutWrite switch
            {
                "successor" => ("INSERT", "bifrost_allocation.intent"),
                "outcome" => ("UPDATE OF outcome_kind", "bifrost_allocation.intent"),
                "run" => ("UPDATE OF revision", "bifrost_server.workflow_run"),
                "checkpoint" => ("INSERT", "bifrost_server.workflow_checkpoint"),
                _ => throw new ArgumentOutOfRangeException(nameof(cutWrite)),
            };
            await fixture.ExecuteEffectFixtureSqlAsync($"""
                CREATE FUNCTION public.fail_handoff() RETURNS trigger LANGUAGE plpgsql AS $f$
                BEGIN
                    RAISE EXCEPTION 'injected hand-off failure';
                END
                $f$;
                CREATE TRIGGER fail_handoff AFTER {operation} ON {table}
                FOR EACH ROW EXECUTE FUNCTION public.fail_handoff();
                """);
            var error = await Assert.ThrowsAsync<PostgresException>(() => SettleFusedStepAsync(fixture, claim));
            await Assert.That(error!.MessageText).IsEqualTo("injected hand-off failure");
            await fixture.ExecuteEffectFixtureSqlAsync($"DROP TRIGGER fail_handoff ON {table}; DROP FUNCTION public.fail_handoff()");

            var aborted = (await fixture.ReadRunAsync(run))!;
            await Assert.That(aborted.Revision).IsEqualTo(1L);
            await Assert.That(aborted.CurrentInvocation).IsEqualTo(first.InvocationId);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
            await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, claim.WorkId, 1)).IsNull();

            await SettleFusedStepAsync(fixture, claim);
            var committed = (await fixture.ReadRunAsync(run))!;
            await Assert.That(committed.Revision).IsEqualTo(2L);
            await Assert.That(committed.CurrentInvocation).IsNotNull();
            await Assert.That(committed.CurrentInvocation).IsNotEqualTo(first.InvocationId);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);

            var replay = await SettleFusedStepAsync(fixture, claim);
            await Assert.That(replay).IsEqualTo(EmbeddedWorkflowKernelService.CarriedOutcomeSettlement.NotApplied);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
            await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(2L);
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(database);
        }
    }

    private static Task<Fixture> StartFusedHostAsync(string? database = null) =>
        Fixture.StartAsync(
            connectionString: database,
            supervisedRunner: new SupervisorRunner(),
            supervisedLimits: NewSupervisorLimits(),
            configureProducer: services => services.AddSingleton(new DurableCompletionBatchOptions { MaxBatchSize = 1 }));

    private static async Task<(DispatchIntent Intent, SupervisedClaim Claim)> StartFusedStepAsync(Fixture fixture, WorkflowRunIdentity run)
    {
        var first = (await fixture.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var claim = await ClaimSupervisedAsync(fixture, first);
        await Assert.That(claim.Address).IsEqualTo(first.Address);
        return (first, claim);
    }

    private static Task<EmbeddedWorkflowKernelService.CarriedOutcomeSettlement> SettleFusedStepAsync(Fixture fixture, SupervisedClaim claim) =>
        fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>().SettleSupervisedOutcomeAsync(
            claim, new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Json(13)), CancellationToken.None);
}
