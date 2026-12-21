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
    /// <summary>A coalesced commit leaves scheduled admissions for the explicit capacity wake, just like a single commit.</summary>
    [Test]
    public async Task CoalescedReleasesPreserveExplicitCapacityWakeDelivery()
    {
        var barrier = new CompletionBarrier(null);
        var service = Compile();
        var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
        await using var fixture = await Fixture.StartAsync(service: service, allocationLimits: new() { Pool = 2, PerTenant = 2 }, pending: new() { Pool = 8, PerTenant = 8 },
            transactionObserver: barrier, configureProducer: services =>
            {
                services.AddSingleton(role);
                services.AddSingleton<DurableCompletionBatch>();
                services.AddSingleton<DurableCapacityWakes>();
            });

        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var releases = new List<DurableAdmissionMessage>();
        var finish = new List<Func<Task<OutcomeResult>>>();
        for (int i = 0; i < 2; i++)
        {
            var visit = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(i), inputs))!;
            var receipt = (await fixture.Dispatcher.DispatchNextAsync(new(visit.Address), null, default)).Receipt!;
            var lease = (await fixture.ClaimAsync(visit.Run.Tenant, receipt.WorkId))!;
            releases.Add(new(visit.Address) { ReleasedWorkId = receipt.WorkId });
            finish.Add(() => fixture.Writer.CompleteAsync(visit.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1))));
        }

        var waiting = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(3), inputs))!;
        var deferred = await fixture.Dispatcher.DispatchNextAsync(new(waiting.Address), null, default);
        await Assert.That(deferred.Status).IsEqualTo(AdmissionStatus.Full);
        var first = finish[0]();
        await barrier.Started.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
        var second = finish[1]();
        barrier.Continue.TrySetResult();
        foreach (var result in await Task.WhenAll(first, second))
        {
            await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
        }

        var singleCommit = await fixture.ExecuteEffectFixtureSqlAsync("""
            SELECT count(*)=2 AND count(DISTINCT xmin::text)=1 FROM bifrost_allocation.intent
            WHERE work_id=ANY($1) AND outcome_kind IS NOT NULL
            """, releases.Select(message => message.ReleasedWorkId!.Value).ToArray());
        await Assert.That(singleCommit is true).IsTrue();
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();
        var resumed = await fixture.Dispatcher.DispatchNextAsync(releases[0], null, default);
        await Assert.That(resumed.Receipt?.InvocationId).IsEqualTo(waiting.InvocationId);
    }

    /// <summary>
    /// Verifies that co-located workflow execution fuses each step outcome with its continuation and direct-leased
    /// successor, emitting zero <see cref="DurableOutcomeMessage"/> or <see cref="DurableAdmissionMessage"/> queue envelopes.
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
            await using var query = fixture.Documents.QuerySession();
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        string schemaPrefix = fixture.Documents.Options.DatabaseSchemaName[..^3];
        long outgoingCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}msg.wolverine_outgoing_envelopes"))!;
        long outcomeQueueCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_outcome"))!;
        long admitQueueCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_admit"))!;

        await Assert.That(outgoingCount).IsEqualTo(0L);
        await Assert.That(outcomeQueueCount).IsEqualTo(0L);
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
            await using var query = fixture.Documents.QuerySession();
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        string schemaPrefix = fixture.Documents.Options.DatabaseSchemaName[..^3];
        var outgoingCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}msg.wolverine_outgoing_envelopes");
        var outcomeQueueCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_outcome");
        var admitQueueCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schemaPrefix}queue.wolverine_queue_bifrost_workflow_admit");

        await Assert.That(outgoingCount).IsEqualTo(0L);
        await Assert.That(outcomeQueueCount).IsEqualTo(0L);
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
    /// Verifies Gate G1-L: an unbatched (<c>MaxBatchSize = 1</c>) step completion commits its outcome and fused
    /// continuation in at most one PostgreSQL transaction commit per step.
    /// </summary>
    [Test]
    public async Task UnbatchedFusedStepCommitsInAtMostOneCommitPerStep()
    {
        var service = Compile();
        var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
        await using var database = await CountDatabase.CreateAsync();
        await using var fixture = await Fixture.StartAsync(
            connectionString: database.ConnectionString,
            listen: true,
            service: service,
            productionFastPath: true,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            pending: new() { Pool = 16, PerTenant = 16 },
            configureProducer: services =>
            {
                services.AddSingleton(role);
                services.AddSingleton(new DurableCompletionBatchOptions { MaxBatchSize = 1 });
                services.AddSingleton(new DurableWorkflowOptions { BatchDispatch = true });
            });

        var run = fixture.NewRun();
        var firstIntent = (await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [role], TimeSpan.FromMinutes(1), 4, default))!;
        await Assert.That(claims.Count).IsEqualTo(1);
        var claim1 = claims[0];

        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            CREATE TABLE public.fused_writes (kind text NOT NULL, id uuid NOT NULL, xid xid8 NOT NULL);
            CREATE FUNCTION public.trace_fused_write() RETURNS trigger LANGUAGE plpgsql AS $body$
            BEGIN
                INSERT INTO public.fused_writes VALUES
                    (TG_ARGV[0], (to_jsonb(NEW)->>TG_ARGV[1])::uuid, pg_current_xact_id());
                RETURN NEW;
            END
            $body$;
            CREATE TRIGGER record_result AFTER UPDATE OF outcome_kind ON bifrost_allocation.intent
                FOR EACH ROW WHEN (NEW.outcome_kind IS NOT NULL)
                EXECUTE FUNCTION public.trace_fused_write('result', 'work_id');
            CREATE TRIGGER record_run AFTER UPDATE OF revision ON bifrost_server.workflow_run
                FOR EACH ROW WHEN (NEW.revision <> OLD.revision)
                EXECUTE FUNCTION public.trace_fused_write('run', 'run_id');
            CREATE TRIGGER record_next AFTER INSERT ON bifrost_allocation.intent
                FOR EACH ROW EXECUTE FUNCTION public.trace_fused_write('next', 'invocation_id');
            """);

        var step1Outcome = await fixture.Writer.CompleteAsync(
            firstIntent.Address,
            claim1.WorkId,
            claim1.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(2)));
        await Assert.That(step1Outcome.Status).IsEqualTo(OutcomeStatus.Applied);

        var advancedRun = (await fixture.ReadRunAsync(run))!;
        await Assert.That(advancedRun.Revision).IsEqualTo(2L);
        await Assert.That(advancedRun.CurrentInvocation).IsNotNull();
        await Assert.That(advancedRun.CurrentInvocation).IsNotEqualTo(firstIntent.InvocationId);

        long distinctTransactions = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            """
            SELECT count(DISTINCT xid) FROM public.fused_writes
            WHERE (kind = 'result' AND id = $1) OR (kind = 'run' AND id = $2) OR (kind = 'next' AND id = $3)
            HAVING count(DISTINCT kind) = 3
            """,
            claim1.WorkId,
            DurableWorkflowRunReader.Key(run),
            advancedRun.CurrentInvocation!.Value))!;

        await Assert.That(distinctTransactions).IsEqualTo(1L);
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
                services.AddSingleton(new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 8 }));
            });

        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var startedA = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), inputs))!;
        var startedB = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), inputs))!;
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
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), Inputs(longDeadline)))!;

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
            UPDATE bifrost_server.workflow_run
            SET staged_dispatch = staged_dispatch || jsonb_build_object('u', overdue.deadline, 'aw', overdue.deadline)
            FROM overdue
            WHERE tenant = $1 AND scope = $3 AND generation = $4 AND (staged_dispatch->>'i')::uuid = $2
              AND (SELECT dispatch_deadline FROM updated_pending) = (SELECT deadline FROM updated_intent)
            RETURNING overdue.deadline
            """,
            intent.Run.Tenant,
            intent.InvocationId,
            intent.Run.Scope,
            intent.Run.Generation);
        await Assert.That(expiredRaw).IsNotNull();

        int settled = await sweeper.SweepOverdueAsync(fixture.Database, fixture.Documents, CancellationToken.None);
        await Assert.That(settled).IsGreaterThanOrEqualTo(1);

        var visit = (await fixture.ReadVisitAsync(intent.InvocationId))!;
        await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
    }

    /// <summary>
    /// Verifies that interrupting a fused outcome-plus-continuation transaction at every checkpoint before commit
    /// rolls back both the outcome and the cursor advance atomically, and retrying completes cleanly with zero lost,
    /// duplicated, or orphaned steps.
    /// </summary>
    [Test]
    [Arguments("outcome")]
    [Arguments("workflow-result")]
    [Arguments("workflow-continuation")]
    [Arguments("documents")]
    public async Task FusedOutcomeContinuationKillAtEveryCheckpointLeavesNoLostDuplicatedOrOrphanedStep(string cutWrite)
    {
        await using var fixture = await Fixture.StartAsync(
            listen: true,
            configureProducer: services =>
            {
                services.AddSingleton(new DurableWorkflowOptions
                {
                    EnableEagerOutcomeResume = true,
                    FuseContinuationInOutcomeTransaction = true,
                    AllowObserverOnFusedContinuation = true,
                });
            });

        var run = fixture.NewRun();
        var step1 = (await fixture.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        Guid work1 = await fixture.WaitForAsync(
            "step1 admission",
            async () => (await fixture.ReadVisitAsync(step1.InvocationId))?.Visit.WorkId);
        var lease1 = (await fixture.ClaimAsync(run.Tenant, work1))!;

        fixture.Fault.Cut(ExecutionTransaction.Outcome, cutWrite);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(
            step1.Address,
            work1,
            lease1.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(13))));

        var runAfterAbort = (await fixture.ReadRunAsync(run))!;
        await Assert.That(runAfterAbort.Revision).IsEqualTo(1L);
        await Assert.That(runAfterAbort.CurrentInvocation).IsEqualTo(step1.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        var replayed = await fixture.Writer.CompleteAsync(
            step1.Address,
            work1,
            lease1.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(13)));
        await Assert.That(replayed.Status).IsEqualTo(OutcomeStatus.Applied);

        var runAfterCommit = (await fixture.ReadRunAsync(run))!;
        await Assert.That(runAfterCommit.Revision).IsEqualTo(2L);
        await Assert.That(runAfterCommit.CurrentInvocation).IsNotNull();
        await Assert.That(runAfterCommit.CurrentInvocation).IsNotEqualTo(step1.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);

        var duplicateRetry = await fixture.Writer.CompleteAsync(
            step1.Address,
            work1,
            lease1.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(13)));
        await Assert.That(duplicateRetry.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
    }
}
