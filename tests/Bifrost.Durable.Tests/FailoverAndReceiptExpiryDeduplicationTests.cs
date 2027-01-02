// =============================================================================
// <copyright file="FailoverAndReceiptExpiryDeduplicationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Integrated failover, lost-response, receipt-expiry deduplication, outage resilience, and extension-contract
/// reentrancy tests for v4.2.0 upgrade and recovery qualification (#335).
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("before")]
    [Arguments("before-expired")]
    [Arguments("lookup")]
    [Arguments("lookup-expired")]
    [Arguments("unknown")]
    [Arguments("unknown-expired")]
    [Arguments("blind-control")]
    public async Task ReplacementChecksTheIndependentReceiverBeforeAnyResend(string boundary)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var fixture = await Fixture.StartAsync(effects: true);
        await using var receiver = await EffectReceiver.StartAsync(token);
        var (_, claim) = await StartEffectVisitAsync(fixture);
        var intent = NewEffect(boundary);
        var grant = await fixture.Effects.AuthorizeExternalAsync(claim, intent, token);
        await Assert.That(grant.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var effect = grant.Case ?? throw new InvalidOperationException("Missing send authorization.");
        bool before = boundary.StartsWith("before", StringComparison.Ordinal);
        bool expired = boundary.EndsWith("-expired", StringComparison.Ordinal);
        bool lookup = !boundary.StartsWith("unknown", StringComparison.Ordinal);
        string action = before ? "before" : boundary == "blind-control" ? "unkeyed" : "hold";
        await InterruptProviderProcessAsync(receiver, effect.Id, action, token);
        await Assert.That(await receiver.CountAsync(token)).IsEqualTo(before ? 0L : 1L);

        if (boundary == "blind-control")
        {
            await receiver.SendAsync(effect.Id, token, "unprotected");
            var duplicates = await receiver.CountAsync(token);
            await Assert.That(duplicates).IsEqualTo(2L);
            Console.WriteLine($"{DateTimeOffset.UtcNow:O} boundary={boundary} key={effect.Id} writes={duplicates}");
            return;
        }

        if (expired)
        {
            await fixture.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_effects.review_case SET replay_until=clock_timestamp()-interval '1 second' WHERE tenant=$1 AND case_id=$2",
                claim.Address.Tenant, effect.Id);
        }

        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.intent SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE tenant=$1 AND work_id=$2",
            claim.Address.Tenant, claim.WorkId);
        var lease = await fixture.ClaimAsync(claim.Address.Tenant, claim.WorkId)
            ?? throw new InvalidOperationException("Replacement failed to claim after expiry.");
        await Assert.That(lease.LeaseId).IsNotEqualTo(claim.LeaseId);
        var next = claim with { LeaseId = lease.LeaseId };
        await using var replacement = fixture.OpenEffectScope();
        var journal = replacement.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();
        var permission = await journal.AuthorizeExternalAsync(next, intent, token);
        await Assert.That(permission.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(permission.Case?.Id).IsEqualTo(effect.Id);
        var response = lookup ? await receiver.LookupAsync(next.Address.Tenant, effect.Id, token) : null;
        WorkflowEffectObservation observation = !lookup
            ? new WorkflowEffectObservation.Unknown("Provider lookup unavailable")
            : response is null ? Exclude(effect) : new WorkflowEffectObservation.Applied(System.Text.Encoding.UTF8.GetString(response));
        var recorded = await journal.ObserveAsync(next, effect.Id, effect.Revision, observation, token);
        await Assert.That(recorded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        var late = await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect), token);
        await Assert.That(late.Disposition).IsEqualTo(WorkflowEffectDisposition.Ineligible);
        var retry = await journal.AuthorizeExternalAsync(next, intent, token);
        if (before && !expired)
        {
            await Assert.That(retry.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var fresh = retry.Case ?? throw new InvalidOperationException("Retry lost the original evidence.");
            await Assert.That(fresh.Id).IsEqualTo(effect.Id);
            string reply = await receiver.SendAsync(fresh.Id, token);
            var saved = await journal.ObserveAsync(next, fresh.Id, fresh.Revision, new WorkflowEffectObservation.Applied(reply), token);
            await Assert.That(saved.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            retry = await journal.AuthorizeExternalAsync(next, intent, token);
        }

        await Assert.That(retry.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        if (!lookup)
        {
            await Assert.That(retry.Case?.Observation).IsEqualTo(observation);
        }

        var writes = await receiver.CountAsync(token);
        await Assert.That(writes).IsEqualTo(before && expired ? 0L : 1L);
        await Assert.That(receiver.Requests.Length).IsEqualTo(before && !expired ? 2 : 1);
        await Assert.That(receiver.Requests.Distinct().Single()).IsEqualTo(effect.Id);
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} boundary={boundary} key={effect.Id} owner={claim.LeaseId} replacement={lease.LeaseId} requests={receiver.Requests.Length} writes={writes} late={late.Disposition} observation={observation.GetType().Name}");
    }

    private static async Task InterruptProviderProcessAsync(EffectReceiver receiver, Guid id, string action, CancellationToken token)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                typeof(WorkflowCoordinatorTests).Assembly.Location, "--treenode-filter",
                "/*/*/WorkflowCoordinatorTests/" + nameof(ShutdownAfterExternalCommit),
            },
            Environment = { [PendingSend] = new Uri(receiver.Address, $"/{id:D}?action={action}").AbsoluteUri },
        };
        using var sender = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start)
            ?? throw new InvalidOperationException("Could not start the sender process.");
        try
        {
            await (action == "before" ? receiver.BeforeAcceptance : receiver.Committed).WaitAsync(token);
            await Assert.That(sender.HasExited).IsFalse();
            Console.WriteLine($"{DateTimeOffset.UtcNow:O} pid={sender.Id} boundary={action} key={id} killing sender before response");
        }
        finally
        {
            if (!sender.HasExited) sender.Kill(entireProcessTree: true);
            await sender.WaitForExitAsync(token);
        }

        await Assert.That(sender.ExitCode).IsNotEqualTo(0);
    }

    /// <summary>
    /// Pre-provider-acceptance crash before external delivery allows exactly one verified retry once the prior
    /// attempt is proven not applied, and fails closed with Expired after the admission deadline passes.
    /// </summary>
    [Test]
    public async Task PreProviderAcceptanceLossRetriesOnceAndFailsClosedAfterDeadline()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var ledger = new ExternalEffectLedger();
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("pre-provider");

        var authorized = await fixture.Effects.AuthorizeExternalAsync(claim, effect);
        await Assert.That(authorized.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var firstCase = authorized.Case!;
        await Assert.That(ledger.Count(firstCase.Id)).IsEqualTo(0);

        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND work_id = $2
            """,
            claim.Address.Tenant,
            claim.WorkId);

        var replacementLease = (await fixture.ClaimAsync(claim.Address.Tenant, claim.WorkId))!;
        var replacementClaim = claim with { LeaseId = replacementLease.LeaseId };
        await using var failoverScope = fixture.OpenEffectScope();
        var failoverJournal = failoverScope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();

        var blockedBlindRetry = await failoverJournal.AuthorizeExternalAsync(replacementClaim, effect);
        await Assert.That(blockedBlindRetry.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);

        var observedNotApplied = await failoverJournal.ObserveAsync(
            replacementClaim,
            firstCase.Id,
            firstCase.Revision,
            Exclude(firstCase));
        await Assert.That(observedNotApplied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        var retryAuthorized = await failoverJournal.AuthorizeExternalAsync(replacementClaim, effect);
        await Assert.That(retryAuthorized.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        ledger.Apply(retryAuthorized.Case!.Id, "charge-100");
        var recordedApplied = await failoverJournal.ObserveAsync(
            replacementClaim,
            retryAuthorized.Case.Id,
            retryAuthorized.Case.Revision,
            Applied(retryAuthorized.Case));
        await Assert.That(recordedApplied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(ledger.Count(firstCase.Id)).IsEqualTo(1);

        var expiredIntent = await StageEffectIntentAsync(fixture, fixture.NewRun(), DateTimeOffset.UtcNow.AddMinutes(-1));
        var expiredAdmission = await fixture.Dispatcher.AdmitAsync(new(expiredIntent.Address));
        await Assert.That(expiredAdmission.Status).IsEqualTo(AdmissionStatus.Expired);
        await Assert.That(ledger.TotalExecutions).IsEqualTo(1);
    }

    /// <summary>
    /// Post-provider-acceptance lost response followed by worker failover and replay executes the external
    /// effect once within the deduplication window. The negative control proves that bypassing the effect
    /// journal deduplication gate duplicates the external effect.
    /// </summary>
    /// <param name="bypassDeduplicationControl">True for the negative control that skips journal deduplication.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PostProviderAcceptanceLossBeforeReceiptExpiryNeverDuplicatesExternalEffect(bool bypassDeduplicationControl)
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var ledger = new ExternalEffectLedger();
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("post-provider");

        var firstAuth = await fixture.Effects.AuthorizeExternalAsync(claim, effect);
        await Assert.That(firstAuth.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var effectCase = firstAuth.Case!;
        ledger.Apply(effectCase.Id, "transfer-250");
        await Assert.That(ledger.Count(effectCase.Id)).IsEqualTo(1);

        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND work_id = $2
            """,
            claim.Address.Tenant,
            claim.WorkId);

        var duplicateAdmission = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        await Assert.That(duplicateAdmission.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(duplicateAdmission.Receipt!.WorkId).IsEqualTo(claim.WorkId);

        var takeoverLease = (await fixture.ClaimAsync(claim.Address.Tenant, claim.WorkId))!;
        var takeoverClaim = claim with { LeaseId = takeoverLease.LeaseId };
        await using var failoverScope = fixture.OpenEffectScope();
        var failoverJournal = failoverScope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();

        if (bypassDeduplicationControl)
        {
            ledger.Apply(effectCase.Id, "transfer-250-blind-retry");
            await Assert.That(ledger.Count(effectCase.Id)).IsEqualTo(2);
            return;
        }

        var replayAuth = await failoverJournal.AuthorizeExternalAsync(takeoverClaim, effect);
        await Assert.That(replayAuth.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(replayAuth.Case!.Id).IsEqualTo(effectCase.Id);

        var observer = new LedgerDestinationObserver(ledger);
        var destinationState = await observer.ObserveAsync(replayAuth.Case, CancellationToken.None);
        var confirmed = await failoverJournal.ObserveAsync(takeoverClaim, replayAuth.Case.Id, replayAuth.Case.Revision, destinationState);
        await Assert.That(confirmed.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(ledger.Count(effectCase.Id)).IsEqualTo(1);
        await Assert.That(ledger.TotalExecutions).IsEqualTo(1);
    }

    /// <summary>
    /// Late replay after receipt pruning or replay-window expiry fails closed across allocator receipts,
    /// payload mutation checks, and effect send authorization without issuing a duplicate effect.
    /// </summary>
    [Test]
    public async Task ReplayAfterReceiptExpiryFailsClosedAcrossAllocatorAndEffectWindow()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var shortEffect = NewEffect("expiring-window") with { ReplayWindow = TimeSpan.FromMinutes(1) };

        var initial = await fixture.Effects.AuthorizeExternalAsync(claim, shortEffect);
        await Assert.That(initial.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var caseRow = initial.Case!;

        var mutated = await fixture.Effects.AuthorizeExternalAsync(
            claim,
            shortEffect with { PayloadDigest = Digest("mutated-after-send") });
        await Assert.That(mutated.Disposition).IsEqualTo(WorkflowEffectDisposition.Conflict);

        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_effects.review_case
            SET replay_until = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND case_id = $2
            """,
            claim.Address.Tenant,
            caseRow.Id);
        bool expiredInStore = (bool)(await fixture.ExecuteEffectFixtureSqlAsync(
            """
            SELECT replay_until < clock_timestamp()
            FROM bifrost_effects.review_case
            WHERE tenant = $1 AND case_id = $2
            """,
            claim.Address.Tenant,
            caseRow.Id))!;
        await Assert.That(expiredInStore).IsTrue();

        var excluded = await fixture.Effects.ObserveAsync(claim, caseRow.Id, caseRow.Revision, Exclude(caseRow));
        await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        var postWindow = await fixture.Effects.AuthorizeExternalAsync(claim, shortEffect);
        await Assert.That(postWindow.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var allocator = new PostgresAllocator();
            var completed = await allocator.CompleteAsync(
                tx,
                claim.Address.Tenant,
                claim.WorkId,
                claim.LeaseId,
                new(AllocationOutcomeKind.ReviewRequired) { Reason = "post-window-uncertain" });
            await FencedCommit.CommitOnceAsync(tx);
            await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
        }

        await Assert.That(await fixture.PruneReceiptAsync(claim.Address.Tenant, claim.WorkId)).IsFalse();

        var (prunableIntent, prunableClaim) = await StartEffectVisitAsync(fixture);
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var allocator = new PostgresAllocator();
            var completed = await allocator.CompleteAsync(
                tx,
                prunableClaim.Address.Tenant,
                prunableClaim.WorkId,
                prunableClaim.LeaseId,
                new(AllocationOutcomeKind.Succeeded) { ResultReference = "result:prunable" });
            await FencedCommit.CommitOnceAsync(tx);
            await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
        }

        await Assert.That(await fixture.PruneReceiptAsync(prunableClaim.Address.Tenant, prunableClaim.WorkId)).IsFalse();
        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_allocation.intent
            SET receipt_replay_until = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND work_id = $2
            """,
            prunableClaim.Address.Tenant,
            prunableClaim.WorkId);

        await Assert.That(await fixture.PruneReceiptAsync(prunableClaim.Address.Tenant, prunableClaim.WorkId)).IsTrue();
        var afterPrune = await fixture.Dispatcher.AdmitAsync(new(prunableIntent.Address));
        await Assert.That(afterPrune.Status).IsEqualTo(AdmissionStatus.Pruned);
    }

    /// <summary>
    /// Fault-injected hanging worker outage cancels cleanly, retains work with zero leaked slots,
    /// and completes once a healthy replacement host resumes. The negative control proves an unrecovered
    /// outage leaves no premature completion while still propagating cancellation on shutdown.
    /// </summary>
    /// <param name="keepFaultPermanent">True for the negative control where the dependency never recovers.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ProlongedDependencyOutageAndFaultInjectedWorkerPreserveAccountingAndRecover(bool keepFaultPermanent)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var compiled = CompileThreeStepWorkflow();
        var enteredOutage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelledOutage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid outageEffectId = Guid.Empty;
        Guid recoveredEffectId = Guid.Empty;

        try
        {
            WorkflowRunIdentity run;
            await using (var host1 = await StartCarrierHostAsync(compiled, schema, SimulateOutageAsync, useWorkflowKernel: true))
            {
                run = host1.NewRun();
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await enteredOutage.Task.WaitAsync(ct);
            }

            await cancelledOutage.Task.WaitAsync(ct);

            if (keepFaultPermanent)
            {
                await AssertOutagePersistsAsync(ct, schema, compiled, run);
                return;
            }

            await using var host2 = await StartCarrierHostAsync(compiled, schema, RecoverAsync, useWorkflowKernel: true);

            var finished = await WaitForSettledRunAsync(host2, run, useWorkflowKernel: true, ct);
            await Assert.That(finished.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(finished.State.GetInt32()).IsEqualTo(35);
            await Assert.That(recoveredEffectId).IsEqualTo(outageEffectId);

            long activeSlots = (long)(await host2.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $2",
                run.Tenant,
                run.Scope))!;
            await Assert.That(activeSlots).IsEqualTo(0L);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        async ValueTask<int> SimulateOutageAsync(int input, JobAttemptContext context, CancellationToken token)
        {
            if (input != 15)
            {
                return input + 10;
            }

            outageEffectId = context.EffectId;
            enteredOutage.TrySetResult();
            try
            {
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            }
            catch (OperationCanceledException)
            {
                cancelledOutage.TrySetResult();
                throw;
            }

            return input + 10;
        }

        ValueTask<int> RecoverAsync(int input, JobAttemptContext context, CancellationToken _)
        {
            if (input == 15)
            {
                recoveredEffectId = context.EffectId;
            }

            return ValueTask.FromResult(input + 10);
        }

        static async ValueTask AssertOutagePersistsAsync(
            CancellationToken ct,
            string schema,
            CompiledService compiled,
            WorkflowRunIdentity run)
        {
            var reentered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using (var stillOut = await StartCarrierHostAsync(compiled, schema, async (input, _, token) =>
            {
                if (input == 15)
                {
                    reentered.TrySetResult();
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                }

                return input + 10;
            }, useWorkflowKernel: true))
            {
                await reentered.Task.WaitAsync(ct);
                var mid = await stillOut.ReadRunAsync(run);
                await Assert.That(mid).IsNotNull();
                await Assert.That(mid!.TerminalOutcome).IsNull();
                await Assert.That(mid!.CurrentInvocation).IsNotNull();
            }

            return;
        }
    }

    /// <summary>
    /// Exercises concurrent reentrancy and idempotent disposal across current durable extension seams
    /// (ITransactionObserver, IEffectDestinationObserver, IPoolWakeNotifier, IStepExecutor, IIsolatedWorkerLauncher,
    /// IWorkerEffectReconciler, IDurableWorkflowStartPolicy, and IWorkflowScheduleJournal). Legacy WorkerRegistry
    /// was retired prior to v4.2.0.
    /// </summary>
    [Test]
    public async Task ExtensionContractsHandleConcurrentReentrancyAndIdempotentDisposal()
    {
        var connString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connString);
        await using var notifier = new PostgresWakeNotifier(dataSource, TimeSpan.FromMilliseconds(50));
        const string pool = "reentrant-pool";

        await using (notifier.AcquireScope())
        {
            long epochBefore = notifier.ReadEpoch(pool);
            var waiter = notifier.WaitForWakeAsync(pool, epochBefore, TimeSpan.FromSeconds(5)).AsTask();
            await Parallel.ForEachAsync(Enumerable.Range(0, 16), async (_, ct) =>
            {
                notifier.PulseLocal(pool);
                notifier.ScheduleNotify(pool);
                await notifier.NotifyAsync(pool, ct);
            });
            await Assert.That(await waiter).IsTrue();
            await Assert.That(notifier.ReadEpoch(pool)).IsGreaterThan(epochBefore);
        }

        await notifier.DisposeAsync();
        await notifier.DisposeAsync();

        var observer = new ReentrantTransactionObserver();
        var ledger = new ExternalEffectLedger();
        var destinationObserver = new LedgerDestinationObserver(ledger);
        var installation = $"reentrant-restore-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(dataSource, installation, ManagedRecoveryFixture.HighWaterDirectory(), observer: destinationObserver);
        var recoverySession = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        await using var fixture = await Fixture.StartAsync(effects: true, recovery: recoverySession, transactionObserver: observer);
        await gate.StartAsync();
        await gate.RecordRestoreAsync();

        var (_, effectClaim) = await StartEffectVisitAsync(fixture);
        var restoredEffects = await Task.WhenAll(Enumerable.Range(0, 8).Select(async i =>
        {
            await using var scope = fixture.OpenEffectScope();
            var effectJournal = scope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();
            return await effectJournal.AuthorizeExternalAsync(effectClaim, NewEffect($"reentrant-dest-{i}"));
        }));
        await Assert.That(restoredEffects.All(static r => r.Disposition == WorkflowEffectDisposition.SendAuthorized)).IsTrue();
        await Assert.That(destinationObserver.Calls).IsGreaterThanOrEqualTo(8);

        var sampleAddress = new DispatchAddress("t", "s", 1, Guid.CreateVersion7());
        var executable = new ActivatedJobExecutable(new("step", 1), "handler", Digest("a"), Digest("h"), Digest("in"), Digest("out"));
        var reconciler = new ReentrantEffectReconciler();
        var startPolicy = new ReentrantStartPolicy();
        var launcher = new ReentrantWorkerLauncher();
        var executor = new ReentrantStepExecutor();
        await Parallel.ForEachAsync(Enumerable.Range(0, 16), async (i, ct) =>
        {
            var policyGrant = await startPolicy.AuthorizeAsync(
                new RemoteJobPrincipal { TenantId = "t", ActorId = "a" },
                "svc",
                new("wf", 1),
                "schema",
                Json(i),
                $"key-{i}",
                ct);
            if (policyGrant.Access != JobStartAccess.Allowed)
            {
                throw new InvalidOperationException("Expected allowed policy grant.");
            }

            var workerRequest = new IsolatedWorkerRequest(
                Guid.CreateVersion7(),
                sampleAddress,
                Guid.CreateVersion7(),
                "act",
                executable,
                "in",
                "out",
                Json(i),
                DateTimeOffset.UtcNow.AddMinutes(1),
                1);
            var claim = new SupervisedClaim(sampleAddress, Guid.CreateVersion7(), Guid.CreateVersion7());
            await using (var txScope = fixture.OpenEffectScope())
            {
                var transactions = txScope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
                var rec = await transactions.ExecuteScopedAsync(
                    ExecutionTransaction.Request,
                    Guid.CreateVersion7(),
                    incoming: null,
                    scope: null,
                    (txContext, token) => reconciler.ReconcileAsync(txContext, claim, workerRequest, token).AsTask(),
                    ct);
                if (rec != WorkerEffectDecision.SafeToRetry)
                {
                    throw new InvalidOperationException("Unexpected reconciler decision.");
                }
            }

            var launch = new IsolatedWorkerLaunch(workerRequest);
            var lookup = await launcher.LookupAsync(launch, ct);
            if (lookup.State != IsolatedWorkerState.Unknown)
            {
                throw new InvalidOperationException("Unexpected launcher lookup state.");
            }

            var stopped = await launcher.StopAsync(launch, new IsolatedWorkerStop { Authority = claim, Scope = new(sampleAddress.Tenant, sampleAddress.Scope) }, ct);
            if (stopped.State != IsolatedWorkerState.Stopped)
            {
                throw new InvalidOperationException("Unexpected launcher stop state.");
            }

            var exec = await executor.ExecuteAsync(
                new StepExecutionRequest
                {
                    Address = sampleAddress,
                    WorkId = claim.WorkId,
                    LeaseId = claim.LeaseId,
                    AttemptId = Guid.CreateVersion7(),
                    EffectId = Guid.CreateVersion7(),
                    ActivationId = "act",
                    GraphDigest = Digest("g"),
                    Executable = executable,
                    OperationKey = $"op-{i}",
                    InputSchema = "in",
                    InputUtf8 = "{\"v\":1}"u8.ToArray(),
                    ResultSchema = "out",
                    ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1),
                },
                ct);
            if (exec.Outcome.Kind != AllocationOutcomeKind.Succeeded)
            {
                throw new InvalidOperationException("Unexpected step execution outcome.");
            }
        });
        await Assert.That(observer.Count).IsGreaterThanOrEqualTo(16);
        await Assert.That(observer.SawBeforeCommit).IsTrue();
        await Assert.That(reconciler.Calls).IsEqualTo(16);
        await Assert.That(startPolicy.Calls).IsEqualTo(16);
        await Assert.That(launcher.Calls).IsEqualTo(16);
        await Assert.That(executor.Calls).IsEqualTo(16);

        string scheduleService = "svc-" + Guid.NewGuid().ToString("N")[..12];
        string scheduleTenant = "tenant-" + Guid.NewGuid().ToString("N")[..12];
        var scheduleJournal = new PostgresWorkflowScheduleJournal(
            dataSource,
            allocator: null,
            observer: observer,
            recovery: null,
            limits: new WorkflowScheduleLimits { SchedulesPerTenant = 32 });
        await scheduleJournal.InitializeAsync();
        await Parallel.ForEachAsync(Enumerable.Range(0, 16), async (i, ct) =>
        {
            var key = new ScheduleScope(scheduleService, scheduleTenant, $"sched-{i}");
            var sched = new WorkflowSchedule(
                key,
                new($"sched-{i}", 1, new("wf", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(5)), "UTC",
                    MissedOccurrencePolicy.Coalesce, null, new("m", [PlatformSchemas.Occurrence], "text")),
                Digest($"s-{i}"),
                DateTimeOffset.UtcNow,
                TimeSpan.FromMinutes(1),
                TimeSpan.FromMinutes(1));
            var registered = await scheduleJournal.RegisterAsync(sched, ct);
            if (registered != ScheduleRegistrationOutcome.Registered)
            {
                throw new InvalidOperationException($"Unexpected schedule registration outcome: {registered}.");
            }
        });
        var due = await scheduleJournal.ReadDueAsync(scheduleService, DateTimeOffset.UtcNow.AddHours(1), 32);
        await Assert.That(due.Count).IsEqualTo(16);
    }

    private sealed class ExternalEffectLedger
    {
        private readonly ConcurrentDictionary<Guid, int> counts = new();
        private int total;

        internal int TotalExecutions => Volatile.Read(ref this.total);

        internal void Apply(Guid effectId, string payload)
        {
            _ = payload;
            this.counts.AddOrUpdate(effectId, 1, static (_, existing) => existing + 1);
            Interlocked.Increment(ref this.total);
        }

        internal int Count(Guid effectId) => this.counts.GetValueOrDefault(effectId);
    }

    private sealed class LedgerDestinationObserver(ExternalEffectLedger ledger) : IEffectDestinationObserver
    {
        private int calls;

        internal int Calls => Volatile.Read(ref this.calls);

        public ValueTask<WorkflowEffectObservation> ObserveAsync(WorkflowEffectCase effect, CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            Interlocked.Increment(ref this.calls);
            if (ledger.Count(effect.Id) > 0)
            {
                return ValueTask.FromResult<WorkflowEffectObservation>(Applied(effect));
            }

            return ValueTask.FromResult<WorkflowEffectObservation>(Exclude(effect));
        }
    }

    private sealed class ReentrantTransactionObserver : ITransactionObserver
    {
        private int count;
        private int sawBeforeCommit;

        internal int Count => Volatile.Read(ref this.count);

        internal bool SawBeforeCommit => Volatile.Read(ref this.sawBeforeCommit) != 0;

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            _ = cancellationToken;
            if (checkpoint.Moment == TransactionMoment.BeforeCommit)
            {
                Volatile.Write(ref this.sawBeforeCommit, 1);
            }

            Interlocked.Increment(ref this.count);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReentrantEffectReconciler : IWorkerEffectReconciler
    {
        private int calls;

        internal int Calls => Volatile.Read(ref this.calls);

        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context,
            SupervisedClaim claim,
            IsolatedWorkerRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(context.Transaction);
            _ = claim;
            _ = request;
            _ = cancellationToken;
            Interlocked.Increment(ref this.calls);
            return ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
        }
    }

    private sealed class ReentrantStartPolicy : IDurableWorkflowStartPolicy
    {
        private int calls;

        internal int Calls => Volatile.Read(ref this.calls);

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken)
        {
            _ = principal;
            _ = service;
            _ = workflow;
            _ = stateSchema;
            _ = initialState;
            _ = cancellationToken;
            Interlocked.Increment(ref this.calls);
            return ValueTask.FromResult(new DurableWorkflowStartGrant(
                JobStartAccess.Allowed,
                Scope: "scope-" + deliveryKey,
                Generation: 1));
        }
    }

    private sealed class ReentrantWorkerLauncher : IIsolatedWorkerLauncher
    {
        private int calls;

        internal int Calls => Volatile.Read(ref this.calls);

        public bool EnforcesLaunchAuthority => true;

        public ValueTask<IsolatedWorkerObservation> StartAsync(IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken = default)
        {
            _ = launch;
            _ = authority;
            _ = cancellationToken;
            return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Running));
        }

        public ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken = default)
        {
            _ = launch;
            _ = cancellationToken;
            Interlocked.Increment(ref this.calls);
            return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Unknown));
        }

        public ValueTask<IsolatedWorkerObservation> StopAsync(IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken = default)
        {
            _ = launch;
            _ = stop;
            _ = cancellationToken;
            return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Stopped));
        }
    }

    private sealed class ReentrantStepExecutor : IStepExecutor
    {
        private int calls;

        internal int Calls => Volatile.Read(ref this.calls);

        public ValueTask<StepExecutionOutcome> ExecuteAsync(StepExecutionRequest request, CancellationToken cancellationToken = default)
        {
            _ = request;
            _ = cancellationToken;
            Interlocked.Increment(ref this.calls);
            return ValueTask.FromResult(new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded) { ResultReference = "ok" },
                Result = new DurableTypedResult("out", Json(1)),
            });
        }
    }
}
