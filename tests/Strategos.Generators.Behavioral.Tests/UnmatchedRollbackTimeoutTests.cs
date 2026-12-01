// -----------------------------------------------------------------------
// <copyright file="UnmatchedRollbackTimeoutTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Diagnostics;

using Marten;

using Microsoft.Extensions.DependencyInjection;

using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Generators.Behavioral.Tests.Workflows;

using Wolverine;
using Wolverine.Tracking;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>
/// A published rollback timeout or rollback-failure message that does not name an
/// inverse still in progress must leave a typed compensation saga runnable.
/// </summary>
/// <remarks>
/// These tests fail while the generated handlers treat that message as fatal
/// corruption. They pass once an unmatched message is ignored and only a deadline
/// the saga scheduled for an in-progress inverse is accepted.
/// </remarks>
[NotInParallel]
[ClassDataSource<UnmatchedRollbackTimeoutHostFixture>(Shared = SharedType.PerClass)]
public sealed class UnmatchedRollbackTimeoutTests
{
    private const long OneTick = 1L;

    private readonly UnmatchedRollbackTimeoutHostFixture host;

    /// <summary>
    /// Initializes a new instance of the <see cref="UnmatchedRollbackTimeoutTests"/> class.
    /// </summary>
    /// <param name="host">The shared Wolverine and Marten host.</param>
    public UnmatchedRollbackTimeoutTests(UnmatchedRollbackTimeoutHostFixture host)
    {
        this.host = host;
    }

    /// <summary>
    /// An empty, valid completion journal stays runnable after a rollback timeout
    /// whose rollback id and journal sequence match nothing.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task UnmatchedTimeout_OnEmptyValidJournal_LetsTheWorkflowFinish()
    {
        var workflowId = await this.StartUntilAsync(
                saga => saga.CompensationJournalSchemaVersion == 1
                    && saga.CompensationJournalSequence == 0
                    && saga.CompensationJournal.Count == 0
                    && saga.ForwardDispatchClaims.Count == 1
                    && saga.CompensationFailureMessage is null
                    && saga.Phase != UnmatchedRollbackTimeoutProofPhase.Failed,
                UnmatchedRollbackGate.Arm,
                nameof(GateForwardStep))
            .ConfigureAwait(false);

        var before = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await this.DeliverAsync(new UnmatchedRollbackTimeoutProofSaga.CompensationRollbackTimeout(
                workflowId,
                Guid.NewGuid(),
                JournalSequence: 41,
                OneTick))
            .ConfigureAwait(false);

        var afterTimeout = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await Assert.That(afterTimeout).IsNotNull()
            .Because("the live saga must still be persisted after an unmatched timeout");
        await Assert.That(afterTimeout!.CompensationOutcomeUnknown).IsFalse()
            .Because(this.Outcome(afterTimeout, before));
        await Assert.That(afterTimeout.CompensationFailureMessage).IsNull()
            .Because(this.Outcome(afterTimeout, before));
        await Assert.That(afterTimeout.Phase).IsNotEqualTo(UnmatchedRollbackTimeoutProofPhase.Failed)
            .Because(this.Outcome(afterTimeout, before));

        UnmatchedRollbackGate.Release(workflowId, nameof(GateForwardStep));

        var finished = await this.WaitUntilFinishedAsync(workflowId).ConfigureAwait(false);
        await Assert.That(this.host.Invocations.CountFor(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), workflowId))).IsEqualTo(1)
            .Because("a later forward step must still run after the unmatched timeout; " + this.Outcome(finished, before));
        await Assert.That(finished).IsNull()
            .Because("the workflow must complete instead of staying retained and failed");
    }

    /// <summary>
    /// A timeout that names a completed journal entry, not an in-progress inverse,
    /// must not fail the saga.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Timeout_ForCompletedEntry_LetsTheWorkflowFinish()
    {
        var workflowId = await this.StartUntilAsync(
                saga => saga.CompensationJournal.Count == 1
                    && saga.CompensationJournal.All(entry => entry.Status == "Completed")
                    && saga.ForwardDispatchClaims.Count == 1
                    && saga.CompensationFailureMessage is null,
                (id, _) => UnmatchedRollbackGate.Arm(id, nameof(MaybeFailForwardStep)),
                nameof(MaybeFailForwardStep))
            .ConfigureAwait(false);

        var before = await this.LoadAsync(workflowId).ConfigureAwait(false);
        var completed = before!.CompensationJournal.Single();
        await this.DeliverAsync(new UnmatchedRollbackTimeoutProofSaga.CompensationRollbackTimeout(
                workflowId,
                completed.RollbackId,
                completed.Sequence,
                OneTick))
            .ConfigureAwait(false);

        var afterTimeout = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await Assert.That(afterTimeout!.CompensationOutcomeUnknown).IsFalse()
            .Because(this.Outcome(afterTimeout, before));
        await Assert.That(afterTimeout.Phase).IsNotEqualTo(UnmatchedRollbackTimeoutProofPhase.Failed)
            .Because(this.Outcome(afterTimeout, before));

        UnmatchedRollbackGate.Release(workflowId, nameof(MaybeFailForwardStep));

        var finished = await this.WaitUntilFinishedAsync(workflowId).ConfigureAwait(false);
        await Assert.That(this.host.Invocations.CountFor(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), workflowId))).IsEqualTo(1)
            .Because("the next forward step must still start; " + this.Outcome(finished, before));
        await Assert.That(finished).IsNull()
            .Because("the workflow must complete");
    }

    /// <summary>
    /// A timeout whose rollback id is not the inverse currently in progress must
    /// not abandon that inverse.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task UnmatchedTimeout_DuringInverse_LetsThatInverseFinish()
    {
        var workflowId = await this.StartFailingUntilInverseAsync().ConfigureAwait(false);
        var before = await this.LoadAsync(workflowId).ConfigureAwait(false);

        await this.DeliverAsync(new UnmatchedRollbackTimeoutProofSaga.CompensationRollbackTimeout(
                workflowId,
                Guid.NewGuid(),
                JournalSequence: 88,
                OneTick))
            .ConfigureAwait(false);

        var afterTimeout = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await Assert.That(afterTimeout!.CompensationOutcomeUnknown).IsFalse()
            .Because(this.Outcome(afterTimeout, before));
        await Assert.That(afterTimeout.CompensationJournal.Single(entry => entry.Status == "InProgress").RollbackId)
            .IsEqualTo(before!.CompensationJournal.Single(entry => entry.Status == "InProgress").RollbackId)
            .Because("the in-progress inverse must still be the one the saga dispatched");

        UnmatchedRollbackGate.Release(workflowId, nameof(UndoGateStep));

        var finished = await this.WaitUntilFinishedAsync(workflowId).ConfigureAwait(false);
        await Assert.That(this.host.Invocations.CountFor(UnmatchedRollbackGate.Invocation(nameof(UndoGateStep), workflowId) + ":resumed")).IsEqualTo(1)
            .Because("the dispatched inverse must be allowed to finish; " + this.Outcome(finished, before));
        await Assert.That(finished).IsNull()
            .Because("rollback of the real inverse must finish and remove the saga");
    }

    /// <summary>
    /// A timeout that names the in-progress inverse but carries a different deadline
    /// must not be accepted.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Timeout_WithForeignTicks_DoesNotFailTheInProgressInverse()
    {
        var workflowId = await this.StartFailingUntilInverseAsync().ConfigureAwait(false);
        var before = await this.LoadAsync(workflowId).ConfigureAwait(false);
        var inverse = before!.CompensationJournal.Single(entry => entry.Status == "InProgress");
        await Assert.That(inverse.InverseTimeoutTicks).IsNotEqualTo(OneTick)
            .Because("the foreign deadline must differ from the deadline the saga stored");

        await this.DeliverAsync(new UnmatchedRollbackTimeoutProofSaga.CompensationRollbackTimeout(
                workflowId,
                inverse.RollbackId,
                inverse.Sequence,
                OneTick))
            .ConfigureAwait(false);

        var afterTimeout = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await Assert.That(afterTimeout!.CompensationOutcomeUnknown).IsFalse()
            .Because(this.Outcome(afterTimeout, before));
        await Assert.That(afterTimeout.CompensationJournal.Single(entry => entry.RollbackId == inverse.RollbackId).Status)
            .IsEqualTo("InProgress")
            .Because("a foreign deadline must not mark the saga's inverse unknown");

        UnmatchedRollbackGate.Release(workflowId, nameof(UndoGateStep));

        var finished = await this.WaitUntilFinishedAsync(workflowId).ConfigureAwait(false);
        await Assert.That(finished).IsNull()
            .Because("the saga-scheduled inverse must still finish; " + this.Outcome(finished, before));
    }

    /// <summary>
    /// An unmatched rollback-failure event shares the timeout's fail-closed path and
    /// must not stop a valid empty journal either.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task UnmatchedRollbackFailure_OnEmptyValidJournal_LetsTheWorkflowFinish()
    {
        var workflowId = await this.StartUntilAsync(
                saga => saga.CompensationJournalSchemaVersion == 1
                    && saga.CompensationJournal.Count == 0
                    && saga.CompensationJournalSequence == 0
                    && saga.ForwardDispatchClaims.Count == 1
                    && saga.CompensationFailureMessage is null,
                UnmatchedRollbackGate.Arm,
                nameof(GateForwardStep))
            .ConfigureAwait(false);

        var before = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await this.DeliverAsync(new UnmatchedRollbackTimeoutProofRollbackFailed(
                workflowId,
                Guid.NewGuid(),
                17,
                nameof(InvalidOperationException),
                "unmatched rollback failure",
                StackTrace: null,
                DateTimeOffset.UtcNow))
            .ConfigureAwait(false);

        var afterFailure = await this.LoadAsync(workflowId).ConfigureAwait(false);
        await Assert.That(afterFailure!.CompensationOutcomeUnknown).IsFalse()
            .Because(this.Outcome(afterFailure, before));
        await Assert.That(afterFailure.Phase).IsNotEqualTo(UnmatchedRollbackTimeoutProofPhase.Failed)
            .Because(this.Outcome(afterFailure, before));

        UnmatchedRollbackGate.Release(workflowId, nameof(GateForwardStep));

        var finished = await this.WaitUntilFinishedAsync(workflowId).ConfigureAwait(false);
        await Assert.That(this.host.Invocations.CountFor(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), workflowId))).IsEqualTo(1)
            .Because("later forward work must still run; " + this.Outcome(finished, before));
        await Assert.That(finished).IsNull()
            .Because("the workflow must complete");
    }

    private async Task<Guid> StartFailingUntilInverseAsync()
    {
        return await this.StartUntilAsync(
                saga => saga.CompensationJournal.Any(entry => entry.Status == "InProgress")
                    && saga.CompensationOutcomeUnknown == false
                    && saga.CompensationFailureMessage is null,
                (id, _) =>
                {
                    UnmatchedRollbackFailures.Arm(id);
                    UnmatchedRollbackGate.Arm(id, nameof(UndoGateStep));
                },
                nameof(UndoGateStep))
            .ConfigureAwait(false);
    }

    private async Task<Guid> StartUntilAsync(
        Func<UnmatchedRollbackTimeoutProofSaga, bool> ready,
        Action<Guid, string> arm,
        string waitedStep)
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        arm(workflowId, waitedStep);

        await using var scope = this.host.Host.Services.CreateAsyncScope();
        var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
        await bus.PublishAsync(new StartUnmatchedRollbackTimeoutProofCommand(
                workflowId,
                new UnmatchedRollbackState { WorkflowId = workflowId }))
            .ConfigureAwait(false);

        var invocation = UnmatchedRollbackGate.Invocation(waitedStep, workflowId);
        var saga = await this.PollAsync(
                () => this.LoadAsync(workflowId),
                candidate => ready(candidate) && this.host.Invocations.CountFor(invocation) >= 1,
                TimeSpan.FromSeconds(30))
            .ConfigureAwait(false);
        await Assert.That(saga).IsNotNull()
            .Because(
                "the saga must reach the armed point with a valid journal before the foreign message is published. "
                + "Invocations: " + string.Join(", ", this.host.Invocations.Invocations));
        return workflowId;
    }

    private async Task DeliverAsync(object message)
    {
        var published = await this.host.Host
            .TrackActivity()
            .Timeout(TimeSpan.FromSeconds(30))
            .DoNotAssertOnExceptionsDetected()
            .PublishMessageAndWaitAsync(message)
            .ConfigureAwait(false);

        ITrackedSession delivered = published;
        if (!WasExecuted(published, message.GetType()))
        {
            delivered = await published.PlayScheduledMessagesAsync(TimeSpan.FromSeconds(30))
                .ConfigureAwait(false);
        }

        var executed = string.Join(
            ", ",
            delivered.Executed.AllMessages().Select(executedMessage => executedMessage.GetType().Name));
        await Assert.That(WasExecuted(delivered, message.GetType())).IsTrue()
            .Because("the published message must be executed by the saga handler. Executed: " + executed);
    }

    private static bool WasExecuted(ITrackedSession session, Type messageType) =>
        session.Executed.AllMessages().Any(message => message.GetType() == messageType);

    private async Task<UnmatchedRollbackTimeoutProofSaga?> WaitUntilFinishedAsync(Guid workflowId)
    {
        var sw = Stopwatch.StartNew();
        UnmatchedRollbackTimeoutProofSaga? latest = await this.LoadAsync(workflowId).ConfigureAwait(false);
        while (sw.Elapsed < TimeSpan.FromSeconds(30))
        {
            latest = await this.LoadAsync(workflowId).ConfigureAwait(false);
            var resumed = this.host.Invocations.Invocations.Any(name =>
                name.StartsWith(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), workflowId), StringComparison.Ordinal)
                || name.StartsWith(UnmatchedRollbackGate.Invocation(nameof(UndoGateStep), workflowId) + ":resumed", StringComparison.Ordinal));
            if (latest is null && resumed)
            {
                return null;
            }

            if (latest?.Phase == UnmatchedRollbackTimeoutProofPhase.Failed
                && latest.CompensationOutcomeUnknown)
            {
                return latest;
            }

            await Task.Delay(100).ConfigureAwait(false);
        }

        return latest;
    }

    private async Task<T?> PollAsync<T>(
        Func<Task<T?>> load,
        Func<T, bool> ready,
        TimeSpan budget)
        where T : class
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < budget)
        {
            var value = await load().ConfigureAwait(false);
            if (value is not null && ready(value))
            {
                return value;
            }

            await Task.Delay(50).ConfigureAwait(false);
        }

        return null;
    }

    private async Task<UnmatchedRollbackTimeoutProofSaga?> LoadAsync(Guid workflowId)
    {
        await using var query = this.host.Store.QuerySession();
        return await query.LoadAsync<UnmatchedRollbackTimeoutProofSaga>(workflowId).ConfigureAwait(false);
    }

    private string Outcome(
        UnmatchedRollbackTimeoutProofSaga? saga,
        UnmatchedRollbackTimeoutProofSaga? before)
    {
        if (saga is null)
        {
            return "saga document was removed. Invocations: " + string.Join(", ", this.host.Invocations.Invocations);
        }

        return "phase=" + saga.Phase
            + " unknown=" + saga.CompensationOutcomeUnknown
            + " message=" + saga.CompensationFailureMessage
            + " journal=" + string.Join(
                ",",
                saga.CompensationJournal.Select(entry => entry.Sequence + ":" + entry.Status))
            + " beforeMessage=" + before?.CompensationFailureMessage
            + " invocations=" + string.Join(", ", this.host.Invocations.Invocations);
    }
}
