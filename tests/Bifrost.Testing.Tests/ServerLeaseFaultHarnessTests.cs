// -----------------------------------------------------------------------
// <copyright file="ServerLeaseFaultHarnessTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Bifrost.Testing.Tests;

/// <summary>Verifies deterministic fault-injection checkpoints and credential capture in <see cref="ServerLeaseFaultHarness"/>.</summary>
public sealed class ServerLeaseFaultHarnessTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Verifies that <see cref="ServerLeaseFaultHarness.StopAt"/> captures credentials, aborts attempt 1 on interrupt, and lets attempt 2 pass cleanly.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task StopAtCapturesCredentialsAbortsInterruptedAttemptAndLetsRetryContinue()
    {
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterMemoWrite, attempt: 1);
        bool transportAborted = false;

        var attemptOneCreds = new CapturedLeaseCredentials(
            Tenant: "tenant-1",
            Scope: "order-1",
            InvocationId: "inv-1",
            WorkId: "work-1",
            EffectScope: "eff-1",
            LeaseToken: "token-attempt-1",
            Generation: 1,
            Attempt: 1);

        Task attemptOneTask = harness.ReachAsync(
            ServerLeaseCheckpoint.AfterMemoWrite,
            attemptOneCreds,
            onInterruptAbort: () => transportAborted = true).AsTask();

        var parked = await barrier.Reached.WaitAsync(TestTimeout);
        await Assert.That(parked.Checkpoint).IsEqualTo(ServerLeaseCheckpoint.AfterMemoWrite);
        await Assert.That(parked.Attempt).IsEqualTo(1);
        await Assert.That(parked.Credentials.LeaseToken).IsEqualTo("token-attempt-1");

        barrier.Interrupt();

        ServerLeaseInterruptedException? interrupted = null;
        try
        {
            await attemptOneTask.WaitAsync(TestTimeout);
        }
        catch (ServerLeaseInterruptedException ex)
        {
            interrupted = ex;
        }

        await Assert.That(interrupted).IsNotNull();
        await Assert.That(interrupted!.Checkpoint).IsEqualTo(ServerLeaseCheckpoint.AfterMemoWrite);
        await Assert.That(interrupted.Attempt).IsEqualTo(1);
        await Assert.That(transportAborted).IsTrue();

        var attemptTwoCreds = attemptOneCreds with { LeaseToken = "token-attempt-2", Attempt = 2 };
        await harness.ReachAsync(ServerLeaseCheckpoint.AfterMemoWrite, attemptTwoCreds);

        await Assert.That(harness.CapturedLeases.Count).IsEqualTo(2);
    }

    /// <summary>Verifies that <see cref="ServerLeaseBarrier.Continue"/> resumes the waiting attempt without invoking the abort callback.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ContinueReleasesWaitingAttemptWithoutAborting()
    {
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterEffectPermit, attempt: 2);
        bool aborted = false;

        var creds = new CapturedLeaseCredentials("t", "s", "i", "w", "e", "tok-2", 1, 2);
        Task paused = harness.ReachAsync(
            ServerLeaseCheckpoint.AfterEffectPermit,
            creds,
            onInterruptAbort: () => aborted = true).AsTask();

        var point = await barrier.Reached.WaitAsync(TestTimeout);
        await Assert.That(point.Attempt).IsEqualTo(2);
        barrier.Continue();

        await paused.WaitAsync(TestTimeout);
        await Assert.That(aborted).IsFalse();
    }
}
