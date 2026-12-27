using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "107")]
    public async Task AcquiredTriggerSurvivesExit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var token = timeout.Token;
        const string variable = "BIFROST_TEST_TRIGGER_BARRIER";
        if (Environment.GetEnvironmentVariable(variable) is { } barrier)
        {
            await using var source = DataSource();
            var journal = new PostgresWorkflowScheduleJournal(source);
            await journal.InitializeAsync(token);
            var instant = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
            var schedule = ScheduleAt(instant);
            await journal.RegisterAsync(schedule, cancellationToken: token);
            var state = await journal.ReadScheduleAsync(schedule.Scope, token);
            await journal.ReconcileAsync((state ?? throw new InvalidOperationException("Expected non-null value.")).Wake ?? throw new InvalidOperationException("Expected non-null value."), instant, token);
            var acquired = await journal.ClaimAsync(schedule.Scope.Service, instant, Lease, token);
            await File.WriteAllTextAsync(barrier + ".tmp", JsonSerializer.Serialize(acquired), token);
            File.Move(barrier + ".tmp", barrier);
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }

        var directory = Directory.CreateTempSubdirectory("bifrost-trigger-");
        var path = Path.Combine(directory.FullName, "acquired");
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                typeof(ScheduleJournalTests).Assembly.Location, "--treenode-filter",
                "/*/*/ScheduleJournalTests/" + nameof(AcquiredTriggerSurvivesExit),
            },
            Environment = { [variable] = path },
        };
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            while (!File.Exists(path))
            {
                if (process.HasExited) throw new InvalidOperationException("Scheduler exited before acquiring the trigger.");
                await Task.Delay(20, token);
            }

            process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync(token);
            await Assert.That(process.ExitCode).IsNotEqualTo(0);
            var old = JsonSerializer.Deserialize<ScheduleDeliveryClaim>(await File.ReadAllTextAsync(path, token)) ?? throw new InvalidOperationException("Expected non-null value.");
            var service = old.Occurrence.Scope.Service;
            await using var reopened = DataSource();
            var peer = new PostgresWorkflowScheduleJournal(reopened);
            await Assert.That(await peer.ClaimAsync(service, old.ExpiresAt.AddMilliseconds(-1), Lease, token)).IsNull();
            var wait = old.ExpiresAt - DateTimeOffset.UtcNow;
            if (wait > TimeSpan.Zero) await Task.Delay(wait + TimeSpan.FromMilliseconds(5), token);
            var now = DateTimeOffset.UtcNow;
            var next = (await peer.ClaimAsync(service, now, Lease, token)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(next.Occurrence.Id).IsEqualTo(old.Occurrence.Id);
            await Assert.That(next.Token).IsNotEqualTo(old.Token);
            await Assert.That(await peer.SettleAsync(old, ScheduleSettlement.Delivered, now, cancellationToken: token)).IsFalse();
            await Assert.That(await peer.SettleAsync(next, ScheduleSettlement.Delivered, now, cancellationToken: token)).IsTrue();
            await Assert.That(await peer.ClaimAsync(service, now + Lease, Lease, token)).IsNull();
            await Assert.That(((await peer.ReadOccurrenceAsync(old.Occurrence.Scope, old.Occurrence.Id, token)) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
                .IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
            directory.Delete(recursive: true);
        }
    }
}
