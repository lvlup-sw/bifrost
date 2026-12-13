using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using System.Text.Json;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ImperativeEvolutionResumesOnlyWithThePinnedExecutableAndReaders(bool method)
    {
        var schema = "p" + Guid.NewGuid().ToString("N");
        WorkflowActivation original;
        DurableSignalTimeout wake;
        WorkflowRunDocument waiting;
        await using (var first = await OpenReminderAsync(method, schema))
        {
            original = Deployment(first);
            (wake, waiting) = await AwaitReminderPaymentAsync(first, 1, 7);
            await Assert.That(wake.Run.ActivationId).IsEqualTo(original.Manifest.Identity);
            await VerifyReminderResultAsync(first, wake.Run);
        }

        var next = new ObservedBindings(ReminderBindings(method));
        var graph = UpgradedReminder(method);
        var old = new ObservedBindings(ReminderBindings(method));
        var loaded = new FixtureBindings(original.Coordinator, original.Manifest.CoordinatorArtifact,
            (binding, args, _) => old.Invoke(binding, args));
        var replacement = new FixtureBindings(original.Coordinator, Digest("replacement"));
        await using (var missing = await OpenUpgradeAsync(method, schema, graph, next))
        {
            var current = Deployment(missing);
            await Assert.That(current.Manifest.GraphDigest).IsNotEqualTo(original.Manifest.GraphDigest);
            await Assert.That(current.Manifest.CoordinatorArtifact).IsNotEqualTo(original.Manifest.CoordinatorArtifact);
            await Assert.That(() => new WorkflowActivation(original.Manifest, original.Coordinator, replacement)).Throws<ArgumentException>();
            await Assert.That(() => new WorkflowActivation(original.Manifest, original.Coordinator, new ReplacementReaders(loaded)))
                .Throws<ArgumentException>();
            await Assert.That(() => new WorkflowActivation(original.Manifest, current.Coordinator, loaded)).Throws<ArgumentException>();
            var rejected = await Assert.ThrowsAsync<InvalidOperationException>(() => missing.Coordinator.ExpireSignalAsync(wake));
            await Assert.That(rejected!.Message).Contains("original workflow executable");
            await Assert.That((await ReadSignalCursorAsync(missing, wake.CursorId))!.Outcome).IsNull();
            var unchanged = (await missing.ReadRunAsync(wake.Run))!;
            await Assert.That(unchanged.Revision).IsEqualTo(waiting.Revision);
            await Assert.That(unchanged.CursorId).IsEqualTo(waiting.CursorId);
            await Assert.That(unchanged.ActivationManifest).IsEqualTo(waiting.ActivationManifest);
            await Assert.That(JsonElement.DeepEquals(unchanged.State, waiting.State)).IsTrue();
            await VerifyReminderResultAsync(missing, wake.Run);
            await Assert.That(next.Calls).IsEmpty();
            await Assert.That(old.Calls).IsEmpty();
        }

        var retained = new WorkflowActivation(original.Manifest, original.Coordinator, loaded);
        await using var restarted = await OpenUpgradeAsync(method, schema, graph, next, retained);
        var result = await restarted.Coordinator.ExpireSignalAsync(wake);
        await Assert.That(result.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        var terminal = (await restarted.ReadRunAsync(wake.Run))!;
        await Assert.That(terminal.Run).IsEqualTo(waiting.Run);
        await Assert.That(terminal.ActivationManifest).IsEqualTo(waiting.ActivationManifest);
        await Assert.That(terminal.State.Deserialize(Probe.Metadata<Invoice>())).IsEqualTo(
            Probe.Issued with { Status = "overdue", CollectionId = Probe.Sent.MessageId });
        await Assert.That(old.Calls.Single().Id).IsEqualTo("invoice.overdue");
        await Assert.That(next.Calls).IsEmpty();
        await Assert.That((await restarted.Coordinator.ExpireSignalAsync(wake)).Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        await Assert.That((await restarted.ReadRunAsync(wake.Run))!.Revision).IsEqualTo(terminal.Revision);
        await VerifyReminderResultAsync(restarted, wake.Run);
        var (fresh, _) = await AwaitReminderPaymentAsync(restarted, 2, 5);
        await Assert.That(fresh.Run.ActivationId).IsEqualTo(Deployment(restarted).Manifest.Identity);
        await Assert.That((await restarted.Coordinator.ExpireSignalAsync(fresh)).Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        var currentRun = (await restarted.ReadRunAsync(fresh.Run))!;
        await Assert.That(currentRun.State.GetProperty("status").GetString()).IsEqualTo("escalated");
        await Assert.That(next.Calls.Count(c => c.Id == "invoice.overdue")).IsEqualTo(1);
        await Assert.That(old.Calls.Count).IsEqualTo(1);
        await VerifyReminderResultAsync(restarted, fresh.Run);
    }
}
