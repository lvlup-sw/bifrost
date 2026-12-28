using System.Diagnostics;
using Bifrost.Durable.Workflow.Effects;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "160")]
    public async Task DeploymentReplayKeepsEffectIdentity()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var receiver = await EffectReceiver.StartAsync(token);
        var principal = CommandPrincipal();
        var key = RoomCommand();
        var input = "invoice"u8.ToArray();
        Guid id;
        await using (var v1 = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var accepted = await v1.Effects.SubmitSharedAsync(principal, key, input, token);
            id = accepted.CommandId;
            var first = await v1.Effects.ClaimSharedAsync(principal, key.Queue, id, TimeSpan.FromMinutes(1), token);
            var result = await receiver.SendAsync(first.CommandId, token);
            await v1.Effects.CompleteSharedAsync(principal, key.Queue, first, System.Text.Encoding.UTF8.GetBytes(result), token);
        }

        await using var v2 = await Fixture.StartAsync(effects: true, connectionString: CommandConnection, coordinatorArtifact: Digest("v2"));
        var replay = await v2.Effects.SubmitSharedAsync(principal, key with { Deployment = "v2" }, input, token);
        await Assert.That(replay.CommandId).IsEqualTo(id);
        await Assert.That(replay.Deployment).IsEqualTo("v1");
        var retry = await v2.Effects.ClaimSharedAsync(principal, key.Queue, replay.CommandId, TimeSpan.FromMinutes(1), token);
        await Assert.That(retry.Owner).IsNull();
        await Assert.That(retry.Status).IsEqualTo(SharedCommandStatus.Succeeded);
        var bytes = await v2.Effects.ReadSharedResultAsync(principal, key.Queue, id, token);
        await Assert.That(System.Text.Encoding.UTF8.GetString(bytes ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo("accepted:" + id.ToString("N"));
        await Assert.That(receiver.Requests.Length).IsEqualTo(1);
        await Assert.That(await receiver.CountAsync(token)).IsEqualTo(1L);
    }

    // Simulate a duplicate transport delivery under the cooperating receiver contract.
    [Test]
    [Property("Consumer", "162")]
    public async Task ShutdownAfterExternalCommit()
    {
        const string variable = "BIFROST_TEST_PENDING_SEND";
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(variable) is { } destination)
        {
            using var http = new HttpClient();
            using var response = await http.PostAsync(new Uri(destination), null, token);
            throw new InvalidOperationException($"Unexpected reply {response.StatusCode}");
        }

        foreach (var mode in new[] { "hold", "unkeyed" })
        {
            await using var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
            await using var receiver = await EffectReceiver.StartAsync(token);
            var (_, claim) = await StartEffectVisitAsync(fixture);
            var intent = NewEffect(mode);
            var grant = await fixture.Effects.AuthorizeExternalAsync(claim, intent, token);
            await Assert.That(grant.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var effect = grant.Case!;
            var info = new ProcessStartInfo("dotnet") { UseShellExecute = false };
            info.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
            info.ArgumentList.Add("--treenode-filter");
            info.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/" + nameof(ShutdownAfterExternalCommit));
            info.Environment[variable] = new Uri(receiver.Address, $"/{effect.Id:D}?action={mode}").AbsoluteUri;
            using var sender = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(info)!;
            try
            {
                await receiver.Committed.WaitAsync(token);
                await Assert.That(sender.HasExited).IsFalse();
            }
            finally
            {
                ReleaseResources(sender);
                await sender.WaitForExitAsync(token);
            }

            var recovery = await fixture.Effects.AuthorizeExternalAsync(claim, intent, token);
            await Assert.That(recovery.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            await Assert.That(recovery.Case!.Id).IsEqualTo(effect.Id);
            WorkflowEffectObservation observation;
            if (mode == "hold")
            {
                observation = new WorkflowEffectObservation.Applied(await receiver.SendAsync(effect.Id, token));
            }
            else
            {
                observation = new WorkflowEffectObservation.Unknown("Response lost and no lookup available.");
            }

            var saved = await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, observation, token);
            await Assert.That(saved.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            var retry = await fixture.Effects.AuthorizeExternalAsync(claim, intent, token);
            await Assert.That(retry.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            await Assert.That(retry.Case!.Observation).IsEqualTo(observation);
            await Assert.That(receiver.Requests.Length).IsEqualTo(mode == "hold" ? 2 : 1);
            await Assert.That(await receiver.CountAsync(token)).IsEqualTo(1L);
        }

        static void ReleaseResources(Process sender)
        {
            if (!sender.HasExited) sender.Kill(entireProcessTree: true);
        }
    }
}
