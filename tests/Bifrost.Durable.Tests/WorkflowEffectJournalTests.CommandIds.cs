using System.Diagnostics;
using System.Globalization;

using Bifrost.Durable.Workflow.Effects;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "170")]
    public async Task DistributedIdsSurviveClonedHosts()
    {
        const string childFile = "BIFROST_ID_PROBE";
        const string clockValue = "BIFROST_ID_CLOCK";
        const int count = 250_000;
        if (Environment.GetEnvironmentVariable(childFile) is { } output)
        {
            var time = DateTimeOffset.Parse(Environment.GetEnvironmentVariable(clockValue) ?? throw new InvalidOperationException("Expected non-null value."), CultureInfo.InvariantCulture);
            var clock = new FakeTimeProvider(time);
            await using var host = await Fixture.StartAsync(effects: true, connectionString: CommandConnection, configureProducer: services =>
                services.AddSingleton<TimeProvider>(clock));
            var bytes = new byte[count * 16];
            for (int i = 0; i < count; i++)
            {
                WorkflowEffectJournal.NewCommandId().TryWriteBytes(bytes.AsSpan(i * 16, 16));
            }

            await File.WriteAllBytesAsync(output, bytes);
            return;
        }

        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var unique = new HashSet<Guid>(count * 4);
        foreach (var year in new[] { 2026, 2025 })
        {
            var replicas = await Task.WhenAll(GenerateAsync(year), GenerateAsync(year));
            foreach (var replica in replicas)
            {
                await Assert.That(replica.Length).IsEqualTo(count * 16);
                ProcessReplica(unique, replica);
            }
        }

        await Assert.That(unique.Count).IsEqualTo(1_000_000);
        await Assert.That(unique.Contains(Guid.Empty)).IsFalse();
        await using var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var key = RoomCommand();
        var actor = CommandPrincipal();
        var first = await fixture.Effects.SubmitSharedAsync(actor, key, "first"u8.ToArray());
        int calls = 0;
        var next = await fixture.Effects.SubmitSharedCoreAsync(actor, key with { BusinessKey = "other" },
            "other"u8.ToArray(), () => ++calls == 1 ? first.CommandId : Guid.NewGuid(), timeout.Token);
        await Assert.That(next.CommandId).IsNotEqualTo(first.CommandId);
        await Assert.That(calls).IsEqualTo(2);
        await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.Effects.SubmitSharedCoreAsync(actor,
            key with { BusinessKey = "third" }, "third"u8.ToArray(), () => first.CommandId, timeout.Token));

        async Task<byte[]> GenerateAsync(int year)
        {
            var path = Path.GetTempFileName();
            try
            {
                var info = new ProcessStartInfo("dotnet") { UseShellExecute = false };
                info.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
                info.ArgumentList.Add("--treenode-filter");
                info.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/" + nameof(DistributedIdsSurviveClonedHosts));
                info.Environment[childFile] = path;
                info.Environment[clockValue] = $"{year}-01-01T00:00:00Z";
                info.Environment["HOSTNAME"] = "clone";
                info.Environment["BIFROST_NODE_ID"] = "7";
                using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(info) ?? throw new InvalidOperationException("Expected non-null value.");
                try
                {
                    await child.WaitForExitAsync(timeout.Token);
                    await Assert.That(child.ExitCode).IsEqualTo(0);
                    return await File.ReadAllBytesAsync(path, timeout.Token);
                }
                finally
                {
                    ReleaseResources(child);
                }
            }
            finally
            {
                File.Delete(path);
            }

            static void ReleaseResources(Process child)
            {
                if (!child.HasExited) child.Kill(entireProcessTree: true);
            }
        }

        static void ProcessReplica(HashSet<Guid> unique, byte[] replica)
        {
            for (int i = 0; i < replica.Length; i += 16) unique.Add(new Guid(replica.AsSpan(i, 16)));
        }
    }
}
