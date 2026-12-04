using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Strategos.Execution;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task HostedLocalPoolRetiresActiveSlotsAndDrainsAtZeroOnStop()
    {
        const string pool = "shared";
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, token) =>
        {
            if (input is "first" or "second")
            {
                (input == "first" ? firstEntered : secondEntered).TrySetResult();
                await release.Task.WaitAsync(token);
            }

            return input;
        });
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddStrategosHostProfile(HostProfile.Development);
        var limits = Limits(1, 1, 2);
        limits[pool] = limits[pool] with { Observation = new(1, 1, 2) };
        builder.Services.AddStrategosLocalExecution(fixture.Service, worker, limits);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        using var deadline = new CancellationTokenSource(Timeout);
        var ct = deadline.Token;
        await host.StartAsync(ct);
        var local = host.Services.GetRequiredService<LocalDispatcher>();

        try
        {
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(2, 0, 2));
            Assert.Throws<ArgumentException>(() => local.SetPoolConcurrencyTarget("uncompiled", 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => local.SetPoolConcurrencyTarget(pool, -1));
            Assert.Throws<ArgumentOutOfRangeException>(() => local.SetPoolConcurrencyTarget(pool, 3));

            local.SetPoolConcurrencyTarget(pool, 0);
            var first = local.TryDispatch(fixture.First, Request("a", "first", clock), ct);
            await Assert.That(first.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 0, 2));
            await Assert.That(local.TryDispatch(fixture.First, Request("b", "second", clock), ct).Outcome)
                .IsEqualTo(LocalAdmissionOutcome.PoolFull);

            local.SetPoolConcurrencyTarget(pool, 1);
            await firstEntered.Task.WaitAsync(ct);
            var second = local.TryDispatch(fixture.First, Request("b", "second", clock), ct);
            await Assert.That(second.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(1, 1, 2));

            local.SetPoolConcurrencyTarget(pool, 2);
            await secondEntered.Task.WaitAsync(ct);
            local.SetPoolConcurrencyTarget(pool, 0);
            var pending = local.TryDispatch(fixture.First, Request("c", "pending", clock), ct);
            await Assert.That(pending.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 2, 2));
            var snapshot = local.ReadPoolWorkers(pool)!;
            await Assert.That(snapshot.Idle).IsEqualTo(0);
            await Assert.That(snapshot.Draining).IsEqualTo(2);
            await Assert.That(snapshot.Active.Select(work => work.WorkId).ToHashSet()
                .SetEquals([first.Ticket!.WorkId, second.Ticket!.WorkId])).IsTrue();
            release.TrySetResult();
            await Assert.That(await Completion(first)).IsEqualTo("first");
            await Assert.That(await Completion(second)).IsEqualTo("second");
            while (local.ReadPoolConcurrency(pool).Active != 0)
            {
                await Task.Delay(1, ct);
            }

            await Assert.That(pending.Ticket!.Completion.IsCompleted).IsFalse();
            await host.StopAsync(ct);
            await Assert.That(await Completion(pending)).IsEqualTo("pending");
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 0, 2));
            await Assert.That(local.ReadPoolWorkers(pool)!.Active.Count).IsEqualTo(0);
            await Assert.That(local.TryDispatch(fixture.First, Request("d", "after-stop", clock), ct).Outcome)
                .IsEqualTo(LocalAdmissionOutcome.Stopped);
            Assert.Throws<InvalidOperationException>(() => local.SetPoolConcurrencyTarget(pool, 1));
        }
        finally
        {
            release.TrySetResult();
        }
    }
}
