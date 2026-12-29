using System.Collections.Concurrent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConcurrentTypedAdmissionsConserveEveryTicketWhileCapacityReopens(bool relaxed)
    {
        const int concurrency = 2;
        const int pending = 4;
        const int producers = 16;
        var fixture = Compile(relaxed ? PoolOrdering.TenantRotationRelaxedPriority : PoolOrdering.TenantRotation);
        var clock = new FakeTimeProvider(Start);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var offer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<(string Input, Guid WorkId)>();
        int active = 0;
        var worker = Bind(fixture, async (context, input, cancellationToken) =>
        {
            int running = Interlocked.Increment(ref active);
            try
            {
                if (running > concurrency)
                {
                    throw new InvalidOperationException("Local execution exceeded the configured worker limit.");
                }

                handled.Enqueue((input, context.WorkId));
                if (input is "hold-a" or "hold-b")
                {
                    HandleTrySetResult(started, running);

                    await release.Task.WaitAsync(cancellationToken);
                }
                else
                {
                    await Task.Yield();
                }

                return input;
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        });

        var limits = Limits(pending, pending, concurrency);
        if (relaxed)
        {
            limits["shared"] = limits["shared"] with { RelaxedStripeCount = 16 };
        }

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostLocalExecution(fixture.Service, worker, limits);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        using var watchdog = new CancellationTokenSource(Timeout);
        var ct = watchdog.Token;
        var blockers = new[] { Request("hold-a", "hold-a", clock), Request("hold-b", "hold-b", clock) }
            .Select(request => (Request: request, Admission: dispatcher.TryDispatch(fixture.First, request, ct))).ToArray();

        try
        {
            await started.Task.WaitAsync(ct);
            var requests = Enumerable.Range(0, producers)
                .Select(index => Request($"tenant-{index % 4}", $"work-{index}", clock)).ToArray();
            var contenders = requests.Select(async request =>
            {
                await offer.Task.WaitAsync(ct);
                return (Request: request, Admission: dispatcher.TryDispatch(fixture.First, request, ct));
            }).ToArray();
            offer.SetResult();
            var firstWave = await Task.WhenAll(contenders).WaitAsync(ct);
            var accepted = firstWave.Where(entry => entry.Admission.Outcome == LocalAdmissionOutcome.Accepted).ToArray();
            var denied = firstWave.Where(entry => entry.Admission.Outcome == LocalAdmissionOutcome.PoolFull).ToArray();
            await Assert.That(accepted.Length).IsEqualTo(pending);
            await Assert.That(denied.Length).IsEqualTo(producers - pending);
            await Assert.That(denied.All(entry => entry.Admission.Ticket is null)).IsTrue();
            await Assert.That(handled.Select(entry => entry.Input)).IsEquivalentTo(["hold-a", "hold-b"]);

            release.SetResult();
            var readmitted = await Task.WhenAll(denied.Select(async entry =>
                (entry.Request, Admission: await AdmitWhenAvailableAsync(entry.Request)))).WaitAsync(ct);
            var admitted = blockers.Concat(accepted).Concat(readmitted).ToArray();
            await Task.WhenAll(admitted.Select(async entry =>
                await Assert.That(await Completion(entry.Admission)).IsEqualTo(entry.Request.Input))).WaitAsync(ct);
            await Assert.That(admitted.Select(entry => TestValue.Required(entry.Admission.Ticket).WorkId).Distinct().Count())
                .IsEqualTo(producers + concurrency);
            await Assert.That(handled.Count).IsEqualTo(admitted.Length);
            await Assert.That(handled.ToArray()).IsEquivalentTo(
                admitted.Select(entry => (entry.Request.Input, TestValue.Required(entry.Admission.Ticket).WorkId)));
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync();
        }

        async Task<LocalAdmission<string>> AdmitWhenAvailableAsync(LocalDispatchRequest<string> request)
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var result = dispatcher.TryDispatch(fixture.First, request, ct);
                if (result.Outcome != LocalAdmissionOutcome.PoolFull)
                {
                    return result;
                }

                await Task.Yield();
            }
        }

        static void HandleTrySetResult(TaskCompletionSource started, int running)
        {
            if (running == concurrency)
            {
                started.TrySetResult();
            }
        }
    }
}
