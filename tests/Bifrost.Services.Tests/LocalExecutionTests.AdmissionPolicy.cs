using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    [Arguments(PoolOrdering.PoolWidePriority)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task PriorityWatermarksShedAcrossTenantsAndNeverWait(PoolOrdering ordering)
    {
        var service = Service.Create("shed");
        var pool = service.Pool("shared").PendingCapacity(100, 1, 100).OrderBy(ordering);
        var declaration = service.Job("one", 1, ValueSchema, ValueSchema).In(pool).Handler("one");
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = TypedJob<string, string>.From(declaration);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "one", Echo).Build();
        var clock = new FakeTimeProvider(Start);
        var limits = Limits(100, 100, 1);
        limits["shared"] = limits["shared"] with { PriorityAdmission = new(), TerminalHistoryCapacity = 4 };
        await using var local = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, clock);
        local.SetPoolConcurrencyTarget("shared", 0);
        try
        {
            for (int n = 0; n < 100; ++n)
            {
                await HandleRequestAsync(job, clock, local, n);
            }

            foreach (var cls in Enum.GetValues<PoolWorkClass>())
            {
                var request = Request("c", "full", clock) with { Class = cls };
                await Assert.That(local.TryDispatch(job, request).Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
                await Assert.That(local.TryDispatchRetained(job, request, LocalCommandJson.Default.String).Outcome)
                    .IsEqualTo(LocalAdmissionOutcome.PoolFull);
                var outcome = local.DispatchAsync(job, request);
                await Assert.That(outcome.IsCompletedSuccessfully).IsTrue();
                await Assert.That((await outcome).Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
            }
        }
        finally
        {
            await local.AbortAsync();
        }

        static async ValueTask HandleRequestAsync(
            TypedJob<string, string> job,
            FakeTimeProvider clock,
            LocalDispatcher local,
            int n)
        {
            var cls = n switch { 89 or 90 => PoolWorkClass.Batch, 94 or 95 => PoolWorkClass.Default, _ => PoolWorkClass.Interactive };
            var request = Request(n % 2 == 0 ? "a" : "b", "job", clock) with { Class = cls };
            var result = local.TryDispatch(job, request);
            if (n is 90 or 95)
            {
                await Assert.That(result.Outcome).IsEqualTo(LocalAdmissionOutcome.WatermarkExceeded);
                var asyncResult = local.DispatchAsync(job, request);
                await Assert.That(asyncResult.IsCompletedSuccessfully).IsTrue();
                await Assert.That((await asyncResult).Outcome).IsEqualTo(LocalAdmissionOutcome.WatermarkExceeded);
                await Assert.That(local.TryDispatchRetained(job, request, LocalCommandJson.Default.String).Outcome)
                    .IsEqualTo(LocalAdmissionOutcome.WatermarkExceeded);
                result = local.TryDispatch(job, request with { Class = PoolWorkClass.Interactive });
            }

            await Assert.That(result.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }
    }

    [Test]
    public async Task PriorityAdmissionRequiresAnExplicitOrderingAndRejectsKeyedRoutes()
    {
        foreach (var ordering in Enum.GetValues<PoolOrdering>())
        {
            foreach (bool withKey in new[] { false, true })
            {
                var service = Service.Create("setup");
                var pool = service.Pool("shared").OrderBy(ordering);
                static string Key(string value) => value;
                ProcessWithKey(withKey, pool);
                var declaration = service.Job("one", 1, ValueSchema, ValueSchema).In(pool).Handler("one");
                var compiled = ServiceCompiler.Compile(service.Build()).Service;
                if (await ProcessWithKeyAsync(withKey, compiled))
                {
                    continue;
                }

                var job = TypedJob<string, string>.From(declaration);
                var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "one", Echo).Build();
                var limits = Limits(4, 4, 1);
                limits["shared"] = limits["shared"] with { PriorityAdmission = new(), FairnessKey = withKey ? new() { Pending = 1, Concurrency = 1 } : null };
                LocalDispatcher Open() => new(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null,
                    withKey ? [LocalFairnessBinding.Create("shared", "key", ValueSchema, Key)] : []);
                HandleProcessWithKey(ordering, withKey, compiled, worker, limits);
            }
        }

        static void ProcessWithKey(bool withKey, PoolBuilder pool)
        {
            if (withKey) pool.FairnessKey("key", ValueSchema, Key);
        }

        static void HandleProcessWithKey(
            PoolOrdering ordering,
            bool withKey,
            CompiledService? compiled,
            BoundWorker? worker,
            Dictionary<string, LocalPoolLimits> limits)
        {
            if (withKey || ordering is PoolOrdering.FirstInFirstOut or PoolOrdering.TenantRotation)
            {
                Assert.Throws<ArgumentException>(() => Open());
            }
            else
            {
                limits["shared"] = limits["shared"] with { PriorityAdmission = new() { Batch = 0.96, Default = 0.95, Interactive = 1 } };
                Assert.Throws<ArgumentException>(() => Open());
            }
        }

        static async ValueTask<bool> ProcessWithKeyAsync(bool withKey, CompiledService? compiled)
        {
            if (compiled is not null)
            {
                return false;
            }

            await Assert.That(withKey).IsTrue();
            return true;
        }
    }

    // The last registered callback runs before the attempt's linked callback.
    [Test]
    public async Task CancellationStopsRetryBeforeLinkedCallbacksReachTheHandler()
    {
        var (graph, handle, typed) = PipelineGraph();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int calls = 0;
        builder.Services.AddBifrost(graph, LocalCommandJson.Default.Options).UseLocalExecution()
            .BindPipeline(handle, async (_, input, _, _) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    entered.SetResult();
                    await release.Task.WaitAsync(Timeout);
                    throw new IOException("Failure after caller cancellation.");
                }

                return input;
            }, [], new() { MaximumAttempts = 2, Budget = TimeSpan.FromMinutes(1), Delay = TimeSpan.Zero, ShouldRetry = _ => true });
        using var host = builder.Build();
        await host.StartAsync();
        using var caller = new CancellationTokenSource();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        var ticket = dispatcher.TryDispatch(typed, Request("tenant", "work", TimeProvider.System), caller.Token).Ticket!;
        await entered.Task.WaitAsync(Timeout);

        using var resumeCallbacks = new ManualResetEventSlim();
        using var registration = caller.Token.Register(() => resumeCallbacks.Wait(Timeout));
        Task cancellation = caller.CancelAsync();
        try
        {
            release.SetResult();
            await Assert.That(async () => await ticket.Completion.WaitAsync(Timeout)).Throws<OperationCanceledException>();
            await Assert.That(calls).IsEqualTo(1);
        }
        finally
        {
            resumeCallbacks.Set();
            await cancellation.WaitAsync(Timeout);
        }
    }

    [Test]
    [Arguments("graceful", 2)]
    [Arguments("deadline", 1)]
    [Arguments("abort", 1)]
    public async Task HostDeadlineAndAbortSuppressRetryWhileGracefulDrainFinishes(string mode, int expectedCalls)
    {
        var (graph, handle, typed) = PipelineGraph();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int calls = 0;
        builder.Services.AddBifrost(graph, LocalCommandJson.Default.Options).UseLocalExecution()
            .BindPipeline(handle, async (_, input, _, _) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(Timeout);
                    throw new IOException("Failure after stop.");
                }

                return input;
            }, [], new() { MaximumAttempts = 2, Budget = TimeSpan.FromMinutes(1), Delay = TimeSpan.Zero, ShouldRetry = _ => true });
        using var host = builder.Build();
        await host.StartAsync();
        var local = host.Services.GetRequiredService<LocalDispatcher>();
        var ticket = local.TryDispatch(typed, Request("tenant", "attempt", TimeProvider.System)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await entered.Task.WaitAsync(Timeout);
            using var stop = new CancellationTokenSource();
            var stopping = mode == "abort" ? local.AbortAsync() : host.StopAsync(stop.Token);
            if (mode == "deadline")
            {
                await ProcessStopAsync(stop, stopping);
            }

            release.TrySetResult();
            if (mode != "deadline") await stopping.WaitAsync(Timeout);
            try
            {
                await ticket.Completion.WaitAsync(Timeout);
            }
            catch (OperationCanceledException) when (mode != "graceful")
            {
            }

            await Assert.That(calls).IsEqualTo(expectedCalls);
            await Assert.That(ticket.Completion.IsCanceled).IsEqualTo(mode != "graceful");
        }
        finally
        {
            release.TrySetResult();
        }

        static async ValueTask ProcessStopAsync(CancellationTokenSource stop, Task stopping)
        {
            await stop.CancelAsync();
            try
            {
                await stopping.WaitAsync(Timeout);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
