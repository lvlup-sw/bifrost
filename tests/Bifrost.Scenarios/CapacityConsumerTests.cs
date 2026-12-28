using System.Collections.Concurrent;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Scenarios;

[Service("tenant-renderer")]
internal static partial class Renderer
{
    public static Pool Work { get; } = new("render") { PerTenantConcurrency = 10 };
    public static Job<string, string> Render { get; } = new("render", 1) { Pool = Work };
}

public sealed class CapacityConsumerTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    [Test]
    [Arguments(CapacityMode.Protected, 8)]
    [Arguments(CapacityMode.Elastic, 10)]
    public async Task ReturningOwnerTakesProtectedSlotsOrNextTwoReleases(CapacityMode mode, int hot)
    {
        var service = Renderer.CompiledService;
        var job = Renderer.Render.ToTypedJob();
        var running = new ConcurrentQueue<string>();
        var gates = Enumerable.Range(0, 16).Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        var starts = gates.Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        var worker = new WorkerBindings(service.Worker, service.Digest).Bind(job, Renderer.Render.HandlerKey, async (context, input, ct) =>
        {
            int index = int.Parse(input, System.Globalization.CultureInfo.InvariantCulture);
            running.Enqueue(context.Tenant);
            starts[index].SetResult();
            await gates[index].Task.WaitAsync(ct);
            return input;
        }).Build();
        var policy = new TenantCapacityPolicy(1, mode, 2, [new("A", 2, 10), new("B", 2, 10)]);
        await using var host = new LocalDispatcher(service.Dispatcher, worker, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["render"] = new() { Concurrency = 10, Pending = 32, PendingPerTenant = 32, Capacity = policy },
        });

        var all = new List<Task<string>>();
        void Submit(string tenant, int n) => all.Add((host.TryDispatch(job, new LocalDispatchRequest<string>(tenant,
            Guid.NewGuid(), new("render"), DateTimeOffset.UtcNow.AddMinutes(1), n.ToString(System.Globalization.CultureInfo.InvariantCulture))).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion);
        try
        {
            for (int i = 0; i < 12; ++i) Submit("A", i);
            await Task.WhenAll(starts.Take(hot).Select(signal => signal.Task)).WaitAsync(Timeout);
            await Assert.That(host.ReadPoolConcurrency("render").Active).IsEqualTo(hot);
            Submit("unregistered", 12);
            Submit("B", 13);
            Submit("B", 14);
            await Assert.That(host.ReadPoolConcurrency("render").Active).IsEqualTo(10);
            for (int i = 0; i < 2; ++i)
            {
                ProcessGates(mode, gates, i);
                await starts[13 + i].Task.WaitAsync(Timeout);
                await Assert.That(starts[12].Task.IsCompleted).IsFalse();
            }

            await Assert.That(running.Count(tenant => tenant == "A")).IsEqualTo(hot);
            await Assert.That(host.ReadPoolConcurrency("render").Active).IsEqualTo(10);
        }
        finally
        {
            foreach (var gate in gates) gate.TrySetResult();
            await Task.WhenAll(all).WaitAsync(Timeout);
        }

        static void ProcessGates(CapacityMode mode, TaskCompletionSource[] gates, int i)
        {
            if (mode == CapacityMode.Elastic) gates[i].SetResult();
        }
    }
}
