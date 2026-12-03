using Microsoft.Extensions.Hosting;

namespace Strategos.Execution;

internal sealed class LocalAutoscalingHost(LocalDispatcher dispatcher, IReadOnlyList<(string Pool, TimeSpan Interval)> plans,
    TimeProvider clock) : IHostedService, IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly List<ITimer> timers = [];
    private Task? stopped;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            if (this.stopped is not null || this.timers.Count != 0)
            {
                throw new InvalidOperationException("The local autoscaling host can start only once.");
            }

            foreach (var (pool, interval) in plans)
            {
                this.timers.Add(clock.CreateTimer(_ => dispatcher.EvaluatePoolAutoscaling(pool), null, interval, interval));
            }
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => this.StopTimers().WaitAsync(cancellationToken);

    public ValueTask DisposeAsync() => new(this.StopTimers());

    private Task StopTimers()
    {
        lock (this.gate)
        {
            return this.stopped ??= Task.WhenAll(this.timers.Select(timer => timer.DisposeAsync().AsTask()));
        }
    }
}
