using Bifrost.Concurrency;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.Execution;

internal sealed partial class LocalAutoscalingHost(LocalDispatcher dispatcher, IReadOnlyList<(string Pool, TimeSpan Interval)> plans,
    TimeProvider clock, ILogger<LocalAutoscalingHost> logger) : IHostedService, IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly List<ITimer> timers = [];
    private TaskCompletionSource? stopped;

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
                this.timers.Add(clock.CreateTimer(this.OnTimerTick, pool, interval, interval));
            }
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => this.StopTimers().WaitAsync(cancellationToken);

    public ValueTask DisposeAsync() => new(this.StopTimers());

    private void OnTimerTick(object? state)
    {
        if (state is string pool)
        {
            this.Evaluate(pool);
        }
    }

    private void Evaluate(string pool)
    {
        try
        {
            dispatcher.EvaluatePoolAutoscaling(pool);
        }
        catch (Exception error)
        {
            LogEvaluationFailure(logger, pool, error);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Local autoscaling will retry pool {Pool} at the next evaluation")]
    private static partial void LogEvaluationFailure(ILogger logger, string pool, Exception error);

    private Task StopTimers()
    {
        lock (this.gate)
        {
            return TrackedLoopOwner.StopOnceAsync(ref this.stopped, this.timers,
                static timers => Task.WhenAll(timers.Select(static timer => timer.DisposeAsync().AsTask())));
        }
    }
}
