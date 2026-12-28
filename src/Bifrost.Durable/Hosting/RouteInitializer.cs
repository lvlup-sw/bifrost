using Bifrost.Conventions;
using Bifrost.Transport;

namespace Bifrost.Durable.Hosting;

/// <summary>Serializes endpoint initialization or side-effect-free receive retries for one route.</summary>
/// <remarks>Place application writes, settlement and message acknowledgment outside the retried callback.
/// A failed receive may leave a message locked until the provider's visibility timeout.</remarks>
public sealed class RouteInitializer
{
    private int active;
    private int failures;

    internal TimeProvider RetryClock { get; init; } = TimeProvider.System;

    /// <summary>Number of transient failures since the current operation began.</summary>
    public int Failures => Volatile.Read(ref this.failures);

    /// <summary>Retries a single connection, probe or poll until success or cancellation. Rejects overlapping calls.</summary>
    public async Task<T> OpenAsync<T>(Func<CancellationToken, Task<T>> open, Func<Exception, bool> transient,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(open);
        ArgumentNullException.ThrowIfNull(transient);
        using var scope = ActiveScope.Enter(this);
        Volatile.Write(ref this.failures, 0);
        var retry = BackoffRetry.Start(this.RetryClock, TimeSpan.Zero);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await open(cancellationToken);
            }
            catch (Exception error) when (retry.ShouldRetry(error) && !cancellationToken.IsCancellationRequested && transient(error))
            {
                Volatile.Write(ref this.failures, retry.Attempt);
                await retry.DelayNextAsync(RetryTiming.Reconnect(retry.Attempt), cancellationToken);
            }
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct ActiveScope : IDisposable
    {
        private RouteInitializer? owner;

        private ActiveScope(RouteInitializer owner) => this.owner = owner;

        public static ActiveScope Enter(RouteInitializer owner)
        {
            if (Interlocked.Exchange(ref owner.active, 1) != 0)
            {
                throw new InvalidOperationException("An initializer is already running.");
            }

            return new ActiveScope(owner);
        }

        public void Dispose()
        {
            var current = Interlocked.Exchange(ref this.owner, null);
            if (current is not null)
            {
                Volatile.Write(ref current.active, 0);
            }
        }
    }
}
