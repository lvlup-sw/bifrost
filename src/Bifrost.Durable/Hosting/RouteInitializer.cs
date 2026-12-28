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
    [RetryPolicy]
    public async Task<T> OpenAsync<T>(Func<CancellationToken, Task<T>> open, Func<Exception, bool> transient,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(open);
        ArgumentNullException.ThrowIfNull(transient);
        using var scope = ActiveScope.Enter(this);
        Volatile.Write(ref this.failures, 0);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (succeeded, value) = await this.TryOpenOnceAsync(open, transient, cancellationToken);
            if (succeeded)
            {
                return value!;
            }
        }
    }

    [RetryPolicy]
    private async ValueTask<(bool Succeeded, T? Value)> TryOpenOnceAsync<T>(
        Func<CancellationToken, Task<T>> open,
        Func<Exception, bool> transient,
        CancellationToken cancellationToken)
    {
        try
        {
            return (true, await open(cancellationToken));
        }
        catch (Exception error) when (!cancellationToken.IsCancellationRequested && transient(error))
        {
            var count = Interlocked.Increment(ref this.failures);
            var window = RetryTiming.Window(count, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(5));
            int cap = (int)window.TotalMilliseconds;
            await RetryTiming.WaitAsync(cap / 2, cap + 1, cancellationToken, this.RetryClock);
            return (false, default);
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
