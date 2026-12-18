namespace Bifrost.Durable.Hosting;

/// <summary>Serializes endpoint initialization or side-effect-free receive retries for one route.</summary>
/// <remarks>Place application writes, settlement and message acknowledgment outside the retried callback.
/// A failed receive may leave a message locked until the provider's visibility timeout.</remarks>
public sealed class RouteInitializer
{
    private int active;
    private int failures;

    /// <summary>Number of transient failures since the current operation began.</summary>
    public int Failures => Volatile.Read(ref this.failures);

    /// <summary>Retries a single connection, probe or poll until success or cancellation. Rejects overlapping calls.</summary>
    public async Task<T> OpenAsync<T>(Func<CancellationToken, Task<T>> open, Func<Exception, bool> transient,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(open);
        ArgumentNullException.ThrowIfNull(transient);
        if (Interlocked.Exchange(ref this.active, 1) != 0) throw new InvalidOperationException("An initializer is already running.");
        try
        {
            Volatile.Write(ref this.failures, 0);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    return await open(cancellationToken);
                }
                catch (Exception error) when (!cancellationToken.IsCancellationRequested && transient(error))
                {
                    var count = Interlocked.Increment(ref this.failures);
                    var cap = Math.Min(5000, 100 << Math.Clamp(count - 1, 0, 6));
                    await Task.Delay(Random.Shared.Next(cap / 2, cap + 1), cancellationToken);
                }
            }
        }
        finally
        {
            Volatile.Write(ref this.active, 0);
        }
    }
}
