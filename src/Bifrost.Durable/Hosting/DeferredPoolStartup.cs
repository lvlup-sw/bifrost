namespace Bifrost.Durable.Hosting;

/// <summary>Coordinates server ingress and recovery with the first successful pool preflight.</summary>
internal sealed class DeferredPoolStartup(Func<CancellationToken, Task> initialize)
{
    private const int Waiting = 0;
    private const int Serving = 1;
    private const int Stopped = 2;
    private int state;

    internal bool Ready => Volatile.Read(ref this.state) == Serving;

    internal bool TryOpen() => Interlocked.CompareExchange(ref this.state, Serving, Waiting) == Waiting;

    internal void Close() => Interlocked.CompareExchange(ref this.state, Waiting, Serving);

    internal void Stop() => Interlocked.Exchange(ref this.state, Stopped);

    internal Task InitializeAsync(CancellationToken token) => initialize(token);
}
