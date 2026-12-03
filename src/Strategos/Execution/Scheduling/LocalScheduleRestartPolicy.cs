namespace Strategos.Execution.Scheduling;

/// <summary>Bounds automatic recovery of the in-process schedule delivery loop after faults.</summary>
public sealed class LocalScheduleRestartPolicy
{
    /// <summary>Configures the fault window, retry budget, and repeated-fault delay.</summary>
    public LocalScheduleRestartPolicy(int maxRestartsInWindow, TimeSpan window, TimeSpan backoff)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRestartsInWindow);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(window, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(backoff, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(backoff, TimeSpan.FromMilliseconds(uint.MaxValue - 1));

        this.MaxRestartsInWindow = maxRestartsInWindow;
        this.Window = window;
        this.Backoff = backoff;
    }

    /// <summary>Gets the allowed restarts within the sliding fault window.</summary>
    public int MaxRestartsInWindow { get; }

    /// <summary>Gets the length of the monotonic fault window.</summary>
    public TimeSpan Window { get; }

    /// <summary>Gets the delay after a second or subsequent fault within the window.</summary>
    /// <remarks>A zero delay keeps the normal polling interval for recurring faults.</remarks>
    public TimeSpan Backoff { get; }
}
