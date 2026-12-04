namespace Strategos.Execution.Scheduling;

/// <summary>The observed state of a compiled local scheduler.</summary>
public enum LocalScheduleHealthState
{
    /// <summary>The host has yet to start its delivery loop.</summary>
    Starting,

    /// <summary>The delivery loop is running or waiting for its next normal tick.</summary>
    Running,

    /// <summary>The delivery loop is waiting to retry a recoverable fault.</summary>
    Retrying,

    /// <summary>The current delivery pass or scheduled wait has exceeded its expected time.</summary>
    Stalled,

    /// <summary>The delivery loop exhausted its restart budget.</summary>
    Faulted,

    /// <summary>The host stopped the delivery loop.</summary>
    Stopped,
}

/// <summary>A coherent observation of local scheduler liveness and bounded recent admission outcomes.</summary>
/// <param name="State">The effective liveness of the hosted delivery loop.</param>
/// <param name="RecentOffers">The number of settled dispatch observations in the recent window.</param>
/// <param name="FailedOffers">The observations that did not result in admission.</param>
public readonly record struct LocalScheduleHealthSnapshot(LocalScheduleHealthState State, int RecentOffers, int FailedOffers);

/// <summary>Reads liveness from the actual compiled local schedule loop registered in the host.</summary>
public sealed class LocalScheduleHealth
{
    internal static readonly TimeSpan PollingInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan StaleAfter = 3 * PollingInterval;
    private readonly TimeProvider clock;
    private readonly Lock gate = new();
    private readonly bool[] failures = new bool[100];
    private LocalScheduleHealthState state;
    private long lastTransition;
    private TimeSpan wait;
    private int next;
    private int count;
    private int failed;

    internal LocalScheduleHealth(TimeProvider clock)
    {
        this.clock = clock;
    }

    /// <summary>Reads liveness and at most 100 hosted dispatch observations.</summary>
    public LocalScheduleHealthSnapshot Read()
    {
        lock (this.gate)
        {
            var effective = this.state is LocalScheduleHealthState.Running or LocalScheduleHealthState.Retrying &&
                this.clock.GetElapsedTime(this.lastTransition) > this.wait + StaleAfter
                ? LocalScheduleHealthState.Stalled
                : this.state;
            return new(effective, this.count, this.failed);
        }
    }

    internal TimeProvider Clock => this.clock;

    internal void Transition(LocalScheduleHealthState nextState, TimeSpan expectedWait = default)
    {
        lock (this.gate)
        {
            if (this.state == LocalScheduleHealthState.Faulted)
            {
                return;
            }

            this.state = nextState;
            this.wait = expectedWait;
            this.lastTransition = this.clock.GetTimestamp();
        }
    }

    internal void RecordOffer(bool success)
    {
        lock (this.gate)
        {
            if (this.failures[this.next])
            {
                --this.failed;
            }

            this.failures[this.next] = !success;
            if (!success)
            {
                ++this.failed;
            }

            this.next = (this.next + 1) % this.failures.Length;
            this.count = Math.Min(this.count + 1, this.failures.Length);
        }
    }
}
