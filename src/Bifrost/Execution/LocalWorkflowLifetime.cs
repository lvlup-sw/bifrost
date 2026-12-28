using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Execution.Continuation;

namespace Bifrost.Execution;

/// <summary>Serializes cancellation reservations against effect admission, completion and the terminal decision.</summary>
internal sealed class LocalWorkflowLifetime(JsonElement initial) : IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly CancellationTokenSource closing = new();
    private readonly CancellationTokenSource stop = new();
    private TaskCompletionSource? drained;
    private readonly AsyncLocal<Lease?> current = new();
    private TaskCompletionSource? shutdown;
    private int holders;
    private long revision;
    private int effects;
    private bool reserved;
    private bool finished;
    private JsonElement position = initial;

    internal AsyncMutex Signals { get; } = new();

    internal CancellationToken Forward => this.stop.Token;

    internal bool InOperation => this.current.Value is { Active: true };

    internal JsonElement Position
    {
        get
        {
            lock (this.gate)
            {
                return this.position;
            }
        }

        set
        {
            lock (this.gate)
            {
                this.position = value;
            }
        }
    }

    internal Lease Enter(CancellationToken caller)
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.shutdown is not null, this);
            return new Lease(this, this.current.Value, caller);
        }
    }

    internal void BeginEffect()
    {
        lock (this.gate)
        {
            if (this.reserved)
            {
                throw new OperationCanceledException(this.Forward);
            }

            this.effects++;
            this.revision++;
        }
    }

    internal void EndEffect(bool succeeded)
    {
        lock (this.gate)
        {
            if (!succeeded)
            {
                this.effects--;
            }

            this.revision++;
        }
    }

    internal bool Reserved
    {
        get
        {
            lock (this.gate)
            {
                return this.reserved;
            }
        }
    }

    internal bool Finish()
    {
        lock (this.gate)
        {
            this.finished = true;
            return this.reserved;
        }
    }

    internal async ValueTask<bool> RequestAsync(LocalWorkflowClient client, WorkflowRunIdentity identity, Lease lease)
    {
        while (true)
        {
            long observed;
            bool compensate;
            lock (this.gate)
            {
                observed = this.revision;
                compensate = this.effects > 0 && !this.finished && !this.reserved;
            }

            await client.DemandAsync(identity, WorkflowRunOperation.Read, lease);
            await client.DemandAsync(identity, WorkflowRunOperation.Cancel, lease);
            bool allowed = !compensate || await client.AllowsAsync(identity, WorkflowRunOperation.Compensate, lease);

            lock (this.gate)
            {
                lease.ThrowIfCancellationRequested();
                if (this.finished || this.reserved)
                {
                    return true;
                }

                if (observed != this.revision)
                {
                    continue;
                }

                if (!allowed)
                {
                    return false;
                }

                this.reserved = true;
            }

            await this.stop.CancelAsync();
            return true;
        }
    }

    public ValueTask DisposeAsync() => new(this.CloseAsync());

    internal Task CloseAsync()
    {
        lock (this.gate)
        {
            if (this.shutdown is null)
            {
                this.reserved = !this.finished;
            }

            return TrackedLoopOwner.StopOnceAsync(ref this.shutdown, this, static owner => owner.DrainAsync());
        }
    }

    private async Task DrainAsync()
    {
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        this.drained = released;
        if (this.holders == 0)
        {
            released.TrySetResult();
        }

        using var disposeScope = new DrainDisposeScope(this);
        await Task.WhenAll(this.closing.CancelAsync(), this.stop.CancelAsync(), released.Task);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct DrainDisposeScope(LocalWorkflowLifetime owner) : IDisposable
    {
        public void Dispose()
        {
            owner.Signals.Dispose();
            owner.stop.Dispose();
            owner.closing.Dispose();
        }
    }

    internal sealed class Lease : IDisposable
    {
        private readonly LocalWorkflowLifetime owner;
        private readonly Lease? parent;
        private readonly CancellationToken caller;
        private DeadlineScope linked;

        internal Lease(LocalWorkflowLifetime owner, Lease? parent, CancellationToken caller)
        {
            this.owner = owner;
            this.parent = parent;
            this.caller = caller;
            this.linked = DeadlineScope.Link(owner.closing.Token, caller);
            owner.current.Value = this;
            owner.holders++;
        }

        internal CancellationToken Token => this.linked.Token;

        internal void ThrowIfCancellationRequested()
        {
            owner.closing.Token.ThrowIfCancellationRequested();
            caller.ThrowIfCancellationRequested();
        }

        internal bool Active { get; private set; } = true;

        public void Dispose()
        {
            lock (this.owner.gate)
            {
                if (!this.Active)
                {
                    return;
                }

                this.Active = false;
            }

            this.linked.Dispose();
            this.owner.current.Value = this.parent;
            lock (this.owner.gate)
            {
                if (--this.owner.holders == 0)
                {
                    this.owner.drained?.TrySetResult();
                }
            }
        }
    }
}
