// =============================================================================
// <copyright file="ConcurrentWorkflowStarts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Server.Tests;

/// <summary>
/// Issues the same start workload for the WAL, recovery and lock-wait measurements. When a sweep is
/// required, holds the last start until a recovery pass has both begun and ended during the run.
/// </summary>
internal sealed class ConcurrentWorkflowStarts(ServerWorkflowRuntime runtime, int count, int warmupRuns = 0)
{
    private readonly DeterministicLatch overlap = new();
    private readonly DeterministicLatch terminals = new();
    private int next = -1;
    private int terminalCount;
    private int overlappingSweeps;

    internal int OverlappingSweeps => Volatile.Read(ref this.overlappingSweeps);

    internal void RecordTransition(string? nextNode)
    {
        if (nextNode is null && Interlocked.Increment(ref this.terminalCount) == warmupRuns + count)
        {
            this.terminals.Release();
        }
    }

    internal Task WaitForTerminalsAsync(TimeSpan timeout) => this.terminals.WaitAsync(timeout);

    internal Task StartAsync(string tenant, ServerWorkflowStartRequest template, bool requireOverlappingSweep = false)
    {
        var workers = new Task[16];
        for (int worker = 0; worker < workers.Length; worker++)
        {
            workers[worker] = Task.Run(() => this.StartWorkerAsync(tenant, template, requireOverlappingSweep));
        }

        return Task.WhenAll(workers);
    }

    internal async Task SweepAsync(TimeProvider clock, CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await this.RecoverOnceAsync(cancellationToken);
                await Task.Delay(TimeSpan.FromMilliseconds(15), clock, cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task StartWorkerAsync(string tenant, ServerWorkflowStartRequest template, bool requireOverlappingSweep)
    {
        for (int i = Interlocked.Increment(ref this.next); i < count; i = Interlocked.Increment(ref this.next))
        {
            if (requireOverlappingSweep && i == count - 1)
            {
                await this.overlap.WaitAsync(TimeSpan.FromSeconds(10));
            }

            await runtime.StartWorkflowAsync(tenant, template with { Scope = $"run-{i}" });
        }
    }

    private async Task RecoverOnceAsync(CancellationToken cancellationToken)
    {
        bool startedWhileActive = Volatile.Read(ref this.next) >= 0 && !this.terminals.IsReleased;
        await runtime.RecoverInFlightWorkflowsAsync(cancellationToken);
        if (!startedWhileActive || this.terminals.IsReleased)
        {
            return;
        }

        Interlocked.Increment(ref this.overlappingSweeps);
        this.overlap.Release();
    }
}
