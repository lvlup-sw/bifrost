using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Threading.Channels;

using Bifrost.Concurrency;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;

namespace Bifrost.Durable.Allocation;

/// <summary>Execution and batching parameters for <see cref="PostgresWorkDispatcher"/>.</summary>
public sealed record PostgresWorkDispatcherOptions
{
    /// <summary>Number of concurrent in-process worker tasks executing leased allocations.</summary>
    public int WorkerCount { get; init; } = Math.Clamp(Environment.ProcessorCount, 1, 16);

    /// <summary>Additional prefetched leases buffered per worker when pool capacity allows.</summary>
    public int PrefetchPerWorker { get; init; } = 31;

    /// <summary>Maximum workflow allocations claimed in a single database grant or handoff statement.</summary>
    public int MaxGrantBatchSize { get; init; } = 128;

    /// <summary>Maximum completed leases flushed together in one database batch.</summary>
    public int CompletionBatchSize { get; init; } = 128;

    /// <summary>Maximum concurrent database shard sessions opened for relaxed priority pools.</summary>
    public int MaxShardSessions { get; init; } = 2;

    /// <summary>Maximum time a completed lease waits in memory while workers remain busy with prefetched work.</summary>
    public TimeSpan CompletionFlushInterval { get; init; } = TimeSpan.FromMilliseconds(2);

    /// <summary>Worker lease duration requested on each claimed allocation.</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Idle backoff between empty grant polls when running continuously.</summary>
    public TimeSpan PollDelay { get; init; } = TimeSpan.FromMilliseconds(5);

    /// <summary>Enables multiplexed PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> wakeups before falling back to <see cref="PollDelay"/>.</summary>
    public bool EnableListenNotifyWake { get; init; } = true;

    /// <summary>Optional explicit <see cref="IPoolWakeNotifier"/> instance; defaults to <see cref="PostgresWakeNotifier.SharedFor"/> when enabled.</summary>
    public IPoolWakeNotifier? WakeNotifier { get; init; }

    /// <summary>
    /// Commits grant-only statements with <c>synchronous_commit = off</c>, so a claim does not wait for a WAL flush. Off by default.
    /// </summary>
    /// <remarks>
    /// Only the statement that claims work without completing any is affected. Completions and handoffs still commit
    /// synchronously, and their flush also makes every earlier claim durable, so no acknowledged outcome is lost. If
    /// PostgreSQL crashes, claims from roughly the last three <c>wal_writer_delay</c> intervals can be lost. Those
    /// reservations return to pending and run again, so a handler can run twice. Delivery stays at-least-once.
    /// </remarks>
    public bool AsynchronousGrantCommit { get; init; }
}

/// <summary>High-throughput PostgreSQL workflow pool dispatcher using prepared set-based grant, completion and handoff batches.</summary>
public sealed class PostgresWorkDispatcher : IAsyncDisposable
{
    private static readonly AllocationOutcome DefaultFailureOutcome = new(AllocationOutcomeKind.Failed, Reason: "UnhandledHandlerException");
    private readonly NpgsqlDataSource dataSource;
    private readonly string pool;
    private readonly AllocationLimits limits;
    private readonly RelaxedDispatchTopology? topology;
    private readonly Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler;
    private readonly PostgresWorkDispatcherOptions options;
    private readonly IPoolWakeNotifier? wakeNotifier;
    private readonly int targetWindow;
    private readonly int flushThreshold;
    private long completedCount;
    private WarmSessions? warmSessions;

    /// <summary>Gets the wake notifier this dispatcher waits through, if any.</summary>
    internal IPoolWakeNotifier? ActiveWakeNotifier => this.wakeNotifier;

    /// <summary>Initializes a dispatcher bound to one physical PostgreSQL pool and policy configuration.</summary>
    /// <param name="dataSource">Data source for the allocator PostgreSQL database.</param>
    /// <param name="pool">Execution pool identifier.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="handler">Worker callback returning the terminal outcome for a leased allocation.</param>
    /// <param name="options">Optional concurrency, prefetch, lease and batching settings.</param>
    public PostgresWorkDispatcher(
        NpgsqlDataSource dataSource,
        string pool,
        AllocationLimits limits,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        PostgresWorkDispatcherOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(handler);
        var resolved = options ?? new PostgresWorkDispatcherOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.WorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegative(resolved.PrefetchPerWorker);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.MaxGrantBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.CompletionBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.MaxShardSessions);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.CompletionFlushInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.PollDelay, TimeSpan.Zero);
        PostgresAllocator.ValidateBatchGrantInputs(pool, 1, limits, resolved.LeaseDuration, out var boundTopology);

        this.dataSource = dataSource;
        this.pool = pool;
        this.limits = limits;
        this.topology = boundTopology;
        this.handler = handler;
        this.options = resolved;
        this.wakeNotifier = resolved.EnableListenNotifyWake && resolved.PollDelay > TimeSpan.Zero
            ? (resolved.WakeNotifier ?? PostgresWakeNotifier.SharedFor(dataSource))
            : null;
        long desiredWindow = (long)resolved.WorkerCount * (1L + resolved.PrefetchPerWorker);
        this.targetWindow = (int)Math.Clamp(desiredWindow, 1L, limits.Pool);
        this.flushThreshold = Math.Min(resolved.CompletionBatchSize, this.targetWindow);
    }

    /// <summary>Total number of outcomes durably applied by this dispatcher instance.</summary>
    public long CompletedCount => Volatile.Read(ref this.completedCount);

    /// <summary>Drains all currently eligible workflow reservations in the pool until empty and returns the applied outcome count.</summary>
    /// <param name="cancellationToken">Cancellation for the drain run.</param>
    /// <returns>The number of outcomes durably recorded during this drain.</returns>
    public Task<long> DrainAsync(CancellationToken cancellationToken = default) =>
        this.RunCoreAsync(stopWhenDrained: true, expectedCompletions: null, cancellationToken);

    /// <summary>Runs continuously until <paramref name="expectedCompletions"/> outcomes are durably recorded.</summary>
    /// <param name="expectedCompletions">Target number of durable completions before stopping.</param>
    /// <param name="cancellationToken">Cancellation for the run.</param>
    /// <returns>The number of outcomes durably recorded during this run.</returns>
    public Task<long> RunUntilCompletedAsync(long expectedCompletions, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedCompletions);
        return this.RunCoreAsync(stopWhenDrained: false, expectedCompletions, cancellationToken);
    }

    /// <summary>Runs continuously until <paramref name="cancellationToken"/> is cancelled, then drains leased items cleanly.</summary>
    /// <param name="cancellationToken">Token that stops new claims and flushes in-flight work.</param>
    /// <returns>The number of outcomes durably recorded before shutdown.</returns>
    public Task<long> RunAsync(CancellationToken cancellationToken) =>
        this.RunCoreAsync(stopWhenDrained: false, expectedCompletions: null, cancellationToken);

    /// <summary>
    /// Opens and prepares the database sessions the next run uses, so that run starts without connection,
    /// shard-topology or statement-preparation round trips.
    /// </summary>
    /// <remarks>
    /// Optional. The next <see cref="DrainAsync"/>, <see cref="RunAsync"/> or <see cref="RunUntilCompletedAsync"/>
    /// call takes the warmed sessions; disposing the dispatcher releases them if no run took them. A call while
    /// sessions are already warm does nothing. For a relaxed-priority pool that has no pool row yet, nothing is
    /// warmed and the next run sets the pool up itself.
    /// </remarks>
    /// <param name="cancellationToken">Cancellation for opening and preparing the sessions.</param>
    /// <returns>A task that completes when the sessions are ready.</returns>
    public async Task WarmAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref this.warmSessions) is not null)
        {
            return;
        }

        var warmed = this.topology is null
            ? await this.OpenBatchSessionAsync(cancellationToken)
            : await this.OpenShardSessionsAsync(cancellationToken);
        if (warmed is not null && Interlocked.CompareExchange(ref this.warmSessions, warmed, null) is not null)
        {
            await warmed.DisposeAsync();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.warmSessions, null) is { } unused)
        {
            await unused.DisposeAsync();
        }
    }

    private async Task<WarmSessions?> OpenBatchSessionAsync(CancellationToken cancellationToken)
    {
        var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        try
        {
            var session = await PreparedBatchSession.CreateAsync(
                connection,
                this.pool,
                this.limits,
                this.topology,
                this.options.LeaseDuration,
                this.options.CompletionBatchSize,
                this.options.AsynchronousGrantCommit,
                cancellationToken);
            return new WarmSessions([connection], session, shardSessions: null);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private async Task<WarmSessions?> OpenShardSessionsAsync(CancellationToken cancellationToken)
    {
        int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
        var primary = await this.dataSource.OpenConnectionAsync(cancellationToken);
        int actualShards;
        try
        {
            actualShards = await this.EnsurePoolShardsAsync(primary, desiredShards, cancellationToken);
        }
        catch
        {
            await primary.DisposeAsync();
            throw;
        }

        if (actualShards <= 0)
        {
            await primary.DisposeAsync();
            return null;
        }

        var connections = new NpgsqlConnection?[actualShards];
        var sessions = new PreparedShardSession?[actualShards];
        connections[0] = primary;
        try
        {
            await this.PrepareShardSessionsAsync(connections, sessions, cancellationToken);
            return new WarmSessions(connections, batchSession: null, sessions);
        }
        catch
        {
            await DisposeShardSessionsAsync(connections, sessions);
            throw;
        }
    }

    private async Task PrepareShardSessionsAsync(
        NpgsqlConnection?[] connections,
        PreparedShardSession?[] sessions,
        CancellationToken cancellationToken)
    {
        var initTasks = new Task[connections.Length];
        for (int s = 0; s < connections.Length; s++)
        {
            int shard = s;
            initTasks[s] = Task.Run(
                async () =>
                {
                    if (shard > 0)
                    {
                        connections[shard] = await this.dataSource.OpenConnectionAsync(cancellationToken);
                    }

                    sessions[shard] = await PreparedShardSession.CreateAsync(
                        connections[shard]!,
                        this.pool,
                        shard,
                        this.limits,
                        this.options.LeaseDuration,
                        this.options.CompletionBatchSize,
                        this.options.AsynchronousGrantCommit,
                        cancellationToken);
                },
                cancellationToken);
        }

        await Task.WhenAll(initTasks);
    }

    private static async ValueTask DisposeShardSessionsAsync(NpgsqlConnection?[] connections, PreparedShardSession?[] sessions)
    {
        for (int s = 0; s < connections.Length; s++)
        {
            if (sessions[s] is { } session)
            {
                await session.DisposeAsync();
            }

            if (connections[s] is { } conn)
            {
                await conn.DisposeAsync();
            }
        }
    }

    /// <summary>Takes the warmed sessions, if any, so exactly one run uses them.</summary>
    private WarmSessions? TakeWarmSessions() => Interlocked.Exchange(ref this.warmSessions, null);

    /// <summary>Runs the dispatch loop on the batch or sharded path until it drains, meets its target or is cancelled.</summary>
    /// <remarks>
    /// A grant that returns fewer leases than it asked for has no further eligible rows, so the loop
    /// waits for a completion before it grants again: another grant before then returns nothing and
    /// still commits.
    /// </remarks>
    private async Task<long> RunCoreAsync(bool stopWhenDrained, long? expectedCompletions, CancellationToken cancellationToken)
    {
        if (this.topology is not null)
        {
            return await this.RunShardedRelaxedCoreAsync(stopWhenDrained, expectedCompletions, cancellationToken);
        }

        await using var wakeScope = !stopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.AcquireScope()
            : null;
        var warmed = this.TakeWarmSessions() ?? await this.OpenBatchSessionAsync(cancellationToken);
        await using var connection = warmed!.Connections[0]!;
        await using var session = warmed.BatchSession!;

        var workChannel = Channel.CreateUnbounded<AllocatedWorkGrant>(new UnboundedChannelOptions
        {
            SingleWriter = true,
            SingleReader = this.options.WorkerCount == 1,
            AllowSynchronousContinuations = false,
        });
        var completionChannel = Channel.CreateUnbounded<AllocationCompletionItem>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = this.options.WorkerCount == 1,
            AllowSynchronousContinuations = false,
        });

        var state = new PumpState();
        var workers = new Task[this.options.WorkerCount];
        for (int i = 0; i < workers.Length; i++)
        {
            workers[i] = this.RunWorkerAsync(workChannel.Reader, completionChannel.Writer, state);
        }

        long runApplied = 0;
        var pendingCompletions = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
        var grantBuffer = new List<AllocatedWorkGrant>(this.targetWindow);
        bool acceptingNewWork = true;

        try
        {
            while (true)
            {
                if (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                {
                    acceptingNewWork = false;
                }

                if (expectedCompletions is { } target && runApplied >= target)
                {
                    acceptingNewWork = false;
                }

                bool targetCovered = expectedCompletions is { } coverageTarget &&
                    runApplied + Volatile.Read(ref state.OutstandingLeases) >= coverageTarget;

                while (pendingCompletions.Count < this.options.CompletionBatchSize &&
                       completionChannel.Reader.TryRead(out var readyItem))
                {
                    pendingCompletions.Add(readyItem);
                }

                if (pendingCompletions.Count > 0 && this.ShouldCoalesceMore(pendingCompletions.Count, state))
                {
                    await this.CoalesceCompletionsAsync(completionChannel.Reader, pendingCompletions, state, cancellationToken);
                }

                if (pendingCompletions.Count > 0)
                {
                    int currentUncompleted = Volatile.Read(ref state.OutstandingLeases);
                    int finishedNow = pendingCompletions.Count;
                    int openAfterComplete = Math.Max(0, currentUncompleted - finishedNow);
                    int desiredGrants = acceptingNewWork && !targetCovered
                        ? Math.Min(this.options.MaxGrantBatchSize, Math.Max(0, this.targetWindow - openAfterComplete))
                        : 0;
                    if (expectedCompletions is { } remainingTarget && desiredGrants > 0)
                    {
                        long stillNeeded = remainingTarget - (runApplied + currentUncompleted);
                        desiredGrants = (int)Math.Clamp(stillNeeded, 0L, desiredGrants);
                    }

                    grantBuffer.Clear();
                    int appliedNow;
                    if (desiredGrants > 0)
                    {
                        appliedNow = await session.ExecuteHandoffAsync(
                            pendingCompletions,
                            desiredGrants,
                            replaceAcceptedOnly: false,
                            grantBuffer,
                            acceptingNewWork ? cancellationToken : CancellationToken.None);
                    }
                    else
                    {
                        appliedNow = await session.ExecuteCompleteAsync(
                            pendingCompletions,
                            CancellationToken.None);
                    }

                    Interlocked.Add(ref state.OutstandingLeases, grantBuffer.Count - finishedNow);
                    if (appliedNow > 0)
                    {
                        runApplied += appliedNow;
                        Interlocked.Add(ref this.completedCount, appliedNow);
                    }

                    pendingCompletions.Clear();
                    if (grantBuffer.Count > 0)
                    {
                        Interlocked.Add(ref state.QueuedForWorkers, grantBuffer.Count);
                        foreach (var granted in CollectionsMarshal.AsSpan(grantBuffer))
                        {
                            workChannel.Writer.TryWrite(granted);
                        }
                    }

                    if (grantBuffer.Count == 0 && desiredGrants > 0 && stopWhenDrained && Volatile.Read(ref state.OutstandingLeases) == 0)
                    {
                        break;
                    }

                    continue;
                }

                int inFlight = Volatile.Read(ref state.OutstandingLeases);
                if (!acceptingNewWork)
                {
                    if (inFlight == 0)
                    {
                        break;
                    }

                    var item = await completionChannel.Reader.ReadAsync(CancellationToken.None);
                    pendingCompletions.Add(item);
                    continue;
                }

                long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                    ? this.wakeNotifier.ReadEpoch(this.pool)
                    : 0L;
                if (inFlight < this.targetWindow)
                {
                    int wanted = Math.Min(this.options.MaxGrantBatchSize, this.targetWindow - inFlight);
                    if (expectedCompletions is { } maxTotal)
                    {
                        wanted = (int)Math.Clamp(maxTotal - (runApplied + inFlight), 0L, wanted);
                    }

                    if (wanted > 0)
                    {
                        grantBuffer.Clear();
                        await session.ExecuteGrantAsync(wanted, grantBuffer, cancellationToken);
                        if (grantBuffer.Count > 0)
                        {
                            Interlocked.Add(ref state.OutstandingLeases, grantBuffer.Count);
                            Interlocked.Add(ref state.QueuedForWorkers, grantBuffer.Count);
                            foreach (var granted in CollectionsMarshal.AsSpan(grantBuffer))
                            {
                                workChannel.Writer.TryWrite(granted);
                            }

                            if (grantBuffer.Count == wanted)
                            {
                                continue;
                            }
                        }

                        if (stopWhenDrained && Volatile.Read(ref state.OutstandingLeases) == 0)
                        {
                            break;
                        }
                    }
                }

                if (Volatile.Read(ref state.OutstandingLeases) > 0)
                {
                    var nextCompletion = await completionChannel.Reader.ReadAsync(cancellationToken);
                    pendingCompletions.Add(nextCompletion);
                }
                else if (this.options.PollDelay > TimeSpan.Zero)
                {
                    if (!stopWhenDrained && this.wakeNotifier is { } notifier)
                    {
                        await notifier.WaitForWakeAsync(this.pool, wakeEpoch, this.options.PollDelay, cancellationToken);
                    }
                    else
                    {
                        await Task.Delay(this.options.PollDelay, cancellationToken);
                    }
                }
                else
                {
                    await Task.Yield();
                }
            }
        }
        catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
        }
        finally
        {
            workChannel.Writer.TryComplete();
            await Task.WhenAll(workers);
            while (completionChannel.Reader.TryRead(out var leftover))
            {
                pendingCompletions.Add(leftover);
                if (pendingCompletions.Count == this.options.CompletionBatchSize)
                {
                    int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                    if (flushed > 0)
                    {
                        runApplied += flushed;
                        Interlocked.Add(ref this.completedCount, flushed);
                    }

                    pendingCompletions.Clear();
                }
            }

            if (pendingCompletions.Count > 0)
            {
                int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                if (flushed > 0)
                {
                    runApplied += flushed;
                    Interlocked.Add(ref this.completedCount, flushed);
                }
            }
        }

        return runApplied;
    }

    private bool ShouldCoalesceMore(int bufferedCompletions, PumpState state)
    {
        if (bufferedCompletions >= this.flushThreshold || bufferedCompletions >= this.options.CompletionBatchSize)
        {
            return false;
        }

        int uncompleted = Volatile.Read(ref state.OutstandingLeases);
        if (uncompleted - bufferedCompletions <= 0)
        {
            return false;
        }

        if (this.options.PrefetchPerWorker == 0)
        {
            return Volatile.Read(ref state.ActiveWorkers) > 0;
        }

        return Volatile.Read(ref state.QueuedForWorkers) > 0 || Volatile.Read(ref state.ActiveWorkers) > 0;
    }

    private async ValueTask CoalesceCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        PumpState state,
        CancellationToken cancellationToken)
    {
        if (this.options.PrefetchPerWorker == 0)
        {
            for (int spin = 0; spin < 3 && this.ShouldCoalesceMore(buffer.Count, state); spin++)
            {
                await Task.Yield();
                while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                {
                    buffer.Add(item);
                }
            }

            return;
        }

        long startTimestamp = Stopwatch.GetTimestamp();
        while (this.ShouldCoalesceMore(buffer.Count, state))
        {
            var remaining = this.options.CompletionFlushInterval - Stopwatch.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount)
            {
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                waitCts.CancelAfter(remaining);
                try
                {
                    if (!await reader.WaitToReadAsync(waitCts.Token))
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            else
            {
                await Task.Yield();
            }

            while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
            {
                buffer.Add(item);
            }
        }
    }

    private async Task RunWorkerAsync(
        ChannelReader<AllocatedWorkGrant> workReader,
        ChannelWriter<AllocationCompletionItem> completionWriter,
        PumpState state)
    {
        while (await workReader.WaitToReadAsync())
        {
            while (workReader.TryRead(out var grant))
            {
                Interlocked.Decrement(ref state.QueuedForWorkers);
                Interlocked.Increment(ref state.ActiveWorkers);
                AllocationOutcome outcome;
                try
                {
                    outcome = await this.handler(grant, CancellationToken.None);
                }
                catch
                {
                    outcome = DefaultFailureOutcome;
                }
                finally
                {
                    Interlocked.Decrement(ref state.ActiveWorkers);
                }

                completionWriter.TryWrite(new AllocationCompletionItem(
                    grant.Tenant,
                    grant.WorkId,
                    grant.Lease!.LeaseId,
                    outcome));
            }
        }
    }

    private async Task<long> RunShardedRelaxedCoreAsync(
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        await using var wakeScope = !stopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.AcquireScope()
            : null;
        NpgsqlConnection?[] connections;
        PreparedShardSession?[] sessions;
        int actualShards;
        if (this.TakeWarmSessions() is { ShardSessions: { } warmShardSessions } warmedShards)
        {
            connections = warmedShards.Connections;
            sessions = warmShardSessions;
            actualShards = sessions.Length;
        }
        else
        {
            var primaryConnection = await this.dataSource.OpenConnectionAsync(cancellationToken);
            int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
            actualShards = 0;
            try
            {
                while (true)
                {
                    long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                        ? this.wakeNotifier.ReadEpoch(this.pool)
                        : 0L;
                    actualShards = await this.EnsurePoolShardsAsync(primaryConnection, desiredShards, cancellationToken);
                    if (actualShards > 0)
                    {
                        break;
                    }

                    if (stopWhenDrained)
                    {
                        await primaryConnection.DisposeAsync();
                        return 0L;
                    }

                    if (this.options.PollDelay > TimeSpan.Zero)
                    {
                        if (this.wakeNotifier is { } notifier)
                        {
                            await notifier.WaitForWakeAsync(this.pool, wakeEpoch, this.options.PollDelay, cancellationToken);
                        }
                        else
                        {
                            await Task.Delay(this.options.PollDelay, cancellationToken);
                        }
                    }
                    else
                    {
                        await Task.Yield();
                    }
                }
            }
            catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
            {
                await primaryConnection.DisposeAsync();
                return 0L;
            }
            catch
            {
                await primaryConnection.DisposeAsync();
                throw;
            }

            connections = new NpgsqlConnection?[actualShards];
            sessions = new PreparedShardSession?[actualShards];
            connections[0] = primaryConnection;
        }

        try
        {
            if (sessions[0] is null)
            {
                await this.PrepareShardSessionsAsync(connections, sessions, cancellationToken);
            }

            int subQueues = Math.Max(4, Math.Min(16, this.topology!.StripeCount));
            var workQueue = ConcurrentPriorityQueue<ShardedWorkItem, long>.Create(
                new ConcurrentPriorityQueueOptions<long>
                {
                    SubQueueCount = subQueues,
                    Stickiness = 4,
                    BufferCapacity = 8,
                });

            var completionChannels = new Channel<AllocationCompletionItem>[actualShards];
            for (int s = 0; s < actualShards; s++)
            {
                completionChannels[s] = Channel.CreateUnbounded<AllocationCompletionItem>(new UnboundedChannelOptions
                {
                    SingleReader = true,
                    SingleWriter = this.options.WorkerCount == 1,
                    AllowSynchronousContinuations = false,
                });
            }

            var state = new ShardedPumpState(actualShards, this.options.WorkerCount);
            var workers = new Task[this.options.WorkerCount];
            for (int w = 0; w < workers.Length; w++)
            {
                workers[w] = this.RunShardedWorkerAsync(w, workQueue, completionChannels, state);
            }

            var pumps = new Task[actualShards];
            for (int s = 0; s < actualShards; s++)
            {
                int shardWindow = (this.targetWindow / actualShards) + (s < (this.targetWindow % actualShards) ? 1 : 0);
                int shardBatchCap = Math.Max(1, (this.options.CompletionBatchSize + actualShards - 1) / actualShards);
                int shardFlush = Math.Max(1, Math.Min(shardBatchCap, shardWindow));
                pumps[s] = RunMonitoredPumpAsync(
                    s,
                    Math.Max(1, shardWindow),
                    shardFlush,
                    sessions[s]!,
                    workQueue,
                    completionChannels[s].Reader,
                    state,
                    stopWhenDrained,
                    expectedCompletions,
                    cancellationToken);
            }

            async Task RunMonitoredPumpAsync(
                int idx, int sw, int sf, PreparedShardSession sess,
                ConcurrentPriorityQueue<ShardedWorkItem, long> wq,
                ChannelReader<AllocationCompletionItem> cr,
                ShardedPumpState st, bool swd, long? ec, CancellationToken ct)
            {
                try
                {
                    await this.RunShardPumpAsync(idx, sw, sf, sess, wq, cr, st, swd, ec, ct);
                }
                catch
                {
                    Volatile.Write(ref st.Faulted, 1);
                    Volatile.Write(ref st.DrainedStop, 1);
                    st.PulsePumps();
                    throw;
                }
            }

            try
            {
                await Task.WhenAll(pumps);
            }
            finally
            {
                Volatile.Write(ref state.WorkersStop, 1);
                state.PulseWorkers();
                await Task.WhenAll(workers);

                var leftoverBuffer = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
                for (int s = 0; s < actualShards; s++)
                {
                    leftoverBuffer.Clear();
                    while (completionChannels[s].Reader.TryRead(out var item))
                    {
                        leftoverBuffer.Add(item);
                        if (leftoverBuffer.Count == this.options.CompletionBatchSize)
                        {
                            int flushed = await sessions[s]!.ExecuteCompleteAsync(leftoverBuffer, CancellationToken.None);
                            if (flushed > 0)
                            {
                                Interlocked.Add(ref state.RunApplied, flushed);
                                Interlocked.Add(ref this.completedCount, flushed);
                            }

                            leftoverBuffer.Clear();
                        }
                    }

                    if (leftoverBuffer.Count > 0)
                    {
                        int flushed = await sessions[s]!.ExecuteCompleteAsync(leftoverBuffer, CancellationToken.None);
                        if (flushed > 0)
                        {
                            Interlocked.Add(ref state.RunApplied, flushed);
                            Interlocked.Add(ref this.completedCount, flushed);
                        }
                    }
                }
            }

            return Interlocked.Read(ref state.RunApplied);
        }
        finally
        {
            for (int s = 0; s < actualShards; s++)
            {
                if (sessions[s] is { } session)
                {
                    await session.DisposeAsync();
                }

                if (connections[s] is { } conn)
                {
                    await conn.DisposeAsync();
                }
            }
        }
    }

    private async Task<int> EnsurePoolShardsAsync(
        NpgsqlConnection connection,
        int desiredShards,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.pool });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = desiredShards });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.Pool });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.PerTenant });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.FairnessKey?.Concurrency ?? 0 });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.FairnessKey?.Pending ?? 0 });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.limits.OrderingIdentity });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = RelaxedDispatchTopology.AlgorithmVersion });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.topology!.SizingInput });
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = this.topology.ExplicitSizing });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.topology.StripeCount });
        try
        {
            return (int)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
        {
            throw new InvalidOperationException(exception.MessageText, exception);
        }
    }

    /// <summary>Runs one shard's pump: it flushes completions, hands off and grants leases for its stripe.</summary>
    /// <remarks>
    /// <para>
    /// <c>shortProbeEpoch</c> is the activity epoch right after a grant or handoff that granted fewer
    /// leases than it asked for. While draining and nothing has changed since, another grant would only
    /// repeat that answer, so the pump waits instead.
    /// </para>
    /// <para>
    /// A handoff that completes the run's only outstanding leases and finds nothing to grant answers the
    /// same question as the empty grant the drain would otherwise issue next, so it may end the drain.
    /// </para>
    /// <para>
    /// A drain re-probes at once instead of waiting a poll delay: the next empty grant either finds work
    /// or ends the drain, so a poll delay would only add its length to the drain's tail.
    /// </para>
    /// </remarks>
    private async Task RunShardPumpAsync(
        int shardIndex,
        int shardWindow,
        int shardFlushThreshold,
        PreparedShardSession session,
        ConcurrentPriorityQueue<ShardedWorkItem, long> workQueue,
        ChannelReader<AllocationCompletionItem> completionReader,
        ShardedPumpState state,
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        var pendingCompletions = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
        var grantBuffer = new List<ShardedWorkItem>(shardWindow);
        bool acceptingNewWork = true;

        long shortProbeEpoch = -1;

        while (true)
        {
            if (Volatile.Read(ref state.Faulted) != 0)
            {
                break;
            }

            if ((!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested) ||
                Volatile.Read(ref state.DrainedStop) != 0 ||
                (expectedCompletions is { } target && Volatile.Read(ref state.RunApplied) >= target))
            {
                acceptingNewWork = false;
            }

            bool targetCovered = expectedCompletions is { } coverageTarget &&
                Interlocked.Read(ref state.BudgetClaimed) >= coverageTarget;

            while (pendingCompletions.Count < this.options.CompletionBatchSize &&
                   completionReader.TryRead(out var readyItem))
            {
                pendingCompletions.Add(readyItem);
            }

            if (pendingCompletions.Count > 0 &&
                this.ShouldCoalesceShardMore(pendingCompletions.Count, shardIndex, shardFlushThreshold, state))
            {
                try
                {
                    await this.CoalesceShardCompletionsAsync(
                        completionReader,
                        pendingCompletions,
                        shardIndex,
                        shardFlushThreshold,
                        state,
                        acceptingNewWork ? cancellationToken : CancellationToken.None);
                }
                catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                {
                    acceptingNewWork = false;
                }
            }

            if (pendingCompletions.Count > 0)
            {
                int shardOpen = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
                int finishedNow = pendingCompletions.Count;
                int openAfterComplete = Math.Max(0, shardOpen - finishedNow);
                int desiredGrants = acceptingNewWork && !targetCovered
                    ? Math.Min(this.options.MaxGrantBatchSize, Math.Max(0, shardWindow - openAfterComplete))
                    : 0;
                int reservedBudget = desiredGrants > 0
                    ? ReserveGrantBudget(state, expectedCompletions, desiredGrants)
                    : 0;

                grantBuffer.Clear();
                int appliedNow;

                bool soleOutstanding = stopWhenDrained &&
                    Volatile.Read(ref state.TotalOutstandingLeases) == finishedNow &&
                    Volatile.Read(ref state.ActiveGrantCalls) == 0;
                long handoffEpochBefore = Interlocked.Read(ref state.ActivityEpoch);
                if (reservedBudget > 0)
                {
                    try
                    {
                        appliedNow = await session.ExecuteHandoffAsync(
                            pendingCompletions,
                            reservedBudget,
                            grantBuffer,
                            acceptingNewWork ? cancellationToken : CancellationToken.None);
                    }
                    catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                    {
                        Interlocked.Add(ref state.BudgetClaimed, -reservedBudget);
                        acceptingNewWork = false;
                        appliedNow = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                        reservedBudget = 0;
                    }
                }
                else
                {
                    appliedNow = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                }

                if (reservedBudget > grantBuffer.Count)
                {
                    Interlocked.Add(ref state.BudgetClaimed, -(reservedBudget - grantBuffer.Count));
                    state.PulsePumps();
                }

                if (appliedNow < finishedNow)
                {
                    Interlocked.Add(ref state.BudgetClaimed, -(finishedNow - appliedNow));
                    state.PulsePumps();
                }

                Interlocked.Add(ref state.ShardOutstanding[shardIndex], -finishedNow);
                var handoffGranted = CollectionsMarshal.AsSpan(grantBuffer);
                for (int i = 0; i < handoffGranted.Length; i++)
                {
                    Interlocked.Increment(ref state.ShardOutstanding[handoffGranted[i].AssignedShard]);
                }

                bool exhaustedHandoff = reservedBudget > 0 && handoffGranted.Length < reservedBudget;
                bool quietDuringHandoff = Interlocked.Read(ref state.ActivityEpoch) == handoffEpochBefore;
                long epochAfterHandoff = Interlocked.Increment(ref state.ActivityEpoch);
                int remainingTotal = Interlocked.Add(ref state.TotalOutstandingLeases, handoffGranted.Length - finishedNow);
                if (appliedNow > 0)
                {
                    Interlocked.Add(ref state.RunApplied, appliedNow);
                    Interlocked.Add(ref this.completedCount, appliedNow);
                }

                shortProbeEpoch = stopWhenDrained && exhaustedHandoff ? epochAfterHandoff : -1;
                if (soleOutstanding &&
                    exhaustedHandoff &&
                    handoffGranted.Length == 0 &&
                    appliedNow == finishedNow &&
                    quietDuringHandoff &&
                    remainingTotal == 0 &&
                    Volatile.Read(ref state.ActiveGrantCalls) == 0)
                {
                    Volatile.Write(ref state.DrainedStop, 1);
                    state.PulsePumps();
                }

                bool checkQuietEnd = stopWhenDrained &&
                    Volatile.Read(ref state.DrainedStop) == 0 &&
                    exhaustedHandoff &&
                    appliedNow == finishedNow &&
                    remainingTotal == 0;
                pendingCompletions.Clear();
                if (handoffGranted.Length > 0)
                {
                    for (int i = 0; i < handoffGranted.Length; i++)
                    {
                        ref readonly var item = ref handoffGranted[i];
                        workQueue.Enqueue(item, item.Grant.Rank);
                    }

                    Interlocked.Add(ref state.QueuedForWorkers, handoffGranted.Length);
                    state.PulseWorkers();
                }

                if (remainingTotal == 0)
                {
                    state.PulsePumps();
                }

                if (checkQuietEnd && await this.TryEndQuietDrainAsync(session, state))
                {
                    state.PulsePumps();
                }

                continue;
            }

            if (!acceptingNewWork || targetCovered)
            {
                if (!acceptingNewWork &&
                    Volatile.Read(ref state.ShardOutstanding[shardIndex]) == 0 &&
                    Volatile.Read(ref state.TotalOutstandingLeases) == 0)
                {
                    state.PulsePumps();
                    break;
                }

                long pumpTicket = state.PumpWakes[shardIndex].PrepareWait();
                if (completionReader.TryRead(out var immediate))
                {
                    pendingCompletions.Add(immediate);
                    continue;
                }

                if (Volatile.Read(ref state.Faulted) != 0 ||
                    (!acceptingNewWork &&
                     Volatile.Read(ref state.ShardOutstanding[shardIndex]) == 0 &&
                     Volatile.Read(ref state.TotalOutstandingLeases) == 0))
                {
                    break;
                }

                var waitToken = acceptingNewWork ? cancellationToken : CancellationToken.None;
                await state.PumpWakes[shardIndex].WaitAsync(pumpTicket, waitToken);
                if (acceptingNewWork)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                continue;
            }

            long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                ? this.wakeNotifier.ReadEpoch(this.pool)
                : 0L;
            int currentShardOpen = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
            bool repeatsShortProbe = shortProbeEpoch >= 0 &&
                Interlocked.Read(ref state.ActivityEpoch) == shortProbeEpoch &&
                Volatile.Read(ref state.TotalOutstandingLeases) > 0;
            if (currentShardOpen < shardWindow && !repeatsShortProbe)
            {
                int wanted = Math.Min(this.options.MaxGrantBatchSize, shardWindow - currentShardOpen);
                if (stopWhenDrained &&
                    shortProbeEpoch >= 0 &&
                    Volatile.Read(ref state.TotalOutstandingLeases) == 0 &&
                    await this.TryEndQuietDrainAsync(session, state))
                {
                    state.PulsePumps();
                    break;
                }

                int reserved = ReserveGrantBudget(state, expectedCompletions, wanted);
                if (reserved > 0)
                {
                    Interlocked.Increment(ref state.ActiveGrantCalls);
                    int totalBefore = Volatile.Read(ref state.TotalOutstandingLeases);
                    long epochBefore = Interlocked.Read(ref state.ActivityEpoch);
                    grantBuffer.Clear();
                    try
                    {
                        await session.ExecuteGrantAsync(reserved, grantBuffer, cancellationToken);
                    }
                    catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                    {
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        Interlocked.Add(ref state.BudgetClaimed, -reserved);
                        acceptingNewWork = false;
                        state.PulsePumps();
                        continue;
                    }
                    catch
                    {
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        throw;
                    }

                    if (reserved > grantBuffer.Count)
                    {
                        Interlocked.Add(ref state.BudgetClaimed, -(reserved - grantBuffer.Count));
                        state.PulsePumps();
                    }

                    if (grantBuffer.Count > 0)
                    {
                        var grantedItems = CollectionsMarshal.AsSpan(grantBuffer);
                        for (int i = 0; i < grantedItems.Length; i++)
                        {
                            Interlocked.Increment(ref state.ShardOutstanding[grantedItems[i].AssignedShard]);
                        }

                        long epochAfterGrant = Interlocked.Increment(ref state.ActivityEpoch);
                        shortProbeEpoch = stopWhenDrained && grantedItems.Length < reserved ? epochAfterGrant : -1;
                        Interlocked.Add(ref state.TotalOutstandingLeases, grantedItems.Length);
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        for (int i = 0; i < grantedItems.Length; i++)
                        {
                            ref readonly var item = ref grantedItems[i];
                            workQueue.Enqueue(item, item.Grant.Rank);
                        }

                        Interlocked.Add(ref state.QueuedForWorkers, grantedItems.Length);
                        state.PulseWorkers();
                        continue;
                    }

                    shortProbeEpoch = stopWhenDrained ? epochBefore : -1;
                    int remainingGrants = Interlocked.Decrement(ref state.ActiveGrantCalls);
                    if (stopWhenDrained &&
                        totalBefore == 0 &&
                        remainingGrants == 0 &&
                        Volatile.Read(ref state.TotalOutstandingLeases) == 0 &&
                        Interlocked.Read(ref state.ActivityEpoch) == epochBefore)
                    {
                        Volatile.Write(ref state.DrainedStop, 1);
                        state.PulsePumps();
                        break;
                    }
                }
            }

            try
            {
                long pumpTicket = state.PumpWakes[shardIndex].PrepareWait();
                if (completionReader.TryRead(out var nextReady))
                {
                    pendingCompletions.Add(nextReady);
                    continue;
                }

                if (Volatile.Read(ref state.DrainedStop) != 0)
                {
                    acceptingNewWork = false;
                    continue;
                }

                if (Volatile.Read(ref state.TotalOutstandingLeases) > 0 ||
                    Volatile.Read(ref state.ActiveGrantCalls) > 0)
                {
                    await state.PumpWakes[shardIndex].WaitAsync(pumpTicket, cancellationToken);
                    cancellationToken.ThrowIfCancellationRequested();
                }
                else if (this.options.PollDelay > TimeSpan.Zero && !stopWhenDrained)
                {
                    if (this.wakeNotifier is { } notifier)
                    {
                        await notifier.WaitForWakeAsync(this.pool, wakeEpoch, this.options.PollDelay, cancellationToken);
                    }
                    else
                    {
                        await Task.Delay(this.options.PollDelay, cancellationToken);
                    }
                }
                else
                {
                    await Task.Yield();
                }
            }
            catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
            {
                acceptingNewWork = false;
                state.PulsePumps();
            }
        }
    }

    private static int ReserveGrantBudget(ShardedPumpState state, long? expectedCompletions, int desired)
    {
        if (expectedCompletions is not { } target)
        {
            return desired;
        }

        while (true)
        {
            long claimed = Interlocked.Read(ref state.BudgetClaimed);
            long remaining = target - claimed;
            if (remaining <= 0)
            {
                return 0;
            }

            int take = (int)Math.Min(desired, remaining);
            if (Interlocked.CompareExchange(ref state.BudgetClaimed, claimed + take, claimed) == claimed)
            {
                return take;
            }
        }
    }

    /// <summary>
    /// Ends a drain when nothing is leased or being granted and the pool has no reservation left to grant.
    /// One read-only query replaces the empty grant that would otherwise prove the same.
    /// </summary>
    private async ValueTask<bool> TryEndQuietDrainAsync(PreparedShardSession session, ShardedPumpState state)
    {
        if (Volatile.Read(ref state.DrainedStop) != 0)
        {
            return true;
        }

        if (Volatile.Read(ref state.ActiveGrantCalls) != 0)
        {
            return false;
        }

        long epochBefore = Interlocked.Read(ref state.ActivityEpoch);
        if (await session.PoolHasPendingAsync(CancellationToken.None))
        {
            return false;
        }

        if (Volatile.Read(ref state.TotalOutstandingLeases) != 0 ||
            Volatile.Read(ref state.ActiveGrantCalls) != 0 ||
            Interlocked.Read(ref state.ActivityEpoch) != epochBefore)
        {
            return false;
        }

        Volatile.Write(ref state.DrainedStop, 1);
        return true;
    }

    private bool ShouldCoalesceShardMore(
        int bufferedCompletions,
        int shardIndex,
        int shardFlushThreshold,
        ShardedPumpState state)
    {
        if (bufferedCompletions >= shardFlushThreshold || bufferedCompletions >= this.options.CompletionBatchSize)
        {
            return false;
        }

        int uncompleted = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
        if (uncompleted - bufferedCompletions <= 0)
        {
            return false;
        }

        if (this.options.PrefetchPerWorker == 0)
        {
            return Volatile.Read(ref state.ActiveWorkers) > 0;
        }

        return Volatile.Read(ref state.QueuedForWorkers) > 0 || Volatile.Read(ref state.ActiveWorkers) > 0;
    }

    private async ValueTask CoalesceShardCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int shardIndex,
        int shardFlushThreshold,
        ShardedPumpState state,
        CancellationToken cancellationToken)
    {
        if (this.options.PrefetchPerWorker == 0)
        {
            for (int spin = 0; spin < 3 && this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, state); spin++)
            {
                await Task.Yield();
                while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                {
                    buffer.Add(item);
                }
            }

            return;
        }

        long startTimestamp = Stopwatch.GetTimestamp();
        while (this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, state))
        {
            var remaining = this.options.CompletionFlushInterval - Stopwatch.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount)
            {
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                waitCts.CancelAfter(remaining);
                try
                {
                    if (!await reader.WaitToReadAsync(waitCts.Token))
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            else
            {
                await Task.Yield();
            }

            while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
            {
                buffer.Add(item);
            }
        }

        while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var trailing))
        {
            buffer.Add(trailing);
        }
    }

    private async Task RunShardedWorkerAsync(
        int workerIndex,
        ConcurrentPriorityQueue<ShardedWorkItem, long> workQueue,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        var workerWake = state.WorkerWakes[workerIndex];
        while (true)
        {
            while (workQueue.TryDequeue(out var item, out _))
            {
                Interlocked.Decrement(ref state.QueuedForWorkers);
                Interlocked.Increment(ref state.ActiveWorkers);
                AllocationOutcome outcome;
                try
                {
                    outcome = await this.handler(item.Grant, CancellationToken.None);
                }
                catch
                {
                    outcome = DefaultFailureOutcome;
                }

                var grant = item.Grant;
                completionChannels[item.AssignedShard].Writer.TryWrite(new AllocationCompletionItem(
                    grant.Tenant,
                    grant.WorkId,
                    grant.Lease!.LeaseId,
                    outcome));
                state.PumpWakes[item.AssignedShard].Pulse();
                Interlocked.Decrement(ref state.ActiveWorkers);
            }

            long waitTicket = workerWake.PrepareWait();
            if (workQueue.TryDequeue(out var racedItem, out _))
            {
                Interlocked.Decrement(ref state.QueuedForWorkers);
                Interlocked.Increment(ref state.ActiveWorkers);
                AllocationOutcome outcome;
                try
                {
                    outcome = await this.handler(racedItem.Grant, CancellationToken.None);
                }
                catch
                {
                    outcome = DefaultFailureOutcome;
                }

                var grant = racedItem.Grant;
                completionChannels[racedItem.AssignedShard].Writer.TryWrite(new AllocationCompletionItem(
                    grant.Tenant,
                    grant.WorkId,
                    grant.Lease!.LeaseId,
                    outcome));
                state.PumpWakes[racedItem.AssignedShard].Pulse();
                Interlocked.Decrement(ref state.ActiveWorkers);
                continue;
            }

            if (Volatile.Read(ref state.WorkersStop) != 0)
            {
                break;
            }

            await workerWake.WaitAsync(waitTicket);
        }
    }

    internal readonly record struct ShardedWorkItem(AllocatedWorkGrant Grant, int AssignedShard);

    private readonly record struct CompletionSegmentParameters(
        NpgsqlParameter<ArraySegment<string>> Tenants,
        NpgsqlParameter<ArraySegment<Guid>> WorkIds,
        NpgsqlParameter<ArraySegment<Guid>> LeaseIds,
        NpgsqlParameter<ArraySegment<short>> Kinds,
        NpgsqlParameter<ArraySegment<string>> Results,
        NpgsqlParameter<ArraySegment<string>> Reasons);

    private static CompletionSegmentParameters AddCompletionSegmentParameters(NpgsqlCommand command)
    {
        var tenants = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        var workIds = new NpgsqlParameter<ArraySegment<Guid>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            TypedValue = ArraySegment<Guid>.Empty,
        };
        var leaseIds = new NpgsqlParameter<ArraySegment<Guid>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            TypedValue = ArraySegment<Guid>.Empty,
        };
        var kinds = new NpgsqlParameter<ArraySegment<short>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint,
            TypedValue = ArraySegment<short>.Empty,
        };
        var results = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        var reasons = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        command.Parameters.Add(tenants);
        command.Parameters.Add(workIds);
        command.Parameters.Add(leaseIds);
        command.Parameters.Add(kinds);
        command.Parameters.Add(results);
        command.Parameters.Add(reasons);
        return new CompletionSegmentParameters(tenants, workIds, leaseIds, kinds, results, reasons);
    }

    private struct ReusableCompletionBuffers
    {
        private string[] tenantsBuffer;
        private Guid[] workIdsBuffer;
        private Guid[] leaseIdsBuffer;
        private short[] kindsBuffer;
        private string[] resultsBuffer;
        private string[] reasonsBuffer;
        private int lastPackedCount;

        public ReusableCompletionBuffers(int initialCapacity)
        {
            int cap = Math.Max(initialCapacity, 16);
            this.tenantsBuffer = new string[cap];
            this.workIdsBuffer = new Guid[cap];
            this.leaseIdsBuffer = new Guid[cap];
            this.kindsBuffer = new short[cap];
            this.resultsBuffer = new string[cap];
            this.reasonsBuffer = new string[cap];
            this.lastPackedCount = 0;
        }

        public void Bind(IReadOnlyList<AllocationCompletionItem> completions, in CompletionSegmentParameters target)
        {
            ArgumentNullException.ThrowIfNull(completions);
            int count = completions.Count;
            if (count > this.tenantsBuffer.Length)
            {
                this.ClearReferences();
                int nextCap = Math.Max(count, this.tenantsBuffer.Length * 2);
                this.tenantsBuffer = new string[nextCap];
                this.workIdsBuffer = new Guid[nextCap];
                this.leaseIdsBuffer = new Guid[nextCap];
                this.kindsBuffer = new short[nextCap];
                this.resultsBuffer = new string[nextCap];
                this.reasonsBuffer = new string[nextCap];
            }

            int priorPacked = this.lastPackedCount;
            this.lastPackedCount = Math.Max(priorPacked, count);
            PostgresAllocator.PackCompletionsInto(
                completions,
                this.tenantsBuffer.AsSpan(0, count),
                this.workIdsBuffer.AsSpan(0, count),
                this.leaseIdsBuffer.AsSpan(0, count),
                this.kindsBuffer.AsSpan(0, count),
                this.resultsBuffer.AsSpan(0, count),
                this.reasonsBuffer.AsSpan(0, count));

            if (count < priorPacked)
            {
                int tail = priorPacked - count;
                this.tenantsBuffer.AsSpan(count, tail).Clear();
                this.resultsBuffer.AsSpan(count, tail).Clear();
                this.reasonsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastPackedCount = count;
            target.Tenants.TypedValue = new ArraySegment<string>(this.tenantsBuffer, 0, count);
            target.WorkIds.TypedValue = new ArraySegment<Guid>(this.workIdsBuffer, 0, count);
            target.LeaseIds.TypedValue = new ArraySegment<Guid>(this.leaseIdsBuffer, 0, count);
            target.Kinds.TypedValue = new ArraySegment<short>(this.kindsBuffer, 0, count);
            target.Results.TypedValue = new ArraySegment<string>(this.resultsBuffer, 0, count);
            target.Reasons.TypedValue = new ArraySegment<string>(this.reasonsBuffer, 0, count);
        }

        public void ClearReferences()
        {
            if (this.lastPackedCount > 0)
            {
                this.tenantsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.resultsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.reasonsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.lastPackedCount = 0;
            }
        }
    }

    private sealed class ShardedPumpState
    {
        public readonly int[] ShardOutstanding;
        public readonly ResettableWakeSignal[] WorkerWakes;
        public readonly ResettableWakeSignal[] PumpWakes;
        public int TotalOutstandingLeases;
        public int ActiveGrantCalls;
        public int QueuedForWorkers;
        public int ActiveWorkers;
        public int WorkersStop;
        public int DrainedStop;
        public int Faulted;
        public long ActivityEpoch;
        public long RunApplied;
        public long BudgetClaimed;

        public ShardedPumpState(int shardCount, int workerCount)
        {
            this.ShardOutstanding = new int[shardCount];
            this.WorkerWakes = new ResettableWakeSignal[workerCount];
            for (int i = 0; i < workerCount; i++)
            {
                this.WorkerWakes[i] = new ResettableWakeSignal();
            }

            this.PumpWakes = new ResettableWakeSignal[shardCount];
            for (int i = 0; i < shardCount; i++)
            {
                this.PumpWakes[i] = new ResettableWakeSignal();
            }
        }

        public void PulseWorkers()
        {
            for (int i = 0; i < this.WorkerWakes.Length; i++)
            {
                this.WorkerWakes[i].Pulse();
            }
        }

        public void PulsePumps()
        {
            for (int i = 0; i < this.PumpWakes.Length; i++)
            {
                this.PumpWakes[i].Pulse();
            }
        }
    }

    internal sealed class PreparedShardSession : IAsyncDisposable
    {
        private readonly NpgsqlCommand grantCommand;
        private readonly NpgsqlParameter<int> grantWantedParam;
        private readonly NpgsqlCommand completeCommand;
        private readonly CompletionSegmentParameters completeParams;
        private readonly NpgsqlCommand handoffCommand;
        private readonly CompletionSegmentParameters handoffCompletionParams;
        private readonly NpgsqlParameter<int> handoffMaxGrantsParam;
        private readonly NpgsqlCommand pendingCommand;
        private ReusableCompletionBuffers completionBuffers;

        private PreparedShardSession(
            NpgsqlCommand grantCommand,
            NpgsqlParameter<int> grantWantedParam,
            NpgsqlCommand completeCommand,
            CompletionSegmentParameters completeParams,
            NpgsqlCommand handoffCommand,
            CompletionSegmentParameters handoffCompletionParams,
            NpgsqlParameter<int> handoffMaxGrantsParam,
            NpgsqlCommand pendingCommand,
            int initialCompletionCapacity)
        {
            this.pendingCommand = pendingCommand;
            this.grantCommand = grantCommand;
            this.grantWantedParam = grantWantedParam;
            this.completeCommand = completeCommand;
            this.completeParams = completeParams;
            this.handoffCommand = handoffCommand;
            this.handoffCompletionParams = handoffCompletionParams;
            this.handoffMaxGrantsParam = handoffMaxGrantsParam;
            this.completionBuffers = new ReusableCompletionBuffers(initialCompletionCapacity);
        }

        public static async Task<PreparedShardSession> CreateAsync(
            NpgsqlConnection connection,
            string pool,
            int shardIndex,
            AllocationLimits limits,
            TimeSpan leaseDuration,
            int initialCompletionCapacity,
            bool asynchronousGrantCommit,
            CancellationToken cancellationToken)
        {
            int keyCap = limits.FairnessKey?.Concurrency ?? 0;
            TimeSpan retention = limits.ReceiptRetention ?? TimeSpan.Zero;

            var grant = new NpgsqlCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantRelaxedShardSql) : PostgresAllocator.GrantRelaxedShardSql,
                connection);
            grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            grant.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var grantWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            grant.Parameters.Add(grantWanted);
            AddShardPolicyParameters(grant, keyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            var complete = new NpgsqlCommand(PostgresAllocator.CompleteRelaxedShardSql, connection);
            var completeSegments = AddCompletionSegmentParameters(complete);
            complete.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            var handoff = new NpgsqlCommand(PostgresAllocator.HandoffRelaxedShardSql, connection);
            var handoffSegments = AddCompletionSegmentParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var handoffMaxGrants = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            handoff.Parameters.Add(handoffMaxGrants);
            handoff.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false });
            AddShardPolicyParameters(handoff, keyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            var pending = new NpgsqlCommand(PostgresAllocator.PoolHasPendingSql, connection);
            pending.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            await grant.PrepareAsync(cancellationToken);
            await complete.PrepareAsync(cancellationToken);
            await handoff.PrepareAsync(cancellationToken);
            await pending.PrepareAsync(cancellationToken);
            return new PreparedShardSession(
                grant,
                grantWanted,
                complete,
                completeSegments,
                handoff,
                handoffSegments,
                handoffMaxGrants,
                pending,
                initialCompletionCapacity);
        }

        public async Task ExecuteGrantAsync(
            int wanted,
            List<ShardedWorkItem> destination,
            CancellationToken cancellationToken)
        {
            this.grantWantedParam.TypedValue = wanted;
            try
            {
                await using var reader = await ExecuteShardCommandAsync(this.grantCommand, cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    Guid workId = reader.GetGuid(2);
                    AllocationLease lease = new(
                        workId,
                        reader.GetGuid(4),
                        new DateTimeOffset(reader.GetDateTime(6), TimeSpan.Zero),
                        reader.GetString(5));
                    AllocatedWorkGrant grant = new(
                        reader.GetString(0),
                        reader.GetGuid(1),
                        workId,
                        new DateTimeOffset(reader.GetDateTime(3), TimeSpan.Zero),
                        lease,
                        reader.GetInt64(7));
                    destination.Add(new ShardedWorkItem(grant, reader.GetInt32(8)));
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }

        public async Task<int> ExecuteCompleteAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.completeParams);
            int applied = 0;
            await using var reader = await ExecuteShardCommandAsync(this.completeCommand, cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied++;
            }

            return applied;
        }

        public async Task<int> ExecuteHandoffAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            int maxGrants,
            List<ShardedWorkItem> grantedDestination,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.handoffCompletionParams);
            this.handoffMaxGrantsParam.TypedValue = maxGrants;
            int applied = 0;
            try
            {
                await using var reader = await ExecuteShardCommandAsync(this.handoffCommand, cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.GetBoolean(0))
                    {
                        applied++;
                    }
                    else
                    {
                        Guid workId = reader.GetGuid(3);
                        AllocationLease lease = new(
                            workId,
                            reader.GetGuid(6),
                            new DateTimeOffset(reader.GetDateTime(8), TimeSpan.Zero),
                            reader.GetString(7));
                        AllocatedWorkGrant grant = new(
                            reader.GetString(1),
                            reader.GetGuid(2),
                            workId,
                            new DateTimeOffset(reader.GetDateTime(5), TimeSpan.Zero),
                            lease,
                            reader.GetInt64(9));
                        grantedDestination.Add(new ShardedWorkItem(grant, reader.GetInt32(10)));
                    }
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
        }

        // Each prepared function is an implicit transaction. PostgreSQL rolls
        // back a deadlock victim before returning any of the function's rows.
        private static async Task<NpgsqlDataReader> ExecuteShardCommandAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            for (int attempt = 0; ; ++attempt)
            {
                try
                {
                    return await command.ExecuteReaderAsync(cancellationToken);
                }
                catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.DeadlockDetected && attempt < 3)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(2, 12) * (attempt + 1)), cancellationToken);
                }
            }
        }

        /// <summary>Returns whether any reservation of the pool still waits for a grant, without writing or locking.</summary>
        public async Task<bool> PoolHasPendingAsync(CancellationToken cancellationToken) =>
            (bool)(await this.pendingCommand.ExecuteScalarAsync(cancellationToken))!;

        public async ValueTask DisposeAsync()
        {
            this.completionBuffers.ClearReferences();
            await this.grantCommand.DisposeAsync();
            await this.completeCommand.DisposeAsync();
            await this.handoffCommand.DisposeAsync();
            await this.pendingCommand.DisposeAsync();
        }

        private static void AddShardPolicyParameters(
            NpgsqlCommand command,
            int keyCap,
            TimeSpan retention,
            TimeSpan? maximumAdmissionWindow,
            TimeSpan leaseDuration)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = keyCap });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });
            if (maximumAdmissionWindow is { } maxWindow)
            {
                command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = maxWindow });
            }
            else
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
            }

            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        }
    }

    /// <summary>Open connections and prepared sessions handed from <see cref="WarmAsync"/> to the next run.</summary>
    private sealed class WarmSessions(
        NpgsqlConnection?[] connections,
        PreparedBatchSession? batchSession,
        PreparedShardSession?[]? shardSessions) : IAsyncDisposable
    {
        public NpgsqlConnection?[] Connections { get; } = connections;

        public PreparedBatchSession? BatchSession { get; } = batchSession;

        public PreparedShardSession?[]? ShardSessions { get; } = shardSessions;

        public async ValueTask DisposeAsync()
        {
            if (this.BatchSession is { } batch)
            {
                await batch.DisposeAsync();
            }

            await DisposeShardSessionsAsync(this.Connections, this.ShardSessions ?? new PreparedShardSession?[this.Connections.Length]);
        }
    }

    private sealed class PumpState
    {
        public int OutstandingLeases;
        public int QueuedForWorkers;
        public int ActiveWorkers;
    }

    internal sealed class PreparedBatchSession : IAsyncDisposable
    {
        private readonly NpgsqlCommand grantCommand;
        private readonly NpgsqlParameter<int> grantWantedParam;
        private readonly NpgsqlCommand completeCommand;
        private readonly CompletionSegmentParameters completeParams;
        private readonly NpgsqlCommand handoffCommand;
        private readonly CompletionSegmentParameters handoffCompletionParams;
        private readonly NpgsqlParameter<int> handoffMaxGrantsParam;
        private readonly NpgsqlParameter<bool> handoffReplaceAcceptedParam;
        private ReusableCompletionBuffers completionBuffers;

        private PreparedBatchSession(
            NpgsqlCommand grantCommand,
            NpgsqlParameter<int> grantWantedParam,
            NpgsqlCommand completeCommand,
            CompletionSegmentParameters completeParams,
            NpgsqlCommand handoffCommand,
            CompletionSegmentParameters handoffCompletionParams,
            NpgsqlParameter<int> handoffMaxGrantsParam,
            NpgsqlParameter<bool> handoffReplaceAcceptedParam,
            int initialCompletionCapacity)
        {
            this.grantCommand = grantCommand;
            this.grantWantedParam = grantWantedParam;
            this.completeCommand = completeCommand;
            this.completeParams = completeParams;
            this.handoffCommand = handoffCommand;
            this.handoffCompletionParams = handoffCompletionParams;
            this.handoffMaxGrantsParam = handoffMaxGrantsParam;
            this.handoffReplaceAcceptedParam = handoffReplaceAcceptedParam;
            this.completionBuffers = new ReusableCompletionBuffers(initialCompletionCapacity);
        }

        public static async Task<PreparedBatchSession> CreateAsync(
            NpgsqlConnection connection,
            string pool,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration,
            int initialCompletionCapacity,
            bool asynchronousGrantCommit,
            CancellationToken cancellationToken)
        {
            var grant = new NpgsqlCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantBatchSql) : PostgresAllocator.GrantBatchSql,
                connection);
            grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            var grantWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            grant.Parameters.Add(grantWanted);
            AddConstantPolicyParameters(grant, limits, topology, leaseDuration);

            var complete = new NpgsqlCommand(PostgresAllocator.CompleteBatchSql, connection);
            var completeSegments = AddCompletionSegmentParameters(complete);

            var handoff = new NpgsqlCommand(PostgresAllocator.HandoffBatchSql, connection);
            var handoffSegments = AddCompletionSegmentParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            var handoffMaxGrants = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            var handoffReplaceOnly = new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false };
            handoff.Parameters.Add(handoffMaxGrants);
            handoff.Parameters.Add(handoffReplaceOnly);
            AddConstantPolicyParameters(handoff, limits, topology, leaseDuration);

            await grant.PrepareAsync(cancellationToken);
            await complete.PrepareAsync(cancellationToken);
            await handoff.PrepareAsync(cancellationToken);
            return new PreparedBatchSession(
                grant,
                grantWanted,
                complete,
                completeSegments,
                handoff,
                handoffSegments,
                handoffMaxGrants,
                handoffReplaceOnly,
                initialCompletionCapacity);
        }

        public async Task ExecuteGrantAsync(
            int wanted,
            List<AllocatedWorkGrant> destination,
            CancellationToken cancellationToken)
        {
            this.grantWantedParam.TypedValue = wanted;
            try
            {
                await using var reader = await this.grantCommand.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    destination.Add(PostgresAllocator.ReadBatchGrantRow(reader, 0, hasLease: true));
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }

        public async Task<int> ExecuteCompleteAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.completeParams);
            int applied = 0;
            await using var reader = await this.completeCommand.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied++;
            }

            return applied;
        }

        public async Task<int> ExecuteHandoffAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            int maxGrants,
            bool replaceAcceptedOnly,
            List<AllocatedWorkGrant> grantedDestination,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.handoffCompletionParams);
            this.handoffMaxGrantsParam.TypedValue = maxGrants;
            this.handoffReplaceAcceptedParam.TypedValue = replaceAcceptedOnly;
            int applied = 0;
            try
            {
                await using var reader = await this.handoffCommand.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.GetBoolean(0))
                    {
                        applied++;
                    }
                    else
                    {
                        Guid workId = reader.GetGuid(3);
                        AllocationLease lease = new(
                            workId,
                            reader.GetGuid(6),
                            new DateTimeOffset(reader.GetDateTime(8), TimeSpan.Zero),
                            reader.GetString(7));
                        grantedDestination.Add(new AllocatedWorkGrant(
                            reader.GetString(1),
                            reader.GetGuid(2),
                            workId,
                            new DateTimeOffset(reader.GetDateTime(5), TimeSpan.Zero),
                            lease));
                    }
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
        }

        public async ValueTask DisposeAsync()
        {
            this.completionBuffers.ClearReferences();
            await this.grantCommand.DisposeAsync();
            await this.completeCommand.DisposeAsync();
            await this.handoffCommand.DisposeAsync();
        }

        private static void AddConstantPolicyParameters(
            NpgsqlCommand command,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.Pool });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.PerTenant });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.FairnessKey?.Concurrency ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.FairnessKey?.Pending ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = limits.OrderingIdentity });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology?.SizingInput ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = topology?.ExplicitSizing ?? false });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology?.StripeCount ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = limits.ReceiptRetention ?? TimeSpan.Zero });
            if (limits.MaximumAdmissionWindow is { } maxWindow)
            {
                command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = maxWindow });
            }
            else
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
            }

            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        }
    }
}
