using System.Diagnostics;
using System.Threading.Channels;

using Npgsql;
using NpgsqlTypes;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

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

    /// <summary>Maximum time a completed lease waits in memory while workers remain busy with prefetched work.</summary>
    public TimeSpan CompletionFlushInterval { get; init; } = TimeSpan.FromMilliseconds(2);

    /// <summary>Worker lease duration requested on each claimed allocation.</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Idle backoff between empty grant polls when running continuously.</summary>
    public TimeSpan PollDelay { get; init; } = TimeSpan.FromMilliseconds(5);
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
    private readonly int targetWindow;
    private readonly int flushThreshold;
    private long completedCount;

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
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.CompletionFlushInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.PollDelay, TimeSpan.Zero);
        PostgresAllocator.ValidateBatchGrantInputs(pool, 1, limits, resolved.LeaseDuration, out var boundTopology);

        this.dataSource = dataSource;
        this.pool = pool;
        this.limits = limits;
        this.topology = boundTopology;
        this.handler = handler;
        this.options = resolved;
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

    /// <inheritdoc />
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private async Task<long> RunCoreAsync(bool stopWhenDrained, long? expectedCompletions, CancellationToken cancellationToken)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var session = await PreparedBatchSession.CreateAsync(
            connection, this.pool, this.limits, this.topology, this.options.LeaseDuration, cancellationToken).ConfigureAwait(false);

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

                if (expectedCompletions is { } target && runApplied + Volatile.Read(ref state.OutstandingLeases) >= target)
                {
                    acceptingNewWork = false;
                }

                while (pendingCompletions.Count < this.options.CompletionBatchSize &&
                       completionChannel.Reader.TryRead(out var readyItem))
                {
                    pendingCompletions.Add(readyItem);
                }

                if (pendingCompletions.Count > 0 && this.ShouldCoalesceMore(pendingCompletions.Count, state))
                {
                    await this.CoalesceCompletionsAsync(completionChannel.Reader, pendingCompletions, state, cancellationToken)
                        .ConfigureAwait(false);
                }

                if (pendingCompletions.Count > 0)
                {
                    int currentUncompleted = Volatile.Read(ref state.OutstandingLeases);
                    int finishedNow = pendingCompletions.Count;
                    int openAfterComplete = Math.Max(0, currentUncompleted - finishedNow);
                    int desiredGrants = acceptingNewWork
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
                            acceptingNewWork ? cancellationToken : CancellationToken.None).ConfigureAwait(false);
                    }
                    else
                    {
                        appliedNow = await session.ExecuteCompleteAsync(
                            pendingCompletions,
                            CancellationToken.None).ConfigureAwait(false);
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
                        for (int i = 0; i < grantBuffer.Count; i++)
                        {
                            workChannel.Writer.TryWrite(grantBuffer[i]);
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

                    var item = await completionChannel.Reader.ReadAsync(CancellationToken.None).ConfigureAwait(false);
                    pendingCompletions.Add(item);
                    continue;
                }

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
                        await session.ExecuteGrantAsync(wanted, grantBuffer, cancellationToken).ConfigureAwait(false);
                        if (grantBuffer.Count > 0)
                        {
                            Interlocked.Add(ref state.OutstandingLeases, grantBuffer.Count);
                            Interlocked.Add(ref state.QueuedForWorkers, grantBuffer.Count);
                            for (int i = 0; i < grantBuffer.Count; i++)
                            {
                                workChannel.Writer.TryWrite(grantBuffer[i]);
                            }

                            continue;
                        }

                        if (stopWhenDrained && inFlight == 0)
                        {
                            break;
                        }
                    }
                }

                if (Volatile.Read(ref state.OutstandingLeases) > 0)
                {
                    var nextCompletion = await completionChannel.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                    pendingCompletions.Add(nextCompletion);
                }
                else if (this.options.PollDelay > TimeSpan.Zero)
                {
                    await Task.Delay(this.options.PollDelay, cancellationToken).ConfigureAwait(false);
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
            await Task.WhenAll(workers).ConfigureAwait(false);
            while (completionChannel.Reader.TryRead(out var leftover))
            {
                pendingCompletions.Add(leftover);
                if (pendingCompletions.Count == this.options.CompletionBatchSize)
                {
                    int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None).ConfigureAwait(false);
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
                int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None).ConfigureAwait(false);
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
        while (this.ShouldCoalesceMore(buffer.Count, state) &&
               Stopwatch.GetElapsedTime(startTimestamp) < this.options.CompletionFlushInterval)
        {
            if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount)
            {
                if (!await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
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
        while (await workReader.WaitToReadAsync().ConfigureAwait(false))
        {
            while (workReader.TryRead(out var grant))
            {
                Interlocked.Decrement(ref state.QueuedForWorkers);
                Interlocked.Increment(ref state.ActiveWorkers);
                AllocationOutcome outcome;
                try
                {
                    outcome = await this.handler(grant, CancellationToken.None).ConfigureAwait(false);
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

    private sealed class PumpState
    {
        public int OutstandingLeases;
        public int QueuedForWorkers;
        public int ActiveWorkers;
    }

    private sealed class PreparedBatchSession : IAsyncDisposable
    {
        private readonly NpgsqlCommand grantCommand;
        private readonly NpgsqlCommand completeCommand;
        private readonly NpgsqlCommand handoffCommand;

        private PreparedBatchSession(
            NpgsqlCommand grantCommand,
            NpgsqlCommand completeCommand,
            NpgsqlCommand handoffCommand)
        {
            this.grantCommand = grantCommand;
            this.completeCommand = completeCommand;
            this.handoffCommand = handoffCommand;
        }

        public static async Task<PreparedBatchSession> CreateAsync(
            NpgsqlConnection connection,
            string pool,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            var grant = new NpgsqlCommand(PostgresAllocator.GrantBatchSql, connection);
            grant.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = pool });
            grant.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 });
            AddConstantPolicyParameters(grant, limits, topology, leaseDuration);

            var complete = new NpgsqlCommand(PostgresAllocator.CompleteBatchSql, connection);
            AddEmptyCompletionParameters(complete);

            var handoff = new NpgsqlCommand(PostgresAllocator.HandoffBatchSql, connection);
            AddEmptyCompletionParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = pool });
            handoff.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 });
            handoff.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = false });
            AddConstantPolicyParameters(handoff, limits, topology, leaseDuration);

            await grant.PrepareAsync(cancellationToken).ConfigureAwait(false);
            await complete.PrepareAsync(cancellationToken).ConfigureAwait(false);
            await handoff.PrepareAsync(cancellationToken).ConfigureAwait(false);
            return new PreparedBatchSession(grant, complete, handoff);
        }

        public async Task ExecuteGrantAsync(
            int wanted,
            List<AllocatedWorkGrant> destination,
            CancellationToken cancellationToken)
        {
            this.grantCommand.Parameters[1].Value = wanted;
            try
            {
                await using var reader = await this.grantCommand.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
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
            PostgresAllocator.PackCompletions(
                completions, out var tenants, out var workIds, out var leaseIds, out var kinds, out var results, out var reasons);
            SetCompletionParameters(this.completeCommand, tenants, workIds, leaseIds, kinds, results, reasons);
            int applied = 0;
            await using var reader = await this.completeCommand.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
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
            PostgresAllocator.PackCompletions(
                completions, out var tenants, out var workIds, out var leaseIds, out var kinds, out var results, out var reasons);
            SetCompletionParameters(this.handoffCommand, tenants, workIds, leaseIds, kinds, results, reasons);
            this.handoffCommand.Parameters[7].Value = maxGrants;
            this.handoffCommand.Parameters[8].Value = replaceAcceptedOnly;
            int applied = 0;
            try
            {
                await using var reader = await this.handoffCommand.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    if (reader.GetBoolean(0))
                    {
                        applied++;
                    }
                    else
                    {
                        AllocationLease lease = new(
                            reader.GetGuid(3),
                            reader.GetGuid(6),
                            new DateTimeOffset(reader.GetDateTime(8), TimeSpan.Zero),
                            reader.GetString(7));
                        grantedDestination.Add(new AllocatedWorkGrant(
                            reader.GetString(1),
                            reader.GetGuid(2),
                            reader.GetGuid(3),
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
            await this.grantCommand.DisposeAsync().ConfigureAwait(false);
            await this.completeCommand.DisposeAsync().ConfigureAwait(false);
            await this.handoffCommand.DisposeAsync().ConfigureAwait(false);
        }

        private static void AddEmptyCompletionParameters(NpgsqlCommand command)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Array.Empty<string>() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = Array.Empty<Guid>() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = Array.Empty<Guid>() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint, Value = Array.Empty<short>() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Array.Empty<string>() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Array.Empty<string>() });
        }

        private static void SetCompletionParameters(
            NpgsqlCommand command,
            string[] tenants,
            Guid[] workIds,
            Guid[] leaseIds,
            short[] kinds,
            string[] results,
            string[] reasons)
        {
            command.Parameters[0].Value = tenants;
            command.Parameters[1].Value = workIds;
            command.Parameters[2].Value = leaseIds;
            command.Parameters[3].Value = kinds;
            command.Parameters[4].Value = results;
            command.Parameters[5].Value = reasons;
        }

        private static void AddConstantPolicyParameters(
            NpgsqlCommand command,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limits.Pool });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limits.PerTenant });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limits.FairnessKey?.Concurrency ?? 0 });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limits.FairnessKey?.Pending ?? 0 });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = limits.OrderingIdentity });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = topology?.SizingInput ?? 0 });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = topology?.ExplicitSizing ?? false });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = topology?.StripeCount ?? 0 });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = limits.ReceiptRetention ?? TimeSpan.Zero });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = (object?)limits.MaximumAdmissionWindow ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = true });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = leaseDuration });
        }
    }
}
