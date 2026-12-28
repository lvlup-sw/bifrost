// =============================================================================
// <copyright file="TerminalMessageRelay.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Sends committed terminal messages to the configured emitter after the commit that wrote their receipts.</summary>
/// <remarks>
/// <para>
/// A terminal transition commits its receipt in <c>workflow_emission_receipt</c> with <c>relay_state = 0</c> and stages no
/// envelope. After the commit, the relay claims unsent receipts with <c>claim_emission_relays_v1</c>, stages each message
/// through <see cref="ITerminalOutboxEmitter.StageInTransactionAsync"/> and marks the receipts as sent with
/// <c>settle_emission_relays_v1</c> in the same transaction. The message identity is the emission id: the message carries
/// it, and the emitter puts it on the envelope. A second send after a crash or an ambiguous acknowledgement has the same
/// identity, so the receiver can drop the duplicate.
/// </para>
/// <para>
/// The relay sends no statement while the host is idle. It runs a pass only when a commit of this process staged a
/// receipt (<see cref="Wake"/>), at startup of a coordinator with an emitting activation (<see cref="StartRecovery"/>), and
/// when a recovery timer fires for a claim that must end first. A recovery pass also reads when the next claim ends.
/// </para>
/// </remarks>
internal sealed partial class TerminalMessageRelay : IAsyncDisposable
{
    /// <summary>The largest number of receipts that one claim takes.</summary>
    internal const int BatchLimit = 32;

    private static readonly TimeSpan MinimumRecoveryDelay = TimeSpan.FromMilliseconds(100);

    private readonly DurableTerminalMessages messages;
    private readonly ITerminalOutboxEmitter emitter;
    private readonly NpgsqlDataSource dataSource;
    private readonly string serviceSchema;
    private readonly TimeProvider clock;
    private readonly ILogger logger;
    private readonly TimeSpan lease;
    private readonly TimeSpan? sweepInterval;
    private readonly SemaphoreSlim signal = new(0, 1);
    private readonly CancellationTokenSource stopping = new();
    private readonly Lock gate = new();
    private Task? loop;
    private ITimer? recoveryTimer;
    private DateTimeOffset recoveryDueAt;
    private ITimer? sweepTimer;
    private bool recoverRequested;
    private bool stopped;
    private long requested;
    private long served;
    private long statementCount;
    private TaskCompletionSource passCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Initializes a relay for one service schema.</summary>
    /// <param name="messages">The codec catalog that turns a receipt back into its message.</param>
    /// <param name="emitter">The configured emitter.</param>
    /// <param name="dataSource">The workflow data source.</param>
    /// <param name="serviceSchema">The service schema of the receipts.</param>
    /// <param name="clock">The clock of the recovery timers. Time decisions stay in the database.</param>
    /// <param name="logger">The logger.</param>
    /// <param name="lease">The duration of a claim. Null gives 30 seconds.</param>
    /// <param name="sweepInterval">
    /// A periodic recovery pass. Production code passes null, because an idle host must send no statement. Tests pass a
    /// value to build the broken control of the idle gate.
    /// </param>
    internal TerminalMessageRelay(
        DurableTerminalMessages messages,
        ITerminalOutboxEmitter emitter,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        TimeProvider clock,
        ILogger logger,
        TimeSpan? lease = null,
        TimeSpan? sweepInterval = null)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(emitter);
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(serviceSchema);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        this.messages = messages;
        this.emitter = emitter;
        this.dataSource = dataSource;
        this.serviceSchema = serviceSchema;
        this.clock = clock;
        this.logger = logger;
        this.lease = lease ?? TimeSpan.FromSeconds(30);
        this.sweepInterval = sweepInterval;
        this.WakeHandle = new RelayWake(this);
    }

    /// <summary>Gets the owner id that this relay writes on its claims.</summary>
    internal Guid Owner { get; } = Guid.NewGuid();

    /// <summary>Gets a post-commit handle that wakes the relay. A rolled-back transaction never calls it.</summary>
    internal IOutboxFlushHandle WakeHandle { get; }

    /// <summary>Gets the number of database statements that the relay sent, for the idle gate.</summary>
    internal long Statements => Interlocked.Read(ref this.statementCount);

    /// <summary>Gets a value indicating whether a recovery timer waits for a claim to end.</summary>
    internal bool RecoveryArmed
    {
        get
        {
            lock (this.gate)
            {
                return this.recoveryTimer is not null;
            }
        }
    }

    /// <summary>Asks for a pass after a commit that staged a receipt. Calls that come during a pass give one more pass.</summary>
    internal void Wake()
    {
        lock (this.gate)
        {
            if (this.stopped)
            {
                return;
            }

            this.requested++;
            this.EnsureStartedLocked();
        }

        try
        {
            this.signal.Release();
        }
        catch (Exception error) when (error is SemaphoreFullException or ObjectDisposedException)
        {
        }
    }

    /// <summary>Asks for a recovery pass: claim every free receipt, then arm a timer for claims that must end first.</summary>
    internal void StartRecovery()
    {
        lock (this.gate)
        {
            if (this.stopped)
            {
                return;
            }

            this.recoverRequested = true;
            UpdateLockedState();
        }

        this.Wake();

        void UpdateLockedState()
        {
            if (this.sweepInterval is { } interval && this.sweepTimer is null)
            {
                this.sweepTimer = this.clock.CreateTimer(static state => ((TerminalMessageRelay)state!).StartRecovery(), this, interval, interval);
            }
        }
    }

    /// <summary>Waits until every pass asked for before this call has finished.</summary>
    internal async Task DrainAsync(CancellationToken cancellationToken)
    {
        long wanted;
        lock (this.gate)
        {
            wanted = this.requested;
        }

        while (true)
        {
            Task completed;
            lock (this.gate)
            {
                if (this.served >= wanted)
                {
                    return;
                }

                completed = this.passCompleted.Task;
            }

            await completed.WaitAsync(cancellationToken);
        }
    }

    /// <summary>Stops the loop and the timers after the pass that runs now. Later wakes do nothing.</summary>
    /// <remarks>
    /// The pass that runs is not cancelled, so it settles the receipts that it claimed and no claim must end before the next
    /// host can send them. Receipts that no pass took wait for the recovery pass of the next host.
    /// </remarks>
    internal async Task StopAsync()
    {
        Task? running;
        bool first;
        lock (this.gate)
        {
            first = !this.stopped;
            this.stopped = true;
            running = this.loop;
            this.recoveryTimer?.Dispose();
            this.recoveryTimer = null;
            this.sweepTimer?.Dispose();
            this.sweepTimer = null;
        }

        if (first)
        {
            await this.stopping.CancelAsync();
        }

        if (running is null)
        {
            return;
        }

        try
        {
            await running;
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await this.StopAsync();
        this.stopping.Dispose();
        this.signal.Dispose();
    }

    private void EnsureStartedLocked()
    {
        this.loop ??= Task.Run(() => this.RunAsync(this.stopping.Token, CancellationToken.None));
    }

    private async Task RunAsync(CancellationToken stopToken, CancellationToken cancellationToken)
    {
        while (!stopToken.IsCancellationRequested)
        {
            try
            {
                await this.signal.WaitAsync(stopToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            long target;
            bool recover;
            lock (this.gate)
            {
                target = this.requested;
                recover = this.recoverRequested;
                this.recoverRequested = false;
            }

            try
            {
                await this.PassAsync(recover, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception error)
            {
                LogPassFailure(this.logger, error);
                this.ArmRecovery(this.lease);
            }
            finally
            {
                ReleaseResources(target);
            }
        }

        void ReleaseResources(long target)
        {
            TaskCompletionSource done;
            lock (this.gate)
            {
                this.served = target;
                done = this.passCompleted;
                this.passCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            done.TrySetResult();
        }
    }

    internal const int MaxRelayAttempts = 5;

    private async Task PassAsync(bool recover, CancellationToken cancellationToken)
    {
        bool failed = false;
        int claimed;
        do
        {
            Interlocked.Increment(ref this.statementCount);
            var batch = await SqlDeliveryAndEmissionStore.ClaimEmissionRelaysAsync(
                this.dataSource, this.serviceSchema, this.Owner, this.lease, BatchLimit, cancellationToken);
            claimed = batch.Count;
            if (claimed > 0 && !await this.RelayAsync(batch, cancellationToken))
            {
                failed = true;
            }
        }
        while (claimed == BatchLimit && !this.stopping.IsCancellationRequested);

        if (failed)
        {
            this.ArmRecovery(this.lease);
        }

        if (!recover)
        {
            return;
        }

        Interlocked.Increment(ref this.statementCount);
        if (await SqlDeliveryAndEmissionStore.NextEmissionRelayDueAsync(this.dataSource, this.serviceSchema, cancellationToken) is { } due)
        {
            this.ArmRecovery(due);
        }
    }

    private async Task<bool> RelayAsync(IReadOnlyList<ClaimedEmissionRelay> batch, CancellationToken cancellationToken)
    {
        bool failed = false;
        var prepared = new List<PreparedRelay>(batch.Count);
        List<Guid>? deadLettered = null;
        foreach (var claim in batch)
        {
            try
            {
                var (message, destination, body) = this.messages.PrepareRelay(claim.Receipt);
                prepared.Add(new PreparedRelay(claim.EmissionId, message, destination, body));
            }
            catch (Exception error) when (error is InvalidOperationException or InvalidDataException or System.Text.Json.JsonException)
            {
                HandleException(ref deadLettered, claim, error, ref failed);
            }
        }

        if (deadLettered is { Count: > 0 })
        {
            try
            {
                Interlocked.Increment(ref this.statementCount);
                _ = await SqlDeliveryAndEmissionStore.FailEmissionRelaysAsync(
                    this.dataSource, this.serviceSchema, deadLettered, this.Owner, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                LogSendFailure(this.logger, deadLettered.Count, error);
                failed = true;
            }
        }

        if (prepared.Count == 0 || await this.SendAsync(prepared, cancellationToken))
        {
            return !failed;
        }

        if (!(prepared.Count > 1))
        {
            return false;
        }

        foreach (var single in prepared)
        {
            failed |= !await this.SendAsync([single], cancellationToken);
        }

        return !failed;

        void HandleException(ref List<Guid>? deadLettered, ClaimedEmissionRelay claim, Exception error, ref bool failed)
        {
            LogUnsendable(this.logger, claim.EmissionId, claim.Attempt, error);
            if (claim.Attempt >= MaxRelayAttempts)
            {
                (deadLettered ??= []).Add(claim.EmissionId);
            }
            else
            {
                failed = true;
            }
        }
    }

    private async Task<bool> SendAsync(IReadOnlyList<PreparedRelay> relays, CancellationToken cancellationToken)
    {
        var handles = new List<IOutboxFlushHandle>(relays.Count);
        short[] codes;
        try
        {
            await using var fence = await WorkflowKernel.EnterFenceAsync(KernelRecoveryFence.Of(this.dataSource), cancellationToken);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            foreach (var relay in relays)
            {
                Interlocked.Increment(ref this.statementCount);
                handles.Add(await this.emitter.StageInTransactionAsync(
                    transaction, relay.Message, relay.Destination, relay.Body, null, cancellationToken));
            }

            Interlocked.Increment(ref this.statementCount);
            var ids = relays.Select(relay => relay.EmissionId).ToArray();
            codes = await SqlDeliveryAndEmissionStore.SettleEmissionRelaysAsync(
                transaction, this.serviceSchema, ids, this.Owner, fence, cancellationToken);
            Interlocked.Increment(ref this.statementCount);
            if (codes.All(code => code == 1))
            {
                await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
                await fence.CommittedAsync();
            }
            else
            {
                await transaction.RollbackAsync(cancellationToken);
                await fence.NoMutationAsync();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error)
        {
            LogSendFailure(this.logger, relays.Count, error);
            return false;
        }

        if (codes.All(code => code == 1))
        {
            foreach (var handle in handles)
            {
                await FlushAfterCommitAsync(handle, cancellationToken);
            }

            return true;
        }

        var retained = new List<PreparedRelay>(relays.Count);
        for (int index = 0; index < relays.Count; index++)
        {
            if (codes[index] == 1)
            {
                retained.Add(relays[index]);
            }
        }

        return retained.Count == 0 || await this.SendAsync(retained, cancellationToken);

        async ValueTask FlushAfterCommitAsync(IOutboxFlushHandle handle, CancellationToken cancellationToken)
        {
            try
            {
                await handle.FlushAsync(cancellationToken);
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                LogFlushFailure(this.logger, error);
            }
        }
    }

    private void ArmRecovery(TimeSpan delay)
    {
        if (delay < MinimumRecoveryDelay)
        {
            delay = MinimumRecoveryDelay;
        }

        lock (this.gate)
        {
            if (this.stopped)
            {
                return;
            }

            var clamped = delay > TimeSpan.FromDays(1) ? TimeSpan.FromDays(1) : delay;
            var dueAt = this.clock.GetUtcNow() + clamped;
            if (this.recoveryTimer is not null && this.recoveryDueAt <= dueAt)
            {
                return;
            }

            this.recoveryTimer?.Dispose();
            this.recoveryDueAt = dueAt;
            this.recoveryTimer = this.clock.CreateTimer(
                static state => ((TerminalMessageRelay)state!).FireRecovery(), this, clamped, Timeout.InfiniteTimeSpan);
        }
    }

    private void FireRecovery()
    {
        lock (this.gate)
        {
            this.recoveryTimer?.Dispose();
            this.recoveryTimer = null;
        }

        this.StartRecovery();
    }

    [LoggerMessage(EventId = 1261, Level = LogLevel.Warning, Message = "A terminal message relay pass failed.")]
    private static partial void LogPassFailure(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1262, Level = LogLevel.Error,
        Message = "Terminal message {EmissionId} cannot be relayed on this host (attempt {Attempt}).")]
    private static partial void LogUnsendable(ILogger logger, Guid emissionId, int attempt, Exception error);

    [LoggerMessage(EventId = 1263, Level = LogLevel.Warning, Message = "Relaying {Count} terminal messages failed. The claims stay until they end.")]
    private static partial void LogSendFailure(ILogger logger, int count, Exception error);

    [LoggerMessage(EventId = 1264, Level = LogLevel.Warning, Message = "Flushing a relayed terminal message failed. The emitter keeps the staged message.")]
    private static partial void LogFlushFailure(ILogger logger, Exception error);

    private sealed record PreparedRelay(Guid EmissionId, IWorkflowTerminalMessage Message, Uri Destination, byte[] Body);

    private sealed class RelayWake(TerminalMessageRelay relay) : IOutboxFlushHandle
    {
        public Task FlushAsync(CancellationToken cancellationToken = default)
        {
            relay.Wake();
            return Task.CompletedTask;
        }
    }
}
