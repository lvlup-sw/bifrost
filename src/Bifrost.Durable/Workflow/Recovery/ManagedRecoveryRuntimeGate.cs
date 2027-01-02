using System.Diagnostics.Metrics;
using System.Text;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Fences workload mutations and external sends by a writer epoch kept in the managed workload database.</summary>
/// <remarks>
/// Every host of an installation follows one epoch row. A provider failover or a restore moves the epoch, and each host drains
/// its permits in flight before it grants permits under the new epoch. Needs only the privileges of the workload role.
/// </remarks>
public sealed partial class ManagedRecoveryRuntimeGate : IRecoveryRuntimeGate
{
    private static readonly Meter Meter = ProcessLifetime.Own(new Meter("Bifrost.Durable")).Value;
    private static readonly Counter<long> Renewals = Meter.CreateCounter<long>("bifrost.recovery.managed.renewals", "{renewal}");
    private static readonly Counter<long> Refusals = Meter.CreateCounter<long>("bifrost.recovery.managed.refusals", "{mutation}");

    private readonly NpgsqlDataSource workload;
    private readonly ManagedRecoveryOptions options;
    private readonly IManagedRecoveryHighWater highWater;
    private readonly ILogger logger;
    private readonly Lock sync = new();
    private RecoveryEpoch? current;
    private long inFlight;
    private TaskCompletionSource? renewal;
    private TaskCompletionSource? drained;

    /// <summary>Binds the gate to the workload database and the stated provider guarantees.</summary>
    public ManagedRecoveryRuntimeGate(NpgsqlDataSource workload, ManagedRecoveryOptions options, ILogger<ManagedRecoveryRuntimeGate>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(workload);
        ArgumentNullException.ThrowIfNull(options);
        options = options.Copy();
        ValidateId(options.Installation, nameof(options));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.DrainTimeout, TimeSpan.Zero, nameof(options));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.DrainTimeout, TimeSpan.FromMilliseconds(int.MaxValue), nameof(options));
        if (options.Acknowledgment is < ManagedCommitAcknowledgment.Unknown or > ManagedCommitAcknowledgment.Asynchronous)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "The commit acknowledgment is not a defined value.");
        }

        if (options.RequireSharedHighWater && options.HighWater is null)
        {
            throw new ArgumentException("Register the shared managed high-water store before starting recovery.", nameof(options));
        }

        this.workload = workload;
        this.options = options;
        this.highWater = options.HighWater ?? new FileManagedRecoveryHighWater(options.HighWaterDirectory ?? AppContext.BaseDirectory);
        this.logger = (ILogger?)logger ?? NullLogger.Instance;
        if (options.HighWater is null)
        {
            LogPerHostHighWater(this.logger, options.Installation, options.HighWaterDirectory ?? AppContext.BaseDirectory);
        }
    }

    /// <summary>Gets the epoch this host follows, or null before <see cref="StartAsync"/> completes.</summary>
    public RecoveryEpoch? CurrentEpoch => Volatile.Read(ref this.current);

    /// <summary>Gets the number of epoch moves that this host made or followed since it started.</summary>
    public long RenewalCount => Interlocked.Read(ref this.renewalCount);

    private long renewalCount;

    /// <summary>Gets the clock that drives the wait before the shared high-water mark is read again.</summary>
    internal TimeProvider RetryClock { get; init; } = TimeProvider.System;

    /// <summary>Checks the stated guarantees, records them with the server identity, and joins or moves the installation epoch.</summary>
    public async Task<RecoveryEpoch> StartAsync(CancellationToken cancellationToken = default)
    {
        if (this.options.RequireLosslessFailover && this.options.Acknowledgment != ManagedCommitAcknowledgment.Synchronous)
        {
            throw new RecoveryGateException(
                $"ManagedRecoveryOptions.RequireLosslessFailover needs a provider with synchronous commit acknowledgment, but " +
                $"ManagedRecoveryOptions.Acknowledgment is {this.options.Acknowledgment}. Enable synchronous replication on the provider, " +
                "or clear RequireLosslessFailover.");
        }

        await this.RenewAsync(preflight: true, cancellationToken);
        return this.CurrentEpoch ?? throw new RecoveryGateException("The managed recovery gate did not join an epoch.");
    }

    /// <inheritdoc />
    public async ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryEpoch epoch, RecoveryScope? scope, RecoveryMutation mutation,
        Guid operationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(epoch);
        ArgumentOutOfRangeException.ThrowIfEqual(operationId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan((int)mutation, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((int)mutation, (int)RecoveryMutation.Callback);
        return await this.EnterCheckedAsync(epoch, worker: false, cancellationToken);
    }

    /// <summary>Admits worker operations only after the independent floor and the installation row agree.</summary>
    internal ValueTask<IRecoveryMutationPermit> EnterWorkerAsync(RecoveryEpoch epoch, CancellationToken cancellationToken) =>
        this.EnterCheckedAsync(epoch, worker: true, cancellationToken);

    private async ValueTask VerifyFloorAsync(RecoveryEpoch epoch, bool worker, CancellationToken cancellationToken)
    {
        if (!this.options.RequireSharedHighWater && !worker)
        {
            return;
        }

        if (this.CurrentEpoch == epoch && await this.highWater.ReadAsync(epoch.Installation, cancellationToken) == epoch.Value)
        {
            return;
        }

        Refusals.Add(1);
        throw new RecoveryGateException("The independent recovery epoch must match the active workload epoch.");
    }

    private async ValueTask<IRecoveryMutationPermit> EnterCheckedAsync(RecoveryEpoch epoch, bool worker, CancellationToken cancellationToken)
    {
        await this.AdmitAsync(epoch, cancellationToken);
        await using (var permit = ResourceAcquisition.OwnAsync(new ManagedPermit(this, epoch)))
        {
            var (stale, restored) = await this.CheckAsync(epoch, cancellationToken);
            if (worker && restored)
            {
                throw new RecoveryGateException("Reconcile the restore before accepting worker operations.");
            }

            if (stale is null)
            {
                await this.VerifyFloorAsync(epoch, worker, cancellationToken);
                return permit.Transfer();
            }
        }

        throw await this.RefuseStaleAsync(epoch, cancellationToken);
    }

    /// <summary>
    /// Registers a mutation in the transaction of a caller and stages its epoch there. Every check runs on the connection of
    /// the caller. A caller that holds the last connection of its pool would otherwise wait for a second one that never comes.
    /// </summary>
    /// <remarks>A refusal does not renew the epoch, because the open transaction can hold the epoch row. The next call outside it does.</remarks>
    internal async ValueTask<IRecoveryMutationPermit> EnterStagedAsync(NpgsqlTransaction transaction, RecoveryEpoch epoch,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(epoch);
        await this.AdmitAsync(epoch, cancellationToken);
        await using var permit = ResourceAcquisition.OwnAsync(new ManagedPermit(this, epoch));
        await this.StageAsync(transaction, epoch, cancellationToken);
        await this.CheckGenerationAsync(transaction, epoch, cancellationToken);
        return permit.Transfer();
    }

    /// <summary>Checks that an external send prepared under the epoch may go out now. Returns whether the restore mark is set.</summary>
    internal async Task<bool> VerifySendAsync(RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(epoch);
        await this.AdmitAsync(epoch, cancellationToken);
        ServerState? stale;
        bool restored;
        using (var leave = new InFlightLeaveScope(this))
        {
            (stale, restored) = await this.CheckAsync(epoch, cancellationToken);
            if (stale is null)
            {
                await this.VerifyFloorAsync(epoch, worker: false, cancellationToken);
            }
        }

        return stale is null ? restored : throw await this.RefuseStaleAsync(epoch, cancellationToken);
    }

    private async Task AdmitAsync(RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        while (this.TryEnterInFlightOrGetRenewal(epoch) is { } renewal)
        {
            Task wait = renewal.Task;
            await this.WaitRenewalAsync(wait, cancellationToken);
        }
    }

    private TaskCompletionSource? TryEnterInFlightOrGetRenewal(RecoveryEpoch epoch)
    {
        lock (this.sync)
        {
            if (this.renewal is not null)
            {
                return this.renewal;
            }

            if (this.current is null)
            {
                throw new RecoveryGateException("The managed recovery gate has not joined an epoch.");
            }

            if (this.current != epoch)
            {
                Refusals.Add(1);
                throw new RecoveryGateException("The mutation belongs to a different recovery epoch.");
            }

            this.inFlight++;
            return null;
        }
    }

    /// <summary>Gets the longest time that a caller waits for a renewal: twice the drain timeout and 30 seconds.</summary>
    private TimeSpan RenewalBound =>
        this.options.DrainTimeout + this.options.DrainTimeout + TimeSpan.FromSeconds(30);

    /// <summary>Waits for a renewal that another caller runs, and refuses the caller when the renewal passes its bound.</summary>
    private async Task WaitRenewalAsync(Task renewal, CancellationToken cancellationToken)
    {
        try
        {
            await renewal.WaitAsync(this.RenewalBound, cancellationToken);
        }
        catch (TimeoutException)
        {
            Refusals.Add(1);
            throw new RecoveryGateException("The managed recovery epoch renewal did not finish in time. The mutation is refused.");
        }
    }

    private void Leave()
    {
        lock (this.sync)
        {
            this.inFlight--;
            if (this.inFlight == 0)
            {
                this.drained?.TrySetResult();
            }
        }
    }

    private static void ValidateId(string id, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id, parameter);
        if (Encoding.UTF8.GetByteCount(id) > 320 || id.Contains('\0'))
        {
            throw new ArgumentException("The recovery identity exceeds the supported bounds.", parameter);
        }
    }

    /// <summary>Locks the epoch row in the workload transaction, so the mutation commits only under its own epoch.</summary>
    /// <remarks>
    /// The row must also name the server of the transaction connection. A promoted copy of the row keeps the epoch number but
    /// runs on a new timeline. An independent replacement can reuse the same timeline and endpoint, so also compare
    /// the cluster identity when both the stored row and the transaction role provide it, as at admission.
    /// PostgreSQL can check EXECUTE even on an unused branch. Prepare the control query separately under the epoch lock.
    /// </remarks>
    private async Task StageAsync(NpgsqlTransaction transaction, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT CASE WHEN pg_catalog.has_function_privilege('pg_catalog.pg_control_system()', 'EXECUTE')
                        THEN pg_catalog.split_part(system_identifier, '/', 1) ELSE '' END
            FROM bifrost_allocation.managed_epoch
            WHERE installation = $1 AND epoch = $2 AND NOT pg_catalog.pg_is_in_recovery()
              AND server_address IS NOT DISTINCT FROM pg_catalog.host(pg_catalog.inet_server_addr())
              AND server_port IS NOT DISTINCT FROM pg_catalog.inet_server_port()
              AND pg_catalog.split_part(COALESCE(system_identifier, ''), '/', 2) = {Timeline}
            FOR SHARE
            """, transaction.Connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(epoch.Installation)
            .BigInt(epoch.Value);
        object? row;
        try
        {
            row = await command.ExecuteScalarAsync(cancellationToken);
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.ReadOnlySqlTransaction)
        {
            Refusals.Add(1);
            throw new RecoveryGateException($"The managed workload server is read-only ({error.SqlState}). The mutation is refused.");
        }

        if (row is string { Length: > 0 } expected)
        {
            await using var cluster = new NpgsqlCommand(
                "SELECT system_identifier::text FROM pg_catalog.pg_control_system()", transaction.Connection, transaction);
            if (await cluster.ExecuteScalarAsync(cancellationToken) as string != expected)
            {
                row = null;
            }
        }

        if (row is string)
        {
            await this.VerifyFloorAsync(epoch, worker: false, cancellationToken);
            return;
        }

        Refusals.Add(1);
        throw new RecoveryGateException("The managed recovery epoch moved before the mutation committed.");
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct InFlightLeaveScope(ManagedRecoveryRuntimeGate owner) : IDisposable
    {
        public void Dispose() => owner.Leave();
    }

    internal sealed class ManagedPermit(ManagedRecoveryRuntimeGate owner, RecoveryEpoch epoch) : IRecoveryMutationPermit
    {
        private int released;

        internal RecoveryEpoch Epoch => epoch;

        internal Task StageWorkloadReceiptAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken) =>
            owner.StageAsync(transaction, this.Epoch, cancellationToken);

        public ValueTask RecordCommittedAsync(CancellationToken cancellationToken = default) => this.Complete();

        public ValueTask RecordNoMutationAsync(CancellationToken cancellationToken = default) => this.Complete();

        public ValueTask DisposeAsync()
        {
            this.Release();
            return ValueTask.CompletedTask;
        }

        internal void Release()
        {
            if (Interlocked.Exchange(ref this.released, 1) == 0)
            {
                owner.Leave();
            }
        }

        private ValueTask Complete()
        {
            if (Volatile.Read(ref this.released) != 0)
            {
                throw new InvalidOperationException("The recovery write permit was already completed.");
            }

            this.Release();
            return ValueTask.CompletedTask;
        }
    }
}
