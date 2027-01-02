using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Bifrost.Transport;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <inheritdoc cref="ManagedRecoveryRuntimeGate"/>
public sealed partial class ManagedRecoveryRuntimeGate
{
    private const string PrivilegeQuery =
        "SELECT pg_catalog.has_function_privilege('pg_catalog.pg_control_system()', 'EXECUTE')";

    private const string Timeline = """
        CASE WHEN pg_catalog.pg_is_in_recovery() THEN ''
             ELSE pg_catalog.substr(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 1, 8) END
        """;

    private const string ReadableIdentityQuery = $"""
        SELECT pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port(),
               COALESCE((SELECT system_identifier::text FROM pg_catalog.pg_control_system()), '') || '/' || {Timeline},
               pg_catalog.pg_is_in_recovery()
        """;

    private const string LimitedIdentityQuery = $"""
        SELECT pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port(),
               '/' || {Timeline}, pg_catalog.pg_is_in_recovery()
        """;

    private const int FloorReads = 6;
    private static readonly TimeSpan FloorRecheckDelay = TimeSpan.FromMilliseconds(25);
    private static readonly TimeSpan FloorRecheckLimit = TimeSpan.FromMilliseconds(400);

    private volatile bool systemReadable;
    private TaskCompletionSource<bool>? lastMove;

    private string IdentityQuery => this.systemReadable ? ReadableIdentityQuery : LimitedIdentityQuery;

    /// <summary>Reads the epoch row and the server identity in one statement. Reports a stale epoch and the restore mark.</summary>
    /// <remarks>
    /// A replacement server can refuse the system identifier to a role that the old server allowed. The check then repeats with
    /// the limited identity, so the server change is still found. A writable server with no epoch row is stale, so the renewal
    /// creates the row above the saved floor.
    /// </remarks>
    private async Task<(ServerState? Stale, bool Restored)> CheckAsync(RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        var generation = await this.ReadGenerationAsync(cancellationToken);
        try
        {
            return await this.CheckIdentityAsync(epoch, generation, cancellationToken);
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.InsufficientPrivilege && this.systemReadable)
        {
            this.systemReadable = false;
            return await this.CheckIdentityAsync(epoch, generation, cancellationToken);
        }
    }

    private async Task<(ServerState? Stale, bool Restored)> CheckIdentityAsync(RecoveryEpoch epoch, string? generation,
        CancellationToken cancellationToken)
    {
        const string Prefix = "SELECT e.epoch, e.server_address, e.server_port, e.system_identifier, e.endpoint_generation, server.*, e.restored_at IS NOT NULL FROM (";
        const string Suffix = ") AS server(address, port, system_identifier, in_recovery) LEFT JOIN bifrost_allocation.managed_epoch e ON e.installation = $1";
        await using var command = this.workload.CreateCommand(this.systemReadable
            ? Prefix + ReadableIdentityQuery + Suffix
            : Prefix + LimitedIdentityQuery + Suffix);
        PgParamBuilder.For(command.Parameters).Text(epoch.Installation);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var pg = PgRowReader.Over(reader);
        var server = ReadIdentity(pg, 5, generation, inRecovery: true);
        if (server.InRecovery)
        {
            Refusals.Add(1);
            throw new RecoveryGateException("The managed workload server is in recovery and cannot accept a mutation.");
        }

        if (pg.IsNull(0))
        {
            return (server, false);
        }

        var recorded = ReadIdentity(pg, 1, pg.StringOrNull(4), inRecovery: false);
        var current = pg.Int64(0) == epoch.Value && recorded.SameServer(server);
        return (current ? null : server, pg.Boolean(9));
    }

    /// <summary>Refuses a stale mutation. Renews the epoch only when no renewal moved it past the epoch the caller observed.</summary>
    private async Task<RecoveryGateException> RefuseStaleAsync(RecoveryEpoch observed, CancellationToken cancellationToken)
    {
        Refusals.Add(1);
        if (this.CurrentEpoch == observed)
        {
            await this.RenewAsync(preflight: false, cancellationToken);
        }

        return new RecoveryGateException("The managed recovery epoch moved. Retry under the renewed epoch.");
    }

    private long kernelRefusals;

    /// <summary>Gets the number of kernel calls that the epoch fence of their function refused on this host.</summary>
    internal long KernelRefusals => Interlocked.Read(ref this.kernelRefusals);

    /// <summary>
    /// Refuses a call of the workflow kernel that the epoch fence of its function refused (SQLSTATE <c>BFR01</c>), and
    /// lets this host follow the moved epoch. The kernel call committed nothing. The gate checks the epoch row, and
    /// renews only when no renewal moved it past the epoch that the call carried, as for a stale permit.
    /// </summary>
    internal async Task<RecoveryGateException> RefuseKernelCallAsync(RecoveryEpoch observed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(observed);
        Refusals.Add(1);
        Interlocked.Increment(ref this.kernelRefusals);
        var (stale, _) = await this.CheckAsync(observed, cancellationToken);
        if (stale is not null && this.CurrentEpoch == observed)
        {
            await this.RenewAsync(preflight: false, cancellationToken);
        }

        return new RecoveryGateException("The managed recovery epoch moved before the kernel call committed. Retry under the renewed epoch.");
    }

    /// <summary>Drains the permits in flight, then joins or moves the installation epoch with compare-and-swap.</summary>
    /// <remarks>
    /// The whole renewal has a deadline of <see cref="RenewalBound"/>. A renewal that passes it does not adopt its epoch.
    /// A start that waited for another renewal runs its own when that renewal joined no epoch.
    /// </remarks>
    private async Task RenewAsync(bool preflight, CancellationToken cancellationToken)
    {
        while (true)
        {
            var (mine, drain) = this.AcquireOrJoinRenewal();
            if (mine is null)
            {
                await this.WaitRenewalAsync(drain, cancellationToken);
                if (preflight && this.CurrentEpoch is null)
                {
                    continue;
                }

                return;
            }

            using var completion = new RenewalCompletionScope(this, mine);
            await this.RenewOwnedAsync(drain, preflight, cancellationToken);
            return;
        }
    }

    private (TaskCompletionSource? Mine, Task Drain) AcquireOrJoinRenewal()
    {
        lock (this.sync)
        {
            if (this.renewal is { } running)
            {
                return (null, running.Task);
            }

            var mine = this.renewal = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
            if (this.inFlight == 0)
            {
                this.drained.TrySetResult();
            }

            return (mine, this.drained.Task);
        }
    }

    private async Task RenewOwnedAsync(Task drain, bool preflight, CancellationToken cancellationToken)
    {
        using var deadline = DeadlineScope.Start(cancellationToken, this.RenewalBound);
        try
        {
            try
            {
                await drain.WaitAsync(this.options.DrainTimeout, deadline.Token);
            }
            catch (TimeoutException)
            {
                LogDrainTimeout(this.logger, this.options.Installation, Interlocked.Read(ref this.inFlight));
            }

            for (int attempt = 0; attempt < 3; attempt++)
            {
                var move = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref this.lastMove, move);
                TrackedLoopOwner.Publish(move, this.MoveAsync(preflight, deadline.Token));
                if (await move.Task.WaitAsync(deadline.Token))
                {
                    return;
                }
            }

            throw new RecoveryGateException("Other hosts kept moving the managed recovery epoch. Retry the start.");
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(
                ex,
                static () => new RecoveryGateException("The managed recovery epoch renewal did not finish in time. The mutation is refused."));
        }
    }

    /// <summary>The last epoch move that a start ran, which can go on after the start gave up at its deadline.</summary>
    internal Task<bool>? LastMove => Volatile.Read(ref this.lastMove)?.Task;

    private async Task<bool> MoveAsync(bool preflight, CancellationToken cancellationToken)
    {
        var installation = this.options.Installation;
        var generation = await this.ReadGenerationAsync(cancellationToken);
        var mark = await this.highWater.ReadAsync(installation, cancellationToken);
        this.RequireRecordedFloor(mark, this.CurrentEpoch?.Value);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var timeout = new NpgsqlCommand(
            "SELECT pg_catalog.set_config('lock_timeout', $1::bigint::text, true)", connection, transaction))
        {
            PgParamBuilder.For(timeout.Parameters).BigInt((long)Math.Clamp(this.options.DrainTimeout.TotalMilliseconds, 1000, int.MaxValue));
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var privilege = new NpgsqlCommand(PrivilegeQuery, connection, transaction))
        {
            this.systemReadable = await privilege.ExecuteScalarAsync(cancellationToken) is true;
        }

        ServerState server;
        await using (var identity = new NpgsqlCommand(this.IdentityQuery, connection, transaction))
        await using (var reader = await identity.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            server = ReadIdentity(PgRowReader.Over(reader), 0, generation, inRecovery: true);
        }

        if (server.InRecovery)
        {
            throw new RecoveryGateException("The managed workload server is in recovery and cannot take the recovery epoch.");
        }

        if (!preflight && await this.FollowAsync(connection, transaction, server, mark, cancellationToken))
        {
            return true;
        }

        long? prior = null;
        ServerState? recorded = null;
        await using (var locked = new NpgsqlCommand("""
            SELECT epoch, server_address, server_port, system_identifier, endpoint_generation
            FROM bifrost_allocation.managed_epoch WHERE installation = $1 FOR UPDATE
            """, connection, transaction))
        {
            PgParamBuilder.For(locked.Parameters).Text(installation);
            await using var reader = await ReadLockedAsync(locked, cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                var pg = PgRowReader.Over(reader);
                prior = pg.Int64(0);
                recorded = ReadIdentity(pg, 1, pg.StringOrNull(4), inRecovery: false);
            }
        }

        mark = await this.ReadCaughtUpFloorAsync(mark, prior, cancellationToken);
        this.RequireRecordedFloor(mark, prior);
        long floor = Math.Max(mark ?? 0, this.CurrentEpoch?.Value ?? 0);
        bool restored = prior is null ? floor > 0 : prior < floor;
        bool moved = prior is null || restored || !recorded!.SameServer(server);
        long next = moved ? Math.Max(prior ?? 0, floor) + 1 : prior!.Value;
        await using (var write = new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.managed_epoch AS e
                (installation, epoch, server_address, server_port, system_identifier, endpoint_generation,
                 acknowledgment, automatic_failover, recovery_window, require_lossless_failover, restored_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, CASE WHEN $11 THEN clock_timestamp() END)
            ON CONFLICT (installation) DO UPDATE SET
                epoch = excluded.epoch, server_address = excluded.server_address, server_port = excluded.server_port,
                system_identifier = excluded.system_identifier, endpoint_generation = excluded.endpoint_generation,
                acknowledgment = CASE WHEN $13 THEN excluded.acknowledgment ELSE e.acknowledgment END,
                automatic_failover = CASE WHEN $13 THEN excluded.automatic_failover ELSE e.automatic_failover END,
                recovery_window = CASE WHEN $13 THEN excluded.recovery_window ELSE e.recovery_window END,
                require_lossless_failover = CASE WHEN $13 THEN excluded.require_lossless_failover ELSE e.require_lossless_failover END,
                moved_at = CASE WHEN $14 THEN clock_timestamp() ELSE e.moved_at END,
                restored_at = CASE WHEN $11 THEN clock_timestamp() ELSE e.restored_at END
            WHERE e.epoch IS NOT DISTINCT FROM $12
            """, connection, transaction))
        {
            var targetServer = moved ? server : recorded!;
            PgParamBuilder.For(write.Parameters)
                .Text(installation)
                .BigInt(next)
                .Text(targetServer.Address)
                .Int(targetServer.Port)
                .Text(targetServer.SystemIdentifier)
                .Text(targetServer.Generation)
                .SmallInt((short)this.options.Acknowledgment)
                .Bool(this.options.AutomaticFailover)
                .Interval(this.options.RecoveryWindow)
                .Bool(this.options.RequireLosslessFailover)
                .Bool(restored)
                .BigInt(prior)
                .Bool(preflight)
                .Bool(moved);
            if (await write.ExecuteNonQueryAsync(cancellationToken) != 1)
            {
                return false;
            }
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        var epoch = new RecoveryEpoch(installation, next);
        await this.ConfirmFloorAsync(epoch, mark, cancellationToken);
        var previous = this.Adopt(epoch, cancellationToken);
        if (preflight && !server.HasSystemIdentifier)
        {
            LogSystemIdentifierUnavailable(this.logger, installation);
        }

        if (restored)
        {
            LogRestoreDetected(this.logger, installation, prior ?? 0, floor, next);
        }

        if ((previous?.Value ?? prior) is not { } from || from == next)
        {
            return true;
        }

        Interlocked.Increment(ref this.renewalCount);
        Renewals.Add(1);
        LogRenewed(this.logger, installation, from, next, moved);
        return true;
    }

    private static async Task<NpgsqlDataReader> ReadLockedAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        try
        {
            return await command.ExecuteReaderAsync(cancellationToken);
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            throw new RecoveryGateException(
                "The epoch renewal waited longer than the drain timeout for a transaction that holds the epoch row. Retry the mutation.");
        }
    }

    /// <summary>Adopts an epoch that another host already moved for this server, without a row lock.</summary>
    /// <remarks>Permits of other hosts keep their share locks on the row, so a follower never queues behind them.</remarks>
    private async Task<bool> FollowAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, ServerState server, long? mark,
        CancellationToken cancellationToken)
    {
        long row;
        ServerState recorded;
        await using (var read = new NpgsqlCommand("""
            SELECT epoch, server_address, server_port, system_identifier, endpoint_generation
            FROM bifrost_allocation.managed_epoch WHERE installation = $1
            """, connection, transaction))
        {
            PgParamBuilder.For(read.Parameters).Text(this.options.Installation);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            var pg = PgRowReader.Over(reader);
            row = pg.Int64(0);
            recorded = ReadIdentity(pg, 1, pg.StringOrNull(4), inRecovery: false);
        }

        mark = await this.ReadCaughtUpFloorAsync(mark, row, cancellationToken);
        this.RequireRecordedFloor(mark, row);
        if (row < Math.Max(mark ?? 0, this.CurrentEpoch?.Value ?? 0) || !recorded.SameServer(server))
        {
            return false;
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        var epoch = new RecoveryEpoch(this.options.Installation, row);
        await this.ConfirmFloorAsync(epoch, mark, cancellationToken);
        var previous = this.Adopt(epoch, cancellationToken);
        if (previous is null || previous.Value == row)
        {
            return true;
        }

        Interlocked.Increment(ref this.renewalCount);
        Renewals.Add(1);
        LogRenewed(this.logger, this.options.Installation, previous.Value, row, false);
        return true;
    }

    private void RequireRecordedFloor(long? mark, long? known)
    {
        if (this.options.RequireSharedHighWater && (mark is < 1 || IsBehind(mark, known)))
        {
            throw new RecoveryGateException("The shared high-water mark is missing or behind the known epoch. Reconcile the independent store.");
        }
    }

    private static bool IsBehind(long? mark, long? known) => known is { } minimum && (mark is null || mark < minimum);

    /// <summary>Reads the shared mark again while it is behind the epoch row, for a bounded time.</summary>
    /// <remarks>
    /// A host writes the mark after it commits the row. A mark that this host read before that write is behind a healthy store.
    /// A lost or regressed mark stays behind, and the caller then refuses it.
    /// </remarks>
    private async ValueTask<long?> ReadCaughtUpFloorAsync(long? mark, long? known, CancellationToken cancellationToken)
    {
        if (!this.options.RequireSharedHighWater)
        {
            return mark;
        }

        var retry = BackoffRetry.Start(this.RetryClock, FloorRecheckDelay, FloorRecheckLimit, FloorReads);
        while (IsBehind(mark, known) && retry.CanRetry)
        {
            await retry.DelayNextAsync(cancellationToken);
            mark = await this.highWater.ReadAsync(this.options.Installation, cancellationToken);
        }

        return mark;
    }

    private async ValueTask ConfirmFloorAsync(RecoveryEpoch epoch, long? mark, CancellationToken cancellationToken)
    {
        if (!this.options.RequireSharedHighWater)
        {
            await this.highWater.WriteAsync(epoch, cancellationToken);
            return;
        }

        if (mark != epoch.Value)
        {
            await this.highWater.WriteAsync(epoch, cancellationToken);
        }

        if (await this.highWater.ReadAsync(epoch.Installation, cancellationToken) != epoch.Value)
        {
            throw new RecoveryGateException("The shared high-water store did not confirm the exact managed epoch.");
        }
    }

    /// <summary>Publishes the epoch unless the renewal deadline passed, so a late renewal never replaces the current epoch.</summary>
    private RecoveryEpoch? Adopt(RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        lock (this.sync)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Interlocked.Exchange(ref this.current, epoch);
        }
    }

    private async ValueTask<string?> ReadGenerationAsync(CancellationToken cancellationToken) =>
        this.options.EndpointGeneration is { } source ? await source(cancellationToken) : null;

    /// <summary>Compares the endpoint generation that the provider reports with the epoch row, on the connection of the caller.</summary>
    private async Task CheckGenerationAsync(NpgsqlTransaction transaction, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        string? generation = await this.ReadGenerationAsync(cancellationToken);
        await using var command = new NpgsqlCommand("""
            SELECT endpoint_generation IS NOT DISTINCT FROM $2 FROM bifrost_allocation.managed_epoch WHERE installation = $1
            """, transaction.Connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(epoch.Installation)
            .Text(generation);
        if (await command.ExecuteScalarAsync(cancellationToken) is true)
        {
            return;
        }

        Refusals.Add(1);
        throw new RecoveryGateException("The managed recovery endpoint generation moved before the mutation committed.");
    }

    private static ServerState ReadIdentity(PgRowReader pg, int first, string? generation, bool inRecovery) =>
        new(
            pg.StringOrNull(first),
            pg.Int32OrNull(first + 1),
            pg.StringOrNull(first + 2),
            generation,
            inRecovery && pg.Boolean(first + 3));

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct RenewalCompletionScope(ManagedRecoveryRuntimeGate owner, TaskCompletionSource mine) : IDisposable
    {
        public void Dispose()
        {
            lock (owner.sync)
            {
                owner.renewal = null;
                owner.drained = null;
            }

            mine.TrySetResult();
        }
    }

    [LoggerMessage(EventId = 1601, Level = LogLevel.Warning,
        Message = "Managed recovery installation {Installation} moved from epoch {Previous} to {Next}. Server changed or restored: {Moved}.")]
    private static partial void LogRenewed(ILogger logger, string installation, long previous, long next, bool moved);

    [LoggerMessage(EventId = 1602, Level = LogLevel.Warning,
        Message = "Managed recovery installation {Installation} was restored: epoch row {Row} is below high-water mark {Mark}. New epoch {Next}.")]
    private static partial void LogRestoreDetected(ILogger logger, string installation, long row, long mark, long next);

    [LoggerMessage(EventId = 1603, Level = LogLevel.Information,
        Message = "Managed recovery installation {Installation}: the workload role cannot read pg_control_system(). The system identifier is unavailable.")]
    private static partial void LogSystemIdentifierUnavailable(ILogger logger, string installation);

    [LoggerMessage(EventId = 1604, Level = LogLevel.Warning,
        Message = "Managed recovery installation {Installation}: {InFlight} permits were still in flight when the drain timed out.")]
    private static partial void LogDrainTimeout(ILogger logger, string installation, long inFlight);

    [LoggerMessage(EventId = 1605, Level = LogLevel.Warning,
        Message = "Managed recovery installation {Installation} keeps its restore high-water mark in a per-host file under {Directory}. A host that loses the file cannot detect a restore. Supply a shared IManagedRecoveryHighWater.")]
    private static partial void LogPerHostHighWater(ILogger logger, string installation, string directory);

    /// <summary>The server identity. <see cref="SystemIdentifier"/> holds the system identifier, a slash and the WAL timeline.</summary>
    /// <remarks>
    /// A physical standby shares the system identifier of its primary, so the timeline, which moves on each promotion, detects a
    /// failover that keeps the address. A host that cannot read the system identifier records an empty one, and two identities
    /// compare it only when both hold it, so hosts with different privileges do not move the epoch back and forth.
    /// </remarks>
    private sealed record ServerState(string? Address, int? Port, string? SystemIdentifier, string? Generation, bool InRecovery = false)
    {
        public bool HasSystemIdentifier => Part(this.SystemIdentifier, 0).Length > 0;

        public bool SameServer(ServerState other)
        {
            string system = Part(this.SystemIdentifier, 0), otherSystem = Part(other.SystemIdentifier, 0);
            return this.Address == other.Address && this.Port == other.Port && this.Generation == other.Generation &&
                Part(this.SystemIdentifier, 1) == Part(other.SystemIdentifier, 1) &&
                (system.Length == 0 || otherSystem.Length == 0 || system == otherSystem);
        }

        private static string Part(string? identity, int index) =>
            identity?.Split('/') is { Length: 2 } parts ? parts[index] : string.Empty;
    }
}
