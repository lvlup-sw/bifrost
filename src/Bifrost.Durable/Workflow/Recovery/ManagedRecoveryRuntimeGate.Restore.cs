using Bifrost.Durable.Workflow.Effects;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow.Recovery;

/// <inheritdoc cref="ManagedRecoveryRuntimeGate"/>
public sealed partial class ManagedRecoveryRuntimeGate
{
    /// <summary>Records that the operator restored the workload database, moves the epoch and sets the restore mark.</summary>
    /// <remarks>
    /// Use it when the restore keeps an epoch row that the high-water mark cannot tell from the current one. The new epoch is
    /// above the row, the high-water mark and the epoch that this host follows. When the restore lost the row, the renewal
    /// creates it first.
    /// </remarks>
    public async Task<RecoveryEpoch> RecordRestoreAsync(CancellationToken cancellationToken = default)
    {
        for (int attempt = 0; !await this.MarkRestoreAsync(cancellationToken); attempt++)
        {
            if (attempt == 1)
            {
                throw new RecoveryGateException("The managed recovery installation has no epoch row.");
            }

            await this.RenewAsync(preflight: false, cancellationToken);
        }

        await this.RenewAsync(preflight: false, cancellationToken);
        return this.CurrentEpoch ?? throw new RecoveryGateException("The managed recovery gate did not join an epoch.");
    }

    private async Task<bool> MarkRestoreAsync(CancellationToken cancellationToken)
    {
        var mark = await this.ReadRestoreFloorAsync(cancellationToken);
        var floor = Math.Max(mark ?? 0L, this.CurrentEpoch?.Value ?? 0L);
        var next = this.options.RequireSharedHighWater ? checked(floor + 1) : 0L;
        await using var command = this.workload.CreateCommand("""
            UPDATE bifrost_allocation.managed_epoch
            SET epoch = GREATEST(epoch, $2) + 1, moved_at = clock_timestamp(), restored_at = clock_timestamp()
            WHERE installation = $1 AND (NOT $3 OR epoch <= $2)
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(this.options.Installation)
            .BigInt(floor)
            .Bool(this.options.RequireSharedHighWater);
        var changed = await command.ExecuteNonQueryAsync(cancellationToken) == 1;
        if (changed && this.options.RequireSharedHighWater)
        {
            await this.highWater.WriteAsync(new RecoveryEpoch(this.options.Installation, next), cancellationToken);
        }

        return changed;
    }

    private async ValueTask<long?> ReadRestoreFloorAsync(CancellationToken cancellationToken)
    {
        var mark = await this.highWater.ReadAsync(this.options.Installation, cancellationToken);
        var current = this.CurrentEpoch;
        this.RequireRecordedFloor(mark, current?.Value ?? 1L);
        if (this.options.RequireSharedHighWater && current is not null && mark != current.Value)
        {
            throw new RecoveryGateException("The managed epoch changed before the restore operation.");
        }

        return mark;
    }

    /// <summary>Clears the restore mark after the operator confirmed that no rewound effect remains unobserved.</summary>
    /// <param name="reviewed">The restore mark that the operator reviewed, as <see cref="ReadRestoreMarkAsync"/> returned it.</param>
    /// <param name="cancellationToken">Cancels the update.</param>
    /// <returns>True when the reviewed mark was still set and is now clear. False when no mark or a later mark is set.</returns>
    public async Task<bool> ClearRestoreAsync(DateTimeOffset reviewed, CancellationToken cancellationToken = default)
    {
        var floor = this.options.RequireSharedHighWater ? await this.ReadRestoreFloorAsync(cancellationToken) : null;
        await using var command = this.workload.CreateCommand("""
            UPDATE bifrost_allocation.managed_epoch SET restored_at = NULL
            WHERE installation = $1 AND restored_at = $2 AND ($3::bigint IS NULL OR epoch = $3)
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(this.options.Installation)
            .TimestampTz(reviewed.UtcDateTime)
            .BigInt(floor);
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>Gets the time of the restore mark, or null when no restore mark is set.</summary>
    public async Task<DateTimeOffset?> ReadRestoreMarkAsync(CancellationToken cancellationToken = default)
    {
        await using var command = this.workload.CreateCommand(
            "SELECT restored_at FROM bifrost_allocation.managed_epoch WHERE installation = $1");
        PgParamBuilder.For(command.Parameters).Text(this.options.Installation);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime at ? NormalizeRestoredAt(at) : null;
    }

    private static DateTimeOffset NormalizeRestoredAt(DateTime at) =>
        at.Kind == DateTimeKind.Local ? new DateTimeOffset(at) : new DateTimeOffset(DateTime.SpecifyKind(at, DateTimeKind.Utc));

    /// <summary>Checks the send epoch and, while the restore mark is set, observes the effect at its destination.</summary>
    /// <returns>Null to release the send. Otherwise the observation that holds it back or releases it.</returns>
    internal async Task<WorkflowEffectObservation?> AuthorizeSendAsync(RecoveryEpoch prepared, WorkflowEffectCase effect,
        CancellationToken cancellationToken)
    {
        if (!await this.VerifySendAsync(prepared, cancellationToken))
        {
            return null;
        }

        if (this.options.Observer is not { } observer)
        {
            return new WorkflowEffectObservation.Unknown(
                "The workload database was restored and no destination observer can show whether the effect was applied.");
        }

        WorkflowEffectObservation observation;
        try
        {
            observation = await observer.ObserveAsync(effect, cancellationToken);
        }
        catch (Exception error) when (error is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            observation = new WorkflowEffectObservation.Unknown("The destination observer failed after a restore: " + error.GetType().Name);
        }

        await this.VerifySendAsync(prepared, cancellationToken);
        return observation;
    }
}
