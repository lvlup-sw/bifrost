using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Transport;
using Npgsql;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Queue-wide business identity. Partition and deployment belong to the first accepted request.</summary>
public sealed record SharedCommand(string Queue, string BusinessKey, string Partition, string Deployment,
    int AttemptLimit, TimeSpan Retention)
{
    /// <summary>Gets the optional resolved policy. Without one the adapter supplies the retry delay.</summary>
    public CommandTiming? Timing { get; init; }

    /// <summary>Gets the trusted provider limits for this single-send command.</summary>
    public ProviderPolicy? Provider { get; init; }
}

/// <summary>The durable disposition of a queue command.</summary>
public enum SharedCommandStatus
{
    /// <summary>Waiting for its next eligible attempt.</summary>
    Ready,
    /// <summary>An attempt holds exclusive completion authority.</summary>
    Sending,
    /// <summary>Delivery is uncertain. Automatic resend is forbidden.</summary>
    Review,
    /// <summary>An immutable result is available.</summary>
    Succeeded,
    /// <summary>Permanent failure or exhausted attempts.</summary>
    Failed,
}

/// <summary>The evidence available to an authorized adapter after an attempt.</summary>
public enum SharedCommandFailure
{
    /// <summary>The adapter cannot exclude a write.</summary>
    Unknown,
    /// <summary>The receiver has authoritatively excluded a write and any future delayed application.</summary>
    ConfirmedNotApplied,
    /// <summary>The request was rejected permanently before taking effect.</summary>
    Permanent,
}

/// <summary>The durable command receipt. Only the call obtaining a new attempt receives an owner token.</summary>
public sealed record SharedCommandReceipt(Guid CommandId, string Partition, string Deployment, SharedCommandStatus Status,
    int Attempts, long Revision, DateTimeOffset EligibleAt, Guid? Owner, string? ResultDigest)
{
    /// <summary>Gets the admission policy revision, or zero for caller-managed delays.</summary>
    public long PolicyRevision { get; init; }

    /// <summary>Gets the pinned total attempt limit.</summary>
    public int AttemptLimit { get; init; }

    /// <summary>Gets the exclusive start deadline.</summary>
    public DateTimeOffset? LatestStart { get; init; }

    /// <summary>Gets the exclusive execution cutoff.</summary>
    public DateTimeOffset? ExecutionCutoff { get; init; }

    /// <summary>Gets the reason for stopped work, one of expired, exhausted, permanent or cancelled.</summary>
    public string? StopReason { get; init; }

    /// <summary>Gets the reason a provider grant is pending.</summary>
    public string? WaitReason { get; init; }

    /// <summary>Gets the database time of the last provider grant.</summary>
    public DateTimeOffset? GrantedAt { get; init; }

    /// <summary>Omits the completion token from diagnostics.</summary>
    public override string ToString() => $"{this.CommandId} {this.Status} (revision {this.Revision})";
}

public sealed partial class WorkflowEffectJournal
{
    internal Random RetryRandom { get; set; } = Random.Shared;

    private const string ReceiptColumns = """
        c.command_id, c.partition_key, c.deployment, c.status, c.attempts, c.revision, c.eligible_at,
        (SELECT encode(r.digest, 'hex') FROM bifrost_effects.shared_result r
         WHERE r.tenant = c.tenant AND r.command_id = c.command_id),
        c.policy_revision,c.attempt_limit,c.latest_start,c.execution_cutoff,c.stop_reason,c.wait_reason,c.granted_at
        """;

    /// <summary>Admits or attaches to a command. Competing callers cannot acquire the current owner's token.</summary>
    public Task<SharedCommandReceipt> SubmitSharedAsync(ClaimsPrincipal principal, SharedCommand command,
        ReadOnlyMemory<byte> request, CancellationToken cancellationToken = default) =>
        this.SubmitSharedCoreAsync(principal, command, request, NewCommandId, cancellationToken);

    internal static Guid NewCommandId() => Guid.NewGuid();

    // A second READ COMMITTED statement sees the winning transaction after a uniqueness wait.
    internal Task<SharedCommandReceipt> SubmitSharedCoreAsync(ClaimsPrincipal principal, SharedCommand command,
        ReadOnlyMemory<byte> request, Func<Guid> newId, CancellationToken cancellationToken)
    {
        var tenant = SharedTenant(principal);
        ArgumentNullException.ThrowIfNull(command);
        CheckKey(command.Queue);
        CheckKey(command.BusinessKey);
        CheckKey(command.Partition);
        CheckKey(command.Deployment);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(command.AttemptLimit);
        ArgumentOutOfRangeException.ThrowIfLessThan(command.Retention, TimeSpan.FromMicroseconds(1));
        var timing = command.Timing;
        timing?.Validate();
        var budgets = ValidateBudgets(command.Provider);
        var resources = budgets.Select(b => b.Resource).ToArray();
        var digest = SHA256.HashData(request.Span);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Request, Guid.NewGuid(), null, new RecoveryScope(tenant, command.Queue),
            (command, newId, tenant, timing, budgets, resources, digest),
            static async (state, context, token) =>
            {
                var (command, newId, tenant, timing, budgets, resources, digest) = state;
                if (command.Provider is { } policy)
                    await BindBudgetsAsync(context.Transaction, policy.Authority, budgets, token);
                for (var attempt = 0; attempt < 4; attempt++)
                {
                    var id = newId();
                    if (id == Guid.Empty) continue;
                    await using var insert = Command(context.Transaction, """
                        INSERT INTO bifrost_effects.shared_command
                            (tenant,queue,business_key,command_id,partition_key,deployment,request_digest,attempt_limit,retention,
                             policy_revision,initial_delay,maximum_delay,eligible_at,latest_start,execution_cutoff,provider_authority,provider_keys,interactive)
                        SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,greatest(clock_timestamp(),$13::timestamptz),
                               $14::timestamptz,$15::timestamptz,$16::uuid,$17::text[],$18
                        ON CONFLICT DO NOTHING
                        """);
                    PgParamBuilder.For(insert.Parameters)
                        .Text(tenant)
                        .Text(command.Queue)
                        .Text(command.BusinessKey)
                        .Uuid(id)
                        .Text(command.Partition)
                        .Text(command.Deployment)
                        .Bytea(digest)
                        .Int(command.AttemptLimit)
                        .Interval(command.Retention)
                        .BigInt(timing?.Revision ?? 0L)
                        .Interval(timing?.InitialBackoff ?? TimeSpan.Zero)
                        .Interval(timing?.MaximumBackoff ?? TimeSpan.Zero)
                        .TimestampTz(timing?.EligibleAt?.UtcDateTime)
                        .TimestampTz(timing?.LatestStart?.UtcDateTime)
                        .TimestampTz(timing?.ExecutionCutoff?.UtcDateTime)
                        .Uuid(command.Provider?.Authority)
                        .TextArray(budgets.Length == 0 ? null : resources)
                        .Bool(command.Provider?.Interactive ?? false);
                    await insert.ExecuteNonQueryAsync(token);
                    await using var find = Command(context.Transaction, $"""
                        SELECT {ReceiptColumns}, c.request_digest, c.expires_at <= clock_timestamp(),c.provider_keys,c.interactive
                        FROM bifrost_effects.shared_command c WHERE tenant=$1 AND queue=$2 AND business_key=$3 FOR UPDATE
                        """, tenant, command.Queue, command.BusinessKey);
                    await using var reader = await find.ExecuteReaderAsync(token);
                    if (!await reader.ReadAsync(token)) continue;
                    if (Bifrost.Postgres.PgRowReader.Over(reader).BooleanOrNull(16) == true)
                    {
                        await reader.CloseAsync();
                        await using var expire = Command(context.Transaction, """
                            WITH expired AS (
                                DELETE FROM bifrost_effects.shared_command
                                WHERE tenant=$1 AND queue=$2 AND business_key=$3 AND expires_at <= clock_timestamp()
                                RETURNING tenant,command_id
                            )
                            DELETE FROM bifrost_effects.attempt_step_memo m USING expired e
                            WHERE m.tenant=e.tenant AND m.effect_scope='group/'||e.command_id::text
                              AND m.schema_id='bifrost:group-member.v1'
                            """, tenant, command.Queue, command.BusinessKey);
                        await expire.ExecuteNonQueryAsync(token);
                        continue;
                    }

                    var row = Bifrost.Postgres.PgRowReader.Over(reader);
                    var admittedDigest = row.Bytes(15);
                    if (!CryptographicOperations.FixedTimeEquals(digest, admittedDigest))
                        throw new InvalidOperationException("This queue key was admitted with a different request.");
                    var pinned = row.ClassOrNull<string[]>(17) ?? Array.Empty<string>();
                    if (!resources.SequenceEqual(pinned) || row.Boolean(18) != (command.Provider?.Interactive ?? false))
                        throw new InvalidOperationException("This command was admitted with different provider requirements.");
                    return ReadReceipt(reader);
                }

                throw new InvalidOperationException("Could not allocate a unique command identity.");
            }, cancellationToken);
    }

    /// <summary>Claims one eligible attempt or returns the current receipt without authority. Expired owners require review.</summary>
    /// <remarks>For remote effects, also acquire the workflow journal's independent send authorization before contacting the receiver.</remarks>
    public Task<SharedCommandReceipt> ClaimSharedAsync(ClaimsPrincipal principal, string queue, Guid commandId,
        TimeSpan lease, CancellationToken cancellationToken = default)
    {
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        ArgumentOutOfRangeException.ThrowIfLessThan(lease, TimeSpan.FromMicroseconds(1));
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, commandId, null, new RecoveryScope(tenant, queue),
            (transactions, queue, commandId, lease, tenant),
            static async (state, context, token) =>
            {
                var (transactions, queue, commandId, lease, tenant) = state;
                if (transactions.Drain is { IsAccepting: false })
                    return await FindReceiptAsync(context.Transaction, tenant, queue, commandId, token);
                var owner = Guid.NewGuid();
                await using var claim = Command(context.Transaction, """
                    WITH locked AS MATERIALIZED (
                        SELECT command_id,status,latest_start,execution_cutoff,eligible_at,attempts,attempt_limit,lease_until FROM bifrost_effects.shared_command
                        WHERE tenant=$1 AND queue=$2 AND command_id=$3 FOR UPDATE
                    ), instant AS MATERIALIZED (
                        SELECT *,clock_timestamp() AS t FROM locked
                    ), decision AS (
                        SELECT i.command_id,i.t,CASE WHEN i.status='sending' THEN 'review'
                            WHEN least(i.latest_start,i.execution_cutoff)<=i.t THEN 'failed'
                            ELSE 'sending' END AS next
                        FROM instant i
                        WHERE (i.status='ready' AND i.eligible_at<=i.t AND i.attempts<i.attempt_limit)
                           OR (i.status='sending' AND i.lease_until<=i.t)
                    )
                    UPDATE bifrost_effects.shared_command c SET
                        status=d.next,stop_reason=CASE WHEN d.next='failed' THEN 'expired' END,
                        expires_at=CASE WHEN d.next='failed' THEN d.t+c.retention END,
                        owner=CASE WHEN d.next='sending' THEN $4 END,
                        lease_until=CASE WHEN d.next='sending' THEN least(d.t+$5::interval,c.execution_cutoff) END,
                        attempts=c.attempts+CASE WHEN d.next='sending' THEN 1 ELSE 0 END, revision=c.revision+1
                    FROM decision d WHERE c.command_id=d.command_id AND c.tenant=$1 AND c.queue=$2
                    RETURNING c.owner,c.provider_keys,c.interactive
                    """, tenant, queue, commandId, owner, lease);
                bool obtained;
                string[]? resources = null;
                var interactive = false;
                await using (var row = await claim.ExecuteReaderAsync(token))
                {
                    obtained = await row.ReadAsync(token) && ReadClaimAuthority(row, owner, out resources, out interactive);
                }

                if (resources is not null)
                    obtained = await MeterAsync(context.Transaction, commandId, resources, interactive, lease, token);
                var receipt = await FindReceiptAsync(context.Transaction, tenant, queue, commandId, token);
                return obtained ? receipt with { Owner = owner } : receipt;
            }, cancellationToken);
    }

    private static bool ReadClaimAuthority(NpgsqlDataReader reader, Guid owner, out string[]? resources, out bool interactive)
    {
        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        if (row.GuidOrNull(0) != owner)
        {
            resources = null;
            interactive = false;
            return false;
        }

        resources = row.ClassOrNull<string[]>(1);
        interactive = resources is not null && row.Boolean(2);
        return true;
    }

    /// <summary>Commits a verified result reference and terminal disposition together.</summary>
    public Task<SharedCommandReceipt> CompleteSharedAsync(ClaimsPrincipal principal, string queue, SharedCommandReceipt receipt,
        ReadOnlyMemory<byte> result, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(receipt);
        var snapshot = result.ToArray();
        return DurableTracing.TraceResultAsync(receipt.CommandId, snapshot.Length,
            (owner: this, principal, queue, receipt, snapshot, cancellationToken),
            static args => args.owner.FinishSharedAsync(args.principal, args.queue, args.receipt, args.snapshot,
                null, TimeSpan.Zero, null, args.cancellationToken));
    }

    /// <summary>Stops on uncertainty or permanent rejection. Only a proven non-write may schedule another attempt.</summary>
    public Task<SharedCommandReceipt> FailSharedAsync(ClaimsPrincipal principal, string queue, SharedCommandReceipt receipt,
        SharedCommandFailure failure, TimeSpan delay, CancellationToken cancellationToken = default)
    {
        if (!Enum.IsDefined(failure)) throw new ArgumentOutOfRangeException(nameof(failure));
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        return this.FinishSharedAsync(principal, queue, receipt, null, failure, delay, null, cancellationToken);
    }

    /// <summary>Cancels only unclaimed work at the observed revision. A racing send requires reconciliation.</summary>
    public Task<SharedCommandReceipt> CancelPendingSharedAsync(ClaimsPrincipal principal, string queue, Guid commandId,
        long expectedRevision, CancellationToken cancellationToken = default)
    {
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, commandId, null, new RecoveryScope(tenant, queue),
            (queue, commandId, expectedRevision, tenant),
            static async (state, context, token) =>
            {
                var (queue, commandId, expectedRevision, tenant) = state;
                await using var cancel = Command(context.Transaction, """
                    UPDATE bifrost_effects.shared_command SET status='failed',stop_reason='cancelled',
                        expires_at=clock_timestamp()+retention,revision=revision+1
                    WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND status='ready' AND revision=$4
                    """, tenant, queue, commandId, expectedRevision);
                if (await cancel.ExecuteNonQueryAsync(token) != 1)
                    throw new InvalidOperationException("The observed command is no longer pending.");
                return await FindReceiptAsync(context.Transaction, tenant, queue, commandId, token);
            }, cancellationToken);
    }

    /// <summary>Waits for terminal disposition or review. Cancelling this wait leaves the command running.</summary>
    public async Task<SharedCommandReceipt> WaitForSharedAsync(ClaimsPrincipal principal, string queue, Guid commandId,
        CancellationToken cancellationToken = default)
    {
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        var interval = 25;
        while (true)
        {
            await using (var read = dataSource.CreateCommand($"""
                SELECT {ReceiptColumns} FROM bifrost_effects.shared_command c WHERE tenant=$1 AND queue=$2 AND command_id=$3
                """))
            {
                PgParamBuilder.For(read.Parameters)
                    .Text(tenant)
                    .Text(queue)
                    .Uuid(commandId);
                await using var reader = await read.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken)) throw new KeyNotFoundException("No matching command was found.");
                var receipt = ReadReceipt(reader);
                if (receipt.Status is not (SharedCommandStatus.Ready or SharedCommandStatus.Sending)) return receipt;
            }

            await Task.Delay(Random.Shared.Next(interval / 2, interval + 1), cancellationToken);
            interval = Math.Min(1000, interval * 2);
        }
    }

    /// <summary>Returns a verified copy of the result for this tenant and command, or null when no result is committed.</summary>
    public Task<byte[]?> ReadSharedResultAsync(ClaimsPrincipal principal, string queue, Guid commandId,
        CancellationToken cancellationToken = default) =>
        this.ReadBoundedResultAsync(principal, queue, commandId, int.MaxValue, cancellationToken);

    /// <summary>Fetches a result only if it fits the byte budget. Larger results fail before leaving PostgreSQL.</summary>
    public async Task<byte[]?> ReadBoundedResultAsync(ClaimsPrincipal principal, string queue, Guid commandId,
        int maximumBytes, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maximumBytes);
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        await using var read = dataSource.CreateCommand("""
            SELECT CASE WHEN octet_length(r.payload)<=$4 THEN r.payload END, r.digest FROM bifrost_effects.shared_result r
            JOIN bifrost_effects.shared_command c USING (tenant, command_id)
            WHERE c.tenant=$1 AND c.queue=$2 AND c.command_id=$3 AND c.status='succeeded'
            """);
        PgParamBuilder.For(read.Parameters)
            .Text(tenant)
            .Text(queue)
            .Uuid(commandId)
            .Int(maximumBytes);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)) return null;
        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        var bytes = row.BytesOrNull(0) ?? throw new InvalidDataException("Result exceeds the requested byte budget.");
        var expected = row.Bytes(1);
        if (!CryptographicOperations.FixedTimeEquals(expected, SHA256.HashData(bytes)))
            throw new InvalidDataException("Invalid shared result digest.");
        return bytes;
    }

    /// <summary>Removes a bounded batch of expired terminal commands and their referenced results.</summary>
    public Task<int> PruneSharedAsync(ClaimsPrincipal principal, string queue, int limit, CancellationToken cancellationToken = default)
    {
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, Guid.NewGuid(), null, new RecoveryScope(tenant, queue),
            (queue, limit, tenant),
            static async (state, context, token) =>
            {
                var (queue, limit, tenant) = state;
                await using var prune = Command(context.Transaction, """
                    WITH due AS (
                        SELECT command_id FROM bifrost_effects.shared_command
                        WHERE tenant=$1 AND queue=$2 AND expires_at <= statement_timestamp()
                        ORDER BY expires_at, command_id LIMIT $3 FOR UPDATE SKIP LOCKED
                    ), checkpoints AS (
                        DELETE FROM bifrost_effects.attempt_step_memo m USING due
                        WHERE m.tenant=$1 AND m.effect_scope='group/'||due.command_id::text
                          AND m.schema_id='bifrost:group-member.v1'
                    )
                    DELETE FROM bifrost_effects.shared_command c USING due WHERE c.command_id=due.command_id
                    """, tenant, queue, limit);
                return await prune.ExecuteNonQueryAsync(token);
            }, cancellationToken);
    }

    // Read the persisted policy under the owner fence. Never trust a caller's copy of it.
    // PostgreSQL intervals have microsecond precision. Round up so Retry-After remains a lower bound.
    private Task<SharedCommandReceipt> FinishSharedAsync(ClaimsPrincipal principal, string queue, SharedCommandReceipt receipt,
        byte[]? result, SharedCommandFailure? failure, TimeSpan delay, Guid? successor, CancellationToken cancellationToken, string? cooldown = null)
    {
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        ArgumentNullException.ThrowIfNull(receipt);
        var owner = receipt.Owner ?? throw new InvalidOperationException("No completion authority.");
        var next = failure switch
        {
            null => "succeeded",
            SharedCommandFailure.ConfirmedNotApplied => "ready",
            SharedCommandFailure.Permanent => "failed",
            _ => "review",
        };
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, receipt.CommandId, null, new RecoveryScope(tenant, queue),
            (ownerArg: this, queue, receipt, result, delay, successor, cooldown, tenant, owner, next),
            static async (state, context, token) =>
            {
                var (ownerArg, queue, receipt, result, delay, successor, cooldown, tenant, owner, next) = state;
                TimeSpan chosen = await ReadRetryDelayAsync(
                    context.Transaction,
                    tenant,
                    queue,
                    receipt.CommandId,
                    owner,
                    receipt.Revision,
                    next,
                    delay,
                    ownerArg.RetryRandom,
                    token);
                chosen = TimeSpan.FromTicks(checked(((chosen.Ticks + 9) / 10) * 10));
                if (cooldown is not null)
                {
                    await using var extend = Command(context.Transaction, """
                        UPDATE bifrost_effects.provider_budget b SET cooldown_until=greatest(b.cooldown_until,clock_timestamp()+$3::interval)
                        FROM bifrost_effects.shared_command c WHERE c.command_id=$1 AND b.resource=$2 AND b.resource=ANY(c.provider_keys)
                        """, receipt.CommandId, cooldown, TimeSpan.FromTicks(checked(((delay.Ticks + 9) / 10) * 10)));
                    if (await extend.ExecuteNonQueryAsync(token) != 1)
                        throw new InvalidOperationException("Cooldown must apply to one of the claimed resources.");
                }

                await using var finish = Command(context.Transaction, """
                    WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS t), decision AS (
                        SELECT t,CASE WHEN $6::text='failed' THEN 'permanent'
                            WHEN $6='ready' AND attempts=attempt_limit THEN 'exhausted'
                            WHEN $6='ready' AND t+$7::interval>=least(latest_start,execution_cutoff) THEN 'expired'
                            END AS reason
                        FROM bifrost_effects.shared_command,instant WHERE command_id=$3
                    )
                    UPDATE bifrost_effects.shared_command SET
                        status=CASE WHEN d.reason IS NULL THEN $6 ELSE 'failed' END,stop_reason=d.reason,
                        owner=NULL,lease_until=NULL,revision=revision+1,eligible_at=d.t+$7,
                        expires_at=CASE WHEN $6='succeeded' OR d.reason IS NOT NULL THEN d.t+retention END
                    FROM decision d WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND owner=$4 AND revision=$5
                        AND status='sending' AND lease_until>d.t
                    """, tenant, queue, receipt.CommandId, owner, receipt.Revision, next, chosen);
                if (await finish.ExecuteNonQueryAsync(token) != 1)
                    throw new InvalidOperationException("The attempt no longer has completion authority.");
                if (result is not null)
                {
                    await using var insert = Command(context.Transaction, """
                        INSERT INTO bifrost_effects.shared_result(tenant,command_id,digest,payload) VALUES ($1,$2,$3,$4)
                        """, tenant, receipt.CommandId, SHA256.HashData(result), result);
                    await insert.ExecuteNonQueryAsync(token);
                }

                if (successor is { } successorId)
                {
                    await using var release = Command(context.Transaction, """
                        INSERT INTO bifrost_effects.shared_command
                            (tenant,queue,business_key,command_id,partition_key,deployment,request_digest,
                             attempt_limit,retention,execution_cutoff)
                        SELECT tenant,queue,'after-group/'||command_id::text,$4,partition_key,deployment,
                               request_digest,1,retention,execution_cutoff
                        FROM bifrost_effects.shared_command
                        WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND status='succeeded'
                        """, tenant, queue, receipt.CommandId, successorId);
                    if (await release.ExecuteNonQueryAsync(token) != 1)
                        throw new InvalidOperationException("The group barrier did not release its successor.");
                }

                return await FindReceiptAsync(context.Transaction, tenant, queue, receipt.CommandId, token);
            }, cancellationToken);
    }

    private static async Task<TimeSpan> ReadRetryDelayAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string queue,
        Guid commandId,
        Guid owner,
        long revision,
        string next,
        TimeSpan delay,
        Random retryRandom,
        CancellationToken token)
    {
        await using var lookup = Command(transaction, """
            SELECT attempts,initial_delay,maximum_delay FROM bifrost_effects.shared_command
            WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND owner=$4 AND revision=$5 FOR UPDATE
            """, tenant, queue, commandId, owner, revision);
        await using var reader = await lookup.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
        {
            throw new InvalidOperationException("Stale attempt.");
        }

        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        TimeSpan initial = row.TimeSpan(1);
        if (next != "ready" || initial <= TimeSpan.Zero)
        {
            return delay;
        }

        TimeSpan jitter = RetryTiming.Delay(row.Int32(0), initial, row.TimeSpan(2), retryRandom);
        return jitter > delay ? jitter : delay;
    }

    private static async Task<SharedCommandReceipt> FindReceiptAsync(NpgsqlTransaction transaction, string tenant,
        string queue, Guid id, CancellationToken token)
    {
        await using var find = Command(transaction, $"""
            SELECT {ReceiptColumns} FROM bifrost_effects.shared_command c WHERE tenant=$1 AND queue=$2 AND command_id=$3
            """, tenant, queue, id);
        await using var reader = await find.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token)) throw new KeyNotFoundException("No matching command was found.");
        return ReadReceipt(reader);
    }

    private static SharedCommandReceipt ReadReceipt(NpgsqlDataReader reader)
    {
        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        return new(
            row.Guid(0),
            row.String(1),
            row.String(2),
            Enum.Parse<SharedCommandStatus>(row.String(3), true),
            row.Int32(4),
            row.Int64(5),
            row.DateTimeOffset(6),
            null,
            row.StringOrNull(7))
        {
            PolicyRevision = row.Int64(8),
            AttemptLimit = row.Int32(9),
            LatestStart = row.DateTimeOffsetOrNull(10),
            ExecutionCutoff = row.DateTimeOffsetOrNull(11),
            StopReason = row.StringOrNull(12),
            WaitReason = row.StringOrNull(13),
            GrantedAt = row.DateTimeOffsetOrNull(14),
        };
    }

    private static string SharedTenant(ClaimsPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        if (principal.Identity is not ClaimsIdentity { IsAuthenticated: true } identity ||
            identity.FindAll("tenant").ToArray() is not [var tenant])
            throw new UnauthorizedAccessException("A single authenticated tenant is required.");
        CheckKey(tenant.Value);
        return tenant.Value;
    }

    private static void CheckKey(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Encoding.UTF8.GetByteCount(value), 512);
    }
}
