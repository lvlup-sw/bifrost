using System.Collections.Immutable;
using System.Security.Claims;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Store-wide provider resource. The reservation protects both tokens and concurrent operations.</summary>
public sealed record ProviderBudget(string Resource, DurableDependencyQuota Quota, int ReservedForInteractive = 0);

/// <summary>Trusted host binding for one provider send per claimed attempt. Every environment must pin the same authority.</summary>
public sealed record ProviderPolicy(Guid Authority, ImmutableArray<ProviderBudget> Budgets, bool Interactive = false);

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Reads the deployment identity to pin in configuration. Do not discover it afresh at each worker startup.</summary>
    public async Task<Guid> GetProviderAuthorityAsync(CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand("SELECT id FROM bifrost_effects.provider_authority WHERE singleton");
        return await command.ExecuteScalarAsync(cancellationToken) is Guid id ? id :
            throw new InvalidOperationException("Missing provider authority.");
    }

    /// <summary>Records a proven rejection and a provider Retry-After on one of the attempt's resources atomically.</summary>
    public Task<SharedCommandReceipt> RejectThrottledAsync(ClaimsPrincipal principal, string queue,
        SharedCommandReceipt receipt, string resource, TimeSpan retryAfter, CancellationToken cancellationToken = default)
    {
        CheckKey(resource);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(retryAfter, TimeSpan.Zero);
        return this.FinishSharedAsync(principal, queue, receipt, null, SharedCommandFailure.ConfirmedNotApplied,
            retryAfter, null, cancellationToken, resource);
    }

    private static ProviderBudget[] ValidateBudgets(ProviderPolicy? policy)
    {
        if (policy is null) return [];
        if (policy.Authority == Guid.Empty || policy.Budgets.IsDefaultOrEmpty || policy.Budgets.Length > 16)
            throw new ArgumentException("Pin the provider authority and one to sixteen resources.", nameof(policy));
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var budget in policy.Budgets)
        {
            ArgumentNullException.ThrowIfNull(budget);
            CheckKey(budget.Resource);
            if (!keys.Add(budget.Resource)) throw new ArgumentException("Duplicate resource.", nameof(policy));
            ArgumentNullException.ThrowIfNull(budget.Quota);
            budget.Quota.Validate();
            ArgumentOutOfRangeException.ThrowIfNegative(budget.ReservedForInteractive);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(budget.ReservedForInteractive,
                Math.Min(budget.Quota.MaximumConcurrent, budget.Quota.Burst));
        }

        return policy.Budgets.OrderBy(b => b.Resource, StringComparer.Ordinal).ToArray();
    }

    private static async Task BindBudgetsAsync(NpgsqlTransaction tx, Guid authority, ProviderBudget[] budgets, CancellationToken token)
    {
        await using var identity = Command(tx, "SELECT id FROM bifrost_effects.provider_authority WHERE singleton");
        if (await identity.ExecuteScalarAsync(token) is not Guid current || current != authority)
            throw new InvalidOperationException("A shared quota requires the pinned provider authority.");
        foreach (var b in budgets)
        {
            await using var provision = Command(tx, """
                INSERT INTO bifrost_effects.provider_budget(resource,starts_per_second,burst,maximum_concurrent,reserved,tokens)
                VALUES ($1,$2,$3,$4,$5,$3) ON CONFLICT DO NOTHING
                """, b.Resource, b.Quota.StartsPerSecond, b.Quota.Burst, b.Quota.MaximumConcurrent, b.ReservedForInteractive);
            if (await provision.ExecuteNonQueryAsync(token) == 1) continue;
            await using var verify = Command(tx, """
                SELECT 1 FROM bifrost_effects.provider_budget
                WHERE resource=$1 AND starts_per_second=$2 AND burst=$3 AND maximum_concurrent=$4 AND reserved=$5
                """, b.Resource, b.Quota.StartsPerSecond, b.Quota.Burst, b.Quota.MaximumConcurrent, b.ReservedForInteractive);
            if (await verify.ExecuteScalarAsync(token) is null)
                throw new InvalidOperationException("A shared provider resource already has different limits.");
        }
    }

    // The command lock is held and its provisional claim is still private. Acquire every bucket before
    // starting the occupancy query, so READ COMMITTED sees the previous holder's committed sends.
    private static async Task<bool> MeterAsync(NpgsqlTransaction tx, Guid id, string[] keys, bool interactive,
        TimeSpan lease, CancellationToken token)
    {
        await using var take = Command(tx, """
            SELECT resource FROM bifrost_effects.provider_budget WHERE resource=ANY($1) ORDER BY resource FOR UPDATE
            """, (object)keys);
        await using (var locked = await take.ExecuteReaderAsync(token))
        {
            var count = 0;
            while (await locked.ReadAsync(token)) ++count;
            if (count != keys.Length) throw new InvalidOperationException("Missing provider resource.");
        }

        var buckets = new List<(string Key, decimal Balance)>();
        string? reason = null;
        DateTimeOffset now = default;
        DateTimeOffset wake = default;
        await using var snapshot = Command(tx, """
            WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS t)
            SELECT b.resource,starts_per_second,burst,maximum_concurrent,reserved,tokens,refilled_at,cooldown_until,t,
                (SELECT count(*) FROM bifrost_effects.shared_command c WHERE c.command_id<>$2
                    AND c.provider_keys IS NOT NULL AND c.provider_keys @> ARRAY[b.resource]
                    AND c.status IN ('sending','review'))
            FROM bifrost_effects.provider_budget b,instant WHERE resource=ANY($1) ORDER BY resource
            """, keys, id);
        await using (var rows = await snapshot.ExecuteReaderAsync(token))
        {
            while (await rows.ReadAsync(token))
            {
                EvaluateBudgetRow(rows, interactive, buckets, ref now, ref wake, ref reason);
            }
        }

        if (buckets.Count != keys.Length) throw new InvalidOperationException("Provider authority unavailable.");
        await using var finalize = Command(tx, """
            WITH decision AS (
                SELECT least(latest_start,execution_cutoff) <= $2 AS expired FROM bifrost_effects.shared_command WHERE command_id=$1
            )
            UPDATE bifrost_effects.shared_command c SET
                status=CASE WHEN d.expired THEN 'failed' WHEN $3::text IS NULL THEN 'sending' ELSE 'ready' END,
                owner=CASE WHEN d.expired OR $3 IS NOT NULL THEN NULL ELSE c.owner END,
                lease_until=CASE WHEN d.expired OR $3 IS NOT NULL THEN NULL ELSE least($2+$5::interval,c.execution_cutoff) END,
                attempts=c.attempts-CASE WHEN d.expired OR $3 IS NOT NULL THEN 1 ELSE 0 END,
                expires_at=CASE WHEN d.expired THEN $2+c.retention END,stop_reason=CASE WHEN d.expired THEN 'expired' END,
                eligible_at=CASE WHEN $3 IS NOT NULL THEN least($4,c.latest_start,c.execution_cutoff) ELSE c.eligible_at END,
                granted_at=CASE WHEN d.expired OR $3 IS NOT NULL THEN NULL ELSE $2 END,
                wait_reason=CASE WHEN NOT coalesce(d.expired,false) THEN $3 END
            FROM decision d WHERE c.command_id=$1 RETURNING c.status
            """);
        PgParamBuilder.For(finalize.Parameters)
            .Uuid(id)
            .TimestampTz(now)
            .Text(reason)
            .TimestampTz(wake == default ? now : wake)
            .Interval(lease);
        if (await finalize.ExecuteScalarAsync(token) is not "sending") return false;
        foreach (var bucket in buckets)
        {
            await using var debit = Command(tx, """
                UPDATE bifrost_effects.provider_budget SET tokens=$2,refilled_at=greatest(refilled_at,$3) WHERE resource=$1
                """, bucket.Key, bucket.Balance, now);
            if (await debit.ExecuteNonQueryAsync(token) != 1) throw new InvalidOperationException("Provider debit failed.");
        }

        return true;
    }

    private static void EvaluateBudgetRow(
        NpgsqlDataReader rows,
        bool interactive,
        List<(string Key, decimal Balance)> buckets,
        ref DateTimeOffset now,
        ref DateTimeOffset wake,
        ref string? reason)
    {
        var row = Bifrost.Postgres.PgRowReader.Over(rows);
        now = row.DateTimeOffset(8);
        var quota = new DurableDependencyQuota
        {
            StartsPerSecond = row.Decimal(1),
            Burst = row.Int32(2),
            MaximumConcurrent = row.Int32(3),
        };
        var bucket = new WorkflowDependencyBucket(row.String(0), quota, row.Decimal(5), row.DateTimeOffset(6));
        int reserved = interactive ? 0 : row.Int32(4);
        decimal tokens = bucket.TokensAt(now);
        buckets.Add((bucket.Id, tokens - 1));
        if (row.DateTimeOffsetOrNull(7) is { } cooldownUntil)
        {
            ApplyBudgetWait(cooldownUntil, "cooldown", now, ref wake, ref reason);
        }

        if (row.Int64(9) >= quota.MaximumConcurrent - reserved)
        {
            ApplyBudgetWait(now.AddMilliseconds(250), "capacity", now, ref wake, ref reason);
        }

        if (tokens >= reserved + 1)
        {
            return;
        }

        decimal missing = reserved + 1 - tokens;
        decimal seconds = quota.StartsPerSecond <= missing / 86400m ? 86400m : missing / quota.StartsPerSecond;
        ApplyBudgetWait(now.AddTicks(10 * (long)decimal.Ceiling(seconds * 1000000m)), "rate", now, ref wake, ref reason);
    }

    private static void ApplyBudgetWait(
        DateTimeOffset until,
        string cause,
        DateTimeOffset now,
        ref DateTimeOffset wake,
        ref string? reason)
    {
        if (until <= now || until <= wake)
        {
            return;
        }

        wake = until;
        reason = cause;
    }
}
