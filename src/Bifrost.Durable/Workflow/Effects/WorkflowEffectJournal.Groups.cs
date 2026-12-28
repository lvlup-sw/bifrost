using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>An ordered activity. Only members backed by idempotent receivers can join a retry group.</summary>
public sealed record RetryGroupMember(string Key, JobRecovery Recovery);

/// <summary>The pinned deployment and receiver identity for this member across all group attempts.</summary>
public sealed record GroupInvocation(Guid GroupId, string Member, string Deployment, int Attempt, string EffectKey);

/// <summary>A null failure confirms completion. Unknown application requires operator review.</summary>
public sealed record GroupMemberResult(SharedCommandFailure? Failure = null, TimeSpan RetryAfter = default);

/// <summary>One group receipt and the single successor command that becomes claimable after success.</summary>
public sealed record RetryGroupResult(SharedCommandReceipt Group, Guid? Successor);

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Runs at most one eligible group attempt. Invoke again after the stored due instant to resume it.</summary>
    /// <remarks>Use the provided effect key at the receiver. Adapters remain responsible for the independent send
    /// authorization. A thrown callback leaves the owner fenced until expiry and review.</remarks>
    public async Task<RetryGroupResult> RunGroupAttemptAsync(
        ClaimsPrincipal principal, SharedCommand group, IReadOnlyList<RetryGroupMember> members, ReadOnlyMemory<byte> input,
        TimeSpan lease, Func<GroupInvocation, CancellationToken, ValueTask<GroupMemberResult>> execute,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(group);
        if (group.Provider is not null)
            throw new ArgumentException("Meter each member send separately.", nameof(group));
        ArgumentNullException.ThrowIfNull(members);
        ArgumentNullException.ThrowIfNull(execute);
        ArgumentOutOfRangeException.ThrowIfLessThan(lease, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lease, TimeSpan.FromDays(30));
        var tenant = SharedTenant(principal);
        var ordered = members.ToArray();
        if (ordered.Length is < 1 or > 1024) throw new ArgumentOutOfRangeException(nameof(members));
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var member in ordered)
        {
            ArgumentNullException.ThrowIfNull(member);
            CheckKey(member.Key);
            if (!keys.Add(member.Key) || member.Recovery != JobRecovery.Idempotent)
                throw new ArgumentException("A retry group needs distinct replay-safe members.", nameof(members));
        }

        var identity = JsonSerializer.SerializeToUtf8Bytes(new
        {
            format = "bifrost:group.v1",
            request = Convert.ToHexStringLower(SHA256.HashData(input.Span)),
            members = ordered.Select(m => m.Key).ToArray(),
        });
        var accepted = await this.SubmitSharedAsync(principal, group, identity, cancellationToken);
        var owner = await this.ClaimSharedAsync(principal, group.Queue, accepted.CommandId, lease, cancellationToken);
        if (owner.Owner is not { } ownerId)
        {
            if (owner.Status != SharedCommandStatus.Succeeded) return new(owner, null);
            var bytes = await this.ReadSharedResultAsync(principal, group.Queue, owner.CommandId, cancellationToken);
            return new(owner, new Guid(bytes ?? throw new InvalidDataException("Missing group successor.")));
        }

        string scope = $"group/{owner.CommandId:D}";
        foreach (var member in ordered)
        {
            var started = TimeProvider.System.GetTimestamp();
            await using var inspect = dataSource.CreateCommand("""
                SELECT lease_until-clock_timestamp(),EXISTS (
                    SELECT FROM bifrost_effects.attempt_step_memo
                    WHERE tenant=$1 AND effect_scope=$6 AND step_key=$7 AND schema_id='bifrost:group-member.v1')
                FROM bifrost_effects.shared_command
                WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND owner=$4 AND revision=$5 AND status='sending'
                """);
            PgParamBuilder.For(inspect.Parameters)
                .Text(tenant)
                .Text(group.Queue)
                .Uuid(owner.CommandId)
                .Uuid(ownerId)
                .BigInt(owner.Revision)
                .Text(scope)
                .Text(member.Key);
            TimeSpan remaining;
            await using (var reader = await inspect.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken)) throw new InvalidOperationException("Group ownership lost.");
                if (reader.GetBoolean(1)) continue;
                remaining = reader.GetTimeSpan(0) - TimeProvider.System.GetElapsedTime(started);
            }

            if (remaining <= TimeSpan.Zero) throw new TimeoutException("Group lease elapsed.");
            var invocation = new GroupInvocation(owner.CommandId, member.Key, owner.Deployment, owner.Attempts, $"{scope}/{member.Key}");
            var outcome = await ExecuteGroupMemberAsync(execute, invocation, remaining, cancellationToken);
            if (outcome.Failure is { } reason)
            {
                var failed = await this.FailSharedAsync(principal, group.Queue, owner, reason, outcome.RetryAfter, cancellationToken);
                return new(failed, null);
            }

            await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, owner.CommandId, null,
                new RecoveryScope(tenant, group.Queue), (group, tenant, owner, ownerId, scope, member),
                static async (state, context, token) =>
                {
                    var (group, tenant, owner, ownerId, scope, member) = state;
                    await using var checkpoint = Command(context.Transaction, """
                        INSERT INTO bifrost_effects.attempt_step_memo(tenant,effect_scope,step_key,schema_id,payload)
                        SELECT tenant,$6,$7,'bifrost:group-member.v1',jsonb_build_object('attempt',attempts)
                        FROM bifrost_effects.shared_command
                        WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND owner=$4 AND revision=$5
                          AND status='sending' AND lease_until>clock_timestamp() FOR UPDATE
                        """, tenant, group.Queue, owner.CommandId, ownerId, owner.Revision, scope, member.Key);
                    if (await checkpoint.ExecuteNonQueryAsync(token) != 1)
                        throw new InvalidOperationException("Group completion authority expired.");
                    return true;
                }, cancellationToken);
        }

        var successor = NewCommandId();
        var result = await this.FinishSharedAsync(principal, group.Queue, owner, successor.ToByteArray(), null,
            TimeSpan.Zero, successor, cancellationToken);
        return new(result, successor);
    }

    private static async ValueTask<GroupMemberResult> ExecuteGroupMemberAsync(
        Func<GroupInvocation, CancellationToken, ValueTask<GroupMemberResult>> execute,
        GroupInvocation invocation,
        TimeSpan remaining,
        CancellationToken cancellationToken)
    {
        using var budget = Bifrost.Concurrency.DeadlineScope.Start(cancellationToken, remaining);
        try
        {
            budget.Token.ThrowIfCancellationRequested();
            return await execute(invocation, budget.Token);
        }
        catch (OperationCanceledException ex) when (budget.IsTimeout(ex))
        {
            throw budget.Translate(ex, "Group lease elapsed.");
        }
    }
}
