using System.Security.Claims;
using System.Security.Cryptography;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Resolves a metered send in review by looking up its immutable result at the provider.</summary>
    /// <remarks>Only a trusted adapter may supply the read-only lookup. It must return null unless the receiver
    /// confirms this exact tenant and command. The lookup runs outside the transaction. No further send
    /// is authorized, even if lookup fails.</remarks>
    public async Task<SharedCommandReceipt> ReconcileProviderAsync(ClaimsPrincipal principal, string queue,
        Guid commandId, long revision, Func<string, Guid, CancellationToken, Task<byte[]?>> lookup,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lookup);
        var tenant = SharedTenant(principal);
        CheckKey(queue);
        await using var query = dataSource.CreateCommand($"""
            SELECT {ReceiptColumns} FROM bifrost_effects.shared_command c
            WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND revision=$4 AND status='review'
              AND provider_keys IS NOT NULL
            """);
        PgParamBuilder.For(query.Parameters)
            .Text(tenant)
            .Text(queue)
            .Uuid(commandId)
            .BigInt(revision);
        SharedCommandReceipt current;
        await using (var reader = await query.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken)) throw new InvalidOperationException("No matching provider review.");
            current = ReadReceipt(reader);
        }

        var result = (await lookup(tenant, commandId, cancellationToken))?.ToArray();
        if (result is null) return current;
        return await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, commandId, null,
            new RecoveryScope(tenant, queue), (queue, commandId, revision, tenant, result),
            static async (state, context, token) =>
            {
                var (queue, commandId, revision, tenant, result) = state;
                await using var resolve = Command(context.Transaction, """
                    UPDATE bifrost_effects.shared_command
                    SET status='succeeded',revision=revision+1,expires_at=clock_timestamp()+retention
                    WHERE tenant=$1 AND queue=$2 AND command_id=$3 AND revision=$4 AND status='review'
                      AND provider_keys IS NOT NULL
                    """, tenant, queue, commandId, revision);
                if (await resolve.ExecuteNonQueryAsync(token) != 1)
                    throw new InvalidOperationException("The provider review changed during lookup.");
                await using var insert = Command(context.Transaction, """
                    INSERT INTO bifrost_effects.shared_result(tenant,command_id,digest,payload) VALUES ($1,$2,$3,$4)
                    """, tenant, commandId, SHA256.HashData(result), result);
                await insert.ExecuteNonQueryAsync(token);
                return await FindReceiptAsync(context.Transaction, tenant, queue, commandId, token);
            }, cancellationToken);
    }
}
