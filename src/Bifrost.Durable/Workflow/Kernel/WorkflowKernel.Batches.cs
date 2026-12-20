// =============================================================================
// <copyright file="WorkflowKernel.Batches.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>The settlement of a keyed batch group under the carrier protocol (task 4.1 step (v-e)).</summary>
internal abstract partial class WorkflowKernel
{
    private const string SettleBatchGroupCallSql =
        "SELECT o_code, o_members, o_results FROM bifrost_server.settle_batch_group_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)";

    /// <summary>The result of the settlement of a batch group. The values are those of the store.</summary>
    [ClosedOutcome]
    internal enum BatchSettleCode
    {
        /// <summary>Each member that was pending has its result, and the group is settled.</summary>
        Applied = 1,

        /// <summary>The group was settled before. Nothing is written.</summary>
        AlreadySettled = 2,

        /// <summary>The carrier of the group does not hold the outcome of the claim. Nothing is written.</summary>
        Stale = 6,

        /// <summary>The group, its template or its membership does not match the claim. Nothing is written.</summary>
        Mismatch = 9,
    }

    /// <summary>The closed result of one member of a settled batch group. The values are those of the store.</summary>
    [ClosedOutcome]
    internal enum BatchMemberResult : short
    {
        /// <summary>The member succeeded and has its value.</summary>
        Succeeded = 1,

        /// <summary>The member failed.</summary>
        Failed = 2,

        /// <summary>The member was cancelled.</summary>
        Cancelled = 3,

        /// <summary>The result of the member is missing or uncertain, so an operator decides.</summary>
        ReviewRequired = 4,

        /// <summary>The member goes into the retry group.</summary>
        RetryScheduled = 5,
    }

    /// <summary>
    /// The expected claim of a batch settlement (U-10, U-13): the address of the carrier intent of the group, the carrier
    /// work that recorded the outcome, and the outcome kind that it recorded in the transaction of the caller.
    /// </summary>
    /// <param name="Address">The address of the intent of the group: tenant, scope, generation and the group id.</param>
    /// <param name="Work">The carrier work of the group.</param>
    /// <param name="Outcome">The outcome kind that the carrier recorded.</param>
    internal sealed record BatchGroupClaim(DispatchAddress Address, CarrierWorkId Work, AllocationOutcomeKind Outcome);

    /// <summary>The settlement of a batch group: its code, and for <see cref="BatchSettleCode.Applied"/> the result of each member that was pending.</summary>
    /// <param name="Code">The result of the call.</param>
    /// <param name="Members">The members that were pending, each with its closed result, in member order.</param>
    internal sealed record BatchGroupSettlement(BatchSettleCode Code, ImmutableArray<(Guid Member, BatchMemberResult Result)> Members);

    /// <summary>
    /// Settles a batch group in the transaction of the caller, after the caller recorded the outcome of the group on its
    /// carrier intent (<c>settle_batch_group_v1</c>, DR-8, U-10, U-19). The function locks the intent of the group, the
    /// partition of the group, the group row and the member rows in that order, then samples its clock one time. A member
    /// whose admission deadline is not after the sample is not retried. A stale claim, a settled group and a group that does
    /// not match write nothing.
    /// </summary>
    /// <param name="transaction">The transaction of the caller, which recorded the outcome.</param>
    /// <param name="serviceSchema">The service schema of the group.</param>
    /// <param name="claim">The expected claim.</param>
    /// <param name="results">The member results of the handler, or the default array when there are none.</param>
    /// <param name="retryGroupId">The id of the retry group, used only when a member is retried.</param>
    /// <param name="retryPayload">The payload of the retry group; the function sets its members, size and instants.</param>
    /// <param name="retention">The receipt retention of the route, or null.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The settlement.</returns>
    internal static async Task<BatchGroupSettlement> SettleBatchGroupAsync(
        NpgsqlTransaction transaction,
        string serviceSchema,
        BatchGroupClaim claim,
        ImmutableArray<BatchOutcome<JsonElement>> results,
        Guid retryGroupId,
        string retryPayload,
        TimeSpan? retention,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrEmpty(serviceSchema);
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentException.ThrowIfNullOrEmpty(retryPayload);
        bool hasResults = !results.IsDefault;
        bool resultsChecked = hasResults && results.All(static item => item is not null &&
            item.Disposition is >= BatchDisposition.Succeeded and <= BatchDisposition.ReviewRequired &&
            item.Reason is not { Length: > 512 } && item.Reason?.Contains('\0') != true);
        var ids = hasResults ? results.Select(static item => item?.Id ?? Guid.Empty).ToArray() : null;
        var dispositions = hasResults ? results.Select(static item => (short)(item?.Disposition ?? BatchDisposition.ReviewRequired)).ToArray() : null;
        var values = hasResults
            ? results.Select(static item => item is { Disposition: BatchDisposition.Succeeded } && item.Value.ValueKind != JsonValueKind.Undefined
                ? item.Value.GetRawText() : null).ToArray()
            : null;
        var reasons = hasResults ? results.Select(static item => item?.Reason).ToArray() : null;

        await using var cmd = new NpgsqlCommand(SettleBatchGroupCallSql, transaction.Connection, transaction);
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = serviceSchema });
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = claim.Address.Tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = claim.Address.Scope });
        cmd.Parameters.Add(new NpgsqlParameter<long> { TypedValue = claim.Address.Generation });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = claim.Address.InvocationId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = claim.Work.Value });
        cmd.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)claim.Outcome });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = resultsChecked });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = (object?)ids ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint, Value = (object?)dispositions ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)values ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)reasons ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = retryGroupId });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = retryPayload });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = (object?)retention ?? DBNull.Value });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("settle_batch_group_v1 returned no row.");
        }

        var code = (BatchSettleCode)reader.GetInt32(0);
        if (code != BatchSettleCode.Applied)
        {
            return new(code, []);
        }

        var members = await reader.GetFieldValueAsync<Guid[]>(1, cancellationToken);
        var codes = await reader.GetFieldValueAsync<short[]>(2, cancellationToken);
        if (members.Length != codes.Length)
        {
            throw new InvalidOperationException("settle_batch_group_v1 returned a result count that does not match its members.");
        }

        var settled = ImmutableArray.CreateBuilder<(Guid Member, BatchMemberResult Result)>(members.Length);
        for (int i = 0; i < members.Length; i++)
        {
            var result = (BatchMemberResult)codes[i];
            settled.Add((members[i], result switch
            {
                BatchMemberResult.Succeeded or BatchMemberResult.Failed or BatchMemberResult.Cancelled or
                    BatchMemberResult.ReviewRequired or BatchMemberResult.RetryScheduled => result,
                _ => throw new InvalidOperationException($"settle_batch_group_v1 returned the unknown member result {codes[i]}."),
            }));
        }

        return new(code, settled.MoveToImmutable());
    }
}
