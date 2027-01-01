// =============================================================================
// <copyright file="WorkflowKernel.SideRecords.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The side records of the kernel protocol: the one record type that commits with a transition, and the one builder of
/// the twelve side arrays that every kernel function takes. The wait-input commands and the lanes use both.
/// </summary>
internal abstract partial class WorkflowKernel
{
    /// <summary>
    /// One row that commits with a transition: a ledger entry, the settlement of a child or of a fork arm, a terminal
    /// message, a decision failure, or the mark of a ledger entry that was rolled back. Only an applied item writes its
    /// records, in the commit of that item and under its claim check.
    /// </summary>
    /// <remarks>
    /// The set of kinds is closed: the constructor is private, and each of the six kinds of the side arrays of the
    /// workflow store (migration <c>PortableWorkflows</c>) has one factory.
    /// </remarks>
    internal readonly record struct KernelSideRecord
    {
        /// <summary>The kind of <see cref="LedgerEntry"/>.</summary>
        internal const short LedgerEntryKind = 1;

        private KernelSideRecord(short kind) => this.Kind = kind;

        /// <summary>Gets the record kind of the store, from 1 to 6.</summary>
        internal short Kind { get; }

        /// <summary>Gets a value indicating whether the record settles the run on its parent.</summary>
        internal bool IsSettlement => this.Kind is 2 or 3;

        /// <summary>Gets a value indicating whether the record is the compensation ledger entry of a job that applied.</summary>
        internal bool IsLedgerEntry => this.Kind == 1;

        /// <summary>Gets the first id column.</summary>
        internal Guid? Uuid1 { get; private init; }

        /// <summary>Gets the second id column.</summary>
        internal Guid? Uuid2 { get; private init; }

        /// <summary>Gets the third id column.</summary>
        internal Guid? Uuid3 { get; private init; }

        /// <summary>Gets the integer column.</summary>
        internal int? Int { get; private init; }

        /// <summary>Gets the long integer column.</summary>
        internal long? Big { get; private init; }

        /// <summary>Gets the first text column.</summary>
        internal string? Text1 { get; private init; }

        /// <summary>Gets the second text column.</summary>
        internal string? Text2 { get; private init; }

        /// <summary>Gets the third text column.</summary>
        internal string? Text3 { get; private init; }

        /// <summary>Gets the fourth text column.</summary>
        internal string? Text4 { get; private init; }

        /// <summary>Gets the fifth text column, which holds JSON.</summary>
        internal string? Text5 { get; private init; }

        /// <summary>
        /// The compensation ledger entry of a compensable job that succeeded. The entry belongs to the run that did the
        /// job. A job of a fork arm also names its fork and its arm index.
        /// </summary>
        internal static KernelSideRecord LedgerEntry(
            InvocationId invocation, WorkId work, string node, string effectId, long? outcomeRevision = null, Guid? fork = null, int? armIndex = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(node);
            ArgumentNullException.ThrowIfNull(effectId);
            return new(LedgerEntryKind) { Uuid1 = invocation.Value, Uuid2 = work.Value, Uuid3 = fork, Int = armIndex, Big = outcomeRevision, Text1 = node, Text2 = effectId };
        }

        /// <summary>The settlement of a child run on the link of its parent. The last child wakes the parent.</summary>
        internal static KernelSideRecord ChildSettled(ChildCallId call, RunEnd outcome) =>
            new(2) { Uuid1 = call.Value, Text1 = outcome.ToString() };

        /// <summary>The settlement of a fork arm on its barrier. The last arm wakes the parent.</summary>
        internal static KernelSideRecord ArmSettled(VisitId barrier, int armIndex, RunEnd outcome)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(armIndex);
            return new(3) { Uuid1 = barrier.Value, Int = armIndex, Text1 = outcome.ToString() };
        }

        /// <summary>The terminal message of an end node. The relay sends it after the commit.</summary>
        internal static KernelSideRecord TerminalMessage(
            Guid emissionId, int messageVersion, string endNode, string messageSchema, string codecDigest, string payloadDigest, string receiptJson) =>
            new(4)
            {
                Uuid1 = RequireId(emissionId, nameof(emissionId)),
                Int = messageVersion,
                Text1 = endNode,
                Text2 = messageSchema,
                Text3 = codecDigest,
                Text4 = payloadDigest,
                Text5 = receiptJson,
            };

        /// <summary>The evidence of a decision failure.</summary>
        internal static KernelSideRecord DecisionFailed(DecisionFailure failure)
        {
            ArgumentNullException.ThrowIfNull(failure);
            return new(5) { Int = (short)failure.InputKind, Text1 = failure.Reason, Text2 = failure.Node, Text3 = failure.InputIdentity, Text5 = failure.EvidenceJson };
        }

        /// <summary>The mark of a ledger entry that a rollback step compensated. A null run means the run of the transition.</summary>
        internal static KernelSideRecord LedgerRolledBack(long stepOrdinal, Guid? runOfEntry = null) =>
            new(6) { Uuid1 = runOfEntry, Big = stepOrdinal };

        /// <summary>The kind of <see cref="ConsumedBufferedSignal"/>.</summary>
        internal const short ConsumedBufferedSignalKind = 7;

        /// <summary>Marks a pre-buffered signal consumed atomically inside a folded step handoff or terminal commit.</summary>
        internal static KernelSideRecord ConsumedBufferedSignal(
            string signalName,
            string deduplicationId,
            string? waitNode = null,
            string? waitStateJson = null,
            string? waitLoopsJson = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(signalName);
            ArgumentException.ThrowIfNullOrEmpty(deduplicationId);
            return new(ConsumedBufferedSignalKind)
            {
                Text1 = signalName,
                Text2 = deduplicationId,
                Text3 = waitNode,
                Text4 = waitStateJson,
                Text5 = waitLoopsJson,
            };
        }

        /// <summary>The kind of <see cref="FoldedJoinBarrier"/>.</summary>
        internal const short FoldedJoinBarrierKind = 8;

        /// <summary>Closes a parallel join barrier and stamps arm settlement history inside an inline folded parent transition.</summary>
        internal static KernelSideRecord FoldedJoinBarrier(VisitId barrier) =>
            new(FoldedJoinBarrierKind) { Uuid1 = barrier.Value };

        /// <summary>Returns whether a transition's side records insert an intermediate wait checkpoint that advances revision by 2 instead of 1.</summary>
        internal static bool HasFoldedWaitCheckpoint(IReadOnlyList<KernelSideRecord>? sideRecords)
        {
            if (sideRecords is null)
            {
                return false;
            }

            for (int i = 0; i < sideRecords.Count; i++)
            {
                KernelSideRecord record = sideRecords[i];
                if (record.Kind == ConsumedBufferedSignalKind && !string.IsNullOrEmpty(record.Text3))
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the record, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.Text1) || HasNul(this.Text2) || HasNul(this.Text3) || HasNul(this.Text4))
            {
                return "A side record has text with the NUL character.";
            }

            return this.Text5 is { Length: > 0 } json && !IsStorableJson(json)
                ? "A side record has JSON that PostgreSQL cannot store."
                : null;
        }
    }

    /// <summary>
    /// The side records of one call, as the twelve side arrays of a kernel function (<c>p_side_ord</c> to
    /// <c>p_side_text5</c>). Each record names the ordinal of the item that carries it.
    /// </summary>
    internal sealed class KernelSideArrays
    {
        /// <summary>The number of side arrays of a kernel function.</summary>
        internal const int ArrayCount = 12;

        private readonly List<int> ordinals = [];
        private readonly List<KernelSideRecord> records = [];

        /// <summary>Gets the number of records.</summary>
        internal int Count => this.records.Count;

        /// <summary>Adds one record of the item at <paramref name="ordinal"/>.</summary>
        internal void Add(int ordinal, KernelSideRecord record)
        {
            this.ordinals.Add(ordinal);
            this.records.Add(record);
        }

        /// <summary>Adds the records of the item at <paramref name="ordinal"/>. A null list adds nothing.</summary>
        internal void Add(int ordinal, IReadOnlyList<KernelSideRecord>? items)
        {
            if (items is null)
            {
                return;
            }

            for (int i = 0; i < items.Count; i++)
            {
                this.Add(ordinal, items[i]);
            }
        }

        /// <summary>
        /// Adds the twelve arrays to <paramref name="cmd"/>. A call with no record sends twelve nulls, so the function
        /// runs no side statement. The wait-input commands use this form, because their calls always take the arrays.
        /// </summary>
        internal void AddTo(NpgsqlCommand cmd, PooledUnnestBatch columns)
        {
            ArgumentNullException.ThrowIfNull(cmd);
            this.Write(cmd.Parameters, columns, included: null, nullWhenEmpty: true);
        }

        /// <summary>
        /// Adds the twelve arrays to <paramref name="parameters"/> for the items that <paramref name="included"/> names
        /// (all items when it is null). It returns false, and adds nothing, when those items have no record: a lane
        /// then sends the call that has no side arrays.
        /// </summary>
        internal bool TryAddParameters(NpgsqlParameterCollection parameters, PooledUnnestBatch columns, IReadOnlyCollection<int>? included)
        {
            ArgumentNullException.ThrowIfNull(parameters);
            return this.Write(parameters, columns, included, nullWhenEmpty: false);
        }

        private bool Write(NpgsqlParameterCollection parameters, PooledUnnestBatch columns, IReadOnlyCollection<int>? included, bool nullWhenEmpty)
        {
            int count = 0;
            for (int i = 0; i < this.records.Count; i++)
            {
                if (included is null || included.Contains(this.ordinals[i]))
                {
                    count++;
                }
            }

            if (count == 0)
            {
                if (nullWhenEmpty)
                {
                    PgParamBuilder.For(parameters)
                        .NullArray(NpgsqlDbType.Integer)
                        .NullArray(NpgsqlDbType.Smallint)
                        .NullArray(NpgsqlDbType.Uuid)
                        .NullArray(NpgsqlDbType.Uuid)
                        .NullArray(NpgsqlDbType.Uuid)
                        .NullArray(NpgsqlDbType.Integer)
                        .NullArray(NpgsqlDbType.Bigint)
                        .NullArray(NpgsqlDbType.Text)
                        .NullArray(NpgsqlDbType.Text)
                        .NullArray(NpgsqlDbType.Text)
                        .NullArray(NpgsqlDbType.Text)
                        .NullArray(NpgsqlDbType.Text);
                }

                return false;
            }

            using var ords = columns.Rent<int>(count);
            using var kinds = columns.Rent<short>(count);
            using var uuid1 = columns.Rent<Guid?>(count);
            using var uuid2 = columns.Rent<Guid?>(count);
            using var uuid3 = columns.Rent<Guid?>(count);
            using var integers = columns.Rent<int?>(count);
            using var bigs = columns.Rent<long?>(count);
            using var text1 = columns.Rent<string?>(count);
            using var text2 = columns.Rent<string?>(count);
            using var text3 = columns.Rent<string?>(count);
            using var text4 = columns.Rent<string?>(count);
            using var text5 = columns.Rent<string?>(count);
            int k = 0;
            for (int i = 0; i < this.records.Count; i++)
            {
                if (included is not null && !included.Contains(this.ordinals[i]))
                {
                    continue;
                }

                KernelSideRecord record = this.records[i];
                ords[k] = this.ordinals[i];
                kinds[k] = record.Kind;
                uuid1[k] = record.Uuid1;
                uuid2[k] = record.Uuid2;
                uuid3[k] = record.Uuid3;
                integers[k] = record.Int;
                bigs[k] = record.Big;
                text1[k] = record.Text1;
                text2[k] = record.Text2;
                text3[k] = record.Text3;
                text4[k] = record.Text4;
                text5[k] = record.Text5;
                k++;
            }

            PgParamBuilder.For(parameters)
                .Array(NpgsqlDbType.Integer, ords)
                .Array(NpgsqlDbType.Smallint, kinds)
                .Array(NpgsqlDbType.Uuid, uuid1)
                .Array(NpgsqlDbType.Uuid, uuid2)
                .Array(NpgsqlDbType.Uuid, uuid3)
                .Array(NpgsqlDbType.Integer, integers)
                .Array(NpgsqlDbType.Bigint, bigs)
                .Array(NpgsqlDbType.Text, text1)
                .Array(NpgsqlDbType.Text, text2)
                .Array(NpgsqlDbType.Text, text3)
                .Array(NpgsqlDbType.Text, text4)
                .Array(NpgsqlDbType.Text, text5);
            return true;
        }
    }

    private const string WriteSideRecordsCallSql =
        "SELECT bifrost_server.kernel_side_records_v1(clock_timestamp(), $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)";

    /// <summary>
    /// Writes side records and optional decision-failure evidence for one newly committed run inside
    /// <paramref name="transaction"/> through <c>kernel_side_records_v1</c>.
    /// </summary>
    internal static async ValueTask WriteSideRecordsInTransactionAsync(
        NpgsqlTransaction transaction,
        Guid runId,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        int previousRevision,
        IReadOnlyList<KernelSideRecord>? sideRecords,
        DecisionFailure? failure,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var sides = new KernelSideArrays();
        sides.Add(0, sideRecords);
        if (failure is not null && !ContainsDecisionFailureRecord(sideRecords))
        {
            sides.Add(0, KernelSideRecord.DecisionFailed(failure));
        }

        if (sides.Count == 0)
        {
            return;
        }

        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand(WriteSideRecordsCallSql, transaction.Connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Single(NpgsqlDbType.Integer, columns, 0)
            .Single(NpgsqlDbType.Uuid, columns, runId)
            .Single(NpgsqlDbType.Integer, columns, 0)
            .Single(NpgsqlDbType.Text, columns, tenant)
            .Single(NpgsqlDbType.Text, columns, workflowName)
            .Single(NpgsqlDbType.Integer, columns, workflowVersion)
            .Single(NpgsqlDbType.Text, columns, scope)
            .Single(NpgsqlDbType.Bigint, columns, generation)
            .Single(NpgsqlDbType.Integer, columns, previousRevision);
        sides.AddTo(cmd, columns);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static bool ContainsDecisionFailureRecord(IReadOnlyList<KernelSideRecord>? records)
    {
        if (records is null)
        {
            return false;
        }

        for (int i = 0; i < records.Count; i++)
        {
            if (records[i].Kind == 5)
            {
                return true;
            }
        }

        return false;
    }
}
