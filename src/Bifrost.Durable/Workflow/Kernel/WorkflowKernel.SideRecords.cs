// =============================================================================
// <copyright file="WorkflowKernel.SideRecords.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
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
    /// The set of kinds is closed: the constructor is private, and each of the nine kinds of the side arrays of the
    /// workflow store (migration <c>PortableWorkflows</c>) has one factory.
    /// </remarks>
    internal readonly record struct KernelSideRecord
    {
        private KernelSideRecord(short kind) => this.Kind = kind;

        /// <summary>Gets the record kind of the store, from 1 to 10.</summary>
        internal short Kind { get; }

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
            return new(1) { Uuid1 = invocation.Value, Uuid2 = work.Value, Uuid3 = fork, Int = armIndex, Big = outcomeRevision, Text1 = node, Text2 = effectId };
        }

        /// <summary>Closes the supervised carrier with the worker's disposition in the same fenced update as the run.</summary>
        internal static KernelSideRecord CarrierOutcome(CarrierWorkId work, AllocationOutcome outcome) =>
            new(10) { Uuid1 = work.Value, Int = (int)outcome.Kind, Text1 = outcome.Reason };

        /// <summary>The typed result of the last supervised dispatch, bound to the first outcome of its carrier.</summary>
        internal static KernelSideRecord PublicationResult(Guid workId, WorkflowResultDocument result) =>
            new(9)
            {
                Uuid1 = workId,
                Text1 = result.Id,
                Text5 = System.Text.Json.JsonSerializer.Serialize(result, DurableDefaultJsonContext.Default.WorkflowResultDocument),
            };

        /// <summary>The evidence of a verified inference, staged only for the item whose carrier lease succeeded.</summary>
        internal static KernelSideRecord Inference(WorkflowInferenceEvidenceDocument evidence) =>
            new(7)
            {
                Text1 = evidence.Id,
                Text5 = System.Text.Json.JsonSerializer.Serialize(evidence, DurableDefaultJsonContext.Default.WorkflowInferenceEvidenceDocument),
            };

        /// <summary>The applied event of a compensable worker effect, linked to the first outcome of its carrier.</summary>
        internal static KernelSideRecord AppliedEffect(InvocationId invocation, CarrierWorkId work, Guid effect, long revision) =>
            new(8) { Uuid1 = invocation.Value, Uuid2 = work.Value, Uuid3 = effect, Big = revision };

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

        /// <summary>Returns the reason for which PostgreSQL cannot store the record, or null.</summary>
        internal string? FindFault() =>
            HasNul(this.Text1) || HasNul(this.Text2) || HasNul(this.Text3) || HasNul(this.Text4)
                ? "A side record has text with the NUL character."
                : this.Text5 is { Length: > 0 } json && !IsStorableJson(json)
                    ? "A side record has JSON that PostgreSQL cannot store."
                    : null;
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
        internal void AddTo(NpgsqlCommand cmd)
        {
            ArgumentNullException.ThrowIfNull(cmd);
            this.Write(cmd.Parameters, included: null, nullWhenEmpty: true);
        }

        /// <summary>
        /// Adds the twelve arrays to <paramref name="parameters"/> for the items that <paramref name="included"/> names
        /// (all items when it is null). It returns false, and adds nothing, when those items have no record: a lane
        /// then sends the call that has no side arrays.
        /// </summary>
        internal bool TryAddParameters(NpgsqlParameterCollection parameters, IReadOnlyCollection<int>? included)
        {
            ArgumentNullException.ThrowIfNull(parameters);
            return this.Write(parameters, included, nullWhenEmpty: false);
        }

        private static void AddColumn<T>(NpgsqlParameterCollection parameters, NpgsqlDbType element, T[]? values) =>
            parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | element, Value = values is null ? DBNull.Value : values });

        private bool Write(NpgsqlParameterCollection parameters, IReadOnlyCollection<int>? included, bool nullWhenEmpty)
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
                    AddColumn<int>(parameters, NpgsqlDbType.Integer, null);
                    AddColumn<short>(parameters, NpgsqlDbType.Smallint, null);
                    AddColumn<Guid?>(parameters, NpgsqlDbType.Uuid, null);
                    AddColumn<Guid?>(parameters, NpgsqlDbType.Uuid, null);
                    AddColumn<Guid?>(parameters, NpgsqlDbType.Uuid, null);
                    AddColumn<int?>(parameters, NpgsqlDbType.Integer, null);
                    AddColumn<long?>(parameters, NpgsqlDbType.Bigint, null);
                    AddColumn<string?>(parameters, NpgsqlDbType.Text, null);
                    AddColumn<string?>(parameters, NpgsqlDbType.Text, null);
                    AddColumn<string?>(parameters, NpgsqlDbType.Text, null);
                    AddColumn<string?>(parameters, NpgsqlDbType.Text, null);
                    AddColumn<string?>(parameters, NpgsqlDbType.Text, null);
                }

                return false;
            }

            var ords = new int[count];
            var kinds = new short[count];
            var uuid1 = new Guid?[count];
            var uuid2 = new Guid?[count];
            var uuid3 = new Guid?[count];
            var integers = new int?[count];
            var bigs = new long?[count];
            var text1 = new string?[count];
            var text2 = new string?[count];
            var text3 = new string?[count];
            var text4 = new string?[count];
            var text5 = new string?[count];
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

            AddColumn(parameters, NpgsqlDbType.Integer, ords);
            AddColumn(parameters, NpgsqlDbType.Smallint, kinds);
            AddColumn(parameters, NpgsqlDbType.Uuid, uuid1);
            AddColumn(parameters, NpgsqlDbType.Uuid, uuid2);
            AddColumn(parameters, NpgsqlDbType.Uuid, uuid3);
            AddColumn(parameters, NpgsqlDbType.Integer, integers);
            AddColumn(parameters, NpgsqlDbType.Bigint, bigs);
            AddColumn(parameters, NpgsqlDbType.Text, text1);
            AddColumn(parameters, NpgsqlDbType.Text, text2);
            AddColumn(parameters, NpgsqlDbType.Text, text3);
            AddColumn(parameters, NpgsqlDbType.Text, text4);
            AddColumn(parameters, NpgsqlDbType.Text, text5);
            return true;
        }
    }
}
