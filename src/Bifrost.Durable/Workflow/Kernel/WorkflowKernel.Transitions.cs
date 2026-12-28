// =============================================================================
// <copyright file="WorkflowKernel.Transitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The commit of one planned transition that is not a wait and not a composition: <c>commit_transition_v1</c>. A rollback
/// step, the rollback that a parent begins at its wake, an operator rollback, the first transition of a start and the
/// continuation of an overdue start use it. The host plans the transition before the call, with no transaction open.
/// </summary>
internal abstract partial class WorkflowKernel
{
    /// <summary>
    /// Commits a planned transition in one exchange: <c>commit_transition_v1</c> with its 52 arguments in order.
    /// </summary>
    internal const string CommitTransitionCallSql =
        "SELECT o_code, o_revision, o_now FROM bifrost_server.commit_transition_v1(" + Arguments52 + ")";

    /// <summary>Gets the service schema of the runs that this kernel commits.</summary>
    internal string KernelServiceSchema => this.ServiceSchema;

    /// <summary>Commits <paramref name="commit"/>. A command that PostgreSQL cannot store is <c>Invalid</c> and commits nothing.</summary>
    /// <param name="commit">The planned transition with its expected claim.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result of the call.</returns>
    internal async ValueTask<TransitionCommitResult> CommitTransitionAsync(TransitionCommit commit, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(commit);
        commit.Validate();
        this.RequireMatchingGenerationScope();
        if (commit.FindFault() is { } fault)
        {
            return new StoredTransitionCommitResult(WaitInputCode.Invalid, null, new WaitInvalid(fault));
        }

        var sides = new KernelSideArrays();
        sides.Add(0, commit.SideRecords);
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand(CommitTransitionCallSql);
        AddScalar(cmd, NpgsqlDbType.Text, this.ServiceSchema);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Run.Tenant);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Run.WorkflowName);
        AddScalar(cmd, NpgsqlDbType.Integer, commit.Run.WorkflowVersion);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Run.Scope);
        AddScalar(cmd, NpgsqlDbType.Bigint, commit.Generation.Value);
        AddScalar(cmd, NpgsqlDbType.Integer, commit.Revision.Value);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Claim?.Work.Value ?? commit.CarrierSource?.Work.Value);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Claim?.Lease.Value ?? commit.CarrierSource?.Lease.Value);
        AddScalar(cmd, NpgsqlDbType.Boolean, commit.FromSucceeded);
        AddScalar(cmd, NpgsqlDbType.Smallint, commit.Close?.Kind ?? (short)0);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Close?.Visit.Value);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Status);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Node);
        AddScalar(cmd, NpgsqlDbType.Text, commit.EffectScope);
        AddScalar(cmd, NpgsqlDbType.Text, commit.StateJson);
        AddScalar(cmd, NpgsqlDbType.Text, commit.LoopsJson);
        AddScalar(cmd, NpgsqlDbType.Text, commit.StagedJson ?? string.Empty);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Node is null ? null : commit.Pool ?? this.DefaultPool);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Invocation?.Value);
        AddScalar(cmd, NpgsqlDbType.Interval, commit.RetryDelay);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Rollback?.Rollback);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Rollback?.Actor);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Rollback?.Reason);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Rollback?.FinalOutcome);
        AddScalar(cmd, NpgsqlDbType.Bigint, commit.Rollback?.ActiveStep);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Rollback?.ActiveInvocation?.Value);
        AddScalar(cmd, NpgsqlDbType.Integer, commit.Rollback?.ActiveAttempt);
        AddScalar(cmd, NpgsqlDbType.Boolean, commit.Rollback?.Completed);
        sides.AddTo(cmd, columns);
        AddRecoveryEpoch(cmd, commit.RecoveryEpoch);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Stop?.Work.Value);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.Stop?.Decision.Value);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Stop?.Actor);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Stop?.Reason);
        AddScalar(cmd, NpgsqlDbType.Text, commit.Stop?.Audit);
        AddScalar(cmd, NpgsqlDbType.Integer, commit.Stop?.StoppedAttempt);
        AddScalar(cmd, NpgsqlDbType.Uuid, commit.LapsedCarrier?.Value);
        AddScalar(cmd, NpgsqlDbType.Boolean, commit.CarrierSource is not null);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)commit.Carrier?.Json ?? DBNull.Value });

        try
        {
            return await this.CallAsync(
                cmd,
                commit.CallerTransaction,
                ReadTransitionCommitAsync,
                cancellationToken,
                this.IsBucketFencingActive ? [this.BucketIdFor(commit.Run.Tenant, commit.Run.Scope)] : null);
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            return new StoredTransitionCommitResult(
                WaitInputCode.Invalid, null, new WaitInvalid($"The database refused the transition with SQLSTATE {exception.SqlState}."));
        }
    }

    private static async ValueTask<TransitionCommitResult> ReadTransitionCommitAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new StoredTransitionCommitResult(WaitInputCode.Invalid, null, new WaitInvalid("commit_transition_v1 returned no row."));
        }

        var row = PgRowReader.Over(reader);
        short raw = row.Int16(0);
        if (raw is ResultCarrierPoolMismatch or ResultCarrierPendingOverloaded || raw == (short)WaitInputCode.Conflict)
        {
            CarrierRefusal refusal = raw switch
            {
                ResultCarrierPoolMismatch => CarrierRefusal.PoolMismatch,
                ResultCarrierPendingOverloaded => CarrierRefusal.PendingOverloaded,
                _ => CarrierRefusal.Conflict,
            };
            return new StoredTransitionCommitResult(WaitInputCode.Conflict, null, null, refusal);
        }

        var code = ReadCode(raw);
        if (code != WaitInputCode.Applied)
        {
            return new StoredTransitionCommitResult(
                code, null, code == WaitInputCode.Invalid ? new WaitInvalid("The database refused the planned transition.") : null);
        }

        var committed = new CommittedTransition(RunRevision.From(row.Int32(1)), row.DateTimeOffset(2));
        return new StoredTransitionCommitResult(code, committed, null);
    }

    /// <summary>The parent visit that a transition closes: a settled child link (kind 7) or a join barrier with no arm left (kind 8).</summary>
    internal sealed record ParentVisitClose
    {
        private ParentVisitClose(short kind, VisitId visit)
        {
            RequireId(visit.Value, nameof(visit));
            this.Kind = kind;
            this.Visit = visit;
        }

        /// <summary>Gets the wait kind of the store: 7 a child link, 8 a join barrier.</summary>
        internal short Kind { get; }

        /// <summary>Gets the call id of the link or the id of the barrier.</summary>
        internal VisitId Visit { get; }

        /// <summary>The settled child link whose call id is <paramref name="call"/>.</summary>
        internal static ParentVisitClose ChildLink(VisitId call) => new(WaitKindChildren, call);

        /// <summary>The join barrier <paramref name="barrier"/>.</summary>
        internal static ParentVisitClose Barrier(VisitId barrier) => new(WaitKindFork, barrier);
    }

    /// <summary>The rollback row that a transition writes: the rollback, its reason, and the step that it runs now.</summary>
    /// <param name="Rollback">The id of the rollback.</param>
    /// <param name="Actor">The actor of an operator rollback, or null.</param>
    /// <param name="Reason">The reason.</param>
    /// <param name="FinalOutcome">The status of the run when the rollback ends.</param>
    /// <param name="ActiveStep">The step ordinal of the compensation that runs now, or null.</param>
    /// <param name="ActiveInvocation">The invocation of that compensation, or null.</param>
    /// <param name="ActiveAttempt">The attempt of that compensation.</param>
    /// <param name="Completed">A value indicating whether the rollback ends with this transition.</param>
    internal sealed record RollbackRecord(
        Guid Rollback, string? Actor, string Reason, string FinalOutcome, long? ActiveStep, InvocationId? ActiveInvocation, int ActiveAttempt, bool Completed);

    /// <summary>
    /// The work stop that a transition commits (DR-8 (e)): the work that the operator stops, the decision, and the audit
    /// row. The claim of a stop is the expected revision and the active work, and the authority of the operator replaces the
    /// lease test. When the run ends, the commit also raises the generation.
    /// </summary>
    /// <param name="Work">The active work of the run that the operator stops.</param>
    /// <param name="Decision">The decision of the operator.</param>
    /// <param name="Actor">The operator.</param>
    /// <param name="Reason">The reason of the operator.</param>
    /// <param name="Audit">The audit text of the operator event: pool, time taken, decision and attempt.</param>
    /// <param name="StoppedAttempt">The attempt of the stopped work, which an ended run keeps.</param>
    internal sealed record WorkStopRecord(WorkId Work, DecisionId Decision, string Actor, string Reason, string Audit, int StoppedAttempt);

    /// <summary>One planned transition with its expected claim.</summary>
    internal sealed record TransitionCommit
    {
        /// <summary>Gets the run.</summary>
        internal required RunKey Run { get; init; }

        /// <summary>Gets the generation that the caller expects.</summary>
        internal required RunGeneration Generation { get; init; }

        /// <summary>Gets the revision that the caller expects.</summary>
        internal required RunRevision Revision { get; init; }

        /// <summary>Gets the step lease that the caller holds, or null for a run that the caller does not hold.</summary>
        internal StepLeaseClaim? Claim { get; init; }

        /// <summary>
        /// Gets the carrier lease that the caller holds for a carried step, or null (task 4.1, DR-8). With it, the claim is
        /// the open allocator intent of the generation scope and the generation of the run with that work and lease, the run
        /// holds no kernel lease, and the commit completes that intent in place of a slot release. It excludes
        /// <see cref="Claim"/>.
        /// </summary>
        internal CarrierLeaseClaim? CarrierSource { get; init; }

        /// <summary>
        /// Gets the allocator intent of the dispatch successor when its pool needs a carrier, or null (task 4.1, DR-8). The
        /// successor then gets that intent and its pending row in the commit, never a queue row. A delay of a retried
        /// dispatch goes in the intent as the delay of its first grant, so it excludes <see cref="RetryDelay"/>.
        /// </summary>
        internal CarrierIntent? Carrier { get; init; }

        /// <summary>Gets a value indicating whether the transition can leave a run that succeeded: an operator rollback.</summary>
        internal bool FromSucceeded { get; init; }

        /// <summary>Gets the parent visit that the transition closes, or null.</summary>
        internal ParentVisitClose? Close { get; init; }

        /// <summary>Gets the next status of the run.</summary>
        internal required string Status { get; init; }

        /// <summary>Gets the node of a dispatch, or null for an end.</summary>
        internal string? Node { get; init; }

        /// <summary>Gets the effect scope of a dispatch.</summary>
        internal string? EffectScope { get; init; }

        /// <summary>Gets the state of the new checkpoint.</summary>
        internal required string StateJson { get; init; }

        /// <summary>Gets the loop counters of the new checkpoint.</summary>
        internal string LoopsJson { get; init; } = "{}";

        /// <summary>Gets the staged dispatch as JSON, or null.</summary>
        internal string? StagedJson { get; init; }

        /// <summary>Gets the pool of a dispatch, or null for the pool of this kernel.</summary>
        internal string? Pool { get; init; }

        /// <summary>Gets the invocation of a dispatch.</summary>
        internal InvocationId? Invocation { get; init; }

        /// <summary>Gets the delay of a retried dispatch. The function adds it to its own clock sample.</summary>
        internal TimeSpan? RetryDelay { get; init; }

        /// <summary>Gets the rollback row that the transition writes, or null.</summary>
        internal RollbackRecord? Rollback { get; init; }

        /// <summary>Gets the rows that commit with the transition.</summary>
        internal IReadOnlyList<KernelSideRecord> SideRecords { get; init; } = [];

        /// <summary>Gets the recovery epoch that the caller saw, or null.</summary>
        internal RecoveryEpochClaim? RecoveryEpoch { get; init; }

        /// <summary>Gets the work stop that the transition commits, or null.</summary>
        internal WorkStopRecord? Stop { get; init; }

        /// <summary>Gets the transaction of a caller that owns the commit, or null for a call that is its own transaction.</summary>
        internal NpgsqlTransaction? CallerTransaction { get; init; }

        /// <summary>
        /// Gets the invocation of the allocator intent of a carried step whose admission window passed before any grant, or
        /// null. With it, the claim is the expected revision and that intent, and the commit frees its pending row (U-12).
        /// </summary>
        internal InvocationId? LapsedCarrier { get; init; }

        /// <summary>Fails for a command that no caller can mean.</summary>
        internal void Validate()
        {
            ArgumentException.ThrowIfNullOrEmpty(this.Status);
            ArgumentNullException.ThrowIfNull(this.StateJson);
            if (this.Run.Tenant is null || this.Generation.Value < 1 || this.Revision.Value < 0)
            {
                throw new ArgumentException("A transition needs a run key, a generation and a revision.");
            }

            if (this.Node is not null && this.Invocation is null)
            {
                throw new ArgumentException("A dispatch needs its invocation.");
            }

            if (this.Claim is not null && (this.Close is not null || this.FromSucceeded))
            {
                throw new ArgumentException("A step lease never closes a parent visit and never leaves a run that succeeded.");
            }

            if (this.Stop is not null && (this.Claim is not null || this.Close is not null || this.FromSucceeded || string.IsNullOrEmpty(this.Stop.Actor)))
            {
                throw new ArgumentException("A work stop has the claim of its stopped work and an actor, and nothing else.");
            }

            if (this.LapsedCarrier is not null && (this.Claim is not null || this.Close is not null || this.FromSucceeded || this.Stop is not null || this.Rollback is not null))
            {
                throw new ArgumentException("A lapsed carrier has the claim of its intent and the expected revision, and nothing else.");
            }

            if (this.CarrierSource is not null &&
                (this.Claim is not null || this.Close is not null || this.FromSucceeded || this.Stop is not null || this.LapsedCarrier is not null))
            {
                throw new ArgumentException("A carrier lease is the one claim of a step, and a step never closes a parent visit or leaves a run that succeeded.");
            }

            if (this.Carrier is { } carrier &&
                (this.Node is null || this.RetryDelay is not null || this.Stop is not null ||
                 carrier.Request.InvocationId != this.Invocation?.Value || carrier.Request.Tenant != this.Run.Tenant ||
                 carrier.Request.Generation != this.Generation.Value || carrier.Request.Pool != this.Pool))
            {
                throw new ArgumentException("The carrier of a successor is the intent of its dispatch: the invocation, tenant, generation and pool of the dispatch, with no retry delay.");
            }
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the command, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.Node) || HasNul(this.EffectScope) || HasNul(this.StateJson) || HasNul(this.LoopsJson)
                || HasNul(this.StagedJson) || HasNul(this.Pool) || HasNul(this.Rollback?.Actor) || HasNul(this.Rollback?.Reason)
                || HasNul(this.Stop?.Actor) || HasNul(this.Stop?.Reason) || HasNul(this.Stop?.Audit))
            {
                return "The transition has text with the NUL character.";
            }

            foreach (KernelSideRecord record in this.SideRecords)
            {
                if (record.FindFault() is { } fault)
                {
                    return fault;
                }
            }

            return null;
        }
    }

    /// <summary>A committed transition: the new revision and the clock sample of the function.</summary>
    internal sealed record CommittedTransition(RunRevision Revision, DateTimeOffset Now);

    /// <summary>The result of <see cref="CommitTransitionAsync"/>. The set of cases is closed.</summary>
    [ClosedOutcome]
    internal abstract class TransitionCommitResult
    {
        private protected TransitionCommitResult()
        {
        }

        /// <summary>Gets the result code, for logs and tests. Decide with <see cref="Match{T}"/>.</summary>
        internal abstract WaitInputCode Code { get; }

        /// <summary>Calls the function of the case of this result. Each case has one function, and none is optional.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <returns>The answer of the function of the case.</returns>
        /// <remarks>
        /// <c>carrierRefused</c> is the case of a successor whose pool needs a carrier and refused it, as the allocator refuses
        /// a reservation: another configuration, a pending ceiling, or an intent with the same operation key. Nothing is
        /// written.
        /// </remarks>
        internal abstract T Match<T>(
            Func<CommittedTransition, T> applied,
            Func<T> stale,
            Func<T> busy,
            Func<T> notFound,
            Func<T> superseded,
            Func<T> terminal,
            Func<WaitInvalid, T> invalid,
            Func<CarrierRefusal, T> carrierRefused);
    }

    /// <summary>The one implementation of <see cref="TransitionCommitResult"/>. It is private, so only the kernel makes a result.</summary>
    private sealed class StoredTransitionCommitResult(WaitInputCode code, CommittedTransition? committed, WaitInvalid? refusal, CarrierRefusal? carrierRefusal = null) : TransitionCommitResult
    {
        internal override WaitInputCode Code => code;

        internal override T Match<T>(
            Func<CommittedTransition, T> applied,
            Func<T> stale,
            Func<T> busy,
            Func<T> notFound,
            Func<T> superseded,
            Func<T> terminal,
            Func<WaitInvalid, T> invalid,
            Func<CarrierRefusal, T> carrierRefused) => code switch
            {
                WaitInputCode.Applied => applied(committed ?? throw new InvalidOperationException("An applied transition has no data.")),
                WaitInputCode.Conflict when carrierRefusal is { } refused => carrierRefused(refused),
                WaitInputCode.Stale => stale(),
                WaitInputCode.Busy => busy(),
                WaitInputCode.NotFound => notFound(),
                WaitInputCode.Superseded => superseded(),
                WaitInputCode.Terminal => terminal(),
                WaitInputCode.Invalid => invalid(refusal ?? new WaitInvalid("The transition is not valid.")),
                WaitInputCode.Duplicate or WaitInputCode.DecidedNotAdvanced or WaitInputCode.Buffered or WaitInputCode.WaitingForDecision
                    or WaitInputCode.Conflict or WaitInputCode.Forbidden or WaitInputCode.Expired or WaitInputCode.NotDue =>
                    throw new InvalidOperationException($"commit_transition_v1 does not return the result {code}."),
                _ => throw new InvalidOperationException($"commit_transition_v1 does not return the result {code}."),
            };
    }
}
