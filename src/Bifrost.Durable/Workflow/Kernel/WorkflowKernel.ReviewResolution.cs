// =============================================================================
// <copyright file="WorkflowKernel.ReviewResolution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The two ways out of review (DR-5, task 5.11): <c>migrate_run_v1</c> and <c>abandon_run_v1</c>. Each is one exchange
/// for one run. The claim of an operator is the expected generation and revision of the run: the function locks the
/// generation row and the run, samples the clock once, and writes nothing when the run moved, when a lease of it is
/// still live, or when it is not in review.
/// </summary>
internal abstract partial class WorkflowKernel
{
    /// <summary>The call of <c>migrate_run_v1</c> with its 21 arguments in order.</summary>
    internal static readonly string MigrateRunCallSql =
        "SELECT o_code, o_generation, o_revision, o_now FROM bifrost_server.migrate_run_v1(" + Placeholders(21) + ")";

    /// <summary>The call of <c>abandon_run_v1</c> with its 14 arguments in order.</summary>
    internal static readonly string AbandonRunCallSql =
        "SELECT o_code, o_generation, o_revision, o_now, o_parent_released FROM bifrost_server.abandon_run_v1(" + Placeholders(14) + ")";

    /// <summary>
    /// Moves a run in review to another program at <see cref="RunMigration.Node"/>, with a new generation. The host made
    /// the state with the run migration of the target program before the call, with no transaction open.
    /// </summary>
    /// <param name="migration">The migration with its expected claim.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result. Only an applied result wrote anything.</returns>
    internal async ValueTask<ReviewResolutionResult> MigrateRunAsync(RunMigration migration, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(migration);
        this.RequireMatchingGenerationScope();
        if (migration.FindFault() is { } fault)
        {
            return new StoredReviewResolutionResult(WaitInputCode.Invalid, null, new WaitInvalid(fault));
        }

        await using var cmd = new NpgsqlCommand(MigrateRunCallSql);
        AddScalar(cmd, NpgsqlDbType.Text, this.ServiceSchema);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Run.Tenant);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Run.WorkflowName);
        AddScalar(cmd, NpgsqlDbType.Integer, migration.Run.WorkflowVersion);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Run.Scope);
        AddScalar(cmd, NpgsqlDbType.Bigint, migration.Generation.Value);
        AddScalar(cmd, NpgsqlDbType.Integer, migration.Revision.Value);
        AddScalar(cmd, NpgsqlDbType.Text, migration.TargetDigest);
        AddScalar(cmd, NpgsqlDbType.Text, migration.TargetDeployment);
        AddScalar(cmd, NpgsqlDbType.Smallint, migration.TargetFormat);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Node);
        AddScalar(cmd, NpgsqlDbType.Text, migration.StateJson);
        AddScalar(cmd, NpgsqlDbType.Text, migration.LoopsJson);
        AddScalar(cmd, NpgsqlDbType.Text, migration.MigrationDigest);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Actor);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Reason);
        AddScalar(cmd, NpgsqlDbType.Text, migration.Pool);
        AddScalar(cmd, NpgsqlDbType.Uuid, migration.Invocation.Value);
        AddRecoveryEpoch(cmd, null);
        AddScalar(cmd, NpgsqlDbType.Text, migration.StagedJson);
        return await this.CallReviewResolutionAsync(cmd, parentColumn: false, cancellationToken);
    }

    /// <summary>
    /// Abandons a run in review: it becomes <c>Cancelled</c> under the generation fence, and the parent of a child or of
    /// a fork arm is released in the same commit. The function refuses while an effect permit of the generation is open.
    /// </summary>
    /// <param name="abandon">The abandon with its expected claim.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result. Only an applied result wrote anything.</returns>
    internal async ValueTask<ReviewResolutionResult> AbandonRunAsync(RunAbandon abandon, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(abandon);
        this.RequireMatchingGenerationScope();
        if (HasNul(abandon.Actor) || HasNul(abandon.Reason))
        {
            return new StoredReviewResolutionResult(WaitInputCode.Invalid, null, new WaitInvalid("The abandon has text with the NUL character."));
        }

        await using var cmd = new NpgsqlCommand(AbandonRunCallSql);
        AddScalar(cmd, NpgsqlDbType.Text, this.ServiceSchema);
        AddScalar(cmd, NpgsqlDbType.Text, abandon.Run.Tenant);
        AddScalar(cmd, NpgsqlDbType.Text, abandon.Run.WorkflowName);
        AddScalar(cmd, NpgsqlDbType.Integer, abandon.Run.WorkflowVersion);
        AddScalar(cmd, NpgsqlDbType.Text, abandon.Run.Scope);
        AddScalar(cmd, NpgsqlDbType.Bigint, abandon.Generation.Value);
        AddScalar(cmd, NpgsqlDbType.Integer, abandon.Revision.Value);
        AddScalar(cmd, NpgsqlDbType.Text, abandon.Actor);
        AddScalar(cmd, NpgsqlDbType.Text, abandon.Reason);
        AddScalar(cmd, NpgsqlDbType.Smallint, abandon.Parent.Kind);
        AddScalar(cmd, NpgsqlDbType.Uuid, abandon.Parent.Id);
        AddScalar(cmd, NpgsqlDbType.Integer, abandon.Parent.Index);
        AddRecoveryEpoch(cmd, null);
        return await this.CallReviewResolutionAsync(cmd, parentColumn: true, cancellationToken);
    }

    /// <summary>Reads a run of a host and its newest checkpoint in one exchange, by the primary key of the run.</summary>
    /// <param name="source">The database.</param>
    /// <param name="serviceSchema">The service schema of the runs of the host: empty for the server.</param>
    /// <param name="run">The run.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The run, or null.</returns>
    internal static async ValueTask<ReviewResolution.ReviewRun?> ReadReviewRunAsync(
        NpgsqlDataSource source, string serviceSchema, RunKey run, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand(ReadReviewRunSql);
        PgParamBuilder.For(command.Parameters)
            .Text(run.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Text(serviceSchema);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new ReviewResolution.ReviewRun(
            row.Guid(0),
            row.Int64(1),
            row.Int32(2),
            row.String(3),
            row.String(4),
            row.String(5),
            row.String(6),
            row.String(7),
            row.Boolean(8));
    }

    /// <summary>
    /// Reads the operator event of a command that the same operator already applied to a run at a generation, with the
    /// run id, in one exchange. A repeated command answers with it (U-17).
    /// </summary>
    /// <param name="source">The database.</param>
    /// <param name="run">The run.</param>
    /// <param name="action">The action: <c>migrate</c> or <c>abandon</c>.</param>
    /// <param name="priorGeneration">The generation at which the command applied.</param>
    /// <param name="actor">The operator.</param>
    /// <param name="expectedTargetDigest">For a migration replay, the target digest that the retry requests; null for an abandon.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The first result, or null when no matching command applied.</returns>
    internal static async ValueTask<DurableReviewResolved?> ReadOperatorReplayAsync(
        NpgsqlDataSource source,
        RunKey run,
        string action,
        long priorGeneration,
        string actor,
        string? expectedTargetDigest,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand(ReadOperatorReplaySql);
        PgParamBuilder.For(command.Parameters)
            .Text(run.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Text(action)
            .BigInt(priorGeneration)
            .Text(actor)
            .Text(expectedTargetDigest);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new DurableReviewResolved(
            row.Guid(0),
            row.Int64(1),
            row.StringOrNull(2),
            row.StringOrNull(3),
            Replayed: true,
            ParentReleased: row.Boolean(4));
    }

    private const string ReadReviewRunSql =
        """
        SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.deployment_id, wr.graph_digest,
               COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
               EXISTS (SELECT 1 FROM bifrost_server.workflow_rollback AS rb WHERE rb.run_id = wr.run_id)
        FROM bifrost_server.workflow_run AS wr
        LEFT JOIN LATERAL (
            SELECT wc.state_envelope, wc.loop_iterations
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = wr.run_id
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON TRUE
        WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4 AND wr.service_schema = $5
        """;

    private const string ReadOperatorReplaySql =
        """
        SELECT wr.run_id, e.new_generation, e.detail->>'toDigest', e.target_node,
               COALESCE((e.detail->>'parentReleased')::boolean, false)
        FROM bifrost_server.workflow_operator_event AS e
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = e.tenant AND wr.workflow_name = e.workflow_name AND wr.workflow_version = e.workflow_version AND wr.scope = e.scope
        WHERE e.tenant = $1 AND e.workflow_name = $2 AND e.workflow_version = $3 AND e.scope = $4
          AND e.action = $5 AND e.prior_generation = $6 AND e.actor = $7
          AND ($8::text IS NULL OR e.detail->>'toDigest' = $8)
        ORDER BY e.recorded_at DESC
        LIMIT 1
        """;

    private async ValueTask<ReviewResolutionResult> CallReviewResolutionAsync(NpgsqlCommand cmd, bool parentColumn, CancellationToken cancellationToken)
    {
        try
        {
            return await this.CallAsync<ReviewResolutionResult>(
                cmd,
                callerTransaction: null,
                parentColumn ? this.ReadReviewResolutionWithParentAsync : this.ReadReviewResolutionWithoutParentAsync,
                cancellationToken);
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            return new StoredReviewResolutionResult(
                WaitInputCode.Invalid, null, new WaitInvalid($"The database refused the operator command with SQLSTATE {exception.SqlState}."));
        }
    }

    private ValueTask<ReviewResolutionResult> ReadReviewResolutionWithParentAsync(NpgsqlDataReader reader, CancellationToken cancellationToken) =>
        this.ReadReviewResolutionRowAsync(reader, parentColumn: true, cancellationToken);

    private ValueTask<ReviewResolutionResult> ReadReviewResolutionWithoutParentAsync(NpgsqlDataReader reader, CancellationToken cancellationToken) =>
        this.ReadReviewResolutionRowAsync(reader, parentColumn: false, cancellationToken);

    private async ValueTask<ReviewResolutionResult> ReadReviewResolutionRowAsync(
        NpgsqlDataReader reader,
        bool parentColumn,
        CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new StoredReviewResolutionResult(WaitInputCode.Invalid, null, new WaitInvalid("The operator function returned no row."));
        }

        var row = PgRowReader.Over(reader);
        var code = ReadCode(row.Int16(0));
        if (row.DateTimeOffsetOrNull(3) is { } observedNow)
        {
            this.ObserveDatabaseTime(observedNow);
        }

        if (code != WaitInputCode.Applied)
        {
            return new StoredReviewResolutionResult(
                code, null, code == WaitInputCode.Invalid ? new WaitInvalid("The database refused the operator command.") : null);
        }

        var resolved = new ResolvedRun(
            RunGeneration.From(row.Int64(1)),
            RunRevision.From(row.Int32(2)),
            row.DateTimeOffset(3),
            parentColumn && row.Boolean(4));
        return new StoredReviewResolutionResult(code, resolved, null);
    }

    /// <summary>
    /// The migration of one run in review: the expected claim, the target program and step, and the state that the run
    /// migration of the target program made from the state of the run.
    /// </summary>
    internal sealed record RunMigration
    {
        /// <summary>Gets the run.</summary>
        internal required RunKey Run { get; init; }

        /// <summary>Gets the generation that the operator expects.</summary>
        internal required RunGeneration Generation { get; init; }

        /// <summary>Gets the revision whose state the host migrated.</summary>
        internal required RunRevision Revision { get; init; }

        /// <summary>Gets the digest of the target program.</summary>
        internal required string TargetDigest { get; init; }

        /// <summary>Gets the deployment id that the run pins after the move.</summary>
        internal required string TargetDeployment { get; init; }

        /// <summary>Gets the format of the target: 4 for a published program, which the function must find and not retired; 0 for a program of the host.</summary>
        internal required short TargetFormat { get; init; }

        /// <summary>Gets the step of the target program where the run continues.</summary>
        internal required string Node { get; init; }

        /// <summary>Gets the state of the new checkpoint.</summary>
        internal required string StateJson { get; init; }

        /// <summary>Gets the loop counters of the new checkpoint.</summary>
        internal string LoopsJson { get; init; } = "{}";

        /// <summary>Gets the staged dispatch of the target step, or null for a host that plans the dispatch at claim.</summary>
        internal string? StagedJson { get; init; }

        /// <summary>Gets the digest of the run migration that made the state.</summary>
        internal required string MigrationDigest { get; init; }

        /// <summary>Gets the operator.</summary>
        internal required string Actor { get; init; }

        /// <summary>Gets the reason of the operator, or null.</summary>
        internal string? Reason { get; init; }

        /// <summary>Gets the pool that claims the continuation.</summary>
        internal required string Pool { get; init; }

        /// <summary>Gets the invocation of the continuation.</summary>
        internal required InvocationId Invocation { get; init; }

        /// <summary>Returns the reason for which PostgreSQL cannot store the command, or null.</summary>
        internal string? FindFault()
        {
            if (string.IsNullOrEmpty(this.Actor) || string.IsNullOrEmpty(this.Node) || string.IsNullOrEmpty(this.Pool) || string.IsNullOrEmpty(this.TargetDigest))
            {
                return "A migration needs an actor, a target program, a target step and a pool.";
            }

            if (HasNul(this.TargetDigest) || HasNul(this.TargetDeployment) || HasNul(this.Node) || HasNul(this.StateJson) || HasNul(this.LoopsJson)
                || HasNul(this.StagedJson) || HasNul(this.MigrationDigest) || HasNul(this.Actor) || HasNul(this.Reason) || HasNul(this.Pool))
            {
                return "The migration has text with the NUL character.";
            }

            return null;
        }
    }

    /// <summary>The abandon of one run in review: the expected claim, the operator, and the parent that the abandon releases.</summary>
    /// <param name="Run">The run.</param>
    /// <param name="Generation">The generation that the operator expects.</param>
    /// <param name="Revision">The revision that the host read.</param>
    /// <param name="Actor">The operator.</param>
    /// <param name="Reason">The reason of the operator.</param>
    /// <param name="Parent">The parent of the run that the abandon releases.</param>
    internal sealed record RunAbandon(RunKey Run, RunGeneration Generation, RunRevision Revision, string Actor, string? Reason, ParentRelease Parent);

    /// <summary>
    /// The parent that an abandon releases: the open child link of the run, which the function finds, or the arm of a
    /// join barrier. Construction goes through the factories only.
    /// </summary>
    internal sealed record ParentRelease
    {
        private ParentRelease(short kind, Guid? id, int? index)
        {
            this.Kind = kind;
            this.Id = id;
            this.Index = index;
        }

        /// <summary>Gets the settle kind of the store: 0 finds the open child link, 2 names a link, 3 names an arm.</summary>
        internal short Kind { get; }

        /// <summary>Gets the call id of the link or the id of the barrier, or null.</summary>
        internal Guid? Id { get; }

        /// <summary>Gets the index of the arm, or null.</summary>
        internal int? Index { get; }

        /// <summary>Gets the release that finds the open child link of the run, if it has one.</summary>
        internal static ParentRelease FindChildLink { get; } = new(0, null, null);

        /// <summary>The child link <paramref name="call"/>.</summary>
        internal static ParentRelease ChildLink(ChildCallId call) => new(2, call.Value, null);

        /// <summary>The arm <paramref name="index"/> of the join barrier <paramref name="barrier"/>.</summary>
        internal static ParentRelease Arm(VisitId barrier, int index)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(index);
            return new(3, RequireVisit(barrier).Value, index);
        }
    }

    /// <summary>A resolved run: its new generation and revision, the clock sample of the function, and whether a parent was released.</summary>
    internal sealed record ResolvedRun(RunGeneration Generation, RunRevision Revision, DateTimeOffset Now, bool ParentReleased);

    /// <summary>The result of <see cref="MigrateRunAsync"/> and <see cref="AbandonRunAsync"/>. The set of cases is closed.</summary>
    [ClosedOutcome]
    internal abstract class ReviewResolutionResult
    {
        private protected ReviewResolutionResult()
        {
        }

        /// <summary>Gets the result code, for logs and tests. Decide with <see cref="Match{T}"/>.</summary>
        internal abstract WaitInputCode Code { get; }

        /// <summary>Calls the function of the case of this result. Each case has one function, and none is optional.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <param name="applied">The run moved or ended.</param>
        /// <param name="stale">The revision moved.</param>
        /// <param name="busy">A lease of the run is still live.</param>
        /// <param name="conflict">The run is not in review, the target program is retired, or an effect permit is open.</param>
        /// <param name="notFound">The run or the target program does not exist.</param>
        /// <param name="superseded">The generation moved.</param>
        /// <param name="terminal">The run is in a final state.</param>
        /// <param name="invalid">The command cannot be stored.</param>
        /// <returns>The answer of the function of the case.</returns>
        internal abstract T Match<T>(
            Func<ResolvedRun, T> applied,
            Func<T> stale,
            Func<T> busy,
            Func<T> conflict,
            Func<T> notFound,
            Func<T> superseded,
            Func<T> terminal,
            Func<WaitInvalid, T> invalid);
    }

    /// <summary>The one implementation of <see cref="ReviewResolutionResult"/>. It is private, so only the kernel makes a result.</summary>
    private sealed class StoredReviewResolutionResult(WaitInputCode code, ResolvedRun? resolved, WaitInvalid? refusal) : ReviewResolutionResult
    {
        internal override WaitInputCode Code => code;

        internal override T Match<T>(
            Func<ResolvedRun, T> applied,
            Func<T> stale,
            Func<T> busy,
            Func<T> conflict,
            Func<T> notFound,
            Func<T> superseded,
            Func<T> terminal,
            Func<WaitInvalid, T> invalid) => code switch
            {
                WaitInputCode.Applied => applied(resolved ?? throw new InvalidOperationException("An applied resolution has no data.")),
                WaitInputCode.Stale => stale(),
                WaitInputCode.Busy => busy(),
                WaitInputCode.Conflict => conflict(),
                WaitInputCode.NotFound => notFound(),
                WaitInputCode.Superseded => superseded(),
                WaitInputCode.Terminal => terminal(),
                WaitInputCode.Invalid => invalid(refusal ?? new WaitInvalid("The operator command is not valid.")),
                WaitInputCode.Duplicate or WaitInputCode.DecidedNotAdvanced or WaitInputCode.Buffered or WaitInputCode.WaitingForDecision
                    or WaitInputCode.Forbidden or WaitInputCode.Expired or WaitInputCode.NotDue =>
                    throw new InvalidOperationException($"The operator functions do not return the result {code}."),
                _ => throw new InvalidOperationException($"The operator functions do not return the result {code}."),
            };
    }
}
