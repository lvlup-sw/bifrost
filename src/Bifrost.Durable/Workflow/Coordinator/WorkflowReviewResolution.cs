// =============================================================================
// <copyright file="WorkflowReviewResolution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Collections;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>A request to move a run in review to another program (DR-5). The target program declares the run migration.</summary>
/// <param name="Actor">The operator.</param>
/// <param name="Grants">The grants of the operator. The request needs <see cref="DurableCoordinator.ReviewResolutionGrant"/>.</param>
/// <param name="TargetDigest">The digest of the program that the run moves to.</param>
/// <param name="Reason">The reason that is recorded with the move, or null.</param>
public sealed record DurableRunMigrationRequest(string Actor, IReadOnlySet<string> Grants, string TargetDigest, string? Reason = null);

/// <summary>A request to abandon a run in review (DR-5): the run becomes <c>Cancelled</c> under the generation fence.</summary>
/// <param name="Actor">The operator.</param>
/// <param name="Grants">The grants of the operator. The request needs <see cref="DurableCoordinator.ReviewResolutionGrant"/>.</param>
/// <param name="Reason">The reason that is recorded with the actor.</param>
public sealed record DurableRunAbandonRequest(string Actor, IReadOnlySet<string> Grants, string Reason);

/// <summary>Why a migration or an abandon changed nothing.</summary>
public enum DurableReviewRefusalKind
{
    /// <summary>The run or the target program does not exist.</summary>
    NotFound,

    /// <summary>The run is not in review.</summary>
    NotInReview,

    /// <summary>The run moved after the host read it.</summary>
    Stale,

    /// <summary>The generation of the run is not the expected one.</summary>
    Superseded,

    /// <summary>A lease of the run is still live.</summary>
    Busy,

    /// <summary>The target program is retired, the run left review, or an effect permit of the generation is open.</summary>
    Conflict,

    /// <summary>The target program declares no run migration from the program and the workflow of the run.</summary>
    NoMigration,

    /// <summary>The run migration failed, or its state does not fit, or it does not continue at a job step.</summary>
    MigrationFailed,

    /// <summary>The operator does not have the grant.</summary>
    Forbidden,

    /// <summary>The command cannot be stored.</summary>
    Invalid,
}

/// <summary>A refused migration or abandon. Nothing changed.</summary>
/// <param name="Kind">The kind of the refusal.</param>
/// <param name="Reason">The reason, for the operator.</param>
public sealed record DurableReviewRefusal(DurableReviewRefusalKind Kind, string Reason);

/// <summary>A run that left review.</summary>
/// <param name="RunId">The run.</param>
/// <param name="Generation">The generation of the run after the command.</param>
/// <param name="TargetDigest">The program that the run is pinned to after a migration, or null for an abandon.</param>
/// <param name="TargetStep">The step where a migrated run continues, or null for an abandon.</param>
/// <param name="Replayed">True when the same operator already made the same command at this generation: the first result.</param>
/// <param name="ParentReleased">True when an abandon released the parent of a child or of a fork arm.</param>
public sealed record DurableReviewResolved(Guid RunId, long Generation, string? TargetDigest, string? TargetStep, bool Replayed, bool ParentReleased);

/// <summary>The result of a migration or an abandon. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
public abstract class DurableReviewResolution
{
    private DurableReviewResolution()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <param name="resolved">The run left review.</param>
    /// <param name="refused">Nothing changed.</param>
    /// <returns>The answer of the function of the case.</returns>
    public abstract T Match<T>(Func<DurableReviewResolved, T> resolved, Func<DurableReviewRefusal, T> refused);

    /// <summary>The run left review.</summary>
    public sealed class Resolved : DurableReviewResolution
    {
        internal Resolved(DurableReviewResolved value) => this.Value = value;

        /// <summary>Gets the resolved run.</summary>
        public DurableReviewResolved Value { get; }

        /// <inheritdoc/>
        public override T Match<T>(Func<DurableReviewResolved, T> resolved, Func<DurableReviewRefusal, T> refused)
        {
            ArgumentNullException.ThrowIfNull(resolved);
            return resolved(this.Value);
        }
    }

    /// <summary>Nothing changed.</summary>
    public sealed class Refused : DurableReviewResolution
    {
        internal Refused(DurableReviewRefusal value) => this.Value = value;

        /// <summary>Gets the refusal.</summary>
        public DurableReviewRefusal Value { get; }

        /// <inheritdoc/>
        public override T Match<T>(Func<DurableReviewResolved, T> resolved, Func<DurableReviewRefusal, T> refused)
        {
            ArgumentNullException.ThrowIfNull(refused);
            return refused(this.Value);
        }
    }
}

/// <summary>The operator verbs of a run in review on the embedded host (DR-5, task 5.11).</summary>
public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to migrate or abandon a run in review.</summary>
    public const string ReviewResolutionGrant = "workflow.resolve-review";

    /// <summary>
    /// Moves a run in review to the program <see cref="DurableRunMigrationRequest.TargetDigest"/>, which the host holds,
    /// with a new generation. The host evaluates the run migration that the target program declares for the program and
    /// the workflow of the run. A failure of the migration leaves the run unchanged.
    /// </summary>
    /// <param name="run">The run, with the generation that the operator expects.</param>
    /// <param name="request">The request.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result.</returns>
    public Task<DurableReviewResolution> MigrateReviewedRunAsync(
        WorkflowRunIdentity run, DurableRunMigrationRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.TargetDigest);
        return !request.Grants.Contains(ReviewResolutionGrant)
            ? Task.FromResult(ReviewResolution.Refuse(DurableReviewRefusalKind.Forbidden, "The actor lacks the grant to resolve a review."))
            : EmbeddedWorkflowKernelStore.MigrateReviewedKernelRunAsync(transactions, activations, routes, run, request, cancellationToken);
    }

    /// <summary>
    /// Abandons a run in review: it becomes <c>Cancelled</c> under the generation fence, with the actor and the reason.
    /// The parent of a child or of a fork arm is released in the same commit. The call is refused while an effect
    /// permit of the generation is open.
    /// </summary>
    /// <param name="run">The run, with the generation that the operator expects.</param>
    /// <param name="request">The request.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result.</returns>
    public Task<DurableReviewResolution> AbandonReviewedRunAsync(
        WorkflowRunIdentity run, DurableRunAbandonRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Reason);
        return !request.Grants.Contains(ReviewResolutionGrant)
            ? Task.FromResult(ReviewResolution.Refuse(DurableReviewRefusalKind.Forbidden, "The actor lacks the grant to resolve a review."))
            : EmbeddedWorkflowKernelStore.AbandonReviewedKernelRunAsync(transactions, activations, run, request, cancellationToken);
    }
}

/// <summary>
/// The embedded side of the two ways out of review. The host reads the run, plans the target step with no transaction
/// open, and commits through the one kernel function.
/// </summary>
internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>Migrates a kernel run of the embedded host. See <see cref="DurableCoordinator.MigrateReviewedRunAsync"/>.</summary>
    internal static async Task<DurableReviewResolution> MigrateReviewedKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes routes,
        WorkflowRunIdentity run,
        DurableRunMigrationRequest request,
        CancellationToken cancellationToken)
    {
        string schema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var key = KeyOf(run);
        var held = await ReviewResolution.ReadAsync(transactions.DataSource, schema, key, cancellationToken);
        if (ReviewResolution.PrecheckMigration(held, run.Generation) is { } early)
        {
            return await ReviewResolution.ReplayOrAsync(
                transactions.DataSource, key, ReviewResolution.MigrateAction, run.Generation, request.Actor, request.TargetDigest, early, cancellationToken);
        }

        var target = activations.Activations.FirstOrDefault(request, static (request, activation) => string.Equals(activation.Manifest.GraphDigest, request.TargetDigest, StringComparison.Ordinal));
        if (target is null)
        {
            return ReviewResolution.Refuse(DurableReviewRefusalKind.NotFound, $"The host holds no program '{request.TargetDigest}'.");
        }

        var row = held!;
        var targetRun = new WorkflowRunIdentity(run.Tenant, run.Scope, checked(row.Generation + 1), run.Workflow, target.Manifest.GraphDigest)
        {
            ActivationId = target.Manifest.Identity,
        };
        DateTimeOffset raw = transactions.Clock.GetUtcNow();
        DateTimeOffset now = new(raw.UtcTicks - (raw.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        var plan = ReviewResolution.PlanMigration(
            activations, target, targetRun, routes, row.GraphDigest, run.Workflow, ParseState(row.StateJson), ParseLoops(row.LoopsJson), now);
        if (plan.Refusal is { } refusal)
        {
            return new DurableReviewResolution.Refused(refusal);
        }

        var planned = plan.Transition!;
        await EnsureKernelActivationRecordedAsync(transactions.DataSource, schema, target.Manifest, cancellationToken);
        string pool = planned.TargetPool ?? ResolveDefaultKernelPool(transactions, activations, targetRun);
        var result = await ControlKernelFor(transactions.DataSource, schema, pool).MigrateRunAsync(
            new WorkflowKernel.RunMigration
            {
                Run = key,
                Generation = WorkflowKernel.RunGeneration.From(row.Generation),
                Revision = WorkflowKernel.RunRevision.From(row.Revision),
                TargetDigest = target.Manifest.GraphDigest,
                TargetDeployment = target.Manifest.Identity,
                TargetFormat = 0,
                Node = plan.Node!,
                StateJson = planned.StateJson,
                LoopsJson = planned.LoopsJson,
                MigrationDigest = plan.MigrationDigest!,
                Actor = request.Actor,
                Reason = request.Reason,
                Pool = pool,
                Invocation = WorkflowKernel.InvocationId.From(planned.NextIntent!.InvocationId),
            },
            cancellationToken);
        return await ReviewResolution.FinishAsync(
            transactions.DataSource,
            key,
            ReviewResolution.MigrateAction,
            row,
            request.Actor,
            target.Manifest.GraphDigest,
            result,
            (transactions, row.RunId, planned.NextIntent, pool, target.Manifest.GraphDigest, plan.Node),
            static (state, resolved) =>
            {
                var (transactions, runId, nextIntent, pool, graphDigest, node) = state;
                NotifyKernelAfterTransitionCommit(transactions, new KernelAppliedTransitionOutcome(true, nextIntent, pool, null, QueuedDispatch: true));
                return new DurableReviewResolved(runId, resolved.Generation.Value, graphDigest, node, false, false);
            },
            cancellationToken);
    }

    /// <summary>Abandons a kernel run of the embedded host. See <see cref="DurableCoordinator.AbandonReviewedRunAsync"/>.</summary>
    internal static async Task<DurableReviewResolution> AbandonReviewedKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity run,
        DurableRunAbandonRequest request,
        CancellationToken cancellationToken)
    {
        string schema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var key = KeyOf(run);
        var held = await ReviewResolution.ReadAsync(transactions.DataSource, schema, key, cancellationToken);
        if (ReviewResolution.Precheck(held, run.Generation) is { } early)
        {
            return await ReviewResolution.ReplayOrAsync(
                transactions.DataSource, key, ReviewResolution.AbandonAction, run.Generation, request.Actor, expectedTargetDigest: null, early, cancellationToken);
        }

        var row = held!;
        var parent = TryParseForkArmScope(run.Scope, out _, out Guid barrier, out int arm)
            ? WorkflowKernel.ParentRelease.Arm(WorkflowKernel.VisitId.From(barrier), arm)
            : TryExtractChildCallId(run.Scope) is { } call
                ? WorkflowKernel.ParentRelease.ChildLink(WorkflowKernel.ChildCallId.From(call))
                : WorkflowKernel.ParentRelease.FindChildLink;
        string pool = ResolveDefaultKernelPool(transactions, activations, run with { ActivationId = row.DeploymentId, GraphDigest = row.GraphDigest });
        var result = await ControlKernelFor(transactions.DataSource, schema, pool).AbandonRunAsync(
            new WorkflowKernel.RunAbandon(
                key, WorkflowKernel.RunGeneration.From(row.Generation), WorkflowKernel.RunRevision.From(row.Revision), request.Actor, request.Reason, parent),
            cancellationToken);
        return await ReviewResolution.FinishAsync(
            transactions.DataSource,
            key,
            ReviewResolution.AbandonAction,
            row,
            request.Actor,
            expectedTargetDigest: null,
            result,
            (transactions, row.RunId, pool),
            static (state, resolved) =>
            {
                var (transactions, runId, pool) = state;
                if (resolved.ParentReleased)
                {
                    NotifyKernelAfterTransitionCommit(
                        transactions,
                        new KernelAppliedTransitionOutcome(true, null, null, null, false, [new KernelPoolNotification(pool, QueuedDispatch: false, ScheduledWakeAtUtc: resolved.Now)]));
                }

                return new DurableReviewResolved(runId, resolved.Generation.Value, null, null, false, resolved.ParentReleased);
            },
            cancellationToken);
    }
}

/// <summary>
/// The parts of the two ways out of review that both hosts share (DR-5, task 5.11): the read of the run, the plan of a
/// migration with the run migration of the target program, the answer of a repeated command, and the closed answer of
/// the kernel function.
/// </summary>
internal static class ReviewResolution
{
    /// <summary>The action of the operator event of a migration.</summary>
    internal const string MigrateAction = "migrate";

    /// <summary>The action of the operator event of an abandon.</summary>
    internal const string AbandonAction = "abandon";

    /// <summary>Gives a refused result.</summary>
    /// <param name="kind">The kind of the refusal.</param>
    /// <param name="reason">The reason.</param>
    /// <returns>The result.</returns>
    internal static DurableReviewResolution Refuse(DurableReviewRefusalKind kind, string reason) =>
        new DurableReviewResolution.Refused(new DurableReviewRefusal(kind, reason));

    /// <summary>Reads a run and its newest checkpoint in one exchange.</summary>
    /// <param name="source">The database.</param>
    /// <param name="serviceSchema">The service schema of the runs of the host: empty for the server.</param>
    /// <param name="run">The run.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The run, or null.</returns>
    internal static ValueTask<ReviewRun?> ReadAsync(NpgsqlDataSource source, string serviceSchema, WorkflowKernel.RunKey run, CancellationToken cancellationToken) =>
        WorkflowKernel.ReadReviewRunAsync(source, serviceSchema, run, cancellationToken);

    /// <summary>
    /// Checks the run that the host read against the claim of the operator: the expected generation and the review. A
    /// refusal of this check can still be the repeat of a command that already applied.
    /// </summary>
    /// <param name="run">The run, or null.</param>
    /// <param name="expectedGeneration">The generation that the operator expects.</param>
    /// <returns>The refusal, or null when the host can plan.</returns>
    internal static DurableReviewRefusal? Precheck(ReviewRun? run, long expectedGeneration) =>
        run is null
            ? new(DurableReviewRefusalKind.NotFound, "The run does not exist.")
            : run.Generation != expectedGeneration
                ? new(DurableReviewRefusalKind.Superseded, $"The run has generation {run.Generation}, not {expectedGeneration}.")
                : !string.Equals(run.Status, "ReviewRequired", StringComparison.Ordinal)
                    ? new(DurableReviewRefusalKind.NotInReview, $"The run is '{run.Status}', not in review.")
                    : null;

    /// <summary>
    /// Checks the run that the host read against a migration: the claim of <see cref="Precheck"/>, and no rollback. A
    /// rollback undid steps of the run, so a program that goes forward would continue from effects that are gone, and a
    /// later failure would undo them again. Only a commit that moves the revision adds a rollback, and the migration
    /// checks the revision of this read, so the check needs no lock.
    /// </summary>
    /// <param name="run">The run, or null.</param>
    /// <param name="expectedGeneration">The generation that the operator expects.</param>
    /// <returns>The refusal, or null when the host can plan.</returns>
    internal static DurableReviewRefusal? PrecheckMigration(ReviewRun? run, long expectedGeneration) =>
        Precheck(run, expectedGeneration) ??
        (run is { HasRollback: true }
            ? new(DurableReviewRefusalKind.Conflict, "The run rolls back its completed steps, and a new generation cannot continue from them. Abandon the run, or start a new one.")
            : null);

    /// <summary>
    /// Answers a command that cannot apply: the first result when the same operator already made the same command at the
    /// expected generation (U-17), otherwise the refusal.
    /// </summary>
    /// <param name="source">The database.</param>
    /// <param name="run">The run.</param>
    /// <param name="action">The action of the operator event.</param>
    /// <param name="expectedGeneration">The generation that the operator expects.</param>
    /// <param name="actor">The operator.</param>
    /// <param name="expectedTargetDigest">For a migration, the target digest that the retry requests; null for an abandon.</param>
    /// <param name="refusal">The refusal when no matching command applied.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The result.</returns>
    internal static async Task<DurableReviewResolution> ReplayOrAsync(
        NpgsqlDataSource source,
        WorkflowKernel.RunKey run,
        string action,
        long expectedGeneration,
        string actor,
        string? expectedTargetDigest,
        DurableReviewRefusal refusal,
        CancellationToken cancellationToken)
    {
        if (refusal.Kind is DurableReviewRefusalKind.NotFound)
        {
            return new DurableReviewResolution.Refused(refusal);
        }

        return await WorkflowKernel.ReadOperatorReplayAsync(source, run, action, expectedGeneration, actor, expectedTargetDigest, cancellationToken) is { } replayed
            ? new DurableReviewResolution.Resolved(replayed)
            : new DurableReviewResolution.Refused(refusal);
    }

    /// <summary>Gives the closed answer of a kernel call. An applied call runs <paramref name="applied"/>.</summary>
    /// <param name="source">The database.</param>
    /// <param name="key">The run.</param>
    /// <param name="action">The action of the operator event.</param>
    /// <param name="run">The run that the host read.</param>
    /// <param name="actor">The operator.</param>
    /// <param name="expectedTargetDigest">For a migration, the target digest that the command requested; null for an abandon.</param>
    /// <param name="result">The result of the kernel call.</param>
    /// <typeparam name="TState">Host state needed on successful resolution.</typeparam>
    /// <param name="state">Host state passed to the success callback.</param>
    /// <param name="applied">Makes the answer of an applied call and wakes the host.</param>
    /// <param name="cancellationToken">A token that cancels a read.</param>
    /// <returns>The result.</returns>
    internal static Task<DurableReviewResolution> FinishAsync<TState>(
        NpgsqlDataSource source,
        WorkflowKernel.RunKey key,
        string action,
        ReviewRun run,
        string actor,
        string? expectedTargetDigest,
        WorkflowKernel.ReviewResolutionResult result,
        TState state,
        Func<TState, WorkflowKernel.ResolvedRun, DurableReviewResolved> applied,
        CancellationToken cancellationToken)
    {
        var answer = result.Match<(WorkflowKernel.ResolvedRun? Run, DurableReviewRefusal? Refusal)>(
            applied: static resolved => (resolved, null),
            stale: static () => (null, new(DurableReviewRefusalKind.Stale, "The run moved after the host read it.")),
            busy: static () => (null, new(DurableReviewRefusalKind.Busy, "A lease of the run is still live.")),
            conflict: static () => (null, new(DurableReviewRefusalKind.Conflict,
                "The run is not in review, the target program is retired, or an effect permit is open.")),
            notFound: static () => (null, new(DurableReviewRefusalKind.NotFound, "The run or the target program does not exist.")),
            superseded: static () => (null, new(DurableReviewRefusalKind.Superseded, "The generation of the run moved.")),
            terminal: static () => (null, new(DurableReviewRefusalKind.NotInReview, "The run is in a final state.")),
            invalid: static invalid => (null, new(DurableReviewRefusalKind.Invalid, invalid.Reason)));
        if (answer.Run is { } resolved)
        {
            return Task.FromResult<DurableReviewResolution>(new DurableReviewResolution.Resolved(applied(state, resolved)));
        }

        var refusal = answer.Refusal ?? throw new InvalidOperationException("The kernel returned no review decision.");
        return refusal.Kind is DurableReviewRefusalKind.Superseded or DurableReviewRefusalKind.NotInReview
            ? ReplayOrAsync(source, key, action, run.Generation, actor, expectedTargetDigest, refusal, cancellationToken)
            : Task.FromResult<DurableReviewResolution>(new DurableReviewResolution.Refused(refusal));
    }

    /// <summary>
    /// Plans the migration of a run in review (DR-5): the run migration that the target workflow declares for the program
    /// and the workflow of the run makes the new state, the state must fit the state schema of the target, and the run
    /// continues at the target step, after its pure steps, with a dispatch. The plan runs with no transaction open. A
    /// failure gives a refusal, and the caller commits nothing.
    /// </summary>
    /// <param name="catalog">A catalog that holds <paramref name="target"/>.</param>
    /// <param name="target">The activation of the target program.</param>
    /// <param name="targetRun">The run as the target program sees it, with its next generation.</param>
    /// <param name="routes">The dispatch routes of the host, or null.</param>
    /// <param name="sourceDigest">The digest of the program of the run.</param>
    /// <param name="sourceWorkflow">The workflow of the run.</param>
    /// <param name="state">The state of the run.</param>
    /// <param name="loops">The loop counters of the run.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <returns>The plan.</returns>
    internal static MigrationPlan PlanMigration(
        WorkflowActivationCatalog catalog,
        WorkflowActivation target,
        WorkflowRunIdentity targetRun,
        DurableDispatchRoutes? routes,
        string sourceDigest,
        VersionedKey sourceWorkflow,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(targetRun);
        var definition = target.PortableService?.Graph.Workflows.FirstOrDefault(targetRun, static (targetRun, workflow) => workflow.Key == targetRun.Workflow);
        var migration = definition is null || definition.Migrations.IsDefault
            ? null
            : definition.Migrations.FirstOrDefault((sourceDigest, sourceWorkflow), static (stateArg, entry) => string.Equals(entry.SourceGraphDigest, stateArg.sourceDigest, StringComparison.Ordinal) && entry.SourceWorkflow == stateArg.sourceWorkflow);
        if (migration is null || target.FindWorkflow(targetRun.Workflow) is not { } table)
        {
            return MigrationPlan.Refused(
                DurableReviewRefusalKind.NoMigration,
                $"The program '{target.Manifest.GraphDigest}' declares no run migration of '{sourceWorkflow.Name}@{sourceWorkflow.Version}' from '{sourceDigest}'.");
        }

        if (WorkflowProgramResolver.For(catalog).FunctionsOf(target) is not { } functions)
        {
            return MigrationPlan.Refused(DurableReviewRefusalKind.NoMigration, "The target program has no compiled functions.");
        }

        JsonElement migrated;
        try
        {
            migrated = functions.Migrate(migration, state).Clone();
        }
        catch (InvalidOperationException failure)
        {
            return MigrationPlan.Refused(DurableReviewRefusalKind.MigrationFailed, "The run migration failed: " + failure.Message);
        }

        if (functions.CheckIngested(table.StateSchema, System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(migrated)) is { } fault)
        {
            return MigrationPlan.Refused(DurableReviewRefusalKind.MigrationFailed, $"The migrated state does not fit the schema '{table.StateSchema}': {fault}.");
        }

        if (DurableCoordinator.CreateKernelExecutionStatic(catalog, targetRun, null, now) is not { } execution)
        {
            return MigrationPlan.Refused(DurableReviewRefusalKind.NotFound, "The host does not hold the target program.");
        }

        try
        {
            using var budget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
            var cursor = DurableCoordinator.ResolveKernelCursorStatic(execution, migration.Target, migrated, loops);
            if (cursor.Node is not { } node || !table.Nodes.TryGetValue(node, out var resting) || resting.Kind != NodeKind.Dispatch)
            {
                return MigrationPlan.Refused(
                    DurableReviewRefusalKind.MigrationFailed,
                    $"The run migration continues at '{migration.Target}', which rests at '{cursor.Node ?? cursor.End ?? "the end"}'. A migrated run continues at a job step.");
            }

            var planned = DurableCoordinator.PlanResolvedKernelCursorStatic(execution, routes, 0, targetRun, node, cursor.State, cursor.Iterations, now);
            return planned is { NextIntent: not null }
                ? new MigrationPlan(planned, node, Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(migration.State))), null)
                : MigrationPlan.Refused(DurableReviewRefusalKind.MigrationFailed, $"The target step '{node}' gives no dispatch.");
        }
        catch (InvalidOperationException failure)
        {
            return MigrationPlan.Refused(DurableReviewRefusalKind.MigrationFailed, "The plan of the target step failed: " + failure.Message);
        }
    }

    /// <summary>A run that the host read: its claim, its pinned program and its newest state.</summary>
    internal sealed record ReviewRun(
        Guid RunId, long Generation, int Revision, string Status, string DeploymentId, string GraphDigest, string StateJson, string LoopsJson, bool HasRollback);

    /// <summary>The plan of a migration: the transition at the target step, or the refusal.</summary>
    internal sealed record MigrationPlan(DurableCoordinator.EmbeddedKernelTransition? Transition, string? Node, string? MigrationDigest, DurableReviewRefusal? Refusal)
    {
        /// <summary>A refused plan.</summary>
        internal static MigrationPlan Refused(DurableReviewRefusalKind kind, string reason) => new(null, null, null, new DurableReviewRefusal(kind, reason));
    }
}
