// =============================================================================
// <copyright file="WorkflowPendingDeadlineSweeper.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Sweeps overdue <c>bifrost_allocation.workflow_pending</c> rows via <c>workflow_pending_deadline</c> into
/// <see cref="DurableDispatcher.AdmitAsync"/> so batch pools require no per-visit scheduled admission outbox messages.
/// </summary>
internal sealed partial class WorkflowPendingDeadlineSweeper(
    IServiceProvider rootServices,
    IServiceScopeFactory scopes,
    IEnumerable<HostActivationCheck> registrations,
    IEnumerable<DurableSchemaPreflight.RequiredStore> stores,
    TimeProvider clock,
    ILogger<WorkflowPendingDeadlineSweeper> logger) : BackgroundService
{
    private const string SelectCutoffSql = """
        SELECT clock_timestamp()
        """;

    private const string SelectFirstOverduePendingPageSql = """
        SELECT p.dispatch_deadline, p.position, p.tenant, p.dispatch_scope, p.dispatch_generation, p.invocation_id
        FROM bifrost_allocation.workflow_pending AS p
        WHERE p.dispatch_deadline <= $1
        ORDER BY p.dispatch_deadline, p.position
        LIMIT 64
        """;

    private const string SelectNextOverduePendingPageSql = """
        SELECT p.dispatch_deadline, p.position, p.tenant, p.dispatch_scope, p.dispatch_generation, p.invocation_id
        FROM bifrost_allocation.workflow_pending AS p
        WHERE (p.dispatch_deadline, p.position) > ($2, $3)
          AND p.dispatch_deadline <= $1
        ORDER BY p.dispatch_deadline, p.position
        LIMIT 64
        """;

    private const string SelectOverdueKernelQueueSql = """
        SELECT wq.pool,
               wq.queued_seq,
               wq.invocation_id,
               wr.tenant,
               wr.workflow_name,
               wr.workflow_version,
               wr.scope,
               wr.deployment_id,
               wr.graph_digest,
               wr.current_node,
               wr.current_effect_scope,
               wr.staged_dispatch::text,
               wr.run_origin::text,
               wr.started_at,
               COALESCE(cp.state_envelope::text, '{}'),
               COALESCE(cp.loop_iterations::text, '{}'),
               wr.generation,
               wr.revision
        FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = wq.tenant
         AND wr.workflow_name = wq.workflow_name
         AND wr.workflow_version = wq.workflow_version
         AND wr.scope = wq.scope
        LEFT JOIN bifrost_server.workflow_checkpoint AS cp
          ON cp.run_id = wr.run_id
         AND cp.revision = wr.revision
        WHERE wr.service_schema = $1
          AND wq.queue_kind IN (0, 3)
          AND wr.status = 'Running'
          AND wr.active_work_id IS NULL
          AND wr.lease_id IS NULL
          AND wr.generation >= 1
          AND wr.revision >= 1
          AND wr.staged_dispatch->>'u' IS NOT NULL
          AND pg_input_is_valid(wr.staged_dispatch->>'u', 'timestamptz')
          AND (wr.staged_dispatch->>'u')::timestamptz <= $2
          AND ($3::text IS NULL OR (wq.pool, wq.queued_seq) > ($3::text, $4::bigint))
        ORDER BY wq.pool, wq.queued_seq
        LIMIT 64
        """;

    private const string SettleOverdueKernelQueueRowSql = """
        WITH deleted_queue AS (
            DELETE FROM bifrost_server.workflow_queue AS wq
            WHERE wq.pool = $1
              AND wq.queued_seq = $2
              AND wq.tenant = $3
              AND wq.workflow_name = $4
              AND wq.workflow_version = $5
              AND wq.scope = $6
              AND wq.queue_kind IN (0, 3)
            RETURNING wq.invocation_id
        ),
        settled_run AS (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = wr.revision + 1,
                status = $7,
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            FROM deleted_queue AS dq
            WHERE wr.tenant = $3
              AND wr.workflow_name = $4
              AND wr.workflow_version = $5
              AND wr.scope = $6
              AND wr.service_schema = $8
              AND wr.status = 'Running'
              AND wr.active_work_id IS NULL
              AND wr.lease_id IS NULL
            RETURNING wr.run_id, wr.generation, wr.revision, wr.updated_at
        ),
        terminal_cp AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT sr.run_id, sr.revision, sr.generation, NULL, NULL, $9::jsonb, $10::jsonb, NULL, sr.updated_at
            FROM settled_run AS sr
        )
        SELECT EXISTS (SELECT 1 FROM settled_run)
        """;

    // A job-only dispatcher can share a database with workflows without access to their schema.
    private readonly bool hasWorkflowStore = stores.Any(store => store.Name == "workflow");
    private readonly bool hasDispatcherRole = registrations.Any(role => role.Role == ServiceRole.Dispatcher);

    /// <summary>
    /// Gets or sets a value indicating whether the sweep leaves the lapsed carriers of kernel runs alone, as before the fix
    /// of the review of PR 4. Only a test sets it: it is the broken control of the recovery path of a carried step whose
    /// admission window passed before a grant (U-12), so the pending row stays and the run stays carried, and the case sees it.
    /// </summary>
    internal bool KernelCarriersLeftAlone { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the sweep leaves unstamped settlements alone, as before the fix of the review
    /// of PR 4. Only a test sets it: it is the broken control of the owner of a child or arm settlement that found its parent
    /// held and that no later wake of the parent stamps, so the settlement stays hidden and the case sees it.
    /// </summary>
    internal bool SettlementsLeftUnstamped { get; set; }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!this.hasDispatcherRole)
        {
            return;
        }

        var dataSource = DurableWorkflowRegistration.DataSource(rootServices);
        var documents = rootServices.GetService<VisitAndResultStore>();
        if (documents is null)
        {
            return;
        }

        var drain = rootServices.GetService<Hosting.DurableWorkerDrain>();
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1), clock);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    using var maintenance = drain?.TryBeginMaintenance();
                    if (drain is not null && (maintenance is null || !drain.IsAccepting)) continue;
                    await this.SweepOverdueAsync(dataSource, documents, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    LogSweepFailure(logger, error);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    internal async Task<int> SweepOverdueAsync(
        NpgsqlDataSource dataSource,
        VisitAndResultStore documents,
        CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var dispatcher = scope.ServiceProvider.GetService<DurableDispatcher>();
        if (dispatcher is null)
        {
            return 0;
        }

        int settled = 0;
        DateTimeOffset cutoff;
        await using (var cutoffCmd = dataSource.CreateCommand(SelectCutoffSql))
        {
            object? rawCutoff = await cutoffCmd.ExecuteScalarAsync(cancellationToken);
            cutoff = rawCutoff switch
            {
                DateTimeOffset dto => dto,
                DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                _ => clock.GetUtcNow(),
            };
        }

        bool hasCursor = false;
        DateTimeOffset cursorDeadline = default;
        long cursorPosition = 0;
        var overdue = new List<DispatchAddress>(64);
        var withoutVisit = new List<DispatchAddress>();
        while (true)
        {
            overdue.Clear();
            await using (var cmd = dataSource.CreateCommand(hasCursor ? SelectNextOverduePendingPageSql : SelectFirstOverduePendingPageSql))
            {
                cmd.Parameters.AddWithValue(cutoff);
                if (hasCursor)
                {
                    cmd.Parameters.AddWithValue(cursorDeadline);
                    cmd.Parameters.AddWithValue(cursorPosition);
                }

                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    cursorDeadline = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                    cursorPosition = reader.GetInt64(1);
                    hasCursor = true;
                    overdue.Add(new DispatchAddress(
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetInt64(4),
                        reader.GetGuid(5)));
                }
            }

            if (overdue.Count == 0)
            {
                break;
            }

            await using var query = documents.QuerySession();
            var visits = await query.LoadManyAsync<WorkflowVisitDocument>(cancellationToken, overdue.Select(a => a.InvocationId));
            var byId = new Dictionary<Guid, WorkflowVisitDocument>(visits.Count);
            foreach (var visit in visits)
            {
                byId[visit.Id] = visit;
            }

            foreach (var address in overdue)
            {
                if (!byId.TryGetValue(address.InvocationId, out var visit))
                {
                    withoutVisit.Add(address);
                    continue;
                }

                var result = await dispatcher.AdmitAsync(
                    new DurableAdmissionMessage(address, visit.WakeAt, visit.WakeToken),
                    incoming: null,
                    cancellationToken);
                if (result.Status != AdmissionStatus.UnknownInvocation)
                {
                    settled++;
                }
            }

            if (overdue.Count < 64)
            {
                break;
            }
        }

        if (this.hasWorkflowStore && await EmbeddedWorkflowKernelStore.IsWorkflowSchemaPresentAsync(dataSource, cancellationToken))
        {
            settled += await SweepOverdueKernelQueueAsync(
                dataSource,
                documents.Options.DatabaseSchemaName,
                cutoff,
                scope.ServiceProvider.GetService<WorkflowActivationCatalog>(),
                scope.ServiceProvider.GetService<WorkflowProgramResolver>(),
                scope.ServiceProvider.GetService<DurableDispatchRoutes>(),
                scope.ServiceProvider.GetService<WorkflowTransactions>(),
                cancellationToken,
                logger);
            if (!this.SettlementsLeftUnstamped)
            {
                _ = await EmbeddedWorkflowKernelStore.StampHeldSettlementsAsync(dataSource, documents.Options.DatabaseSchemaName, cancellationToken);
            }

            if (withoutVisit.Count > 0 && !this.KernelCarriersLeftAlone)
            {
                settled += await SweepLapsedKernelCarriersAsync(
                    dataSource,
                    documents.Options.DatabaseSchemaName,
                    withoutVisit,
                    cutoff,
                    scope.ServiceProvider.GetService<WorkflowActivationCatalog>(),
                    scope.ServiceProvider.GetService<WorkflowProgramResolver>(),
                    scope.ServiceProvider.GetService<DurableDispatchRoutes>(),
                    scope.ServiceProvider.GetService<WorkflowTransactions>(),
                    cancellationToken,
                    logger);
            }
        }

        return settled;
    }

    /// <summary>
    /// Settles the lapsed carriers of kernel runs among the overdue pending rows that have no visit document (U-12, DR-8).
    /// A lapsed carrier is the allocator intent of a carried step whose admission window passed before any grant. When its
    /// run is still carried, the sweep plans the <c>DeadlineElapsed</c> continuation of the step with no transaction open,
    /// as for an overdue queue row, and one <c>commit_transition_v1</c> call commits it and frees the pending row under the
    /// U-10 protocol: the run, then the intent and its pending row, then one sample. When the run is no longer carried
    /// (cancelled, ended or moved on), only the pending row is freed. A run of another service schema, a run whose pinned
    /// program the host does not resolve, and a continuation that would need a carrier again are left alone.
    /// </summary>
    /// <returns>The number of lapsed carriers that were settled or freed.</returns>
    internal static async Task<int> SweepLapsedKernelCarriersAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        IReadOnlyList<DispatchAddress> overdue,
        DateTimeOffset cutoff,
        WorkflowActivationCatalog? activations,
        WorkflowProgramResolver? programs,
        DurableDispatchRoutes? routes,
        WorkflowTransactions? transactions,
        CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        int settled = 0;
        var lapsed = await EmbeddedWorkflowKernelStore.ReadLapsedCarriersAsync(dataSource, serviceSchema, overdue, cancellationToken);
        foreach (var carrier in lapsed)
        {
            try
            {
                if (carrier.Row is { } row && !string.Equals(row.ServiceSchema, serviceSchema, StringComparison.Ordinal))
                {
                    continue;
                }

                if (carrier.Row is not { Carried: true } carried)
                {
                    if (await EmbeddedWorkflowKernelStore.RetireLapsedCarrierAsync(dataSource, serviceSchema, carrier, cancellationToken))
                    {
                        settled++;
                    }

                    continue;
                }

                var candidate = new OverdueKernelQueueCandidate(
                    carrier.Pool,
                    0,
                    carrier.Address.InvocationId,
                    carrier.Run.Tenant,
                    carrier.Run.WorkflowName,
                    carrier.Run.WorkflowVersion,
                    carrier.Run.Scope,
                    carried.DeploymentId,
                    carried.GraphDigest,
                    carried.CurrentNode,
                    carried.EffectScope,
                    carried.StagedJson,
                    carried.RunOriginJson,
                    carried.StartedAt,
                    carried.StateJson,
                    carried.LoopsJson,
                    carried.Generation,
                    carried.Revision);
                var planned = PlanOverdueQueuedStartFailure(candidate, cutoff, activations, programs, routes);
                if (planned.LeaveAlone || planned.Transition is not { } transition || activations is null ||
                    (transition.NextIntent is { } next && routes?.Find(carried.GraphDigest, next.Job) is { } nextRoute &&
                        EmbeddedWorkflowKernelService.NeedsCarrier(nextRoute.Limits) &&
                        (transactions?.EmbeddedKernel is not { } embedded ||
                            !embedded.TryGetPoolKernel(transition.TargetPool ?? carrier.Pool, out _))))
                {
                    continue;
                }

                var applied = await EmbeddedWorkflowKernelStore.CommitOverdueKernelContinuationAsync(
                    dataSource,
                    serviceSchema,
                    carrier.Pool,
                    carrier.Run.Tenant,
                    new Kernel.WorkflowKernel.Run(
                        carrier.Run.WorkflowName,
                        carrier.Run.WorkflowVersion,
                        carrier.Run.Scope,
                        carried.DeploymentId,
                        carried.GraphDigest,
                        carried.Generation),
                    carried.Revision,
                    carried.RunOriginJson,
                    transition,
                    activations,
                    routes,
                    transactions,
                    cutoff,
                    cancellationToken,
                    Kernel.WorkflowKernel.InvocationId.From(carrier.Address.InvocationId));
                if (!applied.Applied)
                {
                    continue;
                }

                if (transactions is not null)
                {
                    EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, applied);
                }

                settled++;
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                if (logger is not null)
                {
                    LogSweepFailure(logger, error);
                }
            }
        }

        return settled;
    }

    /// <summary>
    /// Settles the overdue start and continuation rows of the kernel queue of one service schema. A run whose pinned
    /// program the host does not resolve is left alone: the host never writes a business outcome for a run that it
    /// cannot plan (defect B-3, DR-10). The pinned program is never replaced by the current activation.
    /// </summary>
    /// <returns>The number of rows that were settled or advanced.</returns>
    internal static async Task<int> SweepOverdueKernelQueueAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        DateTimeOffset cutoff,
        WorkflowActivationCatalog? activations,
        WorkflowProgramResolver? programs,
        DurableDispatchRoutes? routes,
        WorkflowTransactions? transactions,
        CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        int settled = 0;
        string? cursorPool = null;
        long cursorSeq = 0;
        var batch = new List<OverdueKernelQueueCandidate>(64);

        while (true)
        {
            batch.Clear();
            await using (var readConn = await dataSource.OpenConnectionAsync(cancellationToken))
            await using (var cmd = new NpgsqlCommand(SelectOverdueKernelQueueSql, readConn))
            {
                cmd.Parameters.AddWithValue(serviceSchema);
                cmd.Parameters.AddWithValue(cutoff);
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)cursorPool ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = cursorPool is not null ? cursorSeq : DBNull.Value });

                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    string pool = reader.GetString(0);
                    long seq = reader.GetInt64(1);
                    cursorPool = pool;
                    cursorSeq = seq;
                    batch.Add(new OverdueKernelQueueCandidate(
                        pool,
                        seq,
                        reader.GetGuid(2),
                        reader.GetString(3),
                        reader.GetString(4),
                        reader.GetInt32(5),
                        reader.GetString(6),
                        reader.GetString(7),
                        reader.GetString(8),
                        await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9),
                        await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
                        await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetString(11),
                        await reader.IsDBNullAsync(12, cancellationToken) ? null : reader.GetString(12),
                        await reader.GetFieldValueAsync<DateTimeOffset>(13, cancellationToken),
                        reader.GetString(14),
                        reader.GetString(15),
                        reader.GetInt64(16),
                        reader.GetInt32(17)));
                }
            }

            if (batch.Count == 0)
            {
                break;
            }

            NpgsqlConnection? settleConn = null;
            try
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    var candidate = batch[i];
                    try
                    {
                        var planned = PlanOverdueQueuedStartFailure(
                            candidate,
                            cutoff,
                            activations,
                            programs,
                            routes);
                        if (planned.LeaveAlone)
                        {
                            continue;
                        }

                        if (!planned.ShouldSettle)
                        {
                            if (planned.Transition is { } contTransition && activations is not null)
                            {
                                if (settleConn is not null)
                                {
                                    await settleConn.DisposeAsync();
                                    settleConn = null;
                                }

                                var kernelRun = new Kernel.WorkflowKernel.Run(
                                    candidate.WorkflowName,
                                    candidate.WorkflowVersion,
                                    candidate.Scope,
                                    candidate.DeploymentId,
                                    candidate.GraphDigest,
                                    candidate.Generation);
                                var applied = await EmbeddedWorkflowKernelStore.CommitOverdueKernelContinuationAsync(
                                    dataSource,
                                    serviceSchema,
                                    candidate.Pool,
                                    candidate.Tenant,
                                    kernelRun,
                                    candidate.Revision,
                                    candidate.RunOriginJson,
                                    contTransition,
                                    activations,
                                    routes,
                                    transactions,
                                    cutoff,
                                    cancellationToken);
                                if (!applied.Applied)
                                {
                                    continue;
                                }

                                if (transactions is not null)
                                {
                                    EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, applied);
                                }

                                settled++;
                            }

                            continue;
                        }

                        settleConn ??= await dataSource.OpenConnectionAsync(cancellationToken);
                        await using var fence = await Kernel.WorkflowKernel.EnterFenceAsync(
                            Recovery.KernelRecoveryFence.Of(dataSource),
                            cancellationToken);
                        await using var settleCmd = new NpgsqlCommand(SettleOverdueKernelQueueRowSql, settleConn);
                        settleCmd.Parameters.AddWithValue(candidate.Pool);
                        settleCmd.Parameters.AddWithValue(candidate.QueuedSeq);
                        settleCmd.Parameters.AddWithValue(candidate.Tenant);
                        settleCmd.Parameters.AddWithValue(candidate.WorkflowName);
                        settleCmd.Parameters.AddWithValue(candidate.WorkflowVersion);
                        settleCmd.Parameters.AddWithValue(candidate.Scope);
                        settleCmd.Parameters.AddWithValue(planned.Status);
                        settleCmd.Parameters.AddWithValue(serviceSchema);
                        settleCmd.Parameters.AddWithValue(planned.StateJson);
                        settleCmd.Parameters.AddWithValue(planned.LoopsJson);
                        if (await fence.ScalarStatementAsync(settleCmd, cancellationToken) is true)
                        {
                            settled++;
                        }
                    }
                    catch (Exception error) when (error is not OperationCanceledException)
                    {
                        if (logger is not null)
                        {
                            LogSweepFailure(logger, error);
                        }

                        if (settleConn is not null && settleConn.FullState != System.Data.ConnectionState.Open)
                        {
                            await settleConn.DisposeAsync();
                            settleConn = null;
                        }
                    }
                }
            }
            finally
            {
                if (settleConn is not null)
                {
                    await settleConn.DisposeAsync();
                }
            }

            if (batch.Count < 64)
            {
                break;
            }
        }

        return settled;
    }

    private static OverduePlan PlanOverdueQueuedStartFailure(
        OverdueKernelQueueCandidate candidate,
        DateTimeOffset now,
        WorkflowActivationCatalog? activations,
        WorkflowProgramResolver? programs,
        DurableDispatchRoutes? routes)
    {
        if (activations is null || programs is null || routes is null ||
            !programs.TryResolvePinned(candidate.Tenant, candidate.DeploymentId, candidate.GraphDigest, out var program) ||
            program.Match<WorkflowActivation?>(static compiled => compiled, static _ => null) is not { } activation)
        {
            return OverduePlan.LeftAlone;
        }

        if (string.IsNullOrWhiteSpace(candidate.CurrentNode))
        {
            return new(true, false, "Failed", candidate.StateJson, candidate.LoopsJson, null);
        }

        var runIdentity = new WorkflowRunIdentity(
            candidate.Tenant,
            candidate.Scope,
            candidate.Generation,
            new VersionedKey(candidate.WorkflowName, candidate.WorkflowVersion),
            candidate.GraphDigest)
        {
            ActivationId = candidate.DeploymentId,
        };
        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(candidate.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(candidate.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(candidate.StartedAt, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        EmbeddedKernelStagedDispatch? staged = string.IsNullOrWhiteSpace(candidate.StagedJson)
            ? null
            : JsonSerializer.Deserialize(candidate.StagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        using var stateDoc = JsonDocument.Parse(candidate.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(candidate.LoopsJson) || candidate.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(candidate.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

        Guid cursorId = staged?.CursorId ?? candidate.InvocationId;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: null,
            ingressActor: origin?.IngressActor);
        if (plan.Table.Nodes.GetValueOrDefault(candidate.CurrentNode) is not { Kind: NodeKind.Dispatch })
        {
            return new(true, false, "Failed", candidate.StateJson, candidate.LoopsJson, null);
        }

        Guid invocationId = staged?.InvocationId ?? candidate.InvocationId;
        string effectScope = string.IsNullOrWhiteSpace(candidate.EffectScope) ? invocationId.ToString("N") : candidate.EffectScope;
        Guid effectId = Guid.TryParseExact(effectScope, "N", out var parsedEffect) ? parsedEffect : invocationId;
        DurableCoordinator.EmbeddedKernelTransition? transition;
        try
        {
            using var prepareBudget = DurableCoordinator.BeginTransitionBudget(plan.Bindings);
            var prepared = plan.Planner.Prepare(runIdentity, candidate.CurrentNode, cursorId, state);
            var intent = prepared with
            {
                InvocationId = invocationId,
                OperationKey = staged?.OperationKey ?? prepared.OperationKey,
            };
            var payload = new EmbeddedKernelStepPayload(
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                ExpectedRunRevision: candidate.Revision,
                state,
                loops,
                intent,
                effectId,
                effectScope,
                Attempt: 1);

            (transition, _) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
                activations,
                routes,
                payload,
                invocationId,
                new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
                result: null,
                now,
                resultAlreadyCloned: true);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            var failure = Kernel.WorkflowKernel.DecisionFailure.Of(
                error,
                Kernel.WorkflowKernel.DecisionInputKind.Position,
                candidate.CurrentNode,
                invocationId.ToString("D"));
            transition = DurableCoordinator.ReviewEmbeddedKernelDecision(
                candidate.Revision,
                runIdentity,
                candidate.RunOriginJson,
                state,
                loops,
                failure,
                now);
        }

        if (transition is null)
        {
            return new(true, false, "Failed", candidate.StateJson, candidate.LoopsJson, null);
        }

        bool needsFullTransition = !transition.IsSettled ||
            transition.TerminalEndNode is not null ||
            transition.SideRecords is { Count: > 0 } ||
            transition.Failure is not null ||
            EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(candidate.Scope);
        return new(!needsFullTransition, false, transition.Status, transition.StateJson, transition.LoopsJson, transition);
    }

    /// <summary>The plan for one overdue queue row: settle it, apply a full transition, or leave the run alone.</summary>
    private sealed record OverduePlan(
        bool ShouldSettle,
        bool LeaveAlone,
        string Status,
        string StateJson,
        string LoopsJson,
        DurableCoordinator.EmbeddedKernelTransition? Transition)
    {
        /// <summary>Gets the plan for a run whose pinned program the host does not resolve: no write at all.</summary>
        internal static OverduePlan LeftAlone { get; } = new(false, true, string.Empty, string.Empty, string.Empty, null);
    }

    private sealed record OverdueKernelQueueCandidate(
        string Pool,
        long QueuedSeq,
        Guid InvocationId,
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        string? CurrentNode,
        string? EffectScope,
        string? StagedJson,
        string? RunOriginJson,
        DateTimeOffset StartedAt,
        string StateJson,
        string LoopsJson,
        long Generation,
        int Revision);

    [LoggerMessage(EventId = 1215, Level = LogLevel.Warning, Message = "Workflow pending deadline sweep failed.")]
    private static partial void LogSweepFailure(ILogger logger, Exception error);
}
