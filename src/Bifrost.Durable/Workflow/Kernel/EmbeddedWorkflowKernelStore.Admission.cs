// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.Admission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>Reads the authoritative PostgreSQL database clock inside the active workflow transaction.</summary>
    internal static Task<DateTimeOffset> DatabaseNowAsync(
        WorkflowTransactionContext context,
        CancellationToken cancellationToken) =>
        DatabaseNowAsync(context.Transaction, cancellationToken);

    /// <summary>Reads the authoritative PostgreSQL database clock inside an open PostgreSQL transaction.</summary>
    internal static async Task<DateTimeOffset> DatabaseNowAsync(
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        await using var query = new NpgsqlCommand("SELECT clock_timestamp()", transaction.Connection, transaction);
        var timestamp = (DateTime)(await query.ExecuteScalarAsync(cancellationToken))!;
        return new DateTimeOffset(timestamp);
    }

    /// <summary>Acquires the transaction-scoped advisory fence lock for a producer workflow delivery identifier.</summary>
    internal static async Task AcquireDeliveryLockAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", connection, transaction);
        PgParamBuilder.For(lockCmd.Parameters).Text($"workflow-delivery-{deliveryId:N}");
        await lockCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Inserts generation 1 for a fresh workflow scope and returns the authoritative PostgreSQL UTC timestamp,
    /// or <see langword="null"/> when the scope already exists.
    /// </summary>
    internal static async Task<DateTimeOffset?> TryInsertFreshGenerationAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            RETURNING clock_timestamp()
            """,
            connection,
            transaction);
        PgParamBuilder.For(genCmd.Parameters).Text(tenant).Text(scope);
        if (await genCmd.ExecuteScalarAsync(cancellationToken) is not DateTime nowUtc)
        {
            return null;
        }

        return new DateTimeOffset(DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc));
    }

    /// <summary>
    /// Atomically advances a workflow scope to <paramref name="generation"/>, superseding any prior-generation kernel
    /// runs, open slots, queued rows, and allocator intents while preserving superseded delivery receipts and checkpoints.
    /// While the upsert holds the generation lock, an explicitly scoped producer may follow a completed workflow
    /// of the same service and pinned activation without advancing the generation.
    /// </summary>
    internal static async Task<DateTimeOffset?> TryAdvanceGenerationAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string serviceSchema,
        string tenant,
        string scope,
        string workflowName,
        int workflowVersion,
        long generation,
        CancellationToken cancellationToken,
        string? followUpActivation = null)
    {
        if (generation <= 1 && followUpActivation is null)
        {
            return await TryInsertFreshGenerationAsync(connection, transaction, tenant, scope, cancellationToken);
        }

        await using var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO UPDATE
            SET generation = EXCLUDED.generation
            WHERE bifrost_allocation.generation.generation < EXCLUDED.generation
            RETURNING clock_timestamp()
            """,
            connection,
            transaction);
        PgParamBuilder.For(genCmd.Parameters).Text(tenant).Text(scope).BigInt(generation);
        DateTime? resolvedUtc = await genCmd.ExecuteScalarAsync(cancellationToken) as DateTime?;
        if (resolvedUtc is null && followUpActivation is not null)
        {
            resolvedUtc = await TryResolveFollowUpGenerationTimestampAsync(
                connection,
                transaction,
                tenant,
                scope,
                generation,
                serviceSchema,
                followUpActivation,
                workflowName,
                cancellationToken);
        }

        if (resolvedUtc is not { } nowUtc)
        {
            return null;
        }

        var recordedAt = new DateTimeOffset(DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc));
        if (generation == 1)
        {
            return recordedAt;
        }

        var prior = await TryReadKernelRunAsync(
            dataSource,
            connection,
            transaction,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            cancellationToken);
        if (prior is not null && prior.Generation < generation)
        {
            await EnsurePriorDeliveryRecordedAsync(connection, transaction, serviceSchema, prior, cancellationToken);
        }

        await SupersedeKernelRunsInScopeAsync(
            dataSource,
            transaction,
            tenant,
            scope,
            generation,
            serviceSchema,
            cancellationToken);

        await WorkflowKernel.SupersedeOpenAllocatorWorkAsync(
            transaction,
            tenant,
            scope,
            generation - 1,
            cancellationToken);

        await RecordGenerationSupersedeEventsAsync(
            connection,
            transaction,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            generation,
            recordedAt,
            cancellationToken);

        await using var deletePrior = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_run
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation < $5
            """,
            connection,
            transaction);
        PgParamBuilder.For(deletePrior.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .BigInt(generation);
        await deletePrior.ExecuteNonQueryAsync(cancellationToken);

        return recordedAt;
    }

    private static async Task<DateTime?> TryResolveFollowUpGenerationTimestampAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        long generation,
        string serviceSchema,
        string followUpActivation,
        string workflowName,
        CancellationToken cancellationToken)
    {
        await using var join = new NpgsqlCommand(
            """
            SELECT clock_timestamp()
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $1 AND g.scope = $2 AND g.generation = $3
              AND (SELECT bool_and(wr.service_schema = $4 AND wr.deployment_id = $5
                        AND wr.workflow_name <> $6 AND wr.status = 'Succeeded')
                   FROM bifrost_server.workflow_run AS wr
                   WHERE wr.tenant = g.tenant AND wr.scope = g.scope AND wr.generation = g.generation)
            """,
            connection,
            transaction);
        PgParamBuilder.For(join.Parameters)
            .Text(tenant)
            .Text(scope)
            .BigInt(generation)
            .Text(serviceSchema)
            .Text(followUpActivation)
            .Text(workflowName);
        return await join.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    private static async Task EnsurePriorDeliveryRecordedAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string serviceSchema,
        StoredKernelRunRow prior,
        CancellationToken cancellationToken)
    {
        if (prior.Origin is not { DeliveryId: { } priorDeliveryId, Service: { } priorService, StateSchema: { } priorSchema } ||
            string.IsNullOrEmpty(prior.OperationKey))
        {
            return;
        }

        if (await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(connection, transaction, serviceSchema, priorDeliveryId, cancellationToken) is not null)
        {
            return;
        }

        var priorRun = new WorkflowRunIdentity(
            prior.Tenant,
            prior.Scope,
            prior.Generation,
            new VersionedKey(prior.WorkflowName, prior.WorkflowVersion),
            prior.GraphDigest)
        {
            ActivationId = prior.ActivationId,
        };
        var priorReceipt = new WorkflowStartReceipt(
            prior.Tenant,
            prior.Scope,
            prior.Generation,
            priorService,
            prior.WorkflowName,
            prior.WorkflowVersion,
            prior.GraphDigest,
            prior.ActivationId)
        {
            FirstInvocation = prior.Origin.FirstInvocationId,
        };
        JsonElement? initialState = prior.Origin.SubmittedState is { ValueKind: not JsonValueKind.Undefined } submitted
            ? submitted.Clone()
            : null;
        if (initialState is null && !string.IsNullOrEmpty(prior.InitialStateJson))
        {
            initialState = DetachedJson.ParseElement(prior.InitialStateJson);
        }

        await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
            connection,
            transaction,
            serviceSchema,
            new WorkflowDeliveryDocument(priorDeliveryId, priorRun, prior.OperationKey, priorSchema, priorService)
            {
                InitialState = initialState,
                AdmissionVersion = 1,
                AdmissionReceipt = priorReceipt,
            },
            cancellationToken);
    }

    private static async Task RecordGenerationSupersedeEventsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        DateTimeOffset recordedAt,
        CancellationToken cancellationToken)
    {
        await using var recordSupersede = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason,
                 prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at, history_rev, history_key)
            SELECT wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope,
                   'Supersede', NULL, 'Superseded by generation ' || $5::text,
                   wr.generation, $5, wr.revision, wr.current_node, wr.deployment_id, $6, wr.revision, 9223372036854775807
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.generation < $5
            """,
            connection,
            transaction);
        PgParamBuilder.For(recordSupersede.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .BigInt(generation)
            .TimestampTz(recordedAt);
        await recordSupersede.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Use the original delivery to bind a retained checkpoint to its service, graph and activation.</summary>
    internal static async Task<WorkflowRunDocument?> ReadPriorDeliveryRunAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string schema, WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT payload->'Run'->>'ActivationId'
            FROM bifrost_server.workflow_delivery_receipt
            WHERE service_schema = $1 AND tenant = $2 AND scope = $3 AND generation = $4
              AND workflow_name = $5 AND workflow_version = $6 AND payload->'Run'->>'GraphDigest' = $7
            """,
            connection,
            transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(schema)
            .Text(run.Tenant)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.GraphDigest);
        if (await command.ExecuteScalarAsync(cancellationToken) is not string pin ||
            (run.ActivationId is not null && run.ActivationId != pin))
        {
            return null;
        }

        return await TryReadSupersededKernelRunAsync(connection, transaction, run with { ActivationId = pin }, cancellationToken);
    }

    /// <summary>
    /// Reconstructs a superseded kernel run snapshot from its latest durable checkpoint when a newer generation now owns
    /// the active <c>workflow_run</c> row.
    /// </summary>
    internal static async Task<WorkflowRunDocument?> TryReadSupersededKernelRunAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken)
    {
        Guid runId = WorkflowRunDocument.Key(run);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wc.revision, wc.node_key, wc.state_envelope::text, wc.loop_iterations::text,
                   COALESCE((SELECT MIN(first_cp.recorded_at)
                             FROM bifrost_server.workflow_checkpoint AS first_cp
                             WHERE first_cp.run_id = $1 AND first_cp.generation = $2), wc.recorded_at)
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = $1 AND wc.generation = $2
            ORDER BY wc.revision DESC
            LIMIT 1
            """,
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters).Uuid(runId).BigInt(run.Generation);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        long revision = row.Int64(0);
        string? node = row.StringOrNull(1);
        string stateJson = row.String(2);
        string loopsJson = row.StringOrNull(3) ?? "{}";
        DateTimeOffset startedAt = new(row.DateTimeUtc(4), TimeSpan.Zero);
        JsonElement state = DetachedJson.ParseElement(stateJson);
        var loops = string.IsNullOrWhiteSpace(loopsJson) || loopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        return new WorkflowRunDocument(
            runId,
            run,
            new WorkflowActivationInputs(startedAt, "{}"),
            string.Empty,
            stateJson,
            state,
            revision,
            null,
            null,
            node,
            null,
            loops)
        {
            TerminalOutcome = EdgeKind.Superseded,
        };
    }

    /// <summary>
    /// Checks whether one more kernel step stays within the configured pool and tenant pending limits. A pool with a
    /// limit locks its pool row first, and the lock stays until the transaction ends. A pool without a limit runs no
    /// statement, so starts in different transactions do not wait for each other.
    /// </summary>
    /// <remarks>
    /// The lock has the mode of the start lanes, which count the same rows under it. With a weaker mode, a start and a
    /// lane could both take the last pending place. Only the count needs the lock. The start writes a queue row and takes
    /// no slot, and a queue claim reads committed rows only. The admission of a pool that needs a carrier locks the pool
    /// row itself. The check does not test that the pool row exists.
    /// </remarks>
    internal static async Task<bool> TryReserveKernelPoolCapacityAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string pool,
        string tenant,
        int poolLimit,
        int tenantLimit,
        CancellationToken cancellationToken)
    {
        if (!IsPendingLimit(poolLimit) && !IsPendingLimit(tenantLimit))
        {
            return true;
        }

        await using var gate = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended('workflow/admission/' || $1::text, 0))",
            connection,
            transaction);
        PgParamBuilder.For(gate.Parameters).Text(pool);
        await gate.ExecuteNonQueryAsync(cancellationToken);
        await using var poolLock = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR NO KEY UPDATE",
            connection,
            transaction);
        PgParamBuilder.For(poolLock.Parameters).Text(pool);
        await poolLock.ExecuteNonQueryAsync(cancellationToken);

        await using var capCmd = new NpgsqlCommand(
            """
            SELECT ($3::integer <= 0 OR count(*) < $3)
               AND ($4::integer <= 0 OR count(*) FILTER (WHERE tenant = $2) < $4)
            FROM (
                SELECT tenant FROM bifrost_allocation.workflow_pending WHERE pool = $1
                UNION ALL
                SELECT tenant FROM bifrost_server.workflow_queue
                WHERE pool = $1 AND queue_kind = 0 AND not_before IS NULL
            ) AS pending
            """,
            connection,
            transaction);
        PgParamBuilder.For(capCmd.Parameters)
            .Text(pool)
            .Text(tenant)
            .Int(poolLimit)
            .Int(tenantLimit);
        return await capCmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Tells whether a pending limit can refuse a start. A route needs a positive limit, so <see cref="int.MaxValue"/>
    /// states that there is no limit.
    /// </summary>
    private static bool IsPendingLimit(int limit) => limit is > 0 and < int.MaxValue;

    /// <summary>
    /// Closes an exact kernel workflow cursor to <c>Cancelled</c> when the effect journal verifies there was no admission.
    /// </summary>
    internal static async Task<long?> TryClosePreAdmissionAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        Guid invocationId,
        Effects.WorkflowPreAdmissionClosure closure,
        CancellationToken cancellationToken)
    {
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("Pre-admission closure requires an active transaction connection.");
        var kernelRow = await TryReadKernelRunAsync(
            dataSource,
            connection,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (kernelRow is null ||
            !string.Equals(kernelRow.ServiceSchema, serviceSchema, StringComparison.Ordinal) ||
            kernelRow.Generation != run.Generation)
        {
            return null;
        }

        var snapshot = ToRunDocumentSnapshot(kernelRow);
        if (snapshot.Run != run ||
            snapshot.Revision != closure.ExpectedWorkflowRevision ||
            snapshot.CurrentInvocation != invocationId ||
            snapshot.CursorId != closure.CursorId ||
            snapshot.NextNode != closure.Node)
        {
            return null;
        }

        long nextRevision = checked(snapshot.Revision + 1);
        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET revision = $6,
                status = 'Cancelled',
                current_node = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $7
            """,
            connection,
            transaction);
        PgParamBuilder.For(updateCmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Int((int)nextRevision)
            .Int((int)snapshot.Revision);
        if (await updateCmd.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            return null;
        }

        await using var delQueue = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
            """,
            connection,
            transaction);
        PgParamBuilder.For(delQueue.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope);
        await delQueue.ExecuteNonQueryAsync(cancellationToken);
        return nextRevision;
    }
}
