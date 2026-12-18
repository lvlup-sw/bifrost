// =============================================================================
// <copyright file="WorkflowActivationStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal readonly record struct ResidentContinuationSnapshot(
    WorkflowRunDocument Run,
    ImmutableArray<WorkflowVisitDocument> DeferredVisits,
    bool CurrentVisitElided);

internal readonly record struct FencedCursorCasEntry(
    Guid RunId,
    long ExpectedGeneration,
    long ExpectedRevision,
    WorkflowRunDocument AdvancedRun);

/// <summary>
/// One sequential direct step handed to its successor under the run's carrier allocator row. The record tracks the
/// successor's own identity and input so a host that reclaims the expired carrier lease resumes the current step.
/// </summary>
internal readonly record struct CarriedCursorEntry(
    Guid RunId,
    string Tenant,
    string Scope,
    long ExpectedGeneration,
    long ExpectedRevision,
    WorkflowRunDocument AdvancedRun,
    Guid CarrierWorkId,
    Guid LeaseId,
    Guid? StepWorkId,
    string? StepPayload,
    string? StepOperationKey,
    DateTimeOffset? StepDeadline);

/// <summary>
/// Persists immutable <see cref="WorkflowActivationDocument"/> rows once per <c>(Database, Schema, ActivationId)</c>,
/// applies fenced compare-and-swap transitions directly on <c>bifrost_allocation.coordinator_record</c>, and reconstructs
/// elided direct-leased <see cref="WorkflowVisitDocument"/> instances on crash recovery.
/// </summary>
internal static class WorkflowActivationStore
{
    private const int MaxResidentEntriesPerStore = 65_536;
    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<(string Schema, string ActivationId), byte>> Confirmed = new();
    private static readonly ConditionalWeakTable<DurableRecordStore, ConcurrentDictionary<Guid, ResidentContinuationSnapshot>> ResidentContinuations = new();
    private static readonly ConditionalWeakTable<DurableRecordStore, ConcurrentDictionary<Guid, byte>> DirectStartElidedVisits = new();
    private static readonly ConditionalWeakTable<DurableRecordStore, ConcurrentDictionary<Guid, byte>> ReconstructedElidedVisits = new();

    private static long loadVisitsSelectCount;
    private static long loadRunsWithCursorSelectCount;
    private static long cursorCasMissFallbackCount;

    internal static long LoadVisitsSelectCount => Volatile.Read(ref loadVisitsSelectCount);

    internal static long LoadRunsWithCursorSelectCount => Volatile.Read(ref loadRunsWithCursorSelectCount);

    internal static long CursorCasMissFallbackCount => Volatile.Read(ref cursorCasMissFallbackCount);

    internal static void RecordLoadVisitsSelect() => Interlocked.Increment(ref loadVisitsSelectCount);

    internal static void RecordCursorCasMissFallback() => Interlocked.Increment(ref cursorCasMissFallbackCount);

    internal static void StageResidentContinuation(
        DurableRecordStore? store,
        Guid invocationId,
        ResidentContinuationSnapshot snapshot)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = ResidentContinuations.GetValue(store, static _ => new ConcurrentDictionary<Guid, ResidentContinuationSnapshot>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = snapshot;
    }

    internal static bool IsResidentContinuationVisitElided(DurableRecordStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        ResidentContinuations.TryGetValue(store, out var map) &&
        map.TryGetValue(invocationId, out var existing) &&
        existing.CurrentVisitElided;

    internal static bool TryTakeResidentContinuation(
        DurableRecordStore? store,
        Guid invocationId,
        out ResidentContinuationSnapshot snapshot)
    {
        if (store is not null &&
            invocationId != Guid.Empty &&
            ResidentContinuations.TryGetValue(store, out var map) &&
            map.TryRemove(invocationId, out snapshot))
        {
            return true;
        }

        snapshot = default;
        return false;
    }

    internal static void MarkDirectStartVisitElided(DurableRecordStore? store, Guid invocationId)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = DirectStartElidedVisits.GetValue(store, static _ => new ConcurrentDictionary<Guid, byte>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = 1;
    }

    internal static bool TryConsumeDirectStartVisitElided(DurableRecordStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        DirectStartElidedVisits.TryGetValue(store, out var map) &&
        map.TryRemove(invocationId, out _);

    internal static void MarkReconstructedElidedVisit(DurableRecordStore? store, Guid invocationId)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = ReconstructedElidedVisits.GetValue(store, static _ => new ConcurrentDictionary<Guid, byte>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = 1;
    }

    internal static bool TryConsumeReconstructedElidedVisit(DurableRecordStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        ReconstructedElidedVisits.TryGetValue(store, out var map) &&
        map.TryRemove(invocationId, out _);

    internal static bool IsCursorTableReady(NpgsqlDataSource dataSource, string schema) =>
        dataSource is not null && !string.IsNullOrEmpty(schema);

    internal static bool IsCursorTableReady(DurableRecordStore? store) =>
        store is not null && !string.IsNullOrEmpty(store.SchemaName) && store.TestOverride is null;

    internal static ValueTask<bool> EnsureCarrierCursorReadyAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string schema,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult(dataSource is not null && transaction is not null && !string.IsNullOrEmpty(schema) && !cancellationToken.IsCancellationRequested);

    internal static async Task<HashSet<Guid>> TryApplyFencedCursorBatchAsync(
        NpgsqlTransaction transaction,
        string schema,
        IReadOnlyList<FencedCursorCasEntry> entries,
        CancellationToken cancellationToken)
    {
        var confirmed = new HashSet<Guid>(entries.Count);
        if (entries.Count == 0 || string.IsNullOrEmpty(schema))
        {
            return confirmed;
        }

        int count = entries.Count;
        var recordIds = new string[count];
        var gens = new long[count];
        var expectedRevs = new long[count];
        var nextRevs = new long[count];
        var payloads = new string[count];

        for (int i = 0; i < count; i++)
        {
            var e = entries[i];
            recordIds[i] = e.RunId.ToString("N", CultureInfo.InvariantCulture);
            gens[i] = e.ExpectedGeneration;
            expectedRevs[i] = e.ExpectedRevision;
            nextRevs[i] = e.AdvancedRun.Revision;
            payloads[i] = JsonSerializer.Serialize(e.AdvancedRun, DurableDefaultJsonContext.Default.WorkflowRunDocument);
        }

        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.coordinator_record AS c
            SET sequence = u.next_rev,
                payload = u.payload::jsonb,
                updated_at = clock_timestamp()
            FROM unnest($2::text[], $3::bigint[], $4::bigint[], $5::bigint[], $6::text[])
                AS u(record_id, gen, expected_rev, next_rev, payload)
            WHERE c.service_schema = $1
              AND c.record_kind = 'run'
              AND c.record_id = u.record_id
              AND c.sequence = u.expected_rev
              AND (c.payload->'Run'->>'Generation')::bigint = u.gen
            RETURNING c.run_id
            """,
            transaction.Connection,
            transaction);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(recordIds);
        cmd.Parameters.AddWithValue(gens);
        cmd.Parameters.AddWithValue(expectedRevs);
        cmd.Parameters.AddWithValue(nextRevs);
        cmd.Parameters.AddWithValue(payloads);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!await reader.IsDBNullAsync(0, cancellationToken))
            {
                confirmed.Add(reader.GetGuid(0));
            }
        }

        return confirmed;
    }

    internal static async Task<HashSet<Guid>> TryApplyCarriedCursorBatchAsync(
        NpgsqlTransaction transaction,
        string schema,
        IReadOnlyList<CarriedCursorEntry> entries,
        CancellationToken cancellationToken)
    {
        var confirmed = new HashSet<Guid>(entries.Count);
        if (entries.Count == 0 || string.IsNullOrEmpty(schema))
        {
            return confirmed;
        }

        int count = entries.Count;
        var runIds = new Guid[count];
        var recordIds = new string[count];
        var tenants = new string[count];
        var scopes = new string[count];
        var gens = new long[count];
        var expectedRevs = new long[count];
        var nextRevs = new long[count];
        var runPayloads = new string[count];
        var carrierWorkIds = new Guid[count];
        var leaseIds = new Guid[count];
        var carrierPayloads = new string[count];

        for (int i = 0; i < count; i++)
        {
            var e = entries[i];
            var doc = e.AdvancedRun;
            runIds[i] = e.RunId;
            recordIds[i] = e.RunId.ToString("N", CultureInfo.InvariantCulture);
            tenants[i] = e.Tenant;
            scopes[i] = e.Scope;
            gens[i] = e.ExpectedGeneration;
            expectedRevs[i] = e.ExpectedRevision;
            nextRevs[i] = doc.Revision;
            runPayloads[i] = JsonSerializer.Serialize(doc, DurableDefaultJsonContext.Default.WorkflowRunDocument);
            carrierWorkIds[i] = e.CarrierWorkId;
            leaseIds[i] = e.LeaseId;
            var carrierRecord = new CarrierCursorRecord(
                e.ExpectedGeneration,
                doc.CurrentInvocation,
                e.CarrierWorkId,
                e.StepWorkId,
                e.StepPayload,
                e.StepOperationKey,
                e.StepDeadline);
            carrierPayloads[i] = JsonSerializer.Serialize(carrierRecord, DurableDefaultJsonContext.Default.CarrierCursorRecord);
        }

        await using var cmd = new NpgsqlCommand(
            """
            WITH input AS (
                SELECT u.run_id, u.record_id, u.tenant, u.scope, u.gen, u.expected_rev, u.next_rev,
                       u.run_payload, u.carrier_work, u.lease_id, u.carrier_payload
                FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[], $6::bigint[], $7::bigint[], $8::bigint[],
                            $9::text[], $10::uuid[], $11::uuid[], $12::text[])
                    AS u(run_id, record_id, tenant, scope, gen, expected_rev, next_rev, run_payload, carrier_work, lease_id, carrier_payload)
            ),
            locked_gen AS MATERIALIZED (
                SELECT g.tenant, g.scope, g.generation
                FROM bifrost_allocation.generation AS g
                JOIN (SELECT DISTINCT inp.tenant, inp.scope FROM input AS inp) AS dg
                  ON g.tenant = dg.tenant AND g.scope = dg.scope
                ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                FOR SHARE OF g
            ),
            locked_intent AS MATERIALIZED (
                SELECT i.tenant, i.work_id, i.outcome_kind, i.lease_id, i.lease_expires_at
                FROM bifrost_allocation.intent AS i
                JOIN (
                    SELECT DISTINCT inp.tenant, inp.carrier_work
                    FROM input AS inp
                    JOIN locked_gen AS lg
                      ON lg.tenant = inp.tenant
                     AND lg.scope = inp.scope
                     AND lg.generation = inp.gen
                ) AS di
                  ON i.tenant = di.tenant AND i.work_id = di.carrier_work
                ORDER BY i.tenant COLLATE "C", i.work_id
                FOR SHARE OF i
            ),
            moved AS MATERIALIZED (
                UPDATE bifrost_allocation.coordinator_record AS c
                SET sequence = u.next_rev,
                    payload = u.run_payload::jsonb,
                    updated_at = clock_timestamp()
                FROM input AS u
                JOIN locked_gen AS lg
                  ON lg.tenant = u.tenant
                 AND lg.scope = u.scope
                 AND lg.generation = u.gen
                JOIN locked_intent AS li
                  ON li.tenant = u.tenant
                 AND li.work_id = u.carrier_work
                 AND li.outcome_kind IS NULL
                 AND li.lease_id = u.lease_id
                 AND li.lease_expires_at > clock_timestamp()
                WHERE c.service_schema = $1
                  AND c.record_kind = 'run'
                  AND c.record_id = u.record_id
                  AND c.sequence = u.expected_rev
                  AND (c.payload->'Run'->>'Generation')::bigint = u.gen
                RETURNING u.run_id, u.record_id, u.tenant, u.scope, u.carrier_payload
            ),
            upsert_carrier AS (
                INSERT INTO bifrost_allocation.coordinator_record
                    (service_schema, record_kind, record_id, tenant, scope, run_id, sequence, payload, updated_at)
                SELECT $1, 'carrier', m.record_id, m.tenant, m.scope, m.run_id, 0, m.carrier_payload::jsonb, clock_timestamp()
                FROM moved AS m
                ON CONFLICT (service_schema, record_kind, record_id) DO UPDATE
                SET tenant = EXCLUDED.tenant,
                    scope = EXCLUDED.scope,
                    run_id = EXCLUDED.run_id,
                    sequence = 0,
                    payload = EXCLUDED.payload,
                    updated_at = clock_timestamp()
            )
            SELECT m.run_id
            FROM moved AS m
            """,
            transaction.Connection,
            transaction);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(runIds);
        cmd.Parameters.AddWithValue(recordIds);
        cmd.Parameters.AddWithValue(tenants);
        cmd.Parameters.AddWithValue(scopes);
        cmd.Parameters.AddWithValue(gens);
        cmd.Parameters.AddWithValue(expectedRevs);
        cmd.Parameters.AddWithValue(nextRevs);
        cmd.Parameters.AddWithValue(runPayloads);
        cmd.Parameters.AddWithValue(carrierWorkIds);
        cmd.Parameters.AddWithValue(leaseIds);
        cmd.Parameters.AddWithValue(carrierPayloads);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            confirmed.Add(reader.GetGuid(0));
        }

        return confirmed;
    }

    internal static async Task<int?> TryAdvanceCarrierStepAttemptAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string schema,
        Guid runId,
        Guid currentInvocationId,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(schema))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.coordinator_record
            SET sequence = COALESCE(sequence, 0) + 1,
                updated_at = clock_timestamp()
            WHERE service_schema = $1
              AND record_kind = 'carrier'
              AND record_id = $2
              AND payload->>'CurrentInvocation' = $3
            RETURNING sequence::int
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(runId.ToString("N", CultureInfo.InvariantCulture));
        cmd.Parameters.AddWithValue(currentInvocationId.ToString("D", CultureInfo.InvariantCulture));
        return await cmd.ExecuteScalarAsync(cancellationToken) is int stepAttempt ? stepAttempt : null;
    }

    internal static async ValueTask EnsureActivationRecordedAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        DurableRecordStore? store,
        ActivationManifest manifest,
        CancellationToken cancellationToken)
    {
        string activationId = manifest.Identity;
        if (store is null || string.IsNullOrEmpty(store.SchemaName) || store.TestOverride is not null)
        {
            context.Documents.Store(new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson));
            return;
        }

        string schema = store.SchemaName;
        var map = Confirmed.GetValue(dataSource, static _ => new ConcurrentDictionary<(string Schema, string ActivationId), byte>());
        if (map.ContainsKey((schema, activationId)))
        {
            return;
        }

        var doc = new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson);
        string json = JsonSerializer.Serialize(doc, DurableDefaultJsonContext.Default.WorkflowActivationDocument);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.coordinator_record
                (service_schema, record_kind, record_id, payload, updated_at)
            VALUES ($1, 'activation', $2, $3::jsonb, clock_timestamp())
            ON CONFLICT (service_schema, record_kind, record_id) DO NOTHING
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(activationId);
        cmd.Parameters.AddWithValue(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
        context.StageActivationConfirmed(dataSource, schema, activationId);
    }

    internal static void MarkConfirmed(NpgsqlDataSource dataSource, string schema, string activationId)
    {
        var map = Confirmed.GetValue(dataSource, static _ => new ConcurrentDictionary<(string Schema, string ActivationId), byte>());
        map.TryAdd((schema, activationId), 1);
    }

    internal static async Task PreseedCatalogAsync(
        NpgsqlDataSource dataSource,
        DurableRecordStore store,
        WorkflowActivationCatalog? catalog,
        CancellationToken cancellationToken)
    {
        if (catalog is null || string.IsNullOrEmpty(store.SchemaName))
        {
            return;
        }

        string schema = store.SchemaName;
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var checkTable = new NpgsqlCommand("SELECT to_regclass('bifrost_allocation.coordinator_record') IS NOT NULL", connection))
        {
            if (await checkTable.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return;
            }
        }

        foreach (var activation in catalog.Activations)
        {
            var manifest = activation.Manifest;
            string activationId = manifest.Identity;
            var doc = new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson);
            string json = JsonSerializer.Serialize(doc, DurableDefaultJsonContext.Default.WorkflowActivationDocument);
            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.coordinator_record
                    (service_schema, record_kind, record_id, payload, updated_at)
                VALUES ($1, 'activation', $2, $3::jsonb, clock_timestamp())
                ON CONFLICT (service_schema, record_kind, record_id) DO NOTHING
                """,
                connection);
            cmd.Parameters.AddWithValue(schema);
            cmd.Parameters.AddWithValue(activationId);
            cmd.Parameters.AddWithValue(json);
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            MarkConfirmed(dataSource, schema, activationId);
        }
    }

    internal static async ValueTask<WorkflowRunDocument?> LoadRunWithCursorAsync(
        WorkflowTransactionContext context,
        Guid runId,
        CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref loadRunsWithCursorSelectCount);
        return await context.Documents.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
    }

    internal static ValueTask<WorkflowRunDocument?> LoadRunWithCursorAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        DurableRecordStore? store,
        Guid runId,
        CancellationToken cancellationToken)
    {
        _ = dataSource;
        _ = store;
        return LoadRunWithCursorAsync(context, runId, cancellationToken);
    }

    internal static async Task<Dictionary<Guid, WorkflowRunDocument>> LoadRunsWithCursorBatchAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        DurableRecordStore store,
        IReadOnlyCollection<Guid> runIds,
        CancellationToken cancellationToken)
    {
        _ = dataSource;
        _ = store;
        if (runIds.Count > 0)
        {
            Interlocked.Increment(ref loadRunsWithCursorSelectCount);
        }

        var runById = new Dictionary<Guid, WorkflowRunDocument>(runIds.Count);
        if (runIds.Count == 1)
        {
            Guid singleId = runIds.First();
            if (await context.Documents.LoadAsync<WorkflowRunDocument>(singleId, cancellationToken) is { } singleRun)
            {
                runById[singleRun.Id] = singleRun;
            }
        }
        else if (runIds.Count > 1)
        {
            var loadedRuns = await context.Documents.LoadManyAsync<WorkflowRunDocument>(runIds, cancellationToken);
            foreach (var runDoc in loadedRuns)
            {
                runById[runDoc.Id] = runDoc;
            }
        }

        return runById;
    }

    /// <remarks>An expired carrier may belong to a settled run or a later step. The carrier record distinguishes those cases.</remarks>
    internal static async Task<(WorkflowVisitDocument? Visit, AllocatorCarrier? Carrier, bool RunSettled)> TryReconstructDirectVisitAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        DurableRecordSession query,
        string schema,
        DispatchAddress address,
        Guid workId,
        WorkflowActivationCatalog? catalog,
        DurableDispatchRoutes? routes,
        CancellationToken cancellationToken,
        bool carrierOnly = false)
    {
        _ = dataSource;
        if (catalog is null || routes is null)
        {
            return default;
        }

        string? payloadText;
        string? operationKey;
        DateTimeOffset deadline;
        DateTimeOffset admittedAt;
        await using (var intentCmd = new NpgsqlCommand(
            """
            SELECT payload, operation_key, deadline, admitted_at
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4 AND work_id = $5
            """,
            transaction.Connection,
            transaction))
        {
            intentCmd.Parameters.AddWithValue(address.Tenant);
            intentCmd.Parameters.AddWithValue(address.InvocationId);
            intentCmd.Parameters.AddWithValue(address.Scope);
            intentCmd.Parameters.AddWithValue(address.Generation);
            intentCmd.Parameters.AddWithValue(workId);
            await using var reader = await intentCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken) || await reader.IsDBNullAsync(3, cancellationToken))
            {
                return default;
            }

            payloadText = reader.GetString(0);
            operationKey = reader.GetString(1);
            deadline = await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
            admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
        }

        var candidateRunIds = new List<Guid>();
        foreach (var activation in catalog.Activations)
        {
            foreach (var wf in activation.Coordinator.Workflows)
            {
                var candidateIdentity = new WorkflowRunIdentity(address.Tenant, address.Scope, address.Generation, wf.Key, activation.Manifest.GraphDigest);
                candidateRunIds.Add(WorkflowRunDocument.Key(candidateIdentity));
            }
        }

        var runs = await query.LoadManyAsync<WorkflowRunDocument>(candidateRunIds.Distinct(), cancellationToken);
        var scopedRuns = new List<WorkflowRunDocument>();
        foreach (var candidateRun in runs)
        {
            if (candidateRun.Run.Tenant == address.Tenant &&
                candidateRun.Run.Scope == address.Scope &&
                candidateRun.Run.Generation == address.Generation)
            {
                scopedRuns.Add(candidateRun);
            }
        }

        if (scopedRuns.Count == 0)
        {
            return default;
        }

        WorkflowRunDocument? matchedRun = null;
        Guid stepInvocation = address.InvocationId;
        Guid stepWorkId = workId;
        AllocatorCarrier? carrier = null;
        if (!string.IsNullOrEmpty(schema))
        {
            string[] runRecordIds = scopedRuns.Select(static run => run.Id.ToString("N", CultureInfo.InvariantCulture)).ToArray();
            await using var carrierCmd = new NpgsqlCommand(
                """
                SELECT run_id, payload::text
                FROM bifrost_allocation.coordinator_record
                WHERE service_schema = $1
                  AND record_kind = 'carrier'
                  AND record_id = ANY($2::text[])
                """,
                transaction.Connection,
                transaction);
            carrierCmd.Parameters.AddWithValue(schema);
            carrierCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = runRecordIds });
            await using var carrierReader = await carrierCmd.ExecuteReaderAsync(cancellationToken);
            while (await carrierReader.ReadAsync(cancellationToken))
            {
                if (await carrierReader.IsDBNullAsync(0, cancellationToken))
                {
                    continue;
                }

                Guid runId = carrierReader.GetGuid(0);
                var carrierRec = JsonSerializer.Deserialize(
                    carrierReader.GetString(1),
                    DurableDefaultJsonContext.Default.CarrierCursorRecord);
                if (carrierRec is null || carrierRec.Generation != address.Generation)
                {
                    continue;
                }

                int index = scopedRuns.FindIndex(run => run.Id == runId);
                if (index < 0)
                {
                    continue;
                }

                matchedRun = scopedRuns[index];
                bool carriedByThisRow = carrierRec.CarrierWorkId == workId;
                if (matchedRun.TerminalOutcome is not null)
                {
                    if (carriedByThisRow)
                    {
                        return (null, null, true);
                    }

                    continue;
                }

                if (carriedByThisRow &&
                    matchedRun.CurrentInvocation is null &&
                    matchedRun.NextNode is null)
                {
                    return (null, null, true);
                }

                if (carriedByThisRow &&
                    matchedRun.CurrentInvocation is { } current &&
                    carrierRec.CurrentInvocation == current &&
                    current != address.InvocationId &&
                    carrierRec.StepWorkId is { } recordedStepWork &&
                    carrierRec.StepPayload is { } recordedPayload &&
                    carrierRec.StepOperationKey is { } recordedOp &&
                    carrierRec.StepDeadline is { } recordedDeadline)
                {
                    stepInvocation = current;
                    stepWorkId = recordedStepWork;
                    payloadText = recordedPayload;
                    operationKey = recordedOp;
                    deadline = recordedDeadline;
                    carrier = new AllocatorCarrier(address.InvocationId, workId);
                }
            }
        }

        matchedRun = scopedRuns.Find(run => run.CurrentInvocation == stepInvocation);
        if (matchedRun is null ||
            (carrierOnly && carrier is null) ||
            matchedRun.TerminalOutcome is not null ||
            matchedRun.CurrentInvocation != stepInvocation ||
            matchedRun.NextNode is not { } nodeName ||
            matchedRun.CursorId is not { } cursorId ||
            matchedRun.Run.ActivationId is not { } activationId ||
            catalog.Find(activationId) is not { } pinnedActivation ||
            pinnedActivation.FindWorkflow(matchedRun.Run.Workflow) is not { } table ||
            !table.Nodes.TryGetValue(nodeName, out var nodeDef) ||
            nodeDef.Dispatch is not { Job: var jobKey })
        {
            return default;
        }

        var jobContract = pinnedActivation.Coordinator.Jobs.FirstOrDefault(j => j.Key == jobKey);
        if (jobContract is null)
        {
            return default;
        }

        var executable = pinnedActivation.Manifest.GetExecutable(jobKey);
        var inputBytes = ImmutableArray.Create(Encoding.UTF8.GetBytes(payloadText));
        var reconstructedIntent = new DispatchIntent(
            matchedRun.Run,
            nodeName,
            cursorId,
            stepInvocation,
            jobKey,
            jobContract.InputSchema,
            jobContract.ResultSchema,
            operationKey,
            deadline,
            inputBytes)
        {
            Executable = executable,
            ExecutionTimeout = nodeDef.Timeout,
            AuthoredRetry = nodeDef.Retry,
        };

        var visitDoc = routes.CreateVisit(reconstructedIntent, workClass: matchedRun.WorkClass);
        MarkReconstructedElidedVisit(query.DocumentStore, stepInvocation);
        var linked = (visitDoc with { PendingReserved = true })
            .LinkReceipt(new AllocationReceipt(stepInvocation, stepWorkId, admittedAt)) with
            {
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            };
        return (linked, carrier, false);
    }

    internal static async ValueTask<string?> ReadManifestJsonAsync(
        DurableRecordSession session,
        WorkflowRunDocument run,
        WorkflowActivationCatalog? catalog,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrEmpty(run.ActivationManifest))
        {
            return run.ActivationManifest;
        }

        if (run.Run.ActivationId is not { } activationId)
        {
            return null;
        }

        if (catalog?.Find(activationId) is { } active)
        {
            return active.Manifest.CanonicalJson;
        }

        var stored = await session.LoadAsync<WorkflowActivationDocument>(activationId, cancellationToken);
        return stored?.CanonicalJson;
    }

    internal static async ValueTask<bool> MatchesInitialStateAsync(
        DurableRecordSession session,
        WorkflowRunDocument existing,
        JsonElement candidateState,
        CancellationToken cancellationToken,
        string? service = null)
    {
        if (!string.IsNullOrEmpty(existing.InitialState))
        {
            return existing.InitialState == candidateState.GetRawText() ||
                JsonElement.DeepEquals(
                    JsonSerializer.Deserialize(existing.InitialState, DurableDefaultJsonContext.Default.JsonElement),
                    candidateState);
        }

        var seed = await session.LoadAsync<WorkflowRunSeedDocument>(existing.Id, cancellationToken);
        if (seed is not null)
        {
            return JsonElement.DeepEquals(seed.InitialState, candidateState);
        }

        if (existing.ProducerOrigin is not { } origin || service is null)
        {
            return false;
        }

        var job = new Bifrost.Contracts.JobKeyV1(service, existing.Run.Workflow.Name, existing.Run.Workflow.Version);
        var deliveryId = DurableStandaloneJobStore.DeliveryId(existing.Run.Tenant, "workflow", job, origin.DeliveryKey);
        var delivery = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(session.DocumentStore, deliveryId, cancellationToken);
        return delivery is not null && delivery.Run == existing.Run &&
            delivery.InitialState is { } initial && JsonElement.DeepEquals(initial, candidateState);
    }

    internal static WorkflowVisitDocument ReconcileVisit(
        WorkflowVisitDocument document,
        AllocationVisitSnapshot? observed,
        WorkflowRunDocument? run = null)
    {
        if (observed is null)
        {
            return document;
        }

        var visit = document.Visit;
        if (visit.WorkId is null && document.PendingReserved && observed.WorkId is { } grantedWorkId && grantedWorkId != Guid.Empty)
        {
            document = document with
            {
                Visit = visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = grantedWorkId },
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            };
            visit = document.Visit;
        }

        if (visit.Phase == DispatchPhase.AwaitingOutcome &&
            observed.CurrentOutcome is { } receipt &&
            receipt.Outcome.Kind != AllocationOutcomeKind.ReviewRequired &&
            document.Origin is null &&
            document.ForkArm is null &&
            document.CompensationOf is null &&
            run is not null &&
            run.Run == visit.Intent.Run &&
            (run.TerminalOutcome is not null ||
             run.CurrentInvocation != visit.Intent.InvocationId ||
             run.CursorId != visit.Intent.CursorId))
        {
            document = document with
            {
                Visit = visit with
                {
                    Phase = DispatchPhase.Completed,
                    LastOutcomeRevision = Math.Max(visit.LastOutcomeRevision, receipt.Revision),
                },
            };
        }

        return document;
    }
}

internal sealed record CarrierCursorRecord(
    long Generation,
    Guid? CurrentInvocation,
    Guid CarrierWorkId,
    Guid? StepWorkId,
    string? StepPayload,
    string? StepOperationKey,
    DateTimeOffset? StepDeadline);
