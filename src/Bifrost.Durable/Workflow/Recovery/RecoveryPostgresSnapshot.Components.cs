using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using BitFaster.Caching;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private const string ActivationInvalid = "snapshot-activation-invalid";
    private const int MaxCachedActivations = 256;
    private static readonly ICache<(string Scope, string Identity, string Graph), CachedActivation> VerifiedActivations =
        BoundedCache.Lfu<(string Scope, string Identity, string Graph), CachedActivation>(MaxCachedActivations);

    private static async Task<ImmutableArray<RecoveryComponentRequirement>> ReadComponentsAsync(NpgsqlTransaction snapshot,
        RecoverySnapshotWitness witness, CancellationToken cancellationToken)
    {
        var output = new HashSet<RecoveryComponentRequirement>();
        var activationJsonById = await ReadActivationDocumentsAsync(snapshot, witness.Enrollment.DocumentSchema, cancellationToken);
        await ReadLegacyKernelComponentsAsync(snapshot, witness.Enrollment, activationJsonById, output, cancellationToken);

        var programs = await ReadPublishedProgramsAsync(snapshot, witness.Enrollment.DocumentSchema, cancellationToken);
        if (programs.Length > 0 && !witness.Enrollment.InventorySchemas.Contains("bifrost_server", StringComparer.Ordinal))
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        output.UnionWith(programs);

        var migrationState = await ReadMigrationStateAsync(snapshot, witness.Enrollment.InventorySchemas, cancellationToken);
        output.Add(new($"database:{witness.Target.Position.SystemIdentifier}", RecoveryReferenceKind.MigrationManifest,
            "migration-state-v1", Digest(migrationState), migrationState));
        return [.. output.OrderBy(value => value.Scope, StringComparer.Ordinal).ThenBy(value => value.Kind)
            .ThenBy(value => value.Component, StringComparer.Ordinal).ThenBy(value => value.Sha256, StringComparer.Ordinal)];
    }

    private static async Task ReadLegacyKernelComponentsAsync(
        NpgsqlTransaction snapshot,
        RecoverySnapshotEnrollment enrollment,
        Dictionary<string, string> activationJsonById,
        HashSet<RecoveryComponentRequirement> output,
        CancellationToken cancellationToken)
    {
        await using var kernelExists = Command(snapshot, "SELECT to_regclass('bifrost_server.workflow_run') IS NOT NULL");
        if (await kernelExists.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return;
        }

        bool serverSchemaEnrolled = enrollment.InventorySchemas.Contains("bifrost_server", StringComparer.Ordinal);
        var seenRuns = new HashSet<(string Scope, string ActivationId, string GraphDigest)>();
        await using var kernelCmd = Command(
            snapshot,
            "SELECT DISTINCT tenant, deployment_id, graph_digest FROM bifrost_server.workflow_run WHERE service_schema = $1 AND format <> 4 AND deployment_id NOT LIKE 'program:%'");
        PgParamBuilder.For(kernelCmd.Parameters).Text(enrollment.DocumentSchema);
        await using var kRows = await kernelCmd.ExecuteReaderAsync(cancellationToken);
        while (await kRows.ReadAsync(cancellationToken))
        {
            if (!serverSchemaEnrolled)
            {
                throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
            }

            string tenant = kRows.GetString(0);
            string activationId = kRows.GetString(1);
            string graphDigest = kRows.GetString(2);
            if (!seenRuns.Add((tenant, activationId, graphDigest)))
            {
                continue;
            }

            var batch = ReadActivationByIdentity(tenant, activationId, graphDigest, null, activationJsonById);
            output.UnionWith(batch);
        }
    }

    /// <summary>
    /// Lists the published programs that the service needs at the recovery point (task 4.2): each program that a pointer of
    /// the service selects, and each program that a run of the service pins. A requirement names the tenant as its scope
    /// and the SHA-256 of the stored bytes as its digest, so the retained copy must have the same bytes.
    /// </summary>
    /// <remarks>
    /// The key of a program is the SHA-256 of its bytes, and the store refuses other bytes. A snapshot whose program bytes
    /// no longer match their key, for example after a damaged restore, fails with <c>snapshot-program-invalid</c>, and so
    /// does a pinned run whose program is missing. A database with no program table lists nothing.
    /// </remarks>
    internal static async Task<ImmutableArray<RecoveryComponentRequirement>> ReadPublishedProgramsAsync(
        NpgsqlTransaction snapshot, string serviceSchema, CancellationToken cancellationToken)
    {
        const string diagnostic = "snapshot-program-invalid";
        await using (var exists = Command(snapshot, "SELECT to_regclass('bifrost_server.portable_program') IS NOT NULL"))
        {
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return [];
            }
        }

        await using var command = Command(snapshot, """
            WITH needed AS (
                SELECT p.tenant, p.graph_digest FROM bifrost_server.portable_program_pointer AS p WHERE p.service_schema = $1
                UNION
                SELECT r.tenant, r.graph_digest FROM bifrost_server.workflow_run AS r WHERE r.service_schema = $1 AND r.format = 4
                UNION
                SELECT r.tenant, r.graph_digest
                FROM bifrost_server.workflow_run AS r
                JOIN bifrost_server.portable_program AS pp0 ON pp0.tenant = r.tenant AND pp0.graph_digest = r.graph_digest
                WHERE r.service_schema = $1
                  AND r.status NOT IN ('Completed', 'Succeeded', 'Failed', 'Cancelled')
            )
            SELECT n.tenant, n.graph_digest, pp.program
            FROM needed AS n
            LEFT JOIN bifrost_server.portable_program AS pp ON pp.tenant = n.tenant AND pp.graph_digest = n.graph_digest
            ORDER BY n.tenant, n.graph_digest
            """);
        PgParamBuilder.For(command.Parameters).Text(serviceSchema);
        var programs = ImmutableArray.CreateBuilder<RecoveryComponentRequirement>();
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            var pg = PgRowReader.Over(rows);
            string tenant = pg.String(0);
            string key = pg.String(1);
            if (pg.IsNull(2))
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant, RecoveryReferenceKind.PublishedProgram);
            }

            string digest = Convert.ToHexStringLower(SHA256.HashData(pg.Bytes(2)));
            if (!string.Equals(digest, key, StringComparison.Ordinal))
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant, RecoveryReferenceKind.PublishedProgram);
            }

            programs.Add(new(tenant, RecoveryReferenceKind.PublishedProgram, "program:" + key, digest));
        }

        return programs.ToImmutable();
    }

    private static async Task<Dictionary<string, string>> ReadActivationDocumentsAsync(
        NpgsqlTransaction snapshot,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        await using var sqlExists = Command(snapshot, "SELECT to_regclass('bifrost_server.workflow_activation') IS NOT NULL");
        if (await sqlExists.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return map;
        }

        await using var sqlCmd = Command(
            snapshot,
            "SELECT activation_id, canonical_json FROM bifrost_server.workflow_activation WHERE service_schema = $1");
        PgParamBuilder.For(sqlCmd.Parameters).Text(serviceSchema);
        await using var sqlRows = await sqlCmd.ExecuteReaderAsync(cancellationToken);
        while (await sqlRows.ReadAsync(cancellationToken))
        {
            map[sqlRows.GetString(0)] = sqlRows.GetString(1);
        }

        return map;
    }

    internal static async Task ReadTerminalSchemasAsync(NpgsqlTransaction snapshot, string documentSchema,
        ImmutableArray<RecoveryComponentRequirement> definitions, ImmutableHashSet<string>.Builder schemas, CancellationToken cancellationToken)
    {
        const string diagnostic = "terminal-receipt-uncovered";
        if (!Identifier().IsMatch(documentSchema))
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        bool hasSqlTable;
        await using (var sqlExists = Command(snapshot, "SELECT to_regclass('bifrost_server.workflow_emission_receipt') IS NOT NULL"))
        {
            hasSqlTable = await sqlExists.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (!hasSqlTable)
        {
            if (definitions.Any(d => d.Kind == RecoveryReferenceKind.SchemaReader &&
                d.Component.EndsWith(":coordinatorReaders:" + Services.TerminalEmission.ReceiptSchema, StringComparison.Ordinal)))
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            return;
        }

        var readers = definitions.Where(d => d.Kind == RecoveryReferenceKind.SchemaReader)
            .Select(d => (d.Scope, d.Component, d.Sha256)).ToHashSet();

        await using var sqlCommand = Command(
            snapshot,
            "SELECT emission_id, payload::text FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1");
        PgParamBuilder.For(sqlCommand.Parameters).Text(documentSchema);
        await VerifyEmissionReceiptRowsAsync(sqlCommand, diagnostic, readers, schemas, cancellationToken);
    }

    private static async Task VerifyEmissionReceiptRowsAsync(
        NpgsqlCommand command,
        string diagnostic,
        HashSet<(string Scope, string Component, string Sha256)> readers,
        ImmutableHashSet<string>.Builder schemas,
        CancellationToken cancellationToken)
    {
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            var receipt = DeserializeEmissionReceipt(rows.GetString(1), diagnostic);
            if (receipt?.Completion is not { } completion || completion.Workflow is null || !RecoveryReference.IsSha256(completion.ActivationId) ||
                !RecoveryReference.IsSha256(completion.GraphDigest) || string.IsNullOrWhiteSpace(completion.Tenant) ||
                string.IsNullOrWhiteSpace(completion.Scope) || completion.Generation <= 0 ||
                string.IsNullOrEmpty(completion.End) || completion.Revision <= 0 || completion.EmissionId != receipt.Id ||
                receipt.MessageVersion < 1 || receipt.Id != rows.GetGuid(0) || receipt.Payload is null || Digest(receipt.Payload) != receipt.PayloadDigest ||
                !readers.Contains((completion.Tenant, $"{completion.ActivationId}:coordinatorReaders:{receipt.Schema}", receipt.CodecDigest)))
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            var run = new WorkflowRunIdentity(completion.Tenant, completion.Scope, completion.Generation, completion.Workflow, completion.GraphDigest)
                { ActivationId = completion.ActivationId };
            if (WorkflowRunDocument.Key(run) != completion.RunId || WorkflowEmissionReceipt.Key(run, completion.Revision, completion.End, receipt.Arm) != receipt.Id)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            schemas.Add(receipt.Schema);
        }
    }

    private static WorkflowEmissionReceipt? DeserializeEmissionReceipt(string json, string diagnostic)
    {
        try
        {
            return JsonSerializer.Deserialize(json, DurableWebJsonContext.Default.WorkflowEmissionReceipt);
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }
    }

    private sealed record PinnedResult(DispatchAddress Address, string ActivationId, string ResultSchema);

    private static async Task<Dictionary<(string Tenant, Guid WorkId), PinnedResult>> ReadPinnedVisitsAsync(
        NpgsqlTransaction tx,
        string serviceSchema,
        ImmutableArray<RecoveryComponentRequirement> definitions,
        CancellationToken cancellationToken)
    {
        const string diagnostic = "visit-activation-uncovered";
        var known = definitions.Select(value => (value.Scope, value.Kind, value.Component, value.Sha256)).ToHashSet();
        var intentWorkIds = await ReadAllocatedIntentWorkIdsAsync(tx, cancellationToken);

        var results = new Dictionary<(string Tenant, Guid WorkId), PinnedResult>();
        await using var command = Command(tx, "SELECT payload FROM bifrost_allocation.visit_record WHERE service_schema = $1");
        PgParamBuilder.For(command.Parameters).Text(serviceSchema);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            byte[] utf8 = PgRowReader.Over(rows).Utf8Bytes(0);
            var parsed = ParsePinnedVisitUtf8(utf8, diagnostic);
            string key = string.Create(CultureInfo.InvariantCulture, $"{parsed.ActivationId}:worker:{parsed.JobName}:{parsed.JobVersion}");
            if (!known.Contains((parsed.Address.Tenant, RecoveryReferenceKind.ActivationManifest, parsed.ActivationId, parsed.ActivationId))
                || !known.Contains((parsed.Address.Tenant, RecoveryReferenceKind.WorkerExecutable, key, parsed.ArtifactDigest))
                || !known.Contains((parsed.Address.Tenant, RecoveryReferenceKind.WorkerHandler, $"{key}:handler:{parsed.Handler}", parsed.HandlerDigest))
                || !known.Contains((parsed.Address.Tenant, RecoveryReferenceKind.SchemaReader, $"{key}:input", parsed.InputReaderDigest))
                || !known.Contains((parsed.Address.Tenant, RecoveryReferenceKind.SchemaReader, $"{key}:result", parsed.ResultReaderDigest)))
            {
                throw new RecoveryAssemblyFailure(diagnostic, parsed.Address.Tenant);
            }

            Guid? resolvedWorkId = parsed.WorkId;
            if (resolvedWorkId is null && intentWorkIds.TryGetValue((parsed.Address.Tenant, parsed.Address.InvocationId), out var fallbackWork))
            {
                resolvedWorkId = fallbackWork;
            }

            if (resolvedWorkId is { } pinnedWork &&
                !results.TryAdd((parsed.Address.Tenant, pinnedWork), new(parsed.Address, parsed.ActivationId, parsed.ResultSchema)))
            {
                throw new RecoveryAssemblyFailure(diagnostic, parsed.Address.Tenant);
            }
        }

        return results;
    }

    private readonly record struct ParsedPinnedVisit(
        DispatchAddress Address,
        string ActivationId,
        string ResultSchema,
        string JobName,
        int JobVersion,
        string Handler,
        string ArtifactDigest,
        string HandlerDigest,
        string InputReaderDigest,
        string ResultReaderDigest,
        Guid? WorkId);

    private static ParsedPinnedVisit ParsePinnedVisitUtf8(ReadOnlySpan<byte> utf8, string diagnostic)
    {
        try
        {
            return ParsePinnedVisitCore(utf8, diagnostic);
        }
        catch (JsonException)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }
    }

    private static ParsedPinnedVisit ParsePinnedVisitCore(ReadOnlySpan<byte> utf8, string diagnostic)
    {
        var reader = new Utf8JsonReader(utf8);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        ParsedPinnedVisit? found = null;
        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (!NameEquals(ref reader, "Visit"u8, "visit"u8))
            {
                reader.Skip();
                continue;
            }

            if (found is not null)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            found = ReadVisitObjectUtf8(ref reader, diagnostic);
        }

        if (reader.Read())
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return found ?? throw new RecoveryAssemblyFailure(diagnostic);
    }

    private static ParsedPinnedVisit ReadVisitObjectUtf8(ref Utf8JsonReader reader, string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        bool sawWorkId = false;
        Guid? workId = null;
        ParsedVisitIntent? intent = null;

        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (NameEquals(ref reader, "WorkId"u8, "workId"u8))
            {
                if (sawWorkId || !reader.Read())
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                sawWorkId = true;
                if (reader.TokenType == JsonTokenType.Null)
                {
                    continue;
                }

                if (reader.TokenType != JsonTokenType.String || !reader.TryGetGuid(out Guid parsedWork) || parsedWork == Guid.Empty)
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                workId = parsedWork;
                continue;
            }

            if (NameEquals(ref reader, "Intent"u8, "intent"u8))
            {
                if (intent is not null)
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                intent = ReadVisitIntentUtf8(ref reader, diagnostic);
                continue;
            }

            reader.Skip();
        }

        if (intent is not { } parsed)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return new(
            parsed.Address,
            parsed.ActivationId,
            parsed.ResultSchema,
            parsed.JobName,
            parsed.JobVersion,
            parsed.Handler,
            parsed.ArtifactDigest,
            parsed.HandlerDigest,
            parsed.InputReaderDigest,
            parsed.ResultReaderDigest,
            workId);
    }

    private readonly record struct ParsedVisitIntent(
        DispatchAddress Address,
        string ActivationId,
        string ResultSchema,
        string JobName,
        int JobVersion,
        string Handler,
        string ArtifactDigest,
        string HandlerDigest,
        string InputReaderDigest,
        string ResultReaderDigest);

    private static ParsedVisitIntent ReadVisitIntentUtf8(ref Utf8JsonReader reader, string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        (string Tenant, string Scope, long Generation, string ActivationId)? run = null;
        (string Name, int Version)? job = null;
        (string Handler, string Artifact, string HandlerDigest, string InputReader, string ResultReader)? exec = null;
        Guid? invocationId = null;
        string? resultSchema = null;

        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            ReadVisitIntentField(ref reader, diagnostic, ref run, ref job, ref exec, ref invocationId, ref resultSchema);
        }

        if (run is not { } r || job is not { } j || exec is not { } e || invocationId is null || string.IsNullOrEmpty(resultSchema))
        {
            throw new RecoveryAssemblyFailure(diagnostic, run?.Tenant);
        }

        return new(
            new DispatchAddress(r.Tenant, r.Scope, r.Generation, invocationId.Value),
            r.ActivationId,
            resultSchema,
            j.Name,
            j.Version,
            e.Handler,
            e.Artifact,
            e.HandlerDigest,
            e.InputReader,
            e.ResultReader);
    }

    private static void ReadVisitIntentField(
        ref Utf8JsonReader reader,
        string diagnostic,
        ref (string Tenant, string Scope, long Generation, string ActivationId)? run,
        ref (string Name, int Version)? job,
        ref (string Handler, string Artifact, string HandlerDigest, string InputReader, string ResultReader)? exec,
        ref Guid? invocationId,
        ref string? resultSchema)
    {
        if (NameEquals(ref reader, "Run"u8, "run"u8))
        {
            if (run is not null)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            run = ReadVisitRunUtf8(ref reader, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Job"u8, "job"u8))
        {
            if (job is not null)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            job = ReadVisitJobUtf8(ref reader, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Executable"u8, "executable"u8))
        {
            if (exec is not null)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            exec = ReadVisitExecutableUtf8(ref reader, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "InvocationId"u8, "invocationId"u8))
        {
            invocationId = ReadUniqueNonEmptyGuid(ref reader, invocationId, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "ResultSchema"u8, "resultSchema"u8))
        {
            resultSchema = ReadUniqueString(ref reader, resultSchema, diagnostic);
            return;
        }

        reader.Skip();
    }

    private static (string Tenant, string Scope, long Generation, string ActivationId) ReadVisitRunUtf8(ref Utf8JsonReader reader, string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        string? tenant = null;
        string? scope = null;
        long? generation = null;
        string? activationId = null;

        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (NameEquals(ref reader, "Tenant"u8, "tenant"u8))
            {
                tenant = ReadUniqueString(ref reader, tenant, diagnostic);
            }
            else if (NameEquals(ref reader, "Scope"u8, "scope"u8))
            {
                scope = ReadUniqueString(ref reader, scope, diagnostic);
            }
            else if (NameEquals(ref reader, "Generation"u8, "generation"u8))
            {
                generation = ReadUniquePositiveInt64(ref reader, generation, diagnostic);
            }
            else if (NameEquals(ref reader, "ActivationId"u8, "activationId"u8))
            {
                activationId = ReadUniqueString(ref reader, activationId, diagnostic);
            }
            else
            {
                reader.Skip();
            }
        }

        if (string.IsNullOrEmpty(tenant) || string.IsNullOrEmpty(scope) || generation is null || string.IsNullOrEmpty(activationId))
        {
            throw new RecoveryAssemblyFailure(diagnostic, tenant);
        }

        return (tenant, scope, generation.Value, activationId);
    }

    private static (string Name, int Version) ReadVisitJobUtf8(ref Utf8JsonReader reader, string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        string? name = null;
        int? version = null;
        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (NameEquals(ref reader, "Name"u8, "name"u8))
            {
                name = ReadUniqueString(ref reader, name, diagnostic);
            }
            else if (NameEquals(ref reader, "Version"u8, "version"u8))
            {
                version = ReadUniquePositiveInt32(ref reader, version, diagnostic);
            }
            else
            {
                reader.Skip();
            }
        }

        if (string.IsNullOrEmpty(name) || version is null)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return (name, version.Value);
    }

    private static (string Handler, string Artifact, string HandlerDigest, string InputReader, string ResultReader) ReadVisitExecutableUtf8(
        ref Utf8JsonReader reader,
        string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        string? handler = null;
        string? artifact = null;
        string? handlerDigest = null;
        string? inputReader = null;
        string? resultReader = null;

        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (NameEquals(ref reader, "Handler"u8, "handler"u8))
            {
                handler = ReadUniqueString(ref reader, handler, diagnostic);
            }
            else if (NameEquals(ref reader, "ArtifactDigest"u8, "artifactDigest"u8))
            {
                artifact = ReadUniqueString(ref reader, artifact, diagnostic);
            }
            else if (NameEquals(ref reader, "HandlerDigest"u8, "handlerDigest"u8))
            {
                handlerDigest = ReadUniqueString(ref reader, handlerDigest, diagnostic);
            }
            else if (NameEquals(ref reader, "InputReaderDigest"u8, "inputReaderDigest"u8))
            {
                inputReader = ReadUniqueString(ref reader, inputReader, diagnostic);
            }
            else if (NameEquals(ref reader, "ResultReaderDigest"u8, "resultReaderDigest"u8))
            {
                resultReader = ReadUniqueString(ref reader, resultReader, diagnostic);
            }
            else
            {
                reader.Skip();
            }
        }

        if (string.IsNullOrEmpty(handler) || string.IsNullOrEmpty(artifact) || string.IsNullOrEmpty(handlerDigest)
            || string.IsNullOrEmpty(inputReader) || string.IsNullOrEmpty(resultReader))
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return (handler, artifact, handlerDigest, inputReader, resultReader);
    }

    private static async Task<Dictionary<(string Tenant, Guid InvocationId), Guid>> ReadAllocatedIntentWorkIdsAsync(
        NpgsqlTransaction tx,
        CancellationToken cancellationToken)
    {
        var intentWorkIds = new Dictionary<(string Tenant, Guid InvocationId), Guid>();
        await using var intentCmd = Command(tx, "SELECT tenant, invocation_id, work_id FROM bifrost_allocation.intent WHERE work_id IS NOT NULL");
        await using var intentRows = await intentCmd.ExecuteReaderAsync(cancellationToken);
        while (await intentRows.ReadAsync(cancellationToken))
        {
            string tenant = intentRows.GetString(0);
            Guid invocationId = intentRows.GetGuid(1);
            Guid workId = intentRows.GetGuid(2);
            intentWorkIds[(tenant, invocationId)] = workId;
        }

        return intentWorkIds;
    }

    private static RecoveryComponentRequirement[] ReadActivationByIdentity(
        string scope,
        string identity,
        string graph,
        string? inlineManifest,
        Dictionary<string, string> activationJsonById)
    {
        if (string.IsNullOrWhiteSpace(scope) || string.IsNullOrWhiteSpace(identity) || string.IsNullOrWhiteSpace(graph))
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid);
        }

        string json = ResolveActivationManifestJson(scope, identity, inlineManifest, activationJsonById);

        var key = (scope, identity, graph);
        if (VerifiedActivations.TryGet(key, out var cached)
            && string.Equals(cached.Json, json, StringComparison.Ordinal))
        {
            return cached.Components;
        }

        int maxBytes = Encoding.UTF8.GetMaxByteCount(json.Length);
        using var leased = PooledArrayLease<byte>.Rent(maxBytes);
        int written = Encoding.UTF8.GetBytes(json, leased.Span);
        ReadOnlySpan<byte> manifestUtf8 = leased.Span[..written];
        if (!CanonicalJsonDigest.MatchesBytesHex(manifestUtf8, identity))
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        var components = ParseActivationManifestUtf8(manifestUtf8, json, scope, identity, graph);
        VerifiedActivations.AddOrUpdate(key, new CachedActivation(json, components));
        return components;
    }

    private static RecoveryComponentRequirement[] ParseActivationManifestUtf8(
        ReadOnlySpan<byte> utf8,
        string json,
        string scope,
        string identity,
        string graph)
    {
        if (!RecoveryReference.IsSha256(graph))
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        try
        {
            var reader = new Utf8JsonReader(utf8);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            var list = new List<RecoveryComponentRequirement>(16)
            {
                new(scope, RecoveryReferenceKind.ActivationManifest, identity, identity, json),
            };
            int? formatVersion = null;
            string? manifestGraph = null;
            bool sawSettings = false;
            string? coordinatorArtifact = null;
            bool sawBindings = false;
            bool sawReaders = false;
            bool sawWorkers = false;

            while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
            {
                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
                }

                ReadActivationManifestField(
                    ref reader,
                    scope,
                    identity,
                    list,
                    ref formatVersion,
                    ref manifestGraph,
                    ref sawSettings,
                    ref coordinatorArtifact,
                    ref sawBindings,
                    ref sawReaders,
                    ref sawWorkers);
            }

            if (formatVersion != 1 || manifestGraph != graph || !sawSettings || string.IsNullOrEmpty(coordinatorArtifact)
                || !sawBindings || !sawReaders || !sawWorkers)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            list.Add(Component(scope, RecoveryReferenceKind.CoordinatorExecutable, $"{identity}:coordinator", coordinatorArtifact));
            return list.ToArray();
        }
        catch (JsonException)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }
    }

    private static void ReadActivationManifestField(
        ref Utf8JsonReader reader,
        string scope,
        string identity,
        List<RecoveryComponentRequirement> list,
        ref int? formatVersion,
        ref string? manifestGraph,
        ref bool sawSettings,
        ref string? coordinatorArtifact,
        ref bool sawBindings,
        ref bool sawReaders,
        ref bool sawWorkers)
    {
        if (reader.ValueTextEquals("formatVersion"u8))
        {
            formatVersion = ReadUniquePositiveInt32(ref reader, formatVersion, ActivationInvalid);
            return;
        }

        if (reader.ValueTextEquals("graphDigest"u8))
        {
            manifestGraph = ReadUniqueString(ref reader, manifestGraph, ActivationInvalid);
            return;
        }

        if (reader.ValueTextEquals("settings"u8))
        {
            if (sawSettings || !reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            sawSettings = true;
            reader.Skip();
            return;
        }

        if (reader.ValueTextEquals("coordinatorArtifact"u8))
        {
            coordinatorArtifact = ReadUniqueString(ref reader, coordinatorArtifact, ActivationInvalid);
            return;
        }

        if (reader.ValueTextEquals("coordinatorBindings"u8))
        {
            if (sawBindings)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope, RecoveryReferenceKind.CoordinatorBinding);
            }

            sawBindings = true;
            ReadComponentMapUtf8(ref reader, list, "coordinatorBindings", scope, identity, RecoveryReferenceKind.CoordinatorBinding);
            return;
        }

        if (reader.ValueTextEquals("coordinatorReaders"u8))
        {
            if (sawReaders)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope, RecoveryReferenceKind.SchemaReader);
            }

            sawReaders = true;
            ReadComponentMapUtf8(ref reader, list, "coordinatorReaders", scope, identity, RecoveryReferenceKind.SchemaReader);
            return;
        }

        if (reader.ValueTextEquals("workers"u8))
        {
            if (sawWorkers)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            sawWorkers = true;
            ReadWorkersArrayUtf8(ref reader, list, scope, identity);
            return;
        }

        reader.Skip();
    }

    private static void ReadComponentMapUtf8(
        ref Utf8JsonReader reader,
        List<RecoveryComponentRequirement> destination,
        string property,
        string scope,
        string identity,
        RecoveryReferenceKind kind)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);
        }

        var names = new HashSet<string>(StringComparer.Ordinal);
        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);
            }

            string? entryName = reader.GetString();
            if (string.IsNullOrWhiteSpace(entryName) || !names.Add(entryName)
                || !reader.Read() || reader.TokenType != JsonTokenType.String
                || reader.GetString() is not { Length: > 0 } digest)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);
            }

            destination.Add(Component(scope, kind, $"{identity}:{property}:{entryName}", digest));
        }
    }

    private static void ReadWorkersArrayUtf8(
        ref Utf8JsonReader reader,
        List<RecoveryComponentRequirement> destination,
        string scope,
        string identity)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        var jobs = new HashSet<(string Name, int Version)>();
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            if (reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            ReadWorkerEntryUtf8(ref reader, destination, jobs, scope, identity);
        }
    }

    private static void ReadWorkerEntryUtf8(
        ref Utf8JsonReader reader,
        List<RecoveryComponentRequirement> destination,
        HashSet<(string Name, int Version)> jobs,
        string scope,
        string identity)
    {
        string? job = null;
        int? version = null;
        string? artifactDigest = null;
        string? handler = null;
        string? handlerDigest = null;
        string? inputDigest = null;
        string? resultDigest = null;

        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            if (reader.ValueTextEquals("job"u8))
            {
                job = ReadUniqueString(ref reader, job, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("version"u8))
            {
                version = ReadUniquePositiveInt32(ref reader, version, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("artifactDigest"u8))
            {
                artifactDigest = ReadUniqueString(ref reader, artifactDigest, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("handler"u8))
            {
                handler = ReadUniqueString(ref reader, handler, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("handlerDigest"u8))
            {
                handlerDigest = ReadUniqueString(ref reader, handlerDigest, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("inputReaderDigest"u8))
            {
                inputDigest = ReadUniqueString(ref reader, inputDigest, ActivationInvalid);
            }
            else if (reader.ValueTextEquals("resultReaderDigest"u8))
            {
                resultDigest = ReadUniqueString(ref reader, resultDigest, ActivationInvalid);
            }
            else
            {
                reader.Skip();
            }
        }

        if (string.IsNullOrEmpty(job) || version is null || !jobs.Add((job, version.Value))
            || string.IsNullOrEmpty(artifactDigest) || string.IsNullOrEmpty(handler)
            || string.IsNullOrEmpty(handlerDigest) || string.IsNullOrEmpty(inputDigest)
            || string.IsNullOrEmpty(resultDigest))
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        string workerKey = string.Create(CultureInfo.InvariantCulture, $"{identity}:worker:{job}:{version.Value}");
        destination.Add(Component(scope, RecoveryReferenceKind.WorkerExecutable, workerKey, artifactDigest));
        destination.Add(Component(scope, RecoveryReferenceKind.WorkerHandler, $"{workerKey}:handler:{handler}", handlerDigest));
        destination.Add(Component(scope, RecoveryReferenceKind.SchemaReader, $"{workerKey}:input", inputDigest));
        destination.Add(Component(scope, RecoveryReferenceKind.SchemaReader, $"{workerKey}:result", resultDigest));
    }

    private static string ResolveActivationManifestJson(
        string scope,
        string identity,
        string? inlineManifest,
        Dictionary<string, string> activationJsonById)
    {
        if (!string.IsNullOrEmpty(inlineManifest))
        {
            return inlineManifest;
        }

        if (activationJsonById.TryGetValue(identity, out var storedManifest) && storedManifest.Length > 0)
        {
            return storedManifest;
        }

        throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
    }

    private static RecoveryComponentRequirement Component(string scope, RecoveryReferenceKind kind, string identity, string digest) =>
        RecoveryReference.IsSha256(digest) ? new(scope, kind, identity, digest) : throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);

    private static string Digest(string value) => Utf8Sha256.HexLower(value);

    private sealed record CachedActivation(string Json, RecoveryComponentRequirement[] Components);
}
