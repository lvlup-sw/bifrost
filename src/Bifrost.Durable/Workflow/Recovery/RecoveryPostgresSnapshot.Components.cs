using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private const string ActivationInvalid = "snapshot-activation-invalid";
    private const int MaxCachedActivations = 256;
    private static readonly ConcurrentDictionary<(string Scope, string Identity, string Graph), CachedActivation> VerifiedActivations = new();

    [ThreadStatic]
    private static CachedActivation? lastVerifiedActivation;

    private static async Task<ImmutableArray<RecoveryComponentRequirement>> ReadComponentsAsync(NpgsqlTransaction snapshot,
        RecoverySnapshotWitness witness, CancellationToken cancellationToken)
    {
        var output = new HashSet<RecoveryComponentRequirement>();
        var activationJsonById = await ReadActivationDocumentsAsync(snapshot, witness.Enrollment.DocumentSchema, cancellationToken);
        IEnumerable<RecoveryComponentRequirement>? previousBatch = null;
        await using (var command = Command(
            snapshot,
            "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = 'run'"))
        {
            command.Parameters.AddWithValue(witness.Enrollment.DocumentSchema);
            await using var rows = await command.ExecuteReaderAsync(cancellationToken);
            while (await rows.ReadAsync(cancellationToken))
            {
                using var document = Parse(rows.GetString(0), ActivationInvalid);
                var batch = ReadActivationWithLookup(document.RootElement, activationJsonById);
                if (ReferenceEquals(batch, previousBatch))
                {
                    continue;
                }

                previousBatch = batch;
                foreach (var component in batch)
                {
                    output.Add(component);
                }
            }
        }

        await using (var kernelExists = Command(snapshot, "SELECT to_regclass('bifrost_server.workflow_run') IS NOT NULL"))
        {
            if (await kernelExists.ExecuteScalarAsync(cancellationToken) is true)
            {
                bool serverSchemaEnrolled = witness.Enrollment.InventorySchemas.Contains("bifrost_server", StringComparer.Ordinal);
                await using var kernelCmd = Command(
                    snapshot,
                    "SELECT DISTINCT tenant, deployment_id, graph_digest FROM bifrost_server.workflow_run WHERE service_schema = $1 AND format <> 4 AND deployment_id NOT LIKE 'program:%'");
                kernelCmd.Parameters.AddWithValue(witness.Enrollment.DocumentSchema);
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
                    var batch = ReadActivationByIdentity(tenant, activationId, graphDigest, null, activationJsonById);
                    foreach (var component in batch)
                    {
                        output.Add(component);
                    }
                }
            }
        }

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
        command.Parameters.AddWithValue(serviceSchema);
        var programs = ImmutableArray.CreateBuilder<RecoveryComponentRequirement>();
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            string tenant = rows.GetString(0);
            string key = rows.GetString(1);
            if (await rows.IsDBNullAsync(2, cancellationToken))
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant, RecoveryReferenceKind.PublishedProgram);
            }

            string digest = Convert.ToHexStringLower(SHA256.HashData(await rows.GetFieldValueAsync<byte[]>(2, cancellationToken)));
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
        await using (var sqlExists = Command(snapshot, "SELECT to_regclass('bifrost_server.workflow_activation') IS NOT NULL"))
        {
            if (await sqlExists.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var sqlCmd = Command(
                    snapshot,
                    "SELECT activation_id, canonical_json FROM bifrost_server.workflow_activation WHERE service_schema = $1");
                sqlCmd.Parameters.AddWithValue(serviceSchema);
                await using var sqlRows = await sqlCmd.ExecuteReaderAsync(cancellationToken);
                while (await sqlRows.ReadAsync(cancellationToken))
                {
                    map[sqlRows.GetString(0)] = sqlRows.GetString(1);
                }
            }
        }

        await using var command = Command(
            snapshot,
            "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = 'activation'");
        command.Parameters.AddWithValue(serviceSchema);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            using var doc = Parse(rows.GetString(0), ActivationInvalid);
            string id = ReadText(doc.RootElement, "Id", ActivationInvalid, insensitive: true);
            string canonical = ReadText(doc.RootElement, "CanonicalJson", ActivationInvalid, insensitive: true);
            map[id] = canonical;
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
        sqlCommand.Parameters.AddWithValue(documentSchema);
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
            WorkflowEmissionReceipt? receipt;
            try
            {
                receipt = JsonSerializer.Deserialize(
                    rows.GetString(1), DurableWebJsonContext.Default.WorkflowEmissionReceipt);
            }
            catch (Exception error) when (error is JsonException or ArgumentException)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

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

    private sealed record PinnedResult(DispatchAddress Address, string ActivationId, string ResultSchema);

    private static async Task<Dictionary<(string Tenant, Guid WorkId), PinnedResult>> ReadPinnedVisitsAsync(
        NpgsqlTransaction tx,
        string serviceSchema,
        ImmutableArray<RecoveryComponentRequirement> definitions,
        CancellationToken cancellationToken)
    {
        const string diagnostic = "visit-activation-uncovered";
        var known = definitions.Select(value => (value.Scope, value.Kind, value.Component, value.Sha256)).ToHashSet();
        var intentWorkIds = new Dictionary<(string Tenant, Guid InvocationId), Guid>();
        await using (var intentCmd = Command(tx, "SELECT tenant, invocation_id, work_id FROM bifrost_allocation.intent WHERE work_id IS NOT NULL"))
        await using (var intentRows = await intentCmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await intentRows.ReadAsync(cancellationToken))
            {
                string tenant = intentRows.GetString(0);
                Guid invocationId = intentRows.GetGuid(1);
                Guid workId = intentRows.GetGuid(2);
                intentWorkIds[(tenant, invocationId)] = workId;
            }
        }

        var results = new Dictionary<(string Tenant, Guid WorkId), PinnedResult>();
        await using var command = Command(tx, "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1");
        command.Parameters.AddWithValue(serviceSchema);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            using var document = Parse(rows.GetString(0), diagnostic);
            var visit = ReadMember(document.RootElement, "Visit", diagnostic, insensitive: true);
            var intent = ReadMember(visit, "Intent", diagnostic, insensitive: true);
            var run = ReadMember(intent, "Run", diagnostic, insensitive: true);
            string tenant = ReadText(run, "Tenant", diagnostic, insensitive: true);
            string activationId = ReadText(run, "ActivationId", diagnostic, insensitive: true);
            var job = ReadMember(intent, "Job", diagnostic, insensitive: true);
            var version = ReadMember(job, "Version", diagnostic, insensitive: true);
            if (version.ValueKind != JsonValueKind.Number || !version.TryGetInt32(out int number) || number <= 0)
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant);
            }

            var executable = ReadMember(intent, "Executable", diagnostic, insensitive: true);
            string name = ReadText(job, "Name", diagnostic, insensitive: true);
            string handler = ReadText(executable, "Handler", diagnostic, insensitive: true);
            string key = string.Create(CultureInfo.InvariantCulture, $"{activationId}:worker:{name}:{number}");
            if (!known.Contains((tenant, RecoveryReferenceKind.ActivationManifest, activationId, activationId))
                || !known.Contains((tenant, RecoveryReferenceKind.WorkerExecutable, key,
                    ReadText(executable, "ArtifactDigest", diagnostic, insensitive: true)))
                || !known.Contains((tenant, RecoveryReferenceKind.WorkerHandler, $"{key}:handler:{handler}",
                    ReadText(executable, "HandlerDigest", diagnostic, insensitive: true)))
                || !known.Contains((tenant, RecoveryReferenceKind.SchemaReader, $"{key}:input",
                    ReadText(executable, "InputReaderDigest", diagnostic, insensitive: true)))
                || !known.Contains((tenant, RecoveryReferenceKind.SchemaReader, $"{key}:result",
                    ReadText(executable, "ResultReaderDigest", diagnostic, insensitive: true))))
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant);
            }

            var address = ReadDispatchAddress(run, intent, diagnostic);
            var linked = ReadMember(visit, "WorkId", diagnostic, insensitive: true);
            Guid? resolvedWorkId = null;
            if (linked.ValueKind is not (JsonValueKind.Null or JsonValueKind.Undefined))
            {
                if (linked.ValueKind != JsonValueKind.String || !linked.TryGetGuid(out var work) || work == Guid.Empty)
                {
                    throw new RecoveryAssemblyFailure(diagnostic, tenant);
                }

                resolvedWorkId = work;
            }
            else if (intentWorkIds.TryGetValue((tenant, address.InvocationId), out var fallbackWork))
            {
                resolvedWorkId = fallbackWork;
            }

            if (resolvedWorkId is { } pinnedWork &&
                !results.TryAdd((tenant, pinnedWork), new(address, activationId, ReadText(intent, "ResultSchema", diagnostic, insensitive: true))))
            {
                throw new RecoveryAssemblyFailure(diagnostic, tenant);
            }
        }

        return results;
    }

    private static DispatchAddress ReadDispatchAddress(JsonElement run, JsonElement invocationOwner, string diagnostic)
    {
        string tenant = ReadText(run, "Tenant", diagnostic, insensitive: true);
        string scope = ReadText(run, "Scope", diagnostic, insensitive: true);
        var generation = ReadMember(run, "Generation", diagnostic, insensitive: true);
        var invocation = ReadMember(invocationOwner, "InvocationId", diagnostic, insensitive: true);
        if (generation.ValueKind != JsonValueKind.Number || !generation.TryGetInt64(out long number) || number <= 0 ||
            invocation.ValueKind != JsonValueKind.String || !invocation.TryGetGuid(out Guid id) || id == Guid.Empty)
        {
            throw new RecoveryAssemblyFailure(diagnostic, tenant);
        }

        return new(tenant, scope, number, id);
    }

    private static IEnumerable<RecoveryComponentRequirement> ReadActivation(JsonElement document) =>
        ReadActivationWithLookup(document, []);

    private static IEnumerable<RecoveryComponentRequirement> ReadActivationWithLookup(
        JsonElement document,
        Dictionary<string, string> activationJsonById)
    {
        var run = ReadMember(document, "Run", ActivationInvalid, insensitive: true);
        var captured = ReadMember(document, "ActivationManifest", ActivationInvalid, insensitive: true);
        if (captured.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            throw new RecoveryAssemblyFailure("snapshot-unpinned-legacy-run");
        }

        var tenantElement = ReadMember(run, "Tenant", ActivationInvalid, insensitive: true);
        var graphElement = ReadMember(run, "GraphDigest", ActivationInvalid, insensitive: true);
        var identityElement = ReadMember(run, "ActivationId", ActivationInvalid, insensitive: true);
        if (tenantElement.ValueKind != JsonValueKind.String
            || graphElement.ValueKind != JsonValueKind.String
            || identityElement.ValueKind != JsonValueKind.String
            || captured.ValueKind != JsonValueKind.String)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid);
        }

        string? inlineManifest = captured.GetString();
        bool hasInlineManifest = !string.IsNullOrEmpty(inlineManifest);
        var recent = lastVerifiedActivation;
        if (hasInlineManifest
            && recent is not null
            && JsonMarshal.GetRawUtf8Value(identityElement).SequenceEqual(recent.RawIdentityToken)
            && JsonMarshal.GetRawUtf8Value(tenantElement).SequenceEqual(recent.RawTenantToken)
            && JsonMarshal.GetRawUtf8Value(graphElement).SequenceEqual(recent.RawGraphToken)
            && JsonMarshal.GetRawUtf8Value(captured).SequenceEqual(recent.RawManifestToken))
        {
            return recent.Components;
        }

        string scope = RequireNonEmptyString(tenantElement, ActivationInvalid);
        string graph = RequireNonEmptyString(graphElement, ActivationInvalid);
        string identity = RequireNonEmptyString(identityElement, ActivationInvalid);
        var components = ReadActivationByIdentity(scope, identity, graph, hasInlineManifest ? inlineManifest : null, activationJsonById);
        if (hasInlineManifest)
        {
            lastVerifiedActivation = new CachedActivation(
                inlineManifest!,
                JsonMarshal.GetRawUtf8Value(tenantElement).ToArray(),
                JsonMarshal.GetRawUtf8Value(graphElement).ToArray(),
                JsonMarshal.GetRawUtf8Value(identityElement).ToArray(),
                JsonMarshal.GetRawUtf8Value(captured).ToArray(),
                components);
        }

        return components;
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

        string json = !string.IsNullOrEmpty(inlineManifest)
            ? inlineManifest!
            : activationJsonById.TryGetValue(identity, out var storedManifest) && storedManifest.Length > 0
                ? storedManifest
                : throw new RecoveryAssemblyFailure(ActivationInvalid, scope);

        var key = (scope, identity, graph);
        if (VerifiedActivations.TryGetValue(key, out var cached)
            && string.Equals(cached.Json, json, StringComparison.Ordinal))
        {
            return cached.Components;
        }

        if (!DigestEquals(json, identity))
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        using var manifest = Parse(json, ActivationInvalid);
        var root = manifest.RootElement;
        var version = ReadMember(root, "formatVersion", ActivationInvalid);
        if (version.ValueKind != JsonValueKind.Number || !version.TryGetInt32(out int format) || format != 1
            || !RecoveryReference.IsSha256(graph) || ReadText(root, "graphDigest", ActivationInvalid) != graph
            || ReadMember(root, "settings", ActivationInvalid).ValueKind != JsonValueKind.Object)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        var list = new List<RecoveryComponentRequirement>(16)
        {
            new(scope, RecoveryReferenceKind.ActivationManifest, identity, identity, json),
            Component(scope, RecoveryReferenceKind.CoordinatorExecutable, $"{identity}:coordinator", ReadText(root, "coordinatorArtifact", ActivationInvalid)),
        };
        AddComponents(list, root, "coordinatorBindings", scope, identity, RecoveryReferenceKind.CoordinatorBinding);
        AddComponents(list, root, "coordinatorReaders", scope, identity, RecoveryReferenceKind.SchemaReader);

        var workers = ReadMember(root, "workers", ActivationInvalid);
        if (workers.ValueKind != JsonValueKind.Array)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
        }

        var jobs = new HashSet<(string Name, int Version)>();
        foreach (var worker in workers.EnumerateArray())
        {
            string job = ReadText(worker, "job", ActivationInvalid);
            var workerVersion = ReadMember(worker, "version", ActivationInvalid);
            if (workerVersion.ValueKind != JsonValueKind.Number || !workerVersion.TryGetInt32(out int number) || number < 1
                || !jobs.Add((job, number)))
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope);
            }

            string workerKey = string.Create(CultureInfo.InvariantCulture, $"{identity}:worker:{job}:{number}");
            list.Add(Component(scope, RecoveryReferenceKind.WorkerExecutable, workerKey, ReadText(worker, "artifactDigest", ActivationInvalid)));
            string handler = ReadText(worker, "handler", ActivationInvalid);
            list.Add(Component(scope, RecoveryReferenceKind.WorkerHandler, $"{workerKey}:handler:{handler}",
                ReadText(worker, "handlerDigest", ActivationInvalid)));
            list.Add(Component(scope, RecoveryReferenceKind.SchemaReader, $"{workerKey}:input", ReadText(worker, "inputReaderDigest", ActivationInvalid)));
            list.Add(Component(scope, RecoveryReferenceKind.SchemaReader, $"{workerKey}:result", ReadText(worker, "resultReaderDigest", ActivationInvalid)));
        }

        var components = list.ToArray();
        var verified = new CachedActivation(
            json,
            [],
            [],
            [],
            [],
            components);
        if (VerifiedActivations.Count < MaxCachedActivations)
        {
            VerifiedActivations.TryAdd(key, verified);
        }

        return components;
    }

    private static string RequireNonEmptyString(JsonElement element, string diagnostic) =>
        element.GetString() is { Length: > 0 } text ? text : throw new RecoveryAssemblyFailure(diagnostic);

    private static void AddComponents(List<RecoveryComponentRequirement> destination, JsonElement root, string property, string scope,
        string identity, RecoveryReferenceKind kind)
    {
        var items = ReadMember(root, property, ActivationInvalid);
        if (items.ValueKind != JsonValueKind.Object)
        {
            throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);
        }

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var entry in items.EnumerateObject())
        {
            string entryName = entry.Name;
            if (!names.Add(entryName) || string.IsNullOrWhiteSpace(entryName) || entry.Value.ValueKind != JsonValueKind.String)
            {
                throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);
            }

            destination.Add(Component(scope, kind, $"{identity}:{property}:{entryName}", entry.Value.GetString()!));
        }
    }

    private static RecoveryComponentRequirement Component(string scope, RecoveryReferenceKind kind, string identity, string digest) =>
        RecoveryReference.IsSha256(digest) ? new(scope, kind, identity, digest) : throw new RecoveryAssemblyFailure(ActivationInvalid, scope, kind);

    private static string Digest(string value)
    {
        Span<byte> hash = stackalloc byte[32];
        ComputeSha256(value, hash);
        return Convert.ToHexStringLower(hash);
    }

    private static bool DigestEquals(string value, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        Span<byte> hash = stackalloc byte[32];
        ComputeSha256(value, hash);
        const string hexAlphabet = "0123456789abcdef";
        for (int i = 0; i < 32; i++)
        {
            byte b = hash[i];
            if (expectedHex[i * 2] != hexAlphabet[b >> 4]
                || expectedHex[(i * 2) + 1] != hexAlphabet[b & 0xF])
            {
                return false;
            }
        }

        return true;
    }

    private static void ComputeSha256(string value, Span<byte> destination)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        byte[]? rented = null;
        Span<byte> utf8 = maxBytes <= 512
            ? stackalloc byte[512]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));
        try
        {
            int written = Encoding.UTF8.GetBytes(value.AsSpan(), utf8);
            SHA256.HashData(utf8[..written], destination);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private sealed record CachedActivation(
        string Json,
        byte[] RawTenantToken,
        byte[] RawGraphToken,
        byte[] RawIdentityToken,
        byte[] RawManifestToken,
        RecoveryComponentRequirement[] Components);
}
