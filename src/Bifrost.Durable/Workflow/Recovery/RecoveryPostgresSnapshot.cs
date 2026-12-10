using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private const string PositionQuery = """
        SELECT (pg_control_system()).system_identifier::text, current_setting('cluster_name'),
            current_setting('transaction_read_only') = 'on', pg_is_in_recovery(),
            CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() = 'paused' ELSE false END,
            CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text ELSE pg_current_wal_insert_lsn()::text END,
            CASE WHEN pg_is_in_recovery() THEN current_setting('recovery_target_timeline')
                 ELSE left(pg_walfile_name(pg_current_wal_insert_lsn()), 8) END,
            current_setting('recovery_target_name'), current_setting('primary_conninfo') = '',
            NOT EXISTS (SELECT FROM pg_stat_wal_receiver)
        """;

    internal static void ValidateEnrollment(RecoverySnapshotEnrollment enrollment)
    {
        if (string.IsNullOrWhiteSpace(enrollment.DocumentSchema) || !Identifier().IsMatch(enrollment.DocumentSchema)
            || enrollment.InventorySchemas.IsDefaultOrEmpty || enrollment.ApplicationReferenceDomains.IsDefaultOrEmpty
            || !enrollment.InventorySchemas.Contains(enrollment.DocumentSchema, StringComparer.Ordinal)
            || !enrollment.InventorySchemas.Contains("bifrost_allocation", StringComparer.Ordinal)
            || enrollment.InventorySchemas.Any(name => string.IsNullOrEmpty(name) || !Identifier().IsMatch(name))
            || enrollment.InventorySchemas.Distinct(StringComparer.Ordinal).Count() != enrollment.InventorySchemas.Length
            || enrollment.ApplicationReferenceDomains.Any(string.IsNullOrWhiteSpace)
            || enrollment.ApplicationReferenceDomains.Distinct(StringComparer.Ordinal).Count() != enrollment.ApplicationReferenceDomains.Length)
        {
            throw new RecoveryAssemblyFailure("snapshot-enrollment-incomplete");
        }
    }

    internal static async Task<SnapshotReferences> ReadAsync(NpgsqlDataSource source, RecoverySnapshotWitness witness,
        IRecoveryInventoryAssemblyAuthority authority, CancellationToken cancellationToken)
    {
        await using var connection = await source.OpenConnectionAsync(cancellationToken);
        await using var snapshot = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await InitializeReadOnlyAndCheckPositionAsync(connection, snapshot, witness, cancellationToken);
        var definitions = await ReadComponentsAsync(snapshot, witness, cancellationToken);
        var schema = QuoteIdentifier(witness.Enrollment.DocumentSchema);
        var (visits, directIntents) = await ReadPinnedVisitsAsync(snapshot, schema, definitions, cancellationToken);
        var coveredActivations = definitions
            .Where(d => d.Kind == RecoveryReferenceKind.ActivationManifest)
            .Select(d => (d.Scope, d.Component))
            .ToHashSet();
        var coveredWorkerResultSchemas = definitions
            .Where(d => d.Kind == RecoveryReferenceKind.SchemaReader && d.Component.EndsWith(":result", StringComparison.Ordinal))
            .Select(d => (d.Scope, ActivationId: d.Component[..d.Component.IndexOf(':', StringComparison.Ordinal)]))
            .ToHashSet();
        var resultSchemas = ImmutableHashSet.CreateBuilder<string>(StringComparer.Ordinal);
        var receipts = new List<ResultReceipt>();
        var runActivations = await ReadRunActivationsAsync(snapshot, schema, cancellationToken);
        await using (var readResults = Command(snapshot, $"SELECT data::text FROM {schema}.mt_doc_workflowresultdocument"))
        await using (var results = await readResults.ExecuteReaderAsync(cancellationToken))
        {
            while (await results.ReadAsync(cancellationToken))
            {
                using var payload = Parse(results.GetString(0), "result-document-invalid");
                const string diagnostic = "result-activation-uncovered";
                string id = ReadText(payload.RootElement, "Id", diagnostic, insensitive: true);
                string activationId = ReadText(payload.RootElement, "ActivationId", diagnostic, insensitive: true);
                string resultSchema = ReadText(payload.RootElement, "Schema", diagnostic, insensitive: true);
                var location = ReadMember(payload.RootElement, "Address", diagnostic, insensitive: true);
                var address = ReadDispatchAddress(location, location, diagnostic);
                if (id.Length <= 33 || id[32] != ':' || !Guid.TryParseExact(id.AsSpan(0, 32), "N", out Guid work)
                    || !long.TryParse(id.AsSpan(33), NumberStyles.None, CultureInfo.InvariantCulture, out long revision) || revision <= 0)
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                if (visits.TryGetValue((address.Tenant, work), out var pin))
                {
                    if (pin.Address != address || pin.ActivationId != activationId || pin.ResultSchema != resultSchema)
                    {
                        throw new RecoveryAssemblyFailure(diagnostic);
                    }
                }
                else if (!directIntents.TryGetValue((address.Tenant, work), out var directAddr) ||
                         directAddr != address ||
                         !runActivations.Contains((address.Tenant, address.Scope, address.Generation, activationId)) ||
                         !coveredActivations.Contains((address.Tenant, activationId)) ||
                         !coveredWorkerResultSchemas.Contains((address.Tenant, activationId)))
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                const string digestDiagnostic = "result-digest-mismatch";
                string digest = ReadText(payload.RootElement, "Digest", digestDiagnostic, insensitive: true);
                var jsonMember = ReadMember(payload.RootElement, "Json", digestDiagnostic, insensitive: true);
                var payloadMember = ReadMember(payload.RootElement, "Payload", digestDiagnostic, insensitive: true);
                bool validDigest = jsonMember.ValueKind == JsonValueKind.String && jsonMember.GetString() is { Length: > 0 } legacyJson
                    ? DigestEquals(legacyJson, digest)
                    : jsonMember.ValueKind == JsonValueKind.String && payloadMember.ValueKind != JsonValueKind.Undefined
                        ? CanonicalJsonDigest.MatchesHex(payloadMember, digest)
                        : throw new RecoveryAssemblyFailure(digestDiagnostic, address.Tenant);
                if (!validDigest)
                {
                    throw new RecoveryAssemblyFailure(digestDiagnostic, address.Tenant);
                }

                receipts.Add(new(address, work, revision, digest));
                resultSchemas.Add(resultSchema);
            }
        }

        await ReadTerminalSchemasAsync(snapshot, witness.Enrollment.DocumentSchema, definitions, resultSchemas, cancellationToken);
        await VerifyResultReceiptsAsync(snapshot, receipts, cancellationToken);

        var registrations = ImmutableArray.CreateBuilder<RecoveryArtifactRegistration>();
        await ReadSupervisorArtifactsAsync(snapshot, schema, registrations, cancellationToken);
        var coveredSchemas = new HashSet<string>(StringComparer.Ordinal);
        var context = new RecoveryApplicationReferenceContext(witness, snapshot, [.. resultSchemas.Order(StringComparer.Ordinal)]);
        foreach (var domain in witness.Enrollment.ApplicationReferenceDomains.Order(StringComparer.Ordinal))
        {
            var evidence = await authority.EnumerateApplicationReferencesAsync(domain, context, cancellationToken);
            if (evidence is null || evidence.Domain != domain || evidence.Target != witness.Target || evidence.Role != witness.Role
                || string.IsNullOrWhiteSpace(evidence.EvidenceId) || evidence.References.IsDefault
                || evidence.CoveredResultSchemas.IsDefault || evidence.CoveredResultSchemas.Any(string.IsNullOrWhiteSpace)
                || evidence.References.Any(value => value?.Reference is null || value.Reference.Kind != RecoveryReferenceKind.Object
                    || !RecoveryReference.IsSha256(value.Id) || value.RegisteredAt == default || value.RetainUntil <= value.RegisteredAt))
            {
                throw new RecoveryAssemblyFailure("application-reference-coverage-incomplete");
            }

            registrations.AddRange(evidence.References);
            coveredSchemas.UnionWith(evidence.CoveredResultSchemas);
        }

        if (!coveredSchemas.IsSupersetOf(resultSchemas))
        {
            throw new RecoveryAssemblyFailure("application-result-schema-uncovered");
        }

        await CheckPositionAsync(snapshot, witness, cancellationToken);
        await snapshot.CommitAsync(cancellationToken);
        return new(definitions, registrations.ToImmutable());
    }

    /// <summary>
    /// Reads the activation of each run generation. A result whose visit document was elided is accepted only for the
    /// activation that its own run generation pinned, so a result cannot move to another covered activation.
    /// </summary>
    private static async Task<HashSet<(string Tenant, string Scope, long Generation, string ActivationId)>> ReadRunActivationsAsync(
        NpgsqlTransaction tx, string schema, CancellationToken cancellationToken)
    {
        const string diagnostic = "result-activation-uncovered";
        var activations = new HashSet<(string, string, long, string)>();
        await using (var exists = Command(tx, "SELECT to_regclass($1) IS NOT NULL"))
        {
            exists.Parameters.AddWithValue($"{schema}.mt_doc_workflowrundocument");
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return activations;
            }
        }

        await using var command = Command(tx, $"SELECT data::text FROM {schema}.mt_doc_workflowrundocument");
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            using var document = Parse(rows.GetString(0), diagnostic);
            var run = ReadMember(document.RootElement, "Run", diagnostic, insensitive: true);
            var activation = ReadMember(run, "ActivationId", diagnostic, insensitive: true);
            if (activation.ValueKind != JsonValueKind.String)
            {
                continue;
            }

            var generation = ReadMember(run, "Generation", diagnostic, insensitive: true);
            if (generation.ValueKind != JsonValueKind.Number || !generation.TryGetInt64(out long number))
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            activations.Add((
                ReadText(run, "Tenant", diagnostic, insensitive: true),
                ReadText(run, "Scope", diagnostic, insensitive: true),
                number,
                activation.GetString()!));
        }

        return activations;
    }

    private static async Task VerifyResultReceiptsAsync(NpgsqlTransaction tx, List<ResultReceipt> receipts, CancellationToken cancellationToken)
    {
        if (receipts.Count == 0)
        {
            return;
        }

        bool hasVirtualOutcomeReader;
        await using (var probe = Command(tx, """
            SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_proc AS p
                JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
                WHERE n.nspname = 'bifrost_allocation' AND p.proname = 'read_work_outcomes'
            )
            """))
        {
            hasVirtualOutcomeReader = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        string verifySql = hasVirtualOutcomeReader
            ? """
              SELECT count(*)
              FROM unnest($1::text[], $2::uuid[], $3::bigint[], $4::text[], $5::text[], $6::bigint[], $7::uuid[])
                   AS expected(tenant, work_id, revision, digest, scope, generation, invocation_id)
              CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(expected.tenant, expected.work_id) AS outcome
              JOIN bifrost_allocation.intent AS intent
                ON intent.tenant = expected.tenant AND intent.work_id = expected.work_id AND intent.scope = expected.scope
               AND intent.generation = expected.generation AND intent.invocation_id = expected.invocation_id
              WHERE outcome.revision = expected.revision AND outcome.result_reference = expected.digest AND outcome.outcome_kind = $8
              """
            : """
              SELECT count(*)
              FROM unnest($1::text[], $2::uuid[], $3::bigint[], $4::text[], $5::text[], $6::bigint[], $7::uuid[])
                   AS expected(tenant, work_id, revision, digest, scope, generation, invocation_id)
              JOIN bifrost_allocation.outcome AS outcome
                ON outcome.tenant = expected.tenant AND outcome.work_id = expected.work_id
              JOIN bifrost_allocation.intent AS intent
                ON intent.tenant = expected.tenant AND intent.work_id = expected.work_id AND intent.scope = expected.scope
               AND intent.generation = expected.generation AND intent.invocation_id = expected.invocation_id
              WHERE outcome.revision = expected.revision AND outcome.result_reference = expected.digest AND outcome.outcome_kind = $8
              """;

        for (int offset = 0; offset < receipts.Count; offset += 512)
        {
            int count = Math.Min(512, receipts.Count - offset);
            var tenants = new string[count];
            var workIds = new Guid[count];
            var revisions = new long[count];
            var digests = new string[count];
            var scopes = new string[count];
            var generations = new long[count];
            var invocationIds = new Guid[count];
            for (int i = 0; i < count; i++)
            {
                var row = receipts[offset + i];
                tenants[i] = row.Address.Tenant;
                workIds[i] = row.WorkId;
                revisions[i] = row.Revision;
                digests[i] = row.Digest;
                scopes[i] = row.Address.Scope;
                generations[i] = row.Address.Generation;
                invocationIds[i] = row.Address.InvocationId;
            }

            await using var command = Command(tx, verifySql);
            command.Parameters.AddWithValue(tenants);
            command.Parameters.AddWithValue(workIds);
            command.Parameters.AddWithValue(revisions);
            command.Parameters.AddWithValue(digests);
            command.Parameters.AddWithValue(scopes);
            command.Parameters.AddWithValue(generations);
            command.Parameters.AddWithValue(invocationIds);
            command.Parameters.AddWithValue((short)AllocationOutcomeKind.Succeeded);
            if (await command.ExecuteScalarAsync(cancellationToken) is not long matched || matched != count)
            {
                throw new RecoveryAssemblyFailure("result-outcome-uncovered");
            }
        }
    }

    private sealed record ResultReceipt(DispatchAddress Address, Guid WorkId, long Revision, string Digest);

    private static async Task InitializeReadOnlyAndCheckPositionAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        RecoverySnapshotWitness witness,
        CancellationToken cancellationToken)
    {
        await using var batch = new NpgsqlBatch(connection, tx);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SET TRANSACTION READ ONLY"));
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SET LOCAL search_path = pg_catalog"));
        batch.BatchCommands.Add(new NpgsqlBatchCommand(PositionQuery));
        await using var row = await batch.ExecuteReaderAsync(cancellationToken);
        await ValidatePositionRowAsync(row, witness, cancellationToken);
    }

    // Archive segment switches and checkpoints can advance the fenced writer's WAL after the named point.
    // The external witness attests that workload writes settled at that point and stayed fenced during the scan.
    private static async Task CheckPositionAsync(NpgsqlTransaction tx, RecoverySnapshotWitness witness, CancellationToken cancellationToken)
    {
        await using var command = Command(tx, PositionQuery);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        await ValidatePositionRowAsync(row, witness, cancellationToken);
    }

    private static async Task ValidatePositionRowAsync(NpgsqlDataReader row, RecoverySnapshotWitness witness, CancellationToken cancellationToken)
    {
        if (!await row.ReadAsync(cancellationToken) || row.GetString(0) != witness.Target.Position.SystemIdentifier
            || row.GetString(1) != witness.Instance || !row.GetBoolean(2) || await row.IsDBNullAsync(5, cancellationToken))
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }

        bool isolated = witness.Role == RecoverySnapshotRole.Isolated;
        if (row.GetBoolean(3) != isolated || row.GetBoolean(4) != isolated ||
            !uint.TryParse(row.GetString(6), isolated ? NumberStyles.None : NumberStyles.AllowHexSpecifier,
                CultureInfo.InvariantCulture, out uint timeline) || timeline == 0)
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }

        var current = new RecoveryPosition(row.GetString(0), timeline, row.GetString(5));
        if (isolated ? current != witness.Target.Position || row.GetString(7) != (witness.Target.NamedPoint ?? string.Empty)
                || !row.GetBoolean(8) || !row.GetBoolean(9)
            : !current.IsAtLeast(witness.Target.Position))
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }
    }

    private static JsonDocument Parse(string json, string diagnostic)
    {
        try
        {
            return JsonDocument.Parse(json);
        }
        catch (JsonException)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }
    }

    private static JsonElement ReadMember(JsonElement root, string name, string diagnostic, bool insensitive = false)
    {
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        JsonElement value = default;
        foreach (var field in root.EnumerateObject())
        {
            if (!MatchesPropertyName(field, name, insensitive))
            {
                continue;
            }

            if (value.ValueKind != JsonValueKind.Undefined)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            value = field.Value;
        }

        return value;
    }

    private static bool MatchesPropertyName(JsonProperty field, string name, bool insensitive)
    {
        if (!insensitive)
        {
            return field.NameEquals(name);
        }

        ReadOnlySpan<byte> raw = JsonMarshal.GetRawUtf8PropertyName(field);
        if (raw.Length != name.Length)
        {
            if (raw.IndexOfAnyInRange((byte)0x80, (byte)0xFF) < 0 && raw.IndexOf((byte)'\\') < 0)
            {
                return false;
            }

            return field.Name.Equals(name, StringComparison.OrdinalIgnoreCase);
        }

        for (int i = 0; i < raw.Length; i++)
        {
            byte utf8Byte = raw[i];
            char expected = name[i];
            if (utf8Byte == (byte)'\\' || utf8Byte >= 0x80 || expected >= 0x80)
            {
                return field.Name.Equals(name, StringComparison.OrdinalIgnoreCase);
            }

            if (utf8Byte == expected)
            {
                continue;
            }

            int lowerByte = utf8Byte | 0x20;
            int lowerExpected = expected | 0x20;
            if ((uint)(lowerExpected - 'a') > ('z' - 'a') || lowerByte != lowerExpected)
            {
                return false;
            }
        }

        return true;
    }

    private static string ReadText(JsonElement root, string name, string diagnostic, bool insensitive = false)
    {
        var value = ReadMember(root, name, diagnostic, insensitive);
        return value.ValueKind == JsonValueKind.String && value.GetString() is { Length: > 0 } text
            ? text : throw new RecoveryAssemblyFailure(diagnostic);
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql) => new(sql, transaction.Connection, transaction);

    private static string QuoteIdentifier(string name) => $"\"{name}\"";

    [GeneratedRegex(@"\A[a-z_][a-z0-9_]{0,62}\z", RegexOptions.CultureInvariant)]
    private static partial Regex Identifier();

    internal sealed record SnapshotReferences(ImmutableArray<RecoveryComponentRequirement> Components,
        ImmutableArray<RecoveryArtifactRegistration> ArtifactRegistrations);
}
