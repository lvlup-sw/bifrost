using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.RegularExpressions;
using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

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
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var snapshot = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await InitializeReadOnlyAndCheckPositionAsync(connection, snapshot, witness, cancellationToken);
        var definitions = await ReadComponentsAsync(snapshot, witness, cancellationToken);
        var visits = await ReadPinnedVisitsAsync(snapshot, witness.Enrollment.DocumentSchema, definitions, cancellationToken);
        var resultSchemas = ImmutableHashSet.CreateBuilder<string>(StringComparer.Ordinal);
        var receipts = new List<ResultReceipt>();
        await using (var readResults = Command(snapshot, "SELECT payload FROM bifrost_allocation.work_result WHERE service_schema = $1"))
        {
            PgParamBuilder.For(readResults.Parameters).Text(witness.Enrollment.DocumentSchema);
            await using var results = await readResults.ExecuteReaderAsync(cancellationToken);
            while (await results.ReadAsync(cancellationToken))
            {
                byte[] utf8 = PgRowReader.Over(results).Utf8Bytes(0);
                var parsed = ParseResultDocumentUtf8(utf8);
                if (!visits.TryGetValue((parsed.Address.Tenant, parsed.WorkId), out var pin)
                    || pin.Address != parsed.Address
                    || pin.ActivationId != parsed.ActivationId
                    || pin.ResultSchema != parsed.ResultSchema)
                {
                    throw new RecoveryAssemblyFailure("result-activation-uncovered");
                }

                VerifyResultPayloadDigestUtf8(parsed.Address.Tenant, parsed.Digest, utf8.AsSpan(parsed.PayloadStart, parsed.PayloadLength));
                receipts.Add(new(parsed.Address, parsed.WorkId, parsed.Revision, parsed.Digest));
                resultSchemas.Add(parsed.ResultSchema);
            }
        }

        await ReadTerminalSchemasAsync(snapshot, witness.Enrollment.DocumentSchema, definitions, resultSchemas, cancellationToken);
        await VerifyResultReceiptsAsync(snapshot, receipts, cancellationToken);

        var registrations = ImmutableArray.CreateBuilder<RecoveryArtifactRegistration>();
        await ReadSupervisorArtifactsAsync(snapshot, witness.Enrollment.DocumentSchema, registrations, cancellationToken);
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
        await FencedCommit.CommitOnceAsync(snapshot, cancellationToken);
        return new(definitions, registrations.ToImmutable());
    }

    internal readonly record struct ParsedResultRow(
        DispatchAddress Address,
        Guid WorkId,
        long Revision,
        string ActivationId,
        string ResultSchema,
        string Digest,
        int PayloadStart,
        int PayloadLength);

    internal static ParsedResultRow ParseResultDocumentUtf8(ReadOnlySpan<byte> utf8)
    {
        const string diagnostic = "result-activation-uncovered";
        try
        {
            var reader = new Utf8JsonReader(utf8);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure("result-document-invalid");
            }

            string? id = null;
            string? activationId = null;
            string? resultSchema = null;
            string? digest = null;
            DispatchAddress? address = null;
            int payloadStart = -1;
            int payloadLength = 0;

            while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
            {
                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    throw new RecoveryAssemblyFailure("result-document-invalid");
                }

                ReadResultField(
                    ref reader,
                    diagnostic,
                    ref id,
                    ref activationId,
                    ref resultSchema,
                    ref digest,
                    ref address,
                    ref payloadStart,
                    ref payloadLength);
            }

            if (reader.Read())
            {
                throw new RecoveryAssemblyFailure("result-document-invalid");
            }

            return FinalizeParsedResult(id, activationId, resultSchema, digest, address, payloadStart, payloadLength, diagnostic);
        }
        catch (JsonException)
        {
            throw new RecoveryAssemblyFailure("result-document-invalid");
        }
    }

    private static void ReadResultField(
        ref Utf8JsonReader reader,
        string diagnostic,
        ref string? id,
        ref string? activationId,
        ref string? resultSchema,
        ref string? digest,
        ref DispatchAddress? address,
        ref int payloadStart,
        ref int payloadLength)
    {
        if (NameEquals(ref reader, "Id"u8, "id"u8))
        {
            id = ReadUniqueString(ref reader, id, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "ActivationId"u8, "activationId"u8))
        {
            activationId = ReadUniqueString(ref reader, activationId, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Schema"u8, "schema"u8))
        {
            resultSchema = ReadUniqueString(ref reader, resultSchema, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Digest"u8, "digest"u8))
        {
            digest = ReadUniqueString(ref reader, digest, "result-digest-mismatch");
            return;
        }

        if (NameEquals(ref reader, "Address"u8, "address"u8))
        {
            if (address is not null)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            address = ReadDispatchAddressUtf8(ref reader, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Payload"u8, "payload"u8))
        {
            if (payloadStart >= 0)
            {
                throw new RecoveryAssemblyFailure("result-digest-mismatch");
            }

            ReadRawValueBounds(ref reader, out payloadStart, out payloadLength, "result-digest-mismatch");
            return;
        }

        reader.Skip();
    }

    private static ParsedResultRow FinalizeParsedResult(
        string? id,
        string? activationId,
        string? resultSchema,
        string? digest,
        DispatchAddress? address,
        int payloadStart,
        int payloadLength,
        string diagnostic)
    {
        if (string.IsNullOrEmpty(id) || string.IsNullOrEmpty(activationId) || string.IsNullOrEmpty(resultSchema) || address is null)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        if (id.Length <= 33 || id[32] != ':' || !Guid.TryParseExact(id.AsSpan(0, 32), "N", out Guid work)
            || !long.TryParse(id.AsSpan(33), NumberStyles.None, CultureInfo.InvariantCulture, out long revision) || revision <= 0)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        if (string.IsNullOrEmpty(digest) || payloadStart < 0 || payloadLength <= 0)
        {
            throw new RecoveryAssemblyFailure("result-digest-mismatch", address.Tenant);
        }

        return new(address, work, revision, activationId, resultSchema, digest, payloadStart, payloadLength);
    }

    internal static void VerifyResultPayloadDigestUtf8(string tenant, string digest, ReadOnlySpan<byte> payloadUtf8)
    {
        if (CanonicalJsonDigest.MatchesBytesHex(payloadUtf8, digest))
        {
            return;
        }

        var element = DetachedJson.ParseElement(payloadUtf8);
        if (!CanonicalJsonDigest.MatchesHex(payloadUtf8, element, digest))
        {
            throw new RecoveryAssemblyFailure("result-digest-mismatch", tenant);
        }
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
            using var tenants = PooledUnnestColumn<string>.Rent(count);
            using var workIds = PooledUnnestColumn<Guid>.Rent(count);
            using var revisions = PooledUnnestColumn<long>.Rent(count);
            using var digests = PooledUnnestColumn<string>.Rent(count);
            using var scopes = PooledUnnestColumn<string>.Rent(count);
            using var generations = PooledUnnestColumn<long>.Rent(count);
            using var invocationIds = PooledUnnestColumn<Guid>.Rent(count);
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
            PgParamBuilder.For(command.Parameters)
                .Array(NpgsqlDbType.Text, tenants)
                .Array(NpgsqlDbType.Uuid, workIds)
                .Array(NpgsqlDbType.Bigint, revisions)
                .Array(NpgsqlDbType.Text, digests)
                .Array(NpgsqlDbType.Text, scopes)
                .Array(NpgsqlDbType.Bigint, generations)
                .Array(NpgsqlDbType.Uuid, invocationIds)
                .SmallInt((short)AllocationOutcomeKind.Succeeded);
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
        if (!await row.ReadAsync(cancellationToken))
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }

        var pg = PgRowReader.Over(row);
        if (pg.String(0) != witness.Target.Position.SystemIdentifier
            || pg.String(1) != witness.Instance || !pg.Boolean(2) || pg.IsNull(5))
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }

        bool isolated = witness.Role == RecoverySnapshotRole.Isolated;
        if (pg.Boolean(3) != isolated || pg.Boolean(4) != isolated ||
            !uint.TryParse(pg.String(6), isolated ? NumberStyles.None : NumberStyles.AllowHexSpecifier,
                CultureInfo.InvariantCulture, out uint timeline) || timeline == 0)
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }

        var current = new RecoveryPosition(pg.String(0), timeline, pg.String(5));
        if (isolated ? current != witness.Target.Position || pg.String(7) != (witness.Target.NamedPoint ?? string.Empty)
                || !pg.Boolean(8) || !pg.Boolean(9)
            : !current.IsAtLeast(witness.Target.Position))
        {
            throw new RecoveryAssemblyFailure("snapshot-position-mismatch");
        }
    }

    private static bool NameEquals(ref Utf8JsonReader reader, ReadOnlySpan<byte> pascal, ReadOnlySpan<byte> camel) =>
        reader.ValueTextEquals(pascal) || reader.ValueTextEquals(camel);

    private static string ReadUniqueString(ref Utf8JsonReader reader, string? existing, string diagnostic)
    {
        if (existing is not null || !reader.Read() || reader.TokenType != JsonTokenType.String)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        string? value = reader.GetString();
        return string.IsNullOrEmpty(value) ? throw new RecoveryAssemblyFailure(diagnostic) : value;
    }

    private static long ReadUniquePositiveInt64(ref Utf8JsonReader reader, long? existing, string diagnostic)
    {
        if (existing.HasValue || !reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt64(out long value) || value <= 0)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return value;
    }

    private static int ReadUniquePositiveInt32(ref Utf8JsonReader reader, int? existing, string diagnostic)
    {
        if (existing.HasValue || !reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out int value) || value <= 0)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return value;
    }

    private static Guid ReadUniqueNonEmptyGuid(ref Utf8JsonReader reader, Guid? existing, string diagnostic)
    {
        if (existing.HasValue || !reader.Read() || reader.TokenType != JsonTokenType.String || !reader.TryGetGuid(out Guid value) || value == Guid.Empty)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        return value;
    }

    private static void ReadRawValueBounds(ref Utf8JsonReader reader, out int start, out int length, string diagnostic)
    {
        if (!reader.Read())
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        start = (int)reader.TokenStartIndex;
        if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
        {
            reader.Skip();
        }

        length = (int)reader.BytesConsumed - start;
    }

    internal static DispatchAddress ReadDispatchAddressUtf8(ref Utf8JsonReader reader, string diagnostic)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }

        string? tenant = null;
        string? scope = null;
        long? generation = null;
        Guid? invocationId = null;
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
            else if (NameEquals(ref reader, "InvocationId"u8, "invocationId"u8))
            {
                invocationId = ReadUniqueNonEmptyGuid(ref reader, invocationId, diagnostic);
            }
            else
            {
                reader.Skip();
            }
        }

        if (string.IsNullOrEmpty(tenant) || string.IsNullOrEmpty(scope) || generation is null || invocationId is null)
        {
            throw new RecoveryAssemblyFailure(diagnostic, tenant);
        }

        return new(tenant, scope, generation.Value, invocationId.Value);
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql) => new(sql, transaction.Connection, transaction);

    [GeneratedRegex(@"\A[a-z_][a-z0-9_]{0,62}\z", RegexOptions.CultureInvariant)]
    private static partial Regex Identifier();

    internal sealed record SnapshotReferences(ImmutableArray<RecoveryComponentRequirement> Components,
        ImmutableArray<RecoveryArtifactRegistration> ArtifactRegistrations);
}
