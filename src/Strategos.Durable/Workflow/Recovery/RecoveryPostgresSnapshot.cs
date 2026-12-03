using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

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
            || !enrollment.InventorySchemas.Contains("strategos_allocation", StringComparer.Ordinal)
            || enrollment.InventorySchemas.Any(name => string.IsNullOrEmpty(name) || !Identifier().IsMatch(name))
            || enrollment.InventorySchemas.Distinct(StringComparer.Ordinal).Count() != enrollment.InventorySchemas.Length
            || enrollment.ApplicationReferenceDomains.Any(string.IsNullOrWhiteSpace)
            || enrollment.ApplicationReferenceDomains.Distinct(StringComparer.Ordinal).Count() != enrollment.ApplicationReferenceDomains.Length)
        {
            throw new RecoveryAssemblyFailure("snapshot-enrollment-incomplete");
        }
    }

    internal static async Task<SnapshotReferences> ReadAsync(NpgsqlDataSource source, RecoverySnapshotWitness witness,
        IRecoveryInventoryAssemblyAuthority authority, CancellationToken ct)
    {
        await using var connection = await source.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var snapshot = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct).ConfigureAwait(false);
        await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY; SET LOCAL search_path = pg_catalog", connection, snapshot))
        {
            await readOnly.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await CheckPositionAsync(snapshot, witness, ct).ConfigureAwait(false);
        var definitions = await ReadComponentsAsync(snapshot, witness, ct).ConfigureAwait(false);
        var schema = QuoteIdentifier(witness.Enrollment.DocumentSchema);
        var visits = await ReadPinnedVisitsAsync(snapshot, schema, definitions, ct).ConfigureAwait(false);
        var resultSchemas = ImmutableHashSet.CreateBuilder<string>(StringComparer.Ordinal);
        await using (var readResults = Command(snapshot, $"SELECT data::text FROM {schema}.mt_doc_workflowresultdocument"))
        await using (var results = await readResults.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await results.ReadAsync(ct).ConfigureAwait(false))
            {
                using var payload = Parse(results.GetString(0), "result-document-invalid");
                const string diagnostic = "result-activation-uncovered";
                string id = ReadText(payload.RootElement, "Id", diagnostic, insensitive: true);
                string activationId = ReadText(payload.RootElement, "ActivationId", diagnostic, insensitive: true);
                string resultSchema = ReadText(payload.RootElement, "Schema", diagnostic, insensitive: true);
                if (id.Length <= 33 || id[32] != ':' || !Guid.TryParseExact(id.AsSpan(0, 32), "N", out Guid work)
                    || !long.TryParse(id.AsSpan(33), NumberStyles.None, CultureInfo.InvariantCulture, out long revision) || revision <= 0
                    || !visits.TryGetValue(work, out var pin) || pin.ActivationId != activationId || pin.ResultSchema != resultSchema)
                {
                    throw new RecoveryAssemblyFailure(diagnostic);
                }

                resultSchemas.Add(resultSchema);
            }
        }

        var registrations = ImmutableArray.CreateBuilder<RecoveryArtifactRegistration>();
        await ReadSupervisorArtifactsAsync(snapshot, schema, registrations, ct).ConfigureAwait(false);
        var coveredSchemas = new HashSet<string>(StringComparer.Ordinal);
        var context = new RecoveryApplicationReferenceContext(witness, snapshot, [.. resultSchemas.Order(StringComparer.Ordinal)]);
        foreach (var domain in witness.Enrollment.ApplicationReferenceDomains.Order(StringComparer.Ordinal))
        {
            var evidence = await authority.EnumerateApplicationReferencesAsync(domain, context, ct).ConfigureAwait(false);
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

        await CheckPositionAsync(snapshot, witness, ct).ConfigureAwait(false);
        await snapshot.CommitAsync(ct).ConfigureAwait(false);
        return new(definitions, registrations.ToImmutable());
    }

    private static async Task CheckPositionAsync(NpgsqlTransaction tx, RecoverySnapshotWitness witness, CancellationToken ct)
    {
        await using var command = Command(tx, PositionQuery);
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await row.ReadAsync(ct).ConfigureAwait(false) || row.GetString(0) != witness.Target.Position.SystemIdentifier
            || row.GetString(1) != witness.Instance || !row.GetBoolean(2) || await row.IsDBNullAsync(5, ct).ConfigureAwait(false))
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
        // Archive segment switches and checkpoints can advance the fenced writer's WAL after the named point.
        // The external witness attests that workload writes settled at that point and stayed fenced during the scan.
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
            if (!field.Name.Equals(name, insensitive ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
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
