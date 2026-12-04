using System.Data;
using System.Security.Cryptography;
using System.Text;

using Marten;
using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Effects;

/// <summary>Records durable effect intent, authority and outcome under the workflow transaction boundary.</summary>
/// <remarks>Only trusted, already-authorized adapters and operator hosts may use this service.</remarks>
public sealed partial class WorkflowEffectJournal(
    NpgsqlDataSource dataSource, WorkflowTransactions transactions, PostgresAllocator allocator,
    WorkflowEffectProtections protections, DurableOutcomeWriter? outcomeWriter, IDocumentStore documents,
    IWorkflowPreAdmissionCloser? preAdmissionCloser = null)
{
    private const short Admission = 0;
    private const short External = 1;
    private const short Transactional = 2;
    private const short Publication = 3;
    private const short AppliedObservation = 3;
    private const string Fields = """
        kind, occurrence_id, item_key, destination, account, adapter_version, payload_digest, replay_ticks,
        first_send_at, replay_until, last_send_revision, created_at, revision, owner, observation, evidence,
        proof_revision, work_id, case_id, clock_timestamp()
        """;

    /// <summary>Provisions effect storage in the caller's migration transaction.</summary>
    public static async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        await using var migrate = Command(transaction, "SELECT pg_advisory_xact_lock(903188073508112117)");
        await migrate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await using var exists = Command(transaction, "SELECT to_regclass('strategos_effects.migration') IS NOT NULL");
        bool initialized = await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        await EnsureMigrationAsync(transaction, 1, "001_Effects.sql", initialized, cancellationToken).ConfigureAwait(false);
        await EnsureMigrationAsync(transaction, 2, "002_OutcomeEffect.sql", true, cancellationToken).ConfigureAwait(false);
        await EnsureMigrationAsync(transaction, 3, "003_Publication.sql", true, cancellationToken).ConfigureAwait(false);
        await EnsureMigrationAsync(transaction, 4, "004_WorkerOccurrence.sql", true, cancellationToken).ConfigureAwait(false);
    }

    private static async Task EnsureMigrationAsync(
        NpgsqlTransaction transaction, int version, string resource, bool historyExists, CancellationToken cancellationToken)
    {
        if (historyExists)
        {
            await using var applied = Command(transaction,
                "SELECT EXISTS (SELECT 1 FROM strategos_effects.migration WHERE version = $1)", version);
            if (await applied.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
            {
                return;
            }
        }

        await using var script = typeof(WorkflowEffectJournal).Assembly.GetManifestResourceStream(
            "Strategos.Durable.Workflow.Effects." + resource)
            ?? throw new InvalidOperationException("The effect migration resource is missing.");
        using var reader = new StreamReader(script);
        await using var migration = Command(transaction, await reader.ReadToEndAsync(cancellationToken).ConfigureAwait(false));
        await migration.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await using var record = Command(transaction, "INSERT INTO strategos_effects.migration (version) VALUES ($1)", version);
        await record.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Commits the first send intent or grants one repeat after verified exclusion of the prior send.</summary>
    /// <remarks>Only SendAuthorized permits one external send. Send with the case ID and respect the original replay horizon.</remarks>
    public async Task<WorkflowEffectResult> AuthorizeExternalAsync(
        WorkflowEffectClaim claim, WorkflowEffectIntent intent, CancellationToken cancellationToken = default)
    {
        Validate(claim, intent);
        if (protections.Find(claim.Address.Tenant, intent) is null)
        {
            return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
        }

        var result = await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, claim.Address.InvocationId, null,
            new RecoveryScope(claim.Address.Tenant, claim.Address.Scope), async (context, ct) =>
        {
            if (!await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
            }

            const string savepoint = "effect_grant";
            await context.Transaction.SaveAsync(savepoint, ct).ConfigureAwait(false);
            var transfer = await ReadTransferAsync(context, claim, ct).ConfigureAwait(false);
            if (transfer is not null && (transfer.Intent != intent || (await ReadAsync(context.Transaction.Connection!,
                context.Transaction, transfer.Original, transfer.CaseId, true, ct).ConfigureAwait(false))?.Case.WorkId != transfer.OriginalWorkId))
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            var granted = await ReserveAsync(context, transfer?.Original ?? claim.Address, transfer?.OriginalWorkId ?? claim.WorkId,
                claim.LeaseId, intent, External, ct).ConfigureAwait(false);
            if (granted.Disposition == WorkflowEffectDisposition.SendAuthorized &&
                !await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                await context.Transaction.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                return new(WorkflowEffectDisposition.Ineligible);
            }

            return granted;
        }, cancellationToken).ConfigureAwait(false);

        if (result.Disposition == WorkflowEffectDisposition.SendAuthorized)
        {
            await transactions.RecordExternalEffectSendAsync(result.Case!, cancellationToken).ConfigureAwait(false);
        }

        return result;
    }

    /// <summary>Records one observation for the exact case revision while the worker has authority.</summary>
    public Task<WorkflowEffectResult> ObserveAsync(
        WorkflowEffectClaim claim, Guid caseId, long expectedRevision, WorkflowEffectObservation observation,
        CancellationToken cancellationToken = default)
    {
        Validate(claim);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedRevision);
        _ = Encode(observation);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, claim.Address.InvocationId, null,
            new RecoveryScope(claim.Address.Tenant, claim.Address.Scope), async (context, ct) =>
        {
            if (!await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
            }

            var transfer = await ReadTransferAsync(context, claim, ct).ConfigureAwait(false);
            if (transfer is not null && transfer.CaseId != caseId)
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            var existing = await ReadAsync(context.Transaction.Connection!, context.Transaction, transfer?.Original ?? claim.Address, caseId, true, ct)
                .ConfigureAwait(false);
            if (existing is null || existing.Kind != External || existing.Case.WorkId != (transfer?.OriginalWorkId ?? claim.WorkId))
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            if (existing.Case.Revision != expectedRevision ||
                existing.Case.Observation is not (null or WorkflowEffectObservation.Unknown))
            {
                return new(WorkflowEffectDisposition.Conflict, existing.Case);
            }

            if (!this.Accepts(existing.Case, observation))
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            const string savepoint = "effect_observation";
            await context.Transaction.SaveAsync(savepoint, ct).ConfigureAwait(false);
            var recorded = await RecordAsync(context, existing.Case, observation, claim.LeaseId, existing.Case.Owner, ct)
                .ConfigureAwait(false);
            if (!await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                await context.Transaction.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                return new(WorkflowEffectDisposition.Ineligible);
            }

            return new(WorkflowEffectDisposition.Recorded, recorded);
        }, cancellationToken);
    }

    /// <summary>Stages one same-database effect and its receipt in the workflow PostgreSQL transaction.</summary>
    /// <remarks>The callback performs only transactional SQL and never commits or starts external I/O.</remarks>
    public Task<WorkflowEffectResult> ExecuteTransactionalAsync(
        WorkflowEffectClaim claim, WorkflowEffectIntent intent,
        Func<NpgsqlTransaction, Guid, CancellationToken, Task<WorkflowEffectObservation.Applied>> write,
        CancellationToken cancellationToken = default)
    {
        Validate(claim, intent);
        ArgumentNullException.ThrowIfNull(write);
        if (intent.ReplayWindow != TimeSpan.Zero)
        {
            throw new ArgumentException("A same-database effect has no external replay window.", nameof(intent));
        }

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, claim.Address.InvocationId, null,
            new RecoveryScope(claim.Address.Tenant, claim.Address.Scope), async (context, ct) =>
        {
            if (!await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
            }

            if (await ReadTransferAsync(context, claim, ct).ConfigureAwait(false) is not null)
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            const string savepoint = "effect_transactional";
            await context.Transaction.SaveAsync(savepoint, ct).ConfigureAwait(false);
            var reserved = await ReserveAsync(context, claim.Address, claim.WorkId, claim.LeaseId, intent, Transactional, ct).ConfigureAwait(false);
            if (reserved.Disposition != WorkflowEffectDisposition.SendAuthorized)
            {
                return reserved;
            }

            var effect = reserved.Case!;
            var receipt = await write(context.Transaction, effect.Id, ct).ConfigureAwait(false);
            await context.ObserveWriteAsync("effect-destination", ct).ConfigureAwait(false);
            var completed = await RecordAsync(context, effect, receipt, claim.LeaseId, effect.Owner, ct).ConfigureAwait(false);
            if (!await this.OwnsAsync(context, claim, ct).ConfigureAwait(false))
            {
                await context.Transaction.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                return new(WorkflowEffectDisposition.Ineligible);
            }

            return new(WorkflowEffectDisposition.Recorded, completed);
        }, cancellationToken);
    }

    /// <summary>Finds one case in the authorized visit.</summary>
    public async Task<WorkflowEffectCase?> FindAsync(
        DispatchAddress address, Guid caseId, CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        return (await ReadAsync(connection, null, address, caseId, false, cancellationToken).ConfigureAwait(false))?.Case;
    }

    /// <summary>Lists a stable, bounded page of cases for the authorized visit, including current age and owner.</summary>
    public async Task<IReadOnlyList<WorkflowEffectCase>> ListVisitAsync(
        DispatchAddress address, int limit = 100, int offset = 0, CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 500);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand($"""
            SELECT {Fields} FROM strategos_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4
            ORDER BY created_at, case_id LIMIT $5 OFFSET $6
            """, connection);
        Add(command, address.Tenant, address.Scope, address.Generation, address.InvocationId, limit, offset);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var cases = new List<WorkflowEffectCase>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            cases.Add(ReadCase(reader, address).Case);
        }

        return cases;
    }

    private async Task<bool> OwnsAsync(WorkflowTransactionContext context, WorkflowEffectClaim claim, CancellationToken ct)
    {
        var address = claim.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct)
            .ConfigureAwait(false);
        if (observed?.ActiveGeneration != address.Generation || observed.VisitGeneration != address.Generation ||
            observed.WorkId != claim.WorkId || observed.CurrentOutcome is not null)
        {
            return false;
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
        if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId != claim.WorkId ||
            visit.Visit.Phase != DispatchPhase.AwaitingOutcome || visit.Visit.CancellationRequested)
        {
            return false;
        }

        await using var lease = Command(context.Transaction, """
            SELECT lease_expires_at > clock_timestamp() FROM strategos_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4
                AND work_id = $5 AND lease_id = $6 AND outcome_kind IS NULL
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, claim.WorkId, claim.LeaseId);
        return await lease.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }

    private bool Accepts(WorkflowEffectCase effect, WorkflowEffectObservation observation) => observation switch
    {
        WorkflowEffectObservation.Unknown => true,
        WorkflowEffectObservation.ProvenNotApplied proof when proof.SendRevision != effect.LastSendRevision => false,
        _ => effect.Intent is { } intent &&
            protections.Find(effect.Address.Tenant, intent)?.Verifier.Accepts(effect, observation) == true,
    };

    private static async Task<WorkflowEffectResult> ReserveAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, Guid? leaseId,
        WorkflowEffectIntent intent, short kind, CancellationToken ct)
    {
        var id = Identity(address, intent.Key);
        var transaction = context.Transaction;
        if (kind is External or Transactional &&
            await HasCompetingWorkerOwnerAsync(transaction, address.Tenant, intent.Key, id, ct).ConfigureAwait(false))
        {
            return new(WorkflowEffectDisposition.Conflict);
        }

        var existing = await ReadAsync(transaction.Connection!, transaction, address, id, true, ct).ConfigureAwait(false);
        if (existing is not null)
        {
            var value = existing.Case;
            if (existing.Kind != kind || value.Intent != intent || value.WorkId != workId)
            {
                return new(WorkflowEffectDisposition.Conflict, value);
            }

            if (kind is not (External or Publication) || value.Observation is not WorkflowEffectObservation.ProvenNotApplied proof ||
                proof.SendRevision != value.LastSendRevision)
            {
                return new(WorkflowEffectDisposition.Existing, value);
            }

            await using var retry = Command(transaction, """
                UPDATE strategos_effects.review_case
                SET revision = revision + 1, last_send_revision = revision + 1,
                    observation = NULL, evidence = NULL, proof_revision = NULL
                WHERE tenant = $1 AND case_id = $2 AND replay_until > clock_timestamp()
                RETURNING revision
                """, address.Tenant, id);
            if (await retry.ExecuteScalarAsync(ct).ConfigureAwait(false) is not long revision)
            {
                return new(WorkflowEffectDisposition.Existing, value);
            }

            var next = value with { Revision = revision, LastSendRevision = revision, Observation = null };
            await RecordEventAsync(context, next, leaseId, ct).ConfigureAwait(false);
            return new(WorkflowEffectDisposition.SendAuthorized, next);
        }

        await using var insert = Command(transaction, """
            WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS value)
            INSERT INTO strategos_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, work_id, kind, occurrence_id, item_key,
                 destination, account, adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, last_send_revision)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, value,
                   value + $15, 1 FROM instant
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, id, workId, kind,
            intent.Key.OccurrenceId, intent.Key.ItemKey, intent.Destination.Name, intent.Destination.Account,
            intent.Destination.AdapterVersion, intent.PayloadDigest, intent.ReplayWindow.Ticks, intent.ReplayWindow);
        await insert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        var created = (await ReadAsync(transaction.Connection!, transaction, address, id, true, ct).ConfigureAwait(false))!.Case;
        await RecordEventAsync(context, created, leaseId, ct).ConfigureAwait(false);
        return new(WorkflowEffectDisposition.SendAuthorized, created);
    }

    private static async Task<WorkflowEffectCase> RecordAsync(
        WorkflowTransactionContext context, WorkflowEffectCase existing, WorkflowEffectObservation observation,
        Guid? leaseId, string? owner, CancellationToken ct)
    {
        var evidence = Encode(observation);
        await using var update = Command(context.Transaction, """
            UPDATE strategos_effects.review_case
            SET revision = revision + 1, observation = $3, evidence = $4, proof_revision = $5, owner = $6
            WHERE tenant = $1 AND case_id = $2
            """, existing.Address.Tenant, existing.Id, evidence.Kind, evidence.Value);
        update.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)evidence.ProofRevision ?? DBNull.Value);
        update.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)owner ?? DBNull.Value);
        await update.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        var next = existing with { Revision = existing.Revision + 1, Observation = observation, Owner = owner };
        await RecordEventAsync(context, next, leaseId, ct).ConfigureAwait(false);
        return next;
    }

    private static async Task RecordEventAsync(
        WorkflowTransactionContext context, WorkflowEffectCase effect, Guid? leaseId, CancellationToken ct)
    {
        await using var command = Command(context.Transaction, """
            INSERT INTO strategos_effects.event (tenant, case_id, revision, lease_id, observation, evidence, proof_revision)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """, effect.Address.Tenant, effect.Id, effect.Revision);
        command.Parameters.AddWithValue(NpgsqlDbType.Uuid, (object?)leaseId ?? DBNull.Value);
        var evidence = effect.Observation is { } observed ? Encode(observed) : null;
        command.Parameters.AddWithValue(NpgsqlDbType.Smallint, (object?)evidence?.Kind ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)evidence?.Value ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)evidence?.ProofRevision ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        await context.ObserveWriteAsync("effect-journal", ct).ConfigureAwait(false);
    }

    private static async Task<StoredCase?> ReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, DispatchAddress address, Guid id, bool write, CancellationToken ct)
    {
        var lockClause = write ? "FOR UPDATE" : string.Empty;
        await using var command = new NpgsqlCommand($"""
            SELECT {Fields} FROM strategos_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND case_id = $5
            {lockClause}
            """, connection, transaction);
        Add(command, address.Tenant, address.Scope, address.Generation, address.InvocationId, id);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadCase(reader, address) : null;
    }

    private static StoredCase ReadCase(NpgsqlDataReader reader, DispatchAddress address)
    {
        var kind = reader.GetInt16(0);
        var created = reader.GetFieldValue<DateTimeOffset>(11);
        var intent = kind == Admission ? null : new WorkflowEffectIntent(
            new(reader.GetGuid(1), reader.GetString(2)), new(reader.GetString(3), reader.GetString(4), reader.GetString(5)),
            reader.GetString(6), TimeSpan.FromTicks(reader.GetInt64(7)));
        var observation = reader.IsDBNull(14) ? null : Decode(reader.GetInt16(14), reader.GetString(15),
            reader.IsDBNull(16) ? null : reader.GetInt64(16));
        return new(kind, new(reader.GetGuid(18), address, reader.IsDBNull(17) ? null : reader.GetGuid(17), intent,
            reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8),
            reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9), reader.IsDBNull(10) ? null : reader.GetInt64(10),
            created, reader.GetInt64(12), reader.IsDBNull(13) ? null : reader.GetString(13), observation,
            reader.GetFieldValue<DateTimeOffset>(19) - created));
    }

    private static Guid Identity(DispatchAddress address, WorkflowEffectKey? key)
    {
        using var stream = new MemoryStream();
        using (var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(address.Tenant);
            writer.Write(address.Scope);
            writer.Write(address.Generation);
            writer.Write(address.InvocationId.ToByteArray());
            writer.Write(key is not null);
            if (key is not null)
            {
                writer.Write(key.OccurrenceId.ToByteArray());
                writer.Write(key.ItemKey);
            }
        }

        return new(SHA256.HashData(stream.GetBuffer().AsSpan(0, (int)stream.Length)).AsSpan(0, 16));
    }

    private static ObservationValue Encode(WorkflowEffectObservation observation)
    {
        ArgumentNullException.ThrowIfNull(observation);
        ObservationValue evidence = observation switch
        {
            WorkflowEffectObservation.Unknown unknown => new(1, unknown.Reason),
            WorkflowEffectObservation.ProvenNotApplied proof when proof.SendRevision >= 0 => new(2, proof.Evidence, proof.SendRevision),
            WorkflowEffectObservation.Applied applied => new(AppliedObservation, applied.Receipt),
            _ => throw new ArgumentOutOfRangeException(nameof(observation)),
        };
        CheckText(evidence.Value, 512);
        return evidence;
    }

    private static WorkflowEffectObservation Decode(short kind, string evidence, long? proofRevision) => kind switch
    {
        1 => new WorkflowEffectObservation.Unknown(evidence),
        2 when proofRevision is { } revision => new WorkflowEffectObservation.ProvenNotApplied(evidence, revision),
        AppliedObservation => new WorkflowEffectObservation.Applied(evidence),
        _ => throw new InvalidOperationException("The effect journal contains an invalid observation."),
    };

    private static void Validate(WorkflowEffectClaim claim, WorkflowEffectIntent intent)
    {
        Validate(claim);
        Validate(intent);
    }

    private static void Validate(WorkflowEffectIntent intent)
    {
        ArgumentNullException.ThrowIfNull(intent);
        Validate(intent.Key);
        ArgumentNullException.ThrowIfNull(intent.Destination);
        CheckText(intent.Destination.Name, 128);
        CheckText(intent.Destination.Account, 256);
        CheckText(intent.Destination.AdapterVersion, 128);
        if (intent.PayloadDigest is not { Length: 64 } || intent.PayloadDigest.Any(c => c is not (>= '0' and <= '9' or >= 'a' and <= 'f')) ||
            intent.ReplayWindow < TimeSpan.Zero || intent.ReplayWindow > TimeSpan.FromDays(366) ||
            intent.ReplayWindow.Ticks % TimeSpan.TicksPerMicrosecond != 0)
        {
            throw new ArgumentException("The effect requires a lowercase SHA-256 digest and a supported replay window.", nameof(intent));
        }
    }

    private static void Validate(WorkflowEffectKey key)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentOutOfRangeException.ThrowIfEqual(key.OccurrenceId, Guid.Empty);
        CheckText(key.ItemKey, 256);
    }

    private static void Validate(WorkflowEffectClaim claim)
    {
        ArgumentNullException.ThrowIfNull(claim);
        Validate(claim.Address);
        ArgumentOutOfRangeException.ThrowIfEqual(claim.WorkId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(claim.LeaseId, Guid.Empty);
    }

    private static void Validate(DispatchAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);
        CheckText(address.Tenant, 256);
        CheckText(address.Scope, 256);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(address.Generation);
        ArgumentOutOfRangeException.ThrowIfEqual(address.InvocationId, Guid.Empty);
    }

    private static void CheckText(string text, int maxBytes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(text);
        if (text.Contains('\0') || Encoding.UTF8.GetByteCount(text) > maxBytes)
        {
            throw new ArgumentException("Effect metadata must be bounded and valid storage text.", nameof(text));
        }
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        if (transaction.Connection is not { } connection || transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new ArgumentException("Effects require the active read-committed workflow transaction.", nameof(transaction));
        }

        var command = new NpgsqlCommand(sql, connection, transaction);
        Add(command, parameters);
        return command;
    }

    private static void Add(NpgsqlCommand command, params object[] parameters)
    {
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }
    }

    private sealed record ObservationValue(short Kind, string Value, long? ProofRevision = null);

    private sealed record StoredCase(short Kind, WorkflowEffectCase Case);
}
