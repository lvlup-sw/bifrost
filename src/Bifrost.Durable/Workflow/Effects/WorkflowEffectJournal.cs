using Bifrost.Concurrency;
using Bifrost.Postgres;
using Bifrost.Schema;

using System.Buffers;
using System.Buffers.Binary;
using System.Data;
using System.Security.Cryptography;
using System.Text;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Records durable effect intent, authority and outcome under the workflow transaction boundary.</summary>
/// <remarks>Only trusted, already-authorized adapters and operator hosts may use this service.</remarks>
public sealed partial class WorkflowEffectJournal(
    NpgsqlDataSource dataSource, WorkflowTransactions transactions, PostgresAllocator allocator,
    WorkflowEffectProtections protections, DurableOutcomeWriter? outcomeWriter, VisitAndResultStore documents,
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
        await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), transaction, cancellationToken);
    }

    /// <summary>Commits the first send intent or grants one repeat after verified exclusion of the prior send.</summary>
    /// <remarks>Only SendAuthorized permits one external send. Send with the case ID and respect the original replay horizon.</remarks>
    public Task<WorkflowEffectResult> AuthorizeExternalAsync(
        WorkflowEffectClaim claim, WorkflowEffectIntent intent, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(claim);

        Validate(claim, intent);
        return DurableTracing.TraceEffectAsync(DurableTracing.EffectAuthorize, claim,
            (owner: this, claim, intent, cancellationToken),
            static args => args.owner.AuthorizeExternalCoreAsync(args.claim, args.intent, args.cancellationToken));
    }

    private Task<WorkflowEffectResult> AuthorizeExternalCoreAsync(
        WorkflowEffectClaim claim, WorkflowEffectIntent intent, CancellationToken cancellationToken)
    {
        if (protections.Find(claim.Address.Tenant, intent) is null)
        {
            return Task.FromResult(new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible));
        }

        return this.AuthorizeSendAsync(ExecutionTransaction.Outcome, claim.Address, (owner: this, claim, intent),
            static (state, context, token) => state.owner.ReserveExternalSendAsync(context, state.claim, state.intent, token),
            cancellationToken);
    }

    private async Task<WorkflowEffectResult> AuthorizeSendAsync<TState>(
        ExecutionTransaction step, DispatchAddress address, TState state,
        Func<TState, WorkflowTransactionContext, CancellationToken, Task<WorkflowEffectResult>> authorize,
        CancellationToken cancellationToken)
    {
        var (result, prepared) = await transactions.ExecuteScopedAsync(step, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), (transactions, state, authorize),
            static async (args, context, token) =>
            {
                var epoch = args.transactions.RecoveryEpoch;
                var result = await args.authorize(args.state, context, token);
                return (result, epoch);
            }, cancellationToken);
        return result.Disposition == WorkflowEffectDisposition.SendAuthorized
            ? await this.ReleaseSendAsync(result, prepared, cancellationToken)
            : result;
    }

    private async Task<WorkflowEffectResult> ReserveExternalSendAsync(
        WorkflowTransactionContext context, WorkflowEffectClaim claim, WorkflowEffectIntent intent, CancellationToken cancellationToken)
    {
        var (owned, visit) = await this.OwnsAsync(context, claim, cancellationToken);
        if (!owned)
        {
            return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
        }

        const string savepoint = "effect_grant";
        await context.Transaction.SaveAsync(savepoint, cancellationToken);
        var transfer = visit!.EffectTransfer;
        if (transfer is not null && (transfer.Intent != intent || (await ReadAsync(context.Transaction.Connection!,
            context.Transaction, transfer.Original, transfer.CaseId, true, cancellationToken))?.Case.WorkId != transfer.OriginalWorkId))
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var granted = await ReserveAsync(context, transfer?.Original ?? claim.Address, transfer?.OriginalWorkId ?? claim.WorkId,
            claim.LeaseId, intent, External, cancellationToken);
        if (granted.Disposition == WorkflowEffectDisposition.SendAuthorized &&
            !(await this.OwnsAsync(context, claim, cancellationToken)).Owned)
        {
            await context.Transaction.RollbackAsync(savepoint, cancellationToken);
            return new(WorkflowEffectDisposition.Ineligible);
        }

        return granted;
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
        return DurableTracing.TraceEffectAsync(
            DurableTracing.EffectObserve,
            claim,
            (transactions, args: (owner: this, claim, caseId, expectedRevision, observation), cancellationToken),
            static call => call.transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, call.args.claim.Address.InvocationId, null,
                new RecoveryScope(call.args.claim.Address.Tenant, call.args.claim.Address.Scope), call.args,
                static async (state, context, cancellationToken) =>
                {
                    var (owner, claim, caseId, expectedRevision, observation) = state;
                    var (owned, visit) = await owner.OwnsAsync(context, claim, cancellationToken);
                    if (!owned)
                    {
                        return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
                    }

                    var transfer = visit!.EffectTransfer;
                    if (transfer is not null && transfer.CaseId != caseId)
                    {
                        return new(WorkflowEffectDisposition.Ineligible);
                    }

                    var existing = await ReadAsync(context.Transaction.Connection!, context.Transaction, transfer?.Original ?? claim.Address, caseId, true, cancellationToken);
                    if (existing is null || existing.Kind != External || existing.Case.WorkId != (transfer?.OriginalWorkId ?? claim.WorkId))
                    {
                        return new(WorkflowEffectDisposition.Ineligible);
                    }

                    if (existing.Case.Revision != expectedRevision ||
                        existing.Case.Observation is not (null or WorkflowEffectObservation.Unknown))
                    {
                        return new(WorkflowEffectDisposition.Conflict, existing.Case);
                    }

                    if (!owner.Accepts(existing.Case, observation))
                    {
                        return new(WorkflowEffectDisposition.Ineligible);
                    }

                    const string savepoint = "effect_observation";
                    await context.Transaction.SaveAsync(savepoint, cancellationToken);
                    var recorded = await RecordAsync(context, existing.Case, observation, claim.LeaseId, existing.Case.Owner, cancellationToken);
                    if (!(await owner.OwnsAsync(context, claim, cancellationToken)).Owned)
                    {
                        await context.Transaction.RollbackAsync(savepoint, cancellationToken);
                        return new(WorkflowEffectDisposition.Ineligible);
                    }

                    return new(WorkflowEffectDisposition.Recorded, recorded);
                }, call.cancellationToken));
    }

    /// <summary>Stages one same-database effect and its receipt in the workflow PostgreSQL transaction.</summary>
    /// <remarks>The callback performs only transactional SQL and never commits or starts external I/O.</remarks>
    public Task<WorkflowEffectResult> ExecuteTransactionalAsync(
        WorkflowEffectClaim claim, WorkflowEffectIntent intent,
        Func<NpgsqlTransaction, Guid, CancellationToken, Task<WorkflowEffectObservation.Applied>> write,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(intent);
        ArgumentNullException.ThrowIfNull(claim);

        Validate(claim, intent);
        ArgumentNullException.ThrowIfNull(write);
        if (intent.ReplayWindow != TimeSpan.Zero)
        {
            throw new ArgumentException("A same-database effect has no external replay window.", nameof(intent));
        }

        return DurableTracing.TraceEffectAsync(
            DurableTracing.EffectTransactional,
            claim,
            (transactions, args: (owner: this, claim, intent, write), cancellationToken),
            static call => call.transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, call.args.claim.Address.InvocationId, null,
                new RecoveryScope(call.args.claim.Address.Tenant, call.args.claim.Address.Scope), call.args,
                static async (state, context, cancellationToken) =>
                {
                    var (owner, claim, intent, write) = state;
                    var (owned, visit) = await owner.OwnsAsync(context, claim, cancellationToken);
                    if (!owned || visit!.EffectTransfer is not null)
                    {
                        return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
                    }

                    const string savepoint = "effect_transactional";
                    await context.Transaction.SaveAsync(savepoint, cancellationToken);
                    var reserved = await ReserveAsync(context, claim.Address, claim.WorkId, claim.LeaseId, intent, Transactional, cancellationToken);
                    if (reserved.Disposition != WorkflowEffectDisposition.SendAuthorized)
                    {
                        return reserved;
                    }

                    var effect = reserved.Case!;
                    var receipt = await write(context.Transaction, effect.Id, cancellationToken);
                    await context.ObserveWriteAsync("effect-destination", cancellationToken);
                    var completed = await RecordAsync(context, effect, receipt, claim.LeaseId, effect.Owner, cancellationToken);
                    if (!(await owner.OwnsAsync(context, claim, cancellationToken)).Owned)
                    {
                        await context.Transaction.RollbackAsync(savepoint, cancellationToken);
                        return new(WorkflowEffectDisposition.Ineligible);
                    }

                    return new(WorkflowEffectDisposition.Recorded, completed);
                }, call.cancellationToken));
    }

    /// <summary>Finds one case in the authorized visit.</summary>
    public async Task<WorkflowEffectCase?> FindAsync(
        DispatchAddress address, Guid caseId, CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return (await ReadAsync(connectionScope.Connection, null, address, caseId, false, cancellationToken))?.Case;
    }

    /// <summary>Lists a stable, bounded page of cases for the authorized visit, including current age and owner.</summary>
    public async Task<IReadOnlyList<WorkflowEffectCase>> ListVisitAsync(
        DispatchAddress address, int limit = 100, int offset = 0, CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 500);
        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var command = new NpgsqlCommand($"""
            SELECT {Fields} FROM bifrost_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4
            ORDER BY created_at, case_id LIMIT $5 OFFSET $6
            """, connectionScope.Connection);
        Add(command, address.Tenant, address.Scope, address.Generation, address.InvocationId, limit, offset);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var cases = new List<WorkflowEffectCase>();
        while (await reader.ReadAsync(cancellationToken))
        {
            cases.Add(ReadCase(reader, address).Case);
        }

        return cases;
    }

    internal sealed record OwnedVisitAuthority(WorkflowEffectTransfer? EffectTransfer);

    private async Task<(bool Owned, OwnedVisitAuthority? Visit)> OwnsAsync(
        WorkflowTransactionContext context, WorkflowEffectClaim claim, CancellationToken cancellationToken)
    {
        var address = claim.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (observed is null)
        {
            var (kernelOwned, kernelTransfer) = await EmbeddedWorkflowKernelStore.TryObserveOwnedKernelVisitInTxAsync(
                context,
                claim,
                cancellationToken);
            return kernelOwned && kernelTransfer is not null ? (true, new OwnedVisitAuthority(kernelTransfer)) : (false, null);
        }

        if (observed.ActiveGeneration != address.Generation || observed.VisitGeneration != address.Generation ||
            observed.WorkId != claim.WorkId || observed.CurrentOutcome is not null)
        {
            return (false, null);
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (visit is null && transactions.EmbeddedKernel is { } kernel)
        {
            visit = (await kernel.ReadSupervisedStepAsync(
                context.Transaction, address, claim.WorkId, lockRun: true, cancellationToken))?.View;
        }

        if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId != claim.WorkId ||
            visit.Visit.Phase != DispatchPhase.AwaitingOutcome || visit.Visit.CancellationRequested)
        {
            return (false, null);
        }

        bool activeLease = await IsCarrierLeaseLiveAsync(context.Transaction, claim, cancellationToken);
        return (activeLease, activeLease ? new OwnedVisitAuthority(visit.EffectTransfer) : null);
    }

    /// <summary>
    /// Decides whether the carrier lease of a visit is live (defect B-16). The first statement locks the intent row of
    /// the claim and returns its expiry. A writer of the lease that holds the row makes it wait, and a lease that the
    /// writer replaced or settled no longer matches the claim after the wait. The second statement samples the clock
    /// once, after the lock. An expiry equal to the sample is stale. The decision takes no time from the caller.
    /// </summary>
    private static async Task<bool> IsCarrierLeaseLiveAsync(
        NpgsqlTransaction transaction, WorkflowEffectClaim claim, CancellationToken cancellationToken)
    {
        var address = claim.Address;
        await using var batch = new NpgsqlBatch(transaction.Connection, transaction);
        var locked = new NpgsqlBatchCommand("""
            SELECT lease_expires_at FROM bifrost_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4
                AND work_id = $5 AND lease_id = $6 AND outcome_kind IS NULL
            FOR NO KEY UPDATE
            """);
        Bifrost.Postgres.PgParamBuilder.For(locked.Parameters)
            .Text(address.Tenant)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(address.InvocationId)
            .Uuid(claim.WorkId)
            .Uuid(claim.LeaseId);
        batch.BatchCommands.Add(locked);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT clock_timestamp()"));
        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        DateTime? expiry = await reader.ReadAsync(cancellationToken)
            ? Bifrost.Postgres.PgRowReader.Over(reader).StructOrNull<DateTime>(0)
            : null;
        _ = await reader.NextResultAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        var now = Bifrost.Postgres.PgRowReader.Over(reader).Value<DateTime>(0);
        return expiry is { } value && value > now;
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
        WorkflowEffectIntent intent, short kind, CancellationToken cancellationToken)
    {
        var id = Identity(address, intent.Key);
        var transaction = context.Transaction;
        if (kind is External or Transactional &&
            await HasCompetingWorkerOwnerAsync(transaction, address.Tenant, intent.Key, id, cancellationToken))
        {
            return new(WorkflowEffectDisposition.Conflict);
        }

        var existing = await ReadAsync(transaction.Connection!, transaction, address, id, true, cancellationToken);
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
                UPDATE bifrost_effects.review_case
                SET revision = revision + 1, last_send_revision = revision + 1,
                    observation = NULL, evidence = NULL, proof_revision = NULL
                WHERE tenant = $1 AND case_id = $2 AND replay_until > clock_timestamp()
                RETURNING revision
                """, address.Tenant, id);
            if (await retry.ExecuteScalarAsync(cancellationToken) is not long revision)
            {
                return new(WorkflowEffectDisposition.Existing, value);
            }

            var next = value with { Revision = revision, LastSendRevision = revision, Observation = null };
            await RecordEventAsync(context, next, leaseId, cancellationToken);
            return new(WorkflowEffectDisposition.SendAuthorized, next);
        }

        await using var insert = Command(transaction, $"""
            WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS value)
            INSERT INTO bifrost_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, work_id, kind, occurrence_id, item_key,
                 destination, account, adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, last_send_revision)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, value,
                   value + $15, 1 FROM instant
            RETURNING {Fields}
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, id, workId, kind,
            intent.Key.OccurrenceId, intent.Key.ItemKey, intent.Destination.Name, intent.Destination.Account,
            intent.Destination.AdapterVersion, intent.PayloadDigest, intent.ReplayWindow.Ticks, intent.ReplayWindow);
        WorkflowEffectCase created;
        await using (var reader = await insert.ExecuteReaderAsync(cancellationToken))
        {
            _ = await reader.ReadAsync(cancellationToken);
            created = ReadCase(reader, address).Case;
        }

        await RecordEventAsync(context, created, leaseId, cancellationToken);
        return new(WorkflowEffectDisposition.SendAuthorized, created);
    }

    private static async Task<WorkflowEffectCase> RecordAsync(
        WorkflowTransactionContext context, WorkflowEffectCase existing, WorkflowEffectObservation observation,
        Guid? leaseId, string? owner, CancellationToken cancellationToken)
    {
        var evidence = Encode(observation);
        await using var update = Command(context.Transaction, """
            UPDATE bifrost_effects.review_case
            SET revision = revision + 1, observation = $3, evidence = $4, proof_revision = $5, owner = $6
            WHERE tenant = $1 AND case_id = $2
            """, existing.Address.Tenant, existing.Id, evidence.Kind, evidence.Value);
        Bifrost.Postgres.PgParamBuilder.For(update.Parameters)
            .BigInt(evidence.ProofRevision)
            .Text(owner);
        await update.ExecuteNonQueryAsync(cancellationToken);
        var next = existing with { Revision = existing.Revision + 1, Observation = observation, Owner = owner };
        await RecordEventAsync(context, next, leaseId, cancellationToken);
        return next;
    }

    private static async Task RecordEventAsync(
        WorkflowTransactionContext context, WorkflowEffectCase effect, Guid? leaseId, CancellationToken cancellationToken)
    {
        await using var command = Command(context.Transaction, """
            INSERT INTO bifrost_effects.event (tenant, case_id, revision, lease_id, observation, evidence, proof_revision)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """, effect.Address.Tenant, effect.Id, effect.Revision);
        var evidence = effect.Observation is { } observed ? Encode(observed) : null;
        Bifrost.Postgres.PgParamBuilder.For(command.Parameters)
            .Uuid(leaseId)
            .SmallInt(evidence?.Kind)
            .Text(evidence?.Value)
            .BigInt(evidence?.ProofRevision);
        await command.ExecuteNonQueryAsync(cancellationToken);
        await context.ObserveWriteAsync("effect-journal", cancellationToken);
    }

    private static async Task<StoredCase?> ReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, DispatchAddress address, Guid id, bool write, CancellationToken cancellationToken)
    {
        const string Read = $"""
            SELECT {Fields} FROM bifrost_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND case_id = $5
            """;
        await using var command = new NpgsqlCommand(write ? Read + " FOR UPDATE" : Read, connection, transaction);
        Add(command, address.Tenant, address.Scope, address.Generation, address.InvocationId, id);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadCase(reader, address) : null;
    }

    private static StoredCase ReadCase(NpgsqlDataReader reader, DispatchAddress address)
    {
        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        short kind = row.Int16(0);
        DateTimeOffset created = row.DateTimeOffset(11);
        WorkflowEffectIntent? intent = kind == Admission
            ? null
            : new WorkflowEffectIntent(
                new(row.Guid(1), row.String(2)),
                new(row.String(3), row.String(4), row.String(5)),
                row.String(6),
                TimeSpan.FromTicks(row.Int64(7)));
        short? observationKind = row.Int16OrNull(14);
        WorkflowEffectObservation? observation = observationKind is { } obsKind
            ? Decode(obsKind, row.String(15), row.Int64OrNull(16))
            : null;
        return new(
            kind,
            new(
                row.Guid(18),
                address,
                row.GuidOrNull(17),
                intent,
                row.DateTimeOffsetOrNull(8),
                row.DateTimeOffsetOrNull(9),
                row.Int64OrNull(10),
                created,
                row.Int64(12),
                row.StringOrNull(13),
                observation,
                row.DateTimeOffset(19) - created));
    }

    internal static Guid Identity(DispatchAddress address, WorkflowEffectKey? key)
    {
        int maxBytes = 5 + Encoding.UTF8.GetMaxByteCount(address.Tenant.Length)
            + 5 + Encoding.UTF8.GetMaxByteCount(address.Scope.Length)
            + 8 + 16 + 1
            + (key is not null ? 16 + 5 + Encoding.UTF8.GetMaxByteCount(key.ItemKey.Length) : 0);
        Span<byte> scratch = stackalloc byte[1024];
        using var scratchBuffer = Bifrost.Buffers.ValueByteBuffer.Acquire(scratch, maxBytes);
        Span<byte> buffer = scratchBuffer.RawSpan;
        int offset = 0;
        WriteLengthPrefixedUtf8(buffer, ref offset, address.Tenant);
        WriteLengthPrefixedUtf8(buffer, ref offset, address.Scope);
        BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(offset, 8), address.Generation);
        offset += 8;
        _ = address.InvocationId.TryWriteBytes(buffer.Slice(offset, 16));
        offset += 16;
        buffer[offset++] = key is not null ? (byte)1 : (byte)0;
        if (key is not null)
        {
            _ = key.OccurrenceId.TryWriteBytes(buffer.Slice(offset, 16));
            offset += 16;
            WriteLengthPrefixedUtf8(buffer, ref offset, key.ItemKey);
        }

        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(buffer[..offset], hash);
        return new Guid(hash[..16]);
    }

    private static void WriteLengthPrefixedUtf8(Span<byte> buffer, ref int offset, string text)
    {
        int byteCount = Encoding.UTF8.GetByteCount(text);
        uint remaining = (uint)byteCount;
        while (remaining > 0x7Fu)
        {
            buffer[offset++] = (byte)(remaining | ~0x7Fu);
            remaining >>= 7;
        }

        buffer[offset++] = (byte)remaining;
        offset += Encoding.UTF8.GetBytes(text.AsSpan(), buffer.Slice(offset, byteCount));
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
        if (!RecoveryReference.IsSha256(intent.PayloadDigest) ||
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

        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(sql, connection, transaction));
        var command = setup.Value;
        Add(command, parameters);
        return setup.Transfer();
    }

    private static void Add(NpgsqlCommand command, params object[] parameters)
    {
        var builder = Bifrost.Postgres.PgParamBuilder.For(command.Parameters);
        foreach (var parameter in parameters)
        {
            AddPositionalParameter(builder, parameter);
        }
    }

    private static void AddPositionalParameter(Bifrost.Postgres.PgParamBuilder builder, object? parameter)
    {
        _ = parameter switch
        {
            null or DBNull => builder.Custom<object>(null),
            string text => builder.Text(text),
            Guid guid => builder.Uuid(guid),
            long int64 => builder.BigInt(int64),
            int int32 => builder.Int(int32),
            short int16 => builder.SmallInt(int16),
            bool flag => builder.Bool(flag),
            decimal number => builder.Numeric(number),
            double float64 => builder.Double(float64),
            TimeSpan interval => builder.Interval(interval),
            DateTimeOffset dto => builder.TimestampTz(dto),
            DateTime dt => builder.TimestampTz(dt),
            byte[] bytes => builder.Bytea(bytes),
            string[] texts => builder.TextArray(texts),
            _ => throw new NotSupportedException($"Unsupported SQL parameter type '{parameter.GetType().FullName}'."),
        };
    }

    internal sealed record ObservationValue(short Kind, string Value, long? ProofRevision = null);

    private sealed record StoredCase(short Kind, WorkflowEffectCase Case);
}
