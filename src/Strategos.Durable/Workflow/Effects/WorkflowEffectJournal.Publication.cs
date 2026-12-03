using System.Data;

using Marten;
using Marten.Services;
using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Reads the exact successful terminal workflow revision and selected typed dispatch outcome.</summary>
    public async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(WorkflowRunIdentity run,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        return await this.ReadPublicationAnchorAsync(transaction, session, run, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Recovers the original publication anchor from its exact authorized journal case.</summary>
    public async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(DispatchAddress address, Guid caseId,
        CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await ReadSavedPublicationAsync(connection, null, address, caseId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Looks up an existing exact publication without granting a send.</summary>
    public async Task<WorkflowEffectCase?> ReadPublicationCaseAsync(WorkflowPublicationAnchor anchor, WorkflowEffectKey key,
        CancellationToken cancellationToken = default)
    {
        var address = ValidateAnchor(anchor);
        Validate(key);
        var caseId = Identity(address, key);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var existing = await ReadAsync(connection, null, address, caseId, false, cancellationToken).ConfigureAwait(false);
        return existing?.Kind == Publication && existing.Case.Intent?.Key == key &&
            await ReadSavedPublicationAsync(connection, null, address, caseId, cancellationToken).ConfigureAwait(false) == anchor
            ? existing.Case
            : null;
    }

    /// <summary>Commits one authorization to publish under the active generation.</summary>
    /// <remarks>Only SendAuthorized permits a send. Enforce the recovery epoch at provider acceptance.</remarks>
    public async Task<WorkflowEffectResult> AuthorizePublicationAsync(WorkflowPublicationAnchor anchor, WorkflowEffectIntent intent,
        CancellationToken cancellationToken = default)
    {
        var address = ValidateAnchor(anchor);
        Validate(intent);
        if (protections.Find(address.Tenant, intent) is null)
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var result = await transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), async (context, ct) =>
        {
            var tx = context.Transaction;
            var active = await PostgresAllocator.LockGenerationAsync(tx, address.Tenant, address.Scope, ct).ConfigureAwait(false);
            if (active != address.Generation ||
                await this.ReadPublicationAnchorAsync(tx, context.Documents, anchor.Run, ct).ConfigureAwait(false) != anchor)
            {
                return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
            }

            var blocker = await ReadPriorPublicationAsync(tx, address, intent.Destination, ct).ConfigureAwait(false);
            if (blocker is not null)
            {
                return new(WorkflowEffectDisposition.BlockedByPriorPublication, blocker);
            }

            var caseId = Identity(address, intent.Key);
            var existing = await ReadAsync(tx.Connection!, tx, address, caseId, true, ct).ConfigureAwait(false);
            if (existing is not null && (existing.Kind != Publication ||
                await ReadSavedPublicationAsync(tx.Connection!, tx, address, caseId, ct).ConfigureAwait(false) != anchor))
            {
                return new(WorkflowEffectDisposition.Conflict);
            }

            var grant = await ReserveAsync(context, address, anchor.Outcome.WorkId, null, intent, Publication, ct)
                .ConfigureAwait(false);
            if (existing is null && grant.Disposition == WorkflowEffectDisposition.SendAuthorized)
            {
                await using var insert = Command(tx, """
                    INSERT INTO strategos_effects.publication_anchor
                        (tenant, case_id, workflow_id, workflow_revision, workflow_name, workflow_version,
                         graph_digest, activation_id, work_id, outcome_revision)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    """, address.Tenant, caseId, WorkflowRunDocument.Key(anchor.Run), anchor.WorkflowRevision,
                    anchor.Run.Workflow.Name, anchor.Run.Workflow.Version,
                    anchor.Run.GraphDigest, anchor.Run.ActivationId!, anchor.Outcome.WorkId, anchor.Outcome.Revision);
                await insert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await context.ObserveWriteAsync("publication-anchor", ct).ConfigureAwait(false);
            }

            return grant;
        }, cancellationToken).ConfigureAwait(false);

        if (result.Disposition == WorkflowEffectDisposition.SendAuthorized)
        {
            await transactions.RecordExternalEffectSendAsync(result.Case!, cancellationToken).ConfigureAwait(false);
        }

        return result;
    }

    /// <summary>Records exact destination evidence for a publication, including after supersession.</summary>
    public Task<WorkflowEffectResult> ObservePublicationAsync(WorkflowPublicationAnchor anchor, Guid caseId, long expectedRevision,
        WorkflowEffectObservation observation, CancellationToken cancellationToken = default)
    {
        var address = ValidateAnchor(anchor);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedRevision);
        _ = Encode(observation);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), async (context, ct) =>
        {
            var tx = context.Transaction;
            var active = await PostgresAllocator.LockGenerationAsync(tx, address.Tenant, address.Scope, ct).ConfigureAwait(false);
            var existing = await ReadAsync(tx.Connection!, tx, address, caseId, true, ct).ConfigureAwait(false);
            if (active is null || active < address.Generation || existing is null || existing.Kind != Publication ||
                await ReadSavedPublicationAsync(tx.Connection!, tx, address, caseId, ct).ConfigureAwait(false) != anchor)
            {
                return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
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

            var recorded = await RecordAsync(context, existing.Case, observation, null, existing.Case.Owner, ct).ConfigureAwait(false);
            return new(WorkflowEffectDisposition.Recorded, recorded);
        }, cancellationToken);
    }

    private async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(NpgsqlTransaction tx, IQuerySession session,
        WorkflowRunIdentity run, CancellationToken ct)
    {
        var document = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct).ConfigureAwait(false);
        if (document?.TerminalOutcome != EdgeKind.Success || document.LastTerminalInvocation is not Guid invocation ||
            document.NextNode is not null || document.CursorId is not null || document.CurrentInvocation is not null ||
            document.Run.ActivationId is null || document.Run != run)
        {
            return null;
        }

        var visit = await session.LoadAsync<WorkflowVisitDocument>(invocation, ct).ConfigureAwait(false);
        var address = new DispatchAddress(run.Tenant, run.Scope, run.Generation, invocation);
        if (visit?.Visit is not { Phase: DispatchPhase.Completed, WorkId: Guid workId, LastOutcomeRevision: > 0 } completed ||
            completed.Intent.Run != run || completed.Intent.Address != address)
        {
            return null;
        }

        var receipt = await allocator.FindOutcomeAsync(tx, address.Tenant, workId, completed.LastOutcomeRevision, ct).ConfigureAwait(false);
        if (receipt?.Outcome is not { Kind: AllocationOutcomeKind.Succeeded, ResultReference: not null } success)
        {
            return null;
        }

        var result = await session.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(workId, receipt.Revision), ct)
            .ConfigureAwait(false);
        return result is not null && result.Address == address && result.ActivationId == run.ActivationId &&
            result.Schema == completed.Intent.ResultSchema && result.Digest == success.ResultReference &&
            DurableOutcomeWriter.Digest(result.Json) == result.Digest
            ? new(run, document.Revision, new(address, workId, receipt.Revision))
            : null;
    }

    private static DispatchAddress ValidateAnchor(WorkflowPublicationAnchor anchor)
    {
        ArgumentNullException.ThrowIfNull(anchor);
        ArgumentNullException.ThrowIfNull(anchor.Run);
        ArgumentNullException.ThrowIfNull(anchor.Outcome);
        var address = anchor.Outcome.Address;
        Validate(address);
        if (address.Tenant != anchor.Run.Tenant || address.Scope != anchor.Run.Scope || address.Generation != anchor.Run.Generation ||
            anchor.Run.ActivationId is not { Length: 64 } || anchor.Run.GraphDigest is not { Length: 64 } ||
            anchor.WorkflowRevision < 1 || anchor.Outcome.WorkId == Guid.Empty || anchor.Outcome.Revision < 1)
        {
            throw new ArgumentException("A publication requires one exact workflow run and outcome revision.", nameof(anchor));
        }

        return address;
    }

    private static async Task<WorkflowPublicationAnchor?> ReadSavedPublicationAsync(NpgsqlConnection connection,
        NpgsqlTransaction? tx, DispatchAddress address, Guid caseId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            SELECT p.workflow_id, p.workflow_revision, p.workflow_name, p.workflow_version,
                   p.graph_digest, p.activation_id, p.work_id, p.outcome_revision
            FROM strategos_effects.publication_anchor p
            JOIN strategos_effects.review_case c
              ON c.tenant = p.tenant AND c.case_id = p.case_id AND c.work_id = p.work_id
            WHERE c.tenant = $1 AND c.scope = $2 AND c.generation = $3 AND c.invocation_id = $4 AND c.case_id = $5 AND c.kind = 3
            """, connection, tx);
        Add(command, address.Tenant, address.Scope, address.Generation, address.InvocationId, caseId);
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await row.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var run = new WorkflowRunIdentity(address.Tenant, address.Scope, address.Generation,
            new(row.GetString(2), row.GetInt32(3)), row.GetString(4)) { ActivationId = row.GetString(5) };
        return WorkflowRunDocument.Key(run) == row.GetGuid(0)
            ? new(run, row.GetInt64(1), new(address, row.GetGuid(6), row.GetInt64(7)))
            : null;
    }

    private static async Task<WorkflowEffectCase?> ReadPriorPublicationAsync(NpgsqlTransaction tx, DispatchAddress address,
        WorkflowEffectDestination destination, CancellationToken ct)
    {
        await using var command = Command(tx, $"""
            SELECT {Fields}, generation, invocation_id FROM strategos_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND destination = $3 AND account = $4 AND generation < $5
                AND kind = 3 AND (observation IS NULL OR observation = 1)
            ORDER BY generation, created_at, case_id LIMIT 1
            """, address.Tenant, address.Scope, destination.Name, destination.Account, address.Generation);
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await row.ReadAsync(ct).ConfigureAwait(false)
            ? ReadCase(row, address with { Generation = row.GetInt64(20), InvocationId = row.GetGuid(21) }).Case
            : null;
    }
}
