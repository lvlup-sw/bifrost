using System.Data;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Reads the exact successful terminal workflow revision and selected typed dispatch outcome.</summary>
    public async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(WorkflowRunIdentity run,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var transaction = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await using var session = documents.LightweightSession(transaction);
        return await this.ReadPublicationAnchorAsync(transaction, session, run, cancellationToken);
    }

    /// <summary>Recovers the original publication anchor from its exact authorized journal case.</summary>
    public async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(DispatchAddress address, Guid caseId,
        CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await ReadSavedPublicationAsync(connectionScope.Connection, null, address, caseId, cancellationToken);
    }

    /// <summary>Looks up an existing exact publication without granting a send.</summary>
    public async Task<WorkflowEffectCase?> ReadPublicationCaseAsync(WorkflowPublicationAnchor anchor, WorkflowEffectKey key,
        CancellationToken cancellationToken = default)
    {
        var address = ValidateAnchor(anchor);
        Validate(key);
        var caseId = Identity(address, key);
        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var existing = await ReadAsync(connectionScope.Connection, null, address, caseId, false, cancellationToken);
        return existing?.Kind == Publication && existing.Case.Intent?.Key == key &&
            await ReadSavedPublicationAsync(connectionScope.Connection, null, address, caseId, cancellationToken) == anchor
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

        return await this.AuthorizeSendAsync(ExecutionTransaction.Resume, address, (owner: this, address, anchor, intent),
            static (state, context, token) => state.owner.ReservePublicationSendAsync(
                context, state.address, state.anchor, state.intent, token), cancellationToken);
    }

    private async Task<WorkflowEffectResult> ReservePublicationSendAsync(
        WorkflowTransactionContext context, DispatchAddress address, WorkflowPublicationAnchor anchor,
        WorkflowEffectIntent intent, CancellationToken cancellationToken)
    {
        var tx = context.Transaction;
        var active = await PostgresAllocator.LockGenerationAsync(tx, address.Tenant, address.Scope, cancellationToken);
        if (active != address.Generation || anchor.Run.ActivationId is not { } activationId ||
            await this.ReadPublicationAnchorAsync(tx, context.Documents, anchor.Run, cancellationToken) != anchor)
        {
            return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
        }

        var blocker = await ReadPriorPublicationAsync(tx, address, intent.Destination, cancellationToken);
        if (blocker is not null)
        {
            return new(WorkflowEffectDisposition.BlockedByPriorPublication, blocker);
        }

        var caseId = Identity(address, intent.Key);
        var existing = await ReadAsync(tx.Connection!, tx, address, caseId, true, cancellationToken);
        if (existing is not null && (existing.Kind != Publication ||
            await ReadSavedPublicationAsync(tx.Connection!, tx, address, caseId, cancellationToken) != anchor))
        {
            return new(WorkflowEffectDisposition.Conflict);
        }

        var grant = await ReserveAsync(context, address, anchor.Outcome.WorkId, null, intent, Publication, cancellationToken);
        if (existing is null && grant.Disposition == WorkflowEffectDisposition.SendAuthorized)
        {
            await using (var mat = Command(tx, "SELECT bifrost_allocation.materialize_virtual_outcome($1, $2)", address.Tenant, anchor.Outcome.WorkId))
            {
                await mat.ExecuteScalarAsync(cancellationToken);
            }

            await using var insert = Command(tx, """
                INSERT INTO bifrost_effects.publication_anchor
                    (tenant, case_id, workflow_id, workflow_revision, workflow_name, workflow_version,
                     graph_digest, activation_id, work_id, outcome_revision)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                """, address.Tenant, caseId, WorkflowRunDocument.Key(anchor.Run), anchor.WorkflowRevision,
                anchor.Run.Workflow.Name, anchor.Run.Workflow.Version,
                anchor.Run.GraphDigest, activationId, anchor.Outcome.WorkId, anchor.Outcome.Revision);
            await insert.ExecuteNonQueryAsync(cancellationToken);
            await context.ObserveWriteAsync("publication-anchor", cancellationToken);
        }

        return grant;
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
            new RecoveryScope(address.Tenant, address.Scope), (owner: this, anchor, caseId, expectedRevision, observation, address),
            static async (state, context, cancellationToken) =>
            {
                var (owner, anchor, caseId, expectedRevision, observation, address) = state;
                var tx = context.Transaction;
                var active = await PostgresAllocator.LockGenerationAsync(tx, address.Tenant, address.Scope, cancellationToken);
                var existing = await ReadAsync(tx.Connection!, tx, address, caseId, true, cancellationToken);
                if (active is null || active < address.Generation || existing is null || existing.Kind != Publication ||
                    await ReadSavedPublicationAsync(tx.Connection!, tx, address, caseId, cancellationToken) != anchor)
                {
                    return new WorkflowEffectResult(WorkflowEffectDisposition.Ineligible);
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

                var recorded = await RecordAsync(context, existing.Case, observation, null, existing.Case.Owner, cancellationToken);
                return new(WorkflowEffectDisposition.Recorded, recorded);
            }, cancellationToken);
    }

    /// <summary>A superseded generation may reconcile an authorized send. Only the active generation can authorize a new one.</summary>
    private async Task<WorkflowPublicationAnchor?> ReadPublicationAnchorAsync(NpgsqlTransaction tx, VisitAndResultSession session,
        WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            dataSource,
            tx.Connection!,
            tx,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (kernelRow is not null && kernelRow.ServiceSchema == session.DocumentStore.SchemaName &&
            kernelRow.Generation > run.Generation && run.ActivationId is not null)
        {
            var prior = await EmbeddedWorkflowKernelStore.ReadPriorDeliveryRunAsync(
                tx.Connection!, tx, kernelRow.ServiceSchema, run, cancellationToken);
            if (prior is null)
            {
                return null;
            }

            await using var saved = Command(tx, """
                SELECT c.invocation_id, p.work_id, p.outcome_revision
                FROM bifrost_effects.publication_anchor AS p
                JOIN bifrost_effects.review_case AS c
                  ON c.tenant = p.tenant AND c.case_id = p.case_id AND c.work_id = p.work_id
                WHERE p.tenant = $1 AND c.scope = $2 AND c.generation = $3 AND c.kind = 3
                  AND p.workflow_id = $4 AND p.workflow_revision = $5 AND p.graph_digest = $6 AND p.activation_id = $7
                  AND p.workflow_name = $8 AND p.workflow_version = $9
                """, run.Tenant, run.Scope, run.Generation, prior.Id, prior.Revision, run.GraphDigest, run.ActivationId,
                run.Workflow.Name, run.Workflow.Version);
            await using var row = await saved.ExecuteReaderAsync(cancellationToken);
            return await row.ReadAsync(cancellationToken)
                ? new(run, prior.Revision, new(new(run.Tenant, run.Scope, run.Generation, row.GetGuid(0)), row.GetGuid(1), row.GetInt64(2)))
                : null;
        }

        WorkflowRunDocument? document = kernelRow is not null &&
            string.Equals(kernelRow.ServiceSchema, session.DocumentStore.SchemaName, StringComparison.Ordinal) &&
            kernelRow.Generation == run.Generation
            ? EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow)
            : null;
        if (document?.TerminalOutcome != EdgeKind.Success || document.LastTerminalInvocation is not Guid invocation ||
            document.NextNode is not null || document.CursorId is not null || document.CurrentInvocation is not null ||
            document.Run.ActivationId is null || document.Run != run)
        {
            return null;
        }

        var visit = await session.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken);
        var address = new DispatchAddress(run.Tenant, run.Scope, run.Generation, invocation);
        var observed = await allocator.ObserveVisitAsync(tx, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (visit is not null)
        {
            if (visit.Visit is not { Phase: DispatchPhase.Completed, WorkId: Guid visitedWorkId, LastOutcomeRevision: > 0 } completed ||
                completed.Intent.Run != run || completed.Intent.Address != address)
            {
                return null;
            }

            var receipt = await allocator.FindOutcomeAsync(tx, address.Tenant, visitedWorkId, completed.LastOutcomeRevision, cancellationToken);
            if (receipt?.Outcome is not { Kind: AllocationOutcomeKind.Succeeded, ResultReference: not null } success)
            {
                return null;
            }

            var result = await session.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(visitedWorkId, receipt.Revision), cancellationToken);
            return result is not null && result.Address == address && result.ActivationId == run.ActivationId &&
                result.Schema == completed.Intent.ResultSchema && result.Digest == success.ResultReference &&
                result.HasAuthenticDigest()
                ? new(run, document.Revision, new(address, visitedWorkId, receipt.Revision))
                : null;
        }

        if (observed is not { WorkId: Guid directWorkId, CurrentOutcome: { Revision: > 0, Outcome: { Kind: AllocationOutcomeKind.Succeeded, ResultReference: not null } directSuccess } directReceipt } ||
            observed.VisitGeneration != run.Generation)
        {
            return null;
        }

        var directResult = await session.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(directWorkId, directReceipt.Revision), cancellationToken);
        return directResult is not null && directResult.Address == address && directResult.ActivationId == run.ActivationId &&
            directResult.Digest == directSuccess.ResultReference && directResult.HasAuthenticDigest()
            ? new(run, document.Revision, new(address, directWorkId, directReceipt.Revision))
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
        NpgsqlTransaction? tx, DispatchAddress address, Guid caseId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT p.workflow_id, p.workflow_revision, p.workflow_name, p.workflow_version,
                   p.graph_digest, p.activation_id, p.work_id, p.outcome_revision
            FROM bifrost_effects.publication_anchor p
            JOIN bifrost_effects.review_case c
              ON c.tenant = p.tenant AND c.case_id = p.case_id AND c.work_id = p.work_id
            WHERE c.tenant = $1 AND c.scope = $2 AND c.generation = $3 AND c.invocation_id = $4 AND c.case_id = $5 AND c.kind = 3
            """, connection, tx);
        PgParamBuilder.For(command.Parameters)
            .Text(address.Tenant)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(address.InvocationId)
            .Uuid(caseId);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken))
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
        WorkflowEffectDestination destination, CancellationToken cancellationToken)
    {
        await using var command = Command(tx, $"""
            SELECT {Fields}, generation, invocation_id FROM bifrost_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND destination = $3 AND account = $4 AND generation < $5
                AND kind = 3 AND (observation IS NULL OR observation = 1)
            ORDER BY generation, created_at, case_id LIMIT 1
            """, address.Tenant, address.Scope, destination.Name, destination.Account, address.Generation);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        return await row.ReadAsync(cancellationToken)
            ? ReadCase(row, address with { Generation = row.GetInt64(20), InvocationId = row.GetGuid(21) }).Case
            : null;
    }
}
