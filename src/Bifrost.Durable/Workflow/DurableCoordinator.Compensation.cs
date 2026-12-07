using System.Buffers;
using System.Buffers.Text;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>Certifies the exact application effect occurrence for a committed success.</summary>
public interface IDurableCompensationEvidence
{
    /// <summary>Reads the verified applied occurrence ID through the caller's active transaction.</summary>
    /// <remarks>Return null for ambiguous evidence or unrelated receipts. Do not call an external provider.</remarks>
    ValueTask<string?> FindAppliedEffectAsync(NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken);
}

/// <summary>Receipt for a separately identified workflow compensation.</summary>
public sealed record WorkflowCompensationDocument(
    Guid Id, Guid DecisionId, WorkflowRunIdentity Run, OutcomeNotification Proof, string Effect,
    string Compensation, string Actor, JsonElement State, DateTimeOffset RecordedAt);

/// <summary>The compensation to which a tenant's decision identity was committed.</summary>
public sealed record WorkflowCompensationDecisionDocument(Guid Id, Guid CompensationId);

/// <summary>An authenticated and repeatable request to cancel and compensate a verified occurrence.</summary>
public sealed record DurableCompensationRequest(Guid DecisionId, string Actor, IReadOnlySet<string> Grants, OutcomeNotification Proof);

/// <summary>The disposition and saved evidence for a compensation attempt.</summary>
public sealed record DurableCompensationResult(bool Applied, WorkflowCompensationDocument? Receipt = null, string? Reason = null);

public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to apply a workflow compensation.</summary>
    public const string CompensationGrant = "workflow.compensate";

    /// <summary>Applies the separately identified pure compensation of the currently eligible verified effect.</summary>
    public Task<DurableCompensationResult> CancelAndCompensateAsync(
        WorkflowRunIdentity run, DurableCompensationRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentNullException.ThrowIfNull(request.Proof);
        ArgumentOutOfRangeException.ThrowIfEqual(request.DecisionId, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        if (!request.Grants.Contains(CompensationGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the workflow compensation grant.");
        }

        var notice = request.Proof;
        var address = notice.Address;
        if (address is null || address.Tenant != run.Tenant || address.Scope != run.Scope || address.Generation != run.Generation ||
            address.InvocationId == Guid.Empty || notice.WorkId == Guid.Empty || notice.Revision <= 0)
        {
            return Task.FromResult(new DurableCompensationResult(false, Reason: "The proof does not identify this workflow generation."));
        }

        return transactions.ExecuteScopedAsync<DurableCompensationResult>(ExecutionTransaction.Resume, request.DecisionId, null,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
        {
            var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct)
                .ConfigureAwait(false);
            Guid id = CompensationIdentity("visit", address.Tenant, address.InvocationId);
            Guid decision = CompensationIdentity("decision", address.Tenant, request.DecisionId);
            var owner = await context.Documents.LoadAsync<WorkflowCompensationDecisionDocument>(decision, ct).ConfigureAwait(false);
            if (owner is not null && owner.CompensationId != id)
            {
                return new(false, Reason: "The decision already names another compensation.");
            }

            var current = await context.Documents.LoadAsync<WorkflowCompensationDocument>(id, ct).ConfigureAwait(false);
            if (current is not null)
            {
                return current.Run == run && current.Proof == notice &&
                    (current.DecisionId != request.DecisionId || current.Actor == request.Actor)
                    ? new(false, current)
                    : new(false, Reason: "The saved compensation has different evidence.");
            }

            if (observed is null || observed.ActiveGeneration != run.Generation || observed.VisitGeneration != run.Generation ||
                observed.WorkId != notice.WorkId || observed.CurrentOutcome is not { Outcome.Kind: AllocationOutcomeKind.Succeeded } receipt ||
                receipt.Revision != notice.Revision || compensationEvidence is null)
            {
                return new(false, Reason: "The original committed effect could not be established.");
            }

            var document = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct).ConfigureAwait(false);
            var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
            if (document is null || document.Run != run || document.ParentCallId is not null || visit is null || visit.ForkArm is not null ||
                visit.Visit.Intent.Run != run || visit.Visit.Intent.Address != address || visit.Visit.WorkId != notice.WorkId)
            {
                return new(false, Reason: "The visit does not own a compensable workflow cursor.");
            }

            bool awaiting = visit.Visit.Phase == DispatchPhase.AwaitingOutcome && visit.Visit.LastOutcomeRevision < notice.Revision &&
                document.CurrentInvocation == address.InvocationId && document.CursorId == visit.Visit.Intent.CursorId &&
                document.NextNode == visit.Visit.Intent.Node;
            bool terminal = document.TerminalOutcome == EdgeKind.Success && document.LastTerminalInvocation == address.InvocationId;
            if (!awaiting && !terminal)
            {
                return new(false, Reason: "The effect is no longer the workflow's eligible visit.");
            }

            var original = await ReadOutcomeAsync(context, visit.Visit.Intent, notice, receipt, ct).ConfigureAwait(false);
            var effect = await compensationEvidence.FindAppliedEffectAsync(context.Transaction, notice, ct).ConfigureAwait(false);
            var execution = this.RestoreExecution(document, receipt.RecordedAt);
            if (original is null || string.IsNullOrWhiteSpace(effect) ||
                execution.Table.FindCompensation(visit.Visit.Intent.Node, new CompensationContext(address.InvocationId.ToString("N"), effect))
                    is not { } compensation)
            {
                return new(false, Reason: "No authored compensation has verified applied effect evidence.");
            }

            JsonElement state = document.State;
            if (awaiting)
            {
                var selected = execution.Planner.Plan(notice,
                    new ContinuationObservation(document.Revision, observed.ActiveGeneration, visit.Visit, state, receipt.Revision, original));
                if (selected is not { Disposition: ContinuationDisposition.Selected, Mutation: { } mutation })
                {
                    return new(false, Reason: "The committed success does not match the pinned workflow transition.");
                }

                state = mutation.State;
            }

            var input = JsonSerializer.SerializeToElement(
                new CompensationContext(compensation.Invocation, compensation.Effect), JsonSerializerOptions.Web);
            var result = execution.Bindings.Invoke(compensation.Function, [state, input]).Clone();
            if (result.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation requires a valid workflow state result.");
            }

            var recordedAt = await DatabaseNowAsync(context, ct).ConfigureAwait(false);
            var saved = new WorkflowCompensationDocument(id, request.DecisionId, run, notice, effect, compensation.Compensation,
                request.Actor, result, recordedAt);
            context.Documents.Insert(saved);
            context.Documents.Insert(new WorkflowCompensationDecisionDocument(decision, id));
            context.Documents.Store(visit with
            {
                Visit = visit.Visit with { LastOutcomeRevision = notice.Revision, Phase = DispatchPhase.Completed, CancellationRequested = true },
            });
            var advanced = document with
            {
                State = result,
                Revision = checked(document.Revision + 1),
                NextNode = null,
                CursorId = null,
                CurrentInvocation = null,
                TerminalOutcome = EdgeKind.Cancelled,
                LastTerminalInvocation = address.InvocationId,
            };
            context.Documents.Store(advanced);
            await context.ObserveWriteAsync("workflow-compensation", ct).ConfigureAwait(false);
            return new(true, saved);
        }, cancellationToken);
    }

    private static Guid CompensationIdentity(string kind, string tenant, Guid identity)
    {
        const string prefix = "strategos-compensation:";
        int maxBytes = prefix.Length + Encoding.UTF8.GetMaxByteCount(kind.Length) + 1 + 11 + 1
            + Encoding.UTF8.GetMaxByteCount(tenant.Length) + 1 + 32;
        byte[]? rented = null;
        Span<byte> buffer = maxBytes <= 512
            ? stackalloc byte[512]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));
        try
        {
            int offset = 0;
            "strategos-compensation:"u8.CopyTo(buffer);
            offset += prefix.Length;
            offset += Encoding.UTF8.GetBytes(kind.AsSpan(), buffer[offset..]);
            buffer[offset++] = (byte)':';
            _ = Utf8Formatter.TryFormat(tenant.Length, buffer[offset..], out int lengthWritten);
            offset += lengthWritten;
            buffer[offset++] = (byte)':';
            offset += Encoding.UTF8.GetBytes(tenant.AsSpan(), buffer[offset..]);
            buffer[offset++] = (byte)':';
            _ = Utf8Formatter.TryFormat(identity, buffer[offset..], out int guidWritten, new StandardFormat('N'));
            offset += guidWritten;

            Span<byte> hash = stackalloc byte[32];
            SHA256.HashData(buffer[..offset], hash);
            return new Guid(hash[..16]);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }
}
