using System.Buffers;
using System.Buffers.Text;
using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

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

/// <summary>An authenticated and repeatable request to cancel and compensate a verified occurrence.</summary>
public sealed record DurableCompensationRequest(Guid DecisionId, string Actor, IReadOnlySet<string> Grants, OutcomeNotification Proof);

/// <summary>The disposition and saved evidence for a compensation attempt.</summary>
public sealed record DurableCompensationResult(bool Applied, WorkflowCompensationDocument? Receipt = null, string? Reason = null);

/// <summary>An authenticated request to cancel an active or completed multi-visit workflow run and unwind its compensations in reverse order.</summary>
public sealed record DurableRollbackRequest(Guid DecisionId, string Actor, IReadOnlySet<string> Grants, string Reason);

/// <summary>The disposition and current rollback state of an explicit workflow rollback request.</summary>
public sealed record DurableRollbackResult(
    bool Accepted,
    WorkflowRollbackState? Rollback = null,
    DispatchIntent? NextCompensationIntent = null,
    string? Reason = null);

public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to apply a workflow compensation.</summary>
    public const string CompensationGrant = "workflow.compensate";

    /// <summary>Applies the separately identified pure compensation of the currently eligible verified effect.</summary>
    public async Task<DurableCompensationResult> CancelAndCompensateAsync(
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
            return new DurableCompensationResult(false, Reason: "The proof does not identify this workflow generation.");
        }

        if (transactions.KernelPathEnabled)
        {
            var kernelComp = await EmbeddedWorkflowKernelStore.TryCancelAndCompensateKernelRunAsync(
                transactions,
                activations,
                compensationEvidence,
                run,
                request,
                cancellationToken);
            if (kernelComp is not null)
            {
                return kernelComp;
            }
        }

        return new(false, Reason: "No matching kernel generation.");
    }

    /// <summary>Cancels an active or completed multi-visit workflow generation and unwinds its completed visits in reverse sequence order.</summary>
    public async Task<DurableRollbackResult> RollbackWorkflowAsync(
        WorkflowRunIdentity run, DurableRollbackRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Grants);
        ArgumentOutOfRangeException.ThrowIfEqual(request.DecisionId, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Reason);
        if (!request.Grants.Contains(CompensationGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the workflow compensation grant.");
        }

        if (transactions.KernelPathEnabled)
        {
            var kernelRollback = await EmbeddedWorkflowKernelStore.TryRollbackKernelWorkflowAsync(
                transactions,
                activations,
                routes,
                run,
                request,
                cancellationToken);
            if (kernelRollback is not null)
            {
                return kernelRollback;
            }
        }

        return new(false, Reason: "No matching kernel generation.");
    }

    internal static Guid CompensationIdentity(string kind, string tenant, Guid identity)
    {
        const string prefix = "bifrost-compensation:";
        int maxBytes = prefix.Length + Encoding.UTF8.GetMaxByteCount(kind.Length) + 1 + 11 + 1
            + Encoding.UTF8.GetMaxByteCount(tenant.Length) + 1 + 32;
        byte[]? rented = null;
        Span<byte> buffer = maxBytes <= 512
            ? stackalloc byte[512]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));
        try
        {
            int offset = 0;
            "bifrost-compensation:"u8.CopyTo(buffer);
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
