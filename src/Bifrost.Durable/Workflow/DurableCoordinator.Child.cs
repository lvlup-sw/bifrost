using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Wakes the parent to read its own child's authoritative terminal receipt.</summary>
public sealed record DurableChildOutcomeMessage(WorkflowRunIdentity Parent, Guid CallId);

public sealed partial class DurableCoordinator
{
    internal const string ChildScopePrefix = "bifrost-child:";

    /// <summary>Advances only the waiting parent cursor owned by this committed child outcome.</summary>
    public Task<ContinuationDisposition> ResumeChildAsync(
        DurableChildOutcomeMessage message, DurableMessageEnvelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Parent);
        ArgumentOutOfRangeException.ThrowIfEqual(message.CallId, Guid.Empty);
        return EmbeddedWorkflowKernelStore.ResumeChildAsync(transactions, activations, routes, message, cancellationToken);
    }

    internal static Guid ChildCallId(WorkflowRunIdentity parent, long revision, string node)
    {
        var identity = FormattableString.Invariant($"bifrost-child-call-v1:{DurableWorkflowRunReader.Key(parent):N}:{revision}:{node}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
    }
}
