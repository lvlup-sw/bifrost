#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel;
#else
namespace Strategos.Services;
#endif

/// <summary>The named projection and outgoing message contract version for a terminal node.</summary>
public sealed record TerminalEmission(BindingReference Projection, int MessageVersion)
{
    /// <summary>The second input schema of every terminal projection.</summary>
    public const string ReceiptSchema = "bifrost.terminal-receipt.v1";

    /// <summary>The coordinator capability for atomic receipt and message delivery.</summary>
    public const string Capability = "bifrost.terminal-emission.postgresql.v1";
}

/// <summary>Identifies a committed terminal occurrence and the evidence that caused it.</summary>
public sealed record CompletionReceipt(
    Guid EmissionId, Guid RunId, string Tenant, string Scope, long Generation, VersionedKey Workflow,
    string GraphDigest, string ActivationId, string End, long Revision, TerminalApproval? Approval,
    Guid? InvocationId, Guid? WorkId, long? OutcomeRevision, Guid? ChildCallId);

/// <summary>The winning approval or timeout, including the declared authority and original cursor.</summary>
public sealed record TerminalApproval(Guid CursorId, string Node, string Grant, Guid DecisionId,
    string Outcome, string? Actor, DateTimeOffset DecidedAt);

/// <summary>A typed terminal message carries the stable application identity across Wolverine redeliveries.</summary>
public interface IWorkflowTerminalMessage
{
    /// <summary>The identity supplied to the terminal projection.</summary>
    Guid EmissionId { get; }
}
