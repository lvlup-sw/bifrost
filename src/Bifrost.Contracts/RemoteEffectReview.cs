using System.Text;
using System.Text.Json;
using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>The stable work, effect case and decision addressed by an operator.</summary>
public sealed record EffectReviewTarget
{
    /// <summary>Gets the job that ran the work.</summary>
    public required JobKeyV1 Job { get; init; }

    /// <summary>Gets the work that recorded the effect.</summary>
    public required Guid WorkId { get; init; }

    /// <summary>Gets the effect review case.</summary>
    public required Guid CaseId { get; init; }

    /// <summary>Gets the operator decision that the caller records or recovers.</summary>
    public required Guid DecisionId { get; init; }

    /// <summary>Checks the mandatory nonempty identifiers.</summary>
    public bool IsValid => this.Job is not null && this.WorkId != Guid.Empty && this.CaseId != Guid.Empty && this.DecisionId != Guid.Empty;
}

/// <summary>The retained work and the operator decision of an effect-free rerun.</summary>
public sealed record EffectFreeRerunTarget
{
    /// <summary>Gets the job that ran the work.</summary>
    public required JobKeyV1 Job { get; init; }

    /// <summary>Gets the retained parent work that the replacement reruns.</summary>
    public required Guid WorkId { get; init; }

    /// <summary>Gets the operator decision that the caller records or recovers.</summary>
    public required Guid DecisionId { get; init; }
}

/// <summary>A recorded receipt, an invisible target, or a conflicting revision or observation.</summary>
public enum EffectReviewStatus
{
    /// <summary>The decision is currently invisible or unauthorized.</summary>
    NotFound,
    /// <summary>The evidence, case revision, completion or decision identity conflicts.</summary>
    Conflict,
    /// <summary>The original receipt for an accepted or replayed decision.</summary>
    Recorded,
}

/// <summary>The result of submitting one operator decision.</summary>
public sealed record EffectReviewResult(EffectReviewStatus Status, EffectReviewReceiptV1? Receipt = null);

/// <summary>Records and audits scope-checked admitted-work effect decisions.</summary>
public interface IRemoteEffectReview
{
    /// <summary>Applies or replays one exact decision at the supplied case revision.</summary>
    ValueTask<EffectReviewResult> DecideAsync(RemoteJobPrincipal principal, EffectReviewTarget target,
        EffectReviewCommandV1 command, CancellationToken cancellationToken = default);

    /// <summary>Reads the committed original evidence with the separate audit permission.</summary>
    ValueTask<EffectReviewAuditV1?> ReadAuditAsync(RemoteJobPrincipal principal, EffectReviewTarget target,
        CancellationToken cancellationToken = default);
}

/// <summary>Checks the legal evidence variants and the result needed for an optional terminal resolution.</summary>
public static class EffectReviewCommand
{
    /// <summary>Validates the decision before a caller enters the journal.</summary>
    public static bool IsValid(EffectReviewCommandV1 command)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (command.SchemaVersion != 1 || command.ExpectedCaseRevision is <= 0 or >= 9_007_199_254_740_991 ||
            !ValidText(command.Reason) || command.Observation is not { } observation || !ValidText(observation.Evidence) ||
            !Enum.IsDefined(observation.Kind) || (observation.Kind == EffectObservationKindV1.ProvenNotApplied) != observation.SendRevision.HasValue ||
            observation.SendRevision is < 0)
        {
            return false;
        }

        return command.Completion switch
        {
            null => true,
            { ExpectedWorkRevision: <= 0 or >= 9_007_199_254_740_991 } => false,
            { Resolution: EffectReviewResolutionV1.ConfirmNotApplied } absent => observation.Kind == EffectObservationKindV1.ProvenNotApplied &&
                absent.ResultSchema is null && absent.Result.ValueKind == JsonValueKind.Undefined,
            { Resolution: EffectReviewResolutionV1.ConfirmResult } applied => observation.Kind == EffectObservationKindV1.Applied &&
                !string.IsNullOrWhiteSpace(applied.ResultSchema) && applied.Result.ValueKind is not (JsonValueKind.Undefined or JsonValueKind.Null),
            _ => false,
        };
    }

    private static bool ValidText(string? value) =>
        !string.IsNullOrWhiteSpace(value) && !value.Contains('\0') && Encoding.UTF8.GetByteCount(value) <= 512;
}
