namespace Bifrost.Quartz;

/// <summary>Continues a page of delivery evidence for the same original portable schedule revision.</summary>
public sealed record PortableScheduleDeliveryCursor(PortableScheduleSource Source, string OccurrenceId);

/// <summary>The admission state stored by the legacy schedule journal.</summary>
public enum PortableScheduleDeliveryState
{
    /// <summary>The source still has an unsettled occurrence.</summary>
    Pending,
    /// <summary>The source recorded the admitted work identity.</summary>
    Admitted,
    /// <summary>The source recorded a definitive rejection.</summary>
    Rejected,
    /// <summary>The source lacked capacity to record a pending delivery.</summary>
    Throttled,
    /// <summary>The original admission deadline expired and the outcome needs review.</summary>
    ExpiredNeedsReview,
}

/// <summary>The admission decision pinned to an unsettled occurrence.</summary>
public sealed record PortableScheduleDeliveryPin(Guid? WorkId, string? RejectionCode, DateTimeOffset RecordedAt);

/// <summary>The original portable inbox state accompanying an admission receipt.</summary>
public enum PortableScheduleInboxWorkState
{
    /// <summary>The work is pending.</summary>
    Pending,
    /// <summary>A worker has claimed the work.</summary>
    Running,
    /// <summary>The work is waiting for retry.</summary>
    RetryDue,
    /// <summary>The work succeeded.</summary>
    Succeeded,
    /// <summary>The work ended with a known failure.</summary>
    Failed,
    /// <summary>The work requires review.</summary>
    NeedsReview,
    /// <summary>The work was cancelled.</summary>
    Cancelled,
    /// <summary>The work is waiting for external evidence without an active worker claim.</summary>
    Waiting,
}

/// <summary>The observed original inbox admission receipt and corresponding work.</summary>
public sealed record PortableScheduleInboxEvidence(Guid WorkId, DateTimeOffset? AdmissionDeadline, PortableScheduleInboxWorkState? WorkState);

/// <summary>The definitive outcomes stored in the original portable admission rejection ledger.</summary>
public enum PortableScheduleRejectionOutcome
{
    /// <summary>No rejection. The default value; never stored.</summary>
    None = 0,

    /// <summary>The destination reached its admission limit under fail-on-full policy.</summary>
    Full = 4,

    /// <summary>The original deadline elapsed before admission.</summary>
    DeadlineElapsed = 5,
}

/// <summary>The original rejection and verification of its immutable scheduled input.</summary>
public sealed record PortableScheduleRejectionEvidence(PortableScheduleRejectionOutcome Outcome, bool InputMatches);

/// <summary>How the original delivery and inbox observations agree.</summary>
public enum PortableScheduleDeliveryLink
{
    /// <summary>Pending occurrence with no observed admission decision.</summary>
    AwaitingAdmission,
    /// <summary>Pending occurrence with a matching accepted inbox receipt and pin.</summary>
    PinnedAdmission,
    /// <summary>Pending occurrence with a pinned rejection code and no accepted inbox receipt.</summary>
    PinnedRejection,
    /// <summary>Settled occurrence or compacted manual receipt with a matching accepted inbox receipt.</summary>
    SettledAdmission,
    /// <summary>Recorded admission whose inbox proof is unavailable, for example after retention.</summary>
    AdmissionEvidenceUnavailable,
    /// <summary>A terminal disposition other than admission, with no accepted inbox receipt observed.</summary>
    RecordedWithoutAdmission,
    /// <summary>At least one part of the observed identity or disposition disagrees with the original protocol.</summary>
    Inconsistent,

    /// <summary>The terminal occurrence agrees with a retained definitive portable inbox rejection.</summary>
    SettledRejection,

    /// <summary>A pending rejection pin was observed without its matching portable inbox ledger entry.</summary>
    RejectionEvidenceUnavailable,
}

/// <summary>Read-only source evidence for an original occurrence or retained manual receipt.</summary>
public sealed record PortableScheduleDeliveryEvidence(
    string OccurrenceId, string Pool, string? ManualRequestId, bool ArchivedManualReceipt,
    DateTimeOffset? NominalAt, DateTimeOffset? DueAt, DateTimeOffset RecordedAt, DateTimeOffset AdmissionDeadline,
    PortableScheduleDeliveryState State, Guid? SettledWorkId, DateTimeOffset? DeliveryLeaseUntil,
    PortableScheduleDeliveryPin? Pin, PortableScheduleInboxEvidence? Inbox, PortableScheduleDeliveryLink Link)
{
    /// <summary>The original scheduler settlement reason, when retained.</summary>
    public string? SettlementReason { get; init; }

    /// <summary>The original rejection ledger metadata without its command payload.</summary>
    public PortableScheduleRejectionEvidence? Rejection { get; init; }
}

/// <summary>A bounded source snapshot fragment. It cannot establish drain, fencing or complete historical delivery.</summary>
public sealed record PortableScheduleDeliveryPage(PortableScheduleSource Source, bool SourceKnown, DateTimeOffset? ObservedAt,
    IReadOnlyList<PortableScheduleDeliveryEvidence> Deliveries, PortableScheduleDeliveryCursor? Next);
