namespace Strategos.Quartz;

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

/// <summary>The observed original inbox admission receipt and corresponding work.</summary>
public sealed record PortableScheduleInboxEvidence(Guid WorkId, DateTimeOffset? AdmissionDeadline, LegacyQuartzInboxWorkState? WorkState);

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
}

/// <summary>Read-only source evidence for an original occurrence or retained manual receipt.</summary>
public sealed record PortableScheduleDeliveryEvidence(
    string OccurrenceId, string Pool, string? ManualRequestId, bool ArchivedManualReceipt,
    DateTimeOffset? NominalAt, DateTimeOffset? DueAt, DateTimeOffset RecordedAt, DateTimeOffset AdmissionDeadline,
    PortableScheduleDeliveryState State, Guid? SettledWorkId, DateTimeOffset? DeliveryLeaseUntil,
    PortableScheduleDeliveryPin? Pin, PortableScheduleInboxEvidence? Inbox, PortableScheduleDeliveryLink Link);

/// <summary>A bounded source snapshot fragment. It cannot establish drain, fencing or complete historical delivery.</summary>
public sealed record PortableScheduleDeliveryPage(PortableScheduleSource Source, bool SourceKnown, DateTimeOffset? ObservedAt,
    IReadOnlyList<PortableScheduleDeliveryEvidence> Deliveries, PortableScheduleDeliveryCursor? Next);
