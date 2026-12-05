namespace Bifrost.Schema.Scheduler;

internal sealed class CalendarChange
{
    public string Service { get; set; } = null!;

    public string Tenant { get; set; } = null!;

    public string ScheduleKey { get; set; } = null!;

    public long Sequence { get; set; }

    public string Kind { get; set; } = null!;

    public DateTime RecordedAt { get; set; }

    public long Generation { get; set; }

    public long Revision { get; set; }

    public string? OccurrenceId { get; set; }

    public Guid? WorkId { get; set; }

    public short? Disposition { get; set; }

    public long? MissedCount { get; set; }

    public string? MissedPolicy { get; set; }

    public Guid HistoryId { get; set; }
}
