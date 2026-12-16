namespace Bifrost.Schema.Scheduler;

internal sealed class CalendarRequest
{
    public string Service { get; set; } = null!;

    public string Tenant { get; set; } = null!;

    public string ScheduleKey { get; set; } = null!;

    public Guid RequestId { get; set; }

    public string Fingerprint { get; set; } = null!;

    public string Receipt { get; set; } = null!;
}
