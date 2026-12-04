namespace Bifrost.Schema.Allocator;

internal sealed class WorkHistoryRecord
{
    public string Tenant { get; set; } = null!;

    public Guid WorkId { get; set; }

    public long Revision { get; set; }

    public string Kind { get; set; } = null!;

    public DateTime RecordedAt { get; set; }

    public string Snapshot { get; set; } = null!;

    public bool FromAdmission { get; set; }

    public Guid? DecisionId { get; set; }

    public string? Actor { get; set; }

    public string? Evidence { get; set; }
}
