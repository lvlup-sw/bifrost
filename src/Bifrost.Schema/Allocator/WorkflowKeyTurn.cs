namespace Bifrost.Schema.Allocator;

internal sealed class WorkflowKeyTurn
{
    public int ContinuationStreak { get; set; }

    public required string Pool { get; set; }
    public required string Tenant { get; set; }
    public required string Key { get; set; }
    public long LastTurn { get; set; }
}
