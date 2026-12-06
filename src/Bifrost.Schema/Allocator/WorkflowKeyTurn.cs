namespace Bifrost.Schema.Allocator;

internal sealed class WorkflowKeyTurn
{
    public string Pool { get; set; } = null!;

    public string Tenant { get; set; } = null!;

    public string FairnessKey { get; set; } = null!;

    public long? LastTurn { get; set; }

    public long PendingCount { get; set; }
}
