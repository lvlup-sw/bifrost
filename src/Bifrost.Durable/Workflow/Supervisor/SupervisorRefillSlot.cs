namespace Strategos.Durable.Workflow.Supervisor;

internal sealed class SupervisorRefillSlot
{
    internal Guid? ReleasingWork { get; set; }
    internal string[] Pools { get; set; } = [];
    internal TimeSpan Duration { get; set; }
    internal SupervisedClaim? Replacement { get; set; }
}
