namespace Bifrost.Execution;

/// <summary>Names one local workflow run by its tenant, its scope and its generation.</summary>
/// <remarks>The runner checks the values when a run starts or a signal arrives.</remarks>
public sealed record LocalWorkflowScope
{
    /// <summary>Gets the tenant that owns the run.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the application scope of the run within the tenant.</summary>
    public required string Scope { get; init; }

    /// <summary>Gets the generation of the scope. Defaults to one.</summary>
    public long Generation { get; init; } = 1;
}
