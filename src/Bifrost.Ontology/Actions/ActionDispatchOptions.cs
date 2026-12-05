namespace Strategos.Ontology.Actions;

/// <summary>
/// Options controlling action dispatch behavior. Every hard precondition is
/// enforced by default, including when an <see cref="ActionContext"/> carries no
/// options; hard formulas containing a relation are enforced even after opting out.
/// </summary>
public sealed record ActionDispatchOptions
{
    /// <summary>
    /// Default options: every hard precondition is enforced.
    /// </summary>
    public static readonly ActionDispatchOptions Default = new();

    /// <summary>
    /// When true (the default), the dispatcher requires every hard precondition to
    /// evaluate satisfied before dispatch. Unsatisfied and indeterminate results fail
    /// closed. Set to false to enforce only hard formulas that contain a relation.
    /// </summary>
    public bool EnforcePreconditions { get; init; } = true;
}
