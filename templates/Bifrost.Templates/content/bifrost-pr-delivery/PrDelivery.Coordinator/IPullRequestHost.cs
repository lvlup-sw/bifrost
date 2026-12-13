using PrDelivery.Catalog;

namespace PrDelivery.Coordinator;

/// <summary>What the publisher did with a patch.</summary>
public enum PublishOutcome
{
    /// <summary>The host wrote one commit on the revision head.</summary>
    Applied,

    /// <summary>The pull request head moved after the revision. The host wrote nothing.</summary>
    Stale,

    /// <summary>A file at the revision head differs from the content the patch was built on. The host wrote nothing.</summary>
    Conflict,

    /// <summary>An earlier delivery of the same terminal message already wrote the commit.</summary>
    AlreadyApplied,

    /// <summary>The patch has no edits. The host wrote nothing.</summary>
    NoChange,
}

/// <summary>
/// Writes a patch to a pull request only on the head that the patch was built on. An implementation fences the write
/// itself, not only a read before it: the head can move between a read and a write.
/// </summary>
/// <remarks>
/// The template ships <see cref="LocalGitPullRequestHost"/>. For a hosted service, create the commit on the revision head
/// and move the branch with the service's own precondition, for example a ref update that is not forced.
/// </remarks>
public interface IPullRequestHost
{
    /// <summary>Applies the patch of one terminal message to its revision.</summary>
    /// <param name="emissionId">The terminal message identity. A repeated delivery with the same identity writes nothing.</param>
    /// <param name="patch">The patch and the revision it was built on.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    Task<PublishOutcome> ApplyAsync(Guid emissionId, Patch patch, CancellationToken cancellationToken);
}
