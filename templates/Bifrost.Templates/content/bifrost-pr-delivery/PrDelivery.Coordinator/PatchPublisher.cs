using Microsoft.Extensions.Logging;
using PrDelivery.Catalog;

namespace PrDelivery.Coordinator;

/// <summary>Applies each <see cref="PatchReady"/> message through the pull request host.</summary>
/// <remarks>
/// The coordinator commits the message in the same transaction as the end of the run, and Wolverine delivers it at least
/// once from the durable queue. The host makes a repeated delivery a no-op through the emission identity.
/// </remarks>
public sealed partial class PatchPublisher(IPullRequestHost host, ILogger<PatchPublisher> logger)
{
    /// <summary>Applies the patch to the head it was built on.</summary>
    public async Task<PublishOutcome> PublishAsync(PatchReady message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (message.Patch.Revision != message.Revision)
        {
            throw new InvalidOperationException("The patch belongs to another revision.");
        }

        var outcome = await host.ApplyAsync(message.EmissionId, message.Patch, cancellationToken);
        this.Published(message.Revision.Repository, message.Revision.Number, message.Revision.Head, outcome);
        return outcome;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Patch for {Repository}#{Number} at {Head}: {Outcome}")]
    private partial void Published(string repository, int number, string head, PublishOutcome outcome);
}

/// <summary>The Wolverine handler of the terminal message.</summary>
public static class PatchReadyHandler
{
    /// <summary>Publishes the patch.</summary>
    public static Task Handle(PatchReady message, PatchPublisher publisher, CancellationToken cancellationToken) =>
        publisher.PublishAsync(message, cancellationToken);
}
