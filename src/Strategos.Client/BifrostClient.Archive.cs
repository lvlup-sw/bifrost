using Bifrost.Contracts;
using Bifrost.Transport;
using Strategos.Durable.Workflow;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Reads retained original revisions with an exclusive cursor on a host-bound archive.</summary>
    public async Task<ArchivedWorkHistoryV1?> ReadArchivedHistoryAsync(string tenant, RetainedBifrostWork work,
        long afterRevision = 0, int limit = 100, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(afterRevision, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(afterRevision), "Supply a nonnegative revision and a bounded page.");
        }

        var path = ArchivePath(tenant, work) + FormattableString.Invariant(
            $"/history?pool={Uri.EscapeDataString(work.Pool)}&after={afterRevision}&limit={limit}");
        using var response = await this.httpClient.GetAsync(path, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var page = await ReadJobResponseAsync<ArchivedWorkHistoryV1>(response, MaxSearchPageBytes, cancellationToken).ConfigureAwait(false);
        return page is null || JobHttpProtocol.Matches(work, tenant, afterRevision, limit, page)
            ? page : throw new HttpRequestException("The archive returned a different scope or invalid event sequence.");
    }

    /// <summary>Reads a scoped original action using the caller's operator audit grant.</summary>
    public async Task<ArchivedWorkActionV1?> ReadArchivedActionAsync(string tenant, RetainedBifrostWork work,
        Guid actionId, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(actionId, Guid.Empty);
        var path = ArchivePath(tenant, work) + $"/actions/{actionId:D}?pool={Uri.EscapeDataString(work.Pool)}";
        using var response = await this.httpClient.GetAsync(path, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var action = await ReadJobResponseAsync<ArchivedWorkActionV1>(response, MaxHistoryBytes, cancellationToken).ConfigureAwait(false);
        return action is null || JobHttpProtocol.Matches(work, tenant, actionId, action)
            ? action : throw new HttpRequestException("The archive returned a different action.");
    }

    private static string ArchivePath(string tenant, RetainedBifrostWork work)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(work);
        ArgumentException.ThrowIfNullOrWhiteSpace(work.Pool);
        ArgumentException.ThrowIfNullOrWhiteSpace(work.SourceSchema);
        ArgumentOutOfRangeException.ThrowIfEqual(work.WorkId, Guid.Empty);
        return $"{JobHttpProtocol.Prefix.TrimStart('/')}/archive/{Uri.EscapeDataString(work.SourceSchema)}/work/{work.WorkId:D}";
    }
}
