using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Strategos.Durable.Workflow;
using Strategos.Execution;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Stops or recovers a native operator decision using its approved original ledger identity and both observed revisions.</summary>
    public async Task<RemoteJobWorkStop> StopImportedWorkAsync(string tenant, RetainedBifrostWork work, long sourceRevision,
        long nativeRevision, Guid decision, string reason, CancellationToken cancellationToken = default)
    {
        var resource = ArchivePath(tenant, work);
        if (sourceRevision is < 1 or > 9_007_199_254_740_991 || nativeRevision is < 0 or >= 9_007_199_254_740_991 ||
            decision == Guid.Empty || !WorkActionAuditHttpProtocol.IsValidStopReason(reason))
            throw new ArgumentException("A source-addressed stop requires both observed revisions, a decision ID and a bounded reason.");
        var path = resource + FormattableString.Invariant($"/actions/{decision:D}/stop/{sourceRevision}/{nativeRevision}?tenant={Uri.EscapeDataString(tenant)}&pool={Uri.EscapeDataString(work.Pool)}");
        using var bytes = new MemoryStream();
        using (var json = new Utf8JsonWriter(bytes)) json.WriteStringValue(reason);
        using var content = new ByteArrayContent(bytes.ToArray());
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = content };
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        if (response.StatusCode == HttpStatusCode.Conflict) return new(RemoteJobWorkStopStatus.Conflict);
        var result = await ReadJobResponseAsync<ImportedWorkStopReceiptV1>(response, MaxHistoryBytes, cancellationToken).ConfigureAwait(false);
        if (result is null) return new(RemoteJobWorkStopStatus.NotFound);
        if (!WorkActionAuditHttpProtocol.MatchesImported(work.SourceSchema, tenant, work.Pool, work.WorkId, sourceRevision, nativeRevision, decision, reason, result))
            throw new HttpRequestException("The work stop receipt differs from the original source or native decision.");
        return new(RemoteJobWorkStopStatus.Recorded, result.Audit);
    }
}
