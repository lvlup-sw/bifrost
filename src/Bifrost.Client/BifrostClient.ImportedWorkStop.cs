using System.Net;
using System.Net.Http.Headers;
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Transport;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Stops or recovers a native operator decision using its approved original ledger identity and both observed revisions.</summary>
    public async Task<RemoteJobWorkStop> StopImportedWorkAsync(string tenant, ImportedWorkStop stop, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stop);
        var (work, sourceRevision, nativeRevision, decision, reason) = (stop.Work, stop.SourceRevision, stop.NativeRevision, stop.Decision, stop.Reason);
        var resource = ArchivePath(tenant, work);
        if (sourceRevision is < 1 or > 9_007_199_254_740_991 || nativeRevision is < 0 or >= 9_007_199_254_740_991 ||
            decision == Guid.Empty || !WorkActionAuditHttpProtocol.IsValidStopReason(reason))
            throw new ArgumentException("A source-addressed stop requires both observed revisions, a decision ID and a bounded reason.");
        var path = resource + FormattableString.Invariant($"/actions/{decision:D}/stop/{sourceRevision}/{nativeRevision}?tenant={Uri.EscapeDataString(tenant)}&pool={Uri.EscapeDataString(work.Pool)}");
        using var bytes = PooledJsonWriterScope.RentValidatedRelaxed();
        bytes.Writer.WriteStringValue(reason);
        bytes.Writer.Flush();
        using var content = new ReadOnlyMemoryContent(bytes.WrittenMemory);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = content };
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        if (response.StatusCode == HttpStatusCode.Conflict) return new(RemoteJobWorkStopStatus.Conflict);
        var result = await ReadJobResponseAsync<ImportedWorkStopReceiptV1>(response, MaxHistoryBytes, cancellationToken);
        if (result is null) return new(RemoteJobWorkStopStatus.NotFound);
        if (!WorkActionAuditHttpProtocol.MatchesImported(work.SourceSchema, tenant, work.Pool, work.WorkId, sourceRevision, nativeRevision, decision, reason, result))
            throw new HttpRequestException("The work stop receipt differs from the original source or native decision.");
        return new(RemoteJobWorkStopStatus.Recorded, result.Audit);
    }
}

/// <summary>An approved stop of historical work, addressed by its original ledger identity and both observed revisions.</summary>
public sealed record ImportedWorkStop
{
    /// <summary>Gets the retained work as the archive names it.</summary>
    public required RetainedBifrostWork Work { get; init; }

    /// <summary>Gets the revision that the operator observed in the source archive.</summary>
    public required long SourceRevision { get; init; }

    /// <summary>Gets the revision that the operator observed in the native ledger.</summary>
    public required long NativeRevision { get; init; }

    /// <summary>Gets the operator decision that makes a repeated stop a replay.</summary>
    public required Guid Decision { get; init; }

    /// <summary>Gets the bounded reason that the audit records.</summary>
    public required string Reason { get; init; }
}
