using System.Net.Http.Headers;
using Bifrost.Contracts;
using Bifrost.Transport;
using Strategos.Execution;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Applies or replays the operator decision and reads its committed receipt.</summary>
    public async Task<EffectReviewReceiptV1?> DecideEffectAsync(string tenant, EffectReviewTarget target, EffectReviewCommandV1 command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (!EffectReviewCommand.IsValid(command))
        {
            throw new ArgumentException("Invalid effect review command.", nameof(command));
        }

        using var request = new HttpRequestMessage(HttpMethod.Put, ReviewPath(tenant, target)) { Content = new ByteArrayContent(WireJson.Serialize(command)) };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var receipt = await ReadJobResponseAsync<EffectReviewReceiptV1>(response, MaxReceiptBytes, cancellationToken).ConfigureAwait(false);
        return receipt is null || JobHttpProtocol.Matches(tenant, target, command, receipt) ? receipt
            : throw new HttpRequestException("The journal returned a different decision receipt.");
    }

    /// <summary>Reads the independently authorized audit for a committed operator decision.</summary>
    public async Task<EffectReviewAuditV1?> ReadEffectReviewAuditAsync(string tenant, EffectReviewTarget target,
        CancellationToken cancellationToken = default)
    {
        using var response = await this.httpClient.GetAsync(ReviewPath(tenant, target), HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        var audit = await ReadJobResponseAsync<EffectReviewAuditV1>(response, MaxHistoryBytes, cancellationToken).ConfigureAwait(false);
        return audit is null || JobHttpProtocol.Matches(tenant, target, audit.Receipt) ? audit
            : throw new HttpRequestException("The journal returned a different decision audit.");
    }

    private static string ReviewPath(string tenant, EffectReviewTarget target)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(target);
        if (!target.IsValid)
        {
            throw new ArgumentException("Supply an exact work, case and decision identity.", nameof(target));
        }

        _ = WireJson.Serialize(target.Job);
        return JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.EffectReviewPath(target);
    }
}
