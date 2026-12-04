using System.Net.Http.Headers;
using Bifrost.Contracts;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Requests one authorized calendar mutation or read. A concealed actor grant returns null.</summary>
    public async Task<ScheduleOperatorReceiptV1?> OperateScheduleAsync(ScheduleOperatorRequestV1 command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (!ScheduleOperatorRules.IsValid(command)) throw new ArgumentException("Invalid schedule operation.", nameof(command));
        using var request = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/schedules/operate");
        request.Content = new ByteArrayContent(WireJson.Serialize(command));
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var result = await ReadJobResponseAsync<ScheduleOperatorReceiptV1>(response, MaxSearchPageBytes, cancellationToken).ConfigureAwait(false);
        if (result is not null && (result.SchemaVersion != 1 || result.Tenant != command.Tenant || result.Service != command.Service ||
            result.Schedule != command.Schedule || result.Action != command.Action))
            throw new HttpRequestException("The server returned a different schedule address or operation.");
        return result;
    }
}
