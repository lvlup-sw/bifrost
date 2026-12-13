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
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var result = await ReadJobResponseAsync<ScheduleOperatorReceiptV1>(response, MaxSearchPageBytes, cancellationToken);
        if (result is not null && (result.SchemaVersion != 1 || result.Tenant != command.Tenant || result.Service != command.Service ||
            result.Schedule != command.Schedule || result.Action != command.Action))
            throw new HttpRequestException("The server returned a different schedule address or operation.");
        return result;
    }

    /// <summary>Returns the named calendar's descriptor, or null if the calendar is absent or concealed.</summary>
    public async Task<ScheduleDescriptorV1?> GetScheduleAsync(string service, string tenant, string name, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(name);
        var page = await this.DiscoverSchedulesAsync(new ScheduleDiscoveryQueryV1(1, service, tenant, Name: name), cancellationToken);
        return page?.Items.SingleOrDefault();
    }

    /// <summary>Reads one calendar by name or a page of calendars visible to the current actor.</summary>
    public Task<ScheduleDiscoveryPageV1?> DiscoverSchedulesAsync(ScheduleDiscoveryQueryV1 query,
        CancellationToken cancellationToken = default) => this.DiscoverSchedulesAsync(query, MaxSearchPageBytes, cancellationToken);

    /// <summary>Reads a schedule page with a caller-selected response size bound for calendars with large custom declarations.</summary>
    public async Task<ScheduleDiscoveryPageV1?> DiscoverSchedulesAsync(ScheduleDiscoveryQueryV1 query, int maxResponseBytes,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxResponseBytes);
        if (!ScheduleOperatorRules.IsValidDiscovery(query)) throw new ArgumentException("Invalid schedule discovery query.", nameof(query));
        using var request = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/schedules/discover");
        request.Content = new ByteArrayContent(WireJson.Serialize(query));
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<ScheduleDiscoveryPageV1>(response, maxResponseBytes, cancellationToken);
        if (page is not null && (page.SchemaVersion != 1 || page.Service != query.Service || page.Tenant != query.Tenant ||
            page.Items.Length > (query.Name is null ? query.Limit ?? 25 : 1) ||
            (query.Name is not null && (page.Cursor is not null || page.Items.Any(item => item.Name != query.Name))) ||
            !IsOrderedPage(page.Items, query.AllTenants == true)))
            throw new HttpRequestException("The server returned a different schedule scope or an invalid page.");
        return page;
    }

    /// <summary>
    /// Checks that a page is strictly ordered: by name in one tenant, or by (tenant, name) in a page of every tenant, where each item
    /// names its tenant. An item of a one-tenant page names no tenant.
    /// </summary>
    private static bool IsOrderedPage(ScheduleDescriptorV1[] items, bool allTenants)
    {
        for (int index = 0; index < items.Length; index++)
        {
            if ((items[index].Tenant is null) == allTenants) return false;
            if (index == 0) continue;
            int tenant = allTenants ? string.CompareOrdinal(items[index - 1].Tenant, items[index].Tenant) : 0;
            if (tenant > 0 || (tenant == 0 && string.CompareOrdinal(items[index - 1].Name, items[index].Name) >= 0)) return false;
        }

        return true;
    }
}
