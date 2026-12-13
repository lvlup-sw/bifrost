using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task SearchArchiveAsync(HttpContext context)
    {
        var response = context.Response;
        response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        var ct = context.RequestAborted;
        ArchivedWorkSearchV1 search;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 4096, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                search = WireJson.Deserialize<ArchivedWorkSearchV1>(pooledBody.Memory);
            }
            catch (JsonException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        if (!ArchivedWorkDiscovery.IsValid(search))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (search.Tenant != principal.TenantId)
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var caller = new RemoteJobPrincipal { TenantId = principal.TenantId, ActorId = principal.ActorId };
        var filter = search with { Cursor = null };
        var protector = context.RequestServices.GetRequiredService<IDataProtectionProvider>().CreateProtector("Bifrost.ArchiveSearch.v1",
            caller.TenantId, caller.ActorId, Convert.ToHexStringLower(SHA256.HashData(WireJson.Serialize(filter))));
        ArchivedWorkPosition? position = null;
        if (search.Cursor is { } cursor)
        {
            try
            {
                var encoded = protector.Unprotect(cursor);
                var parts = encoded.Split(':', 2);
                if (parts.Length != 2 || !long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var ticks) ||
                    ticks < filter.AcceptedFrom.UtcTicks || ticks >= filter.AcceptedBefore.UtcTicks || !Guid.TryParseExact(parts[1], "N", out var workId))
                {
                    response.StatusCode = StatusCodes.Status400BadRequest;
                    return;
                }

                position = new(caller, filter, new DateTimeOffset(ticks, TimeSpan.Zero), workId);
            }
            catch (CryptographicException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }

        var reader = context.RequestServices.GetRequiredService<IRetainedBifrostDiscovery>();
        var page = await reader.SearchAsync(caller, filter, position, ct);
        if (page is null)
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var next = page.Next;
        if (next is not null && (next.Principal != caller || next.Filter != filter || page.Items.Length != filter.Limit ||
            next.AcceptedAt != page.Items[^1].AcceptedAt || next.WorkId.ToString("D") != page.Items[^1].WorkId))
        {
            throw new InvalidOperationException("The archive returned a continuation for a different query or position.");
        }

        var result = new ArchivedWorkPageV1(1, filter.SourceSchema, caller.TenantId, filter.Pool, page.Items,
            next is null ? null : protector.Protect(FormattableString.Invariant($"{next.AcceptedAt.UtcTicks}:{next.WorkId:N}")));
        if (!JobHttpProtocol.Matches(filter, result) || (position is not null && result.Items.Any(item =>
            item.AcceptedAt > position.AcceptedAt || (item.AcceptedAt == position.AcceptedAt &&
            string.CompareOrdinal(item.WorkId, position.WorkId.ToString("D")) >= 0))))
        {
            throw new InvalidOperationException("The archive returned records outside the allowed query or position.");
        }

        if (AcceptsNdjson(context.Request))
        {
            await WriteNdjsonAsync(response, result.Items, WireJsonContext.Default.ArchivedWorkSummaryV1, result.Cursor, ct);
            return;
        }

        await WriteJsonAsync(response, StatusCodes.Status200OK, WireJson.Serialize(result), ct);
    }
}
