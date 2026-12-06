using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    // Keep a normal page within the client's default byte bound. A single large custom declaration remains readable.
    private static async Task RunScheduleDiscoveryAsync(HttpContext context)
    {
        var ct = context.RequestAborted;
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } actor)
        {
            context.Response.StatusCode = 403;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            context.Response.StatusCode = 415;
            return;
        }

        ScheduleDiscoveryQueryV1 query;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 16 * 1024, ct).ConfigureAwait(false);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                context.Response.StatusCode = 413;
                return;
            }

            try
            {
                query = WireJson.Deserialize<ScheduleDiscoveryQueryV1>(pooledBody.Memory);
                if (!ScheduleOperatorRules.IsValidDiscovery(query))
                {
                    throw new JsonException("Invalid discovery query.");
                }
            }
            catch (JsonException)
            {
                context.Response.StatusCode = 400;
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        var access = context.RequestServices.GetRequiredService<IScheduleOperatorAccess>();
        ValueTask<bool> CanRead(string key) => access.AllowsAsync(actor, new ScheduleScope(query.Service, actor.TenantId, key),
            new ScheduleOperatorRequestV1(1, query.Service, actor.TenantId, key, ScheduleOperatorActionV1.State), ct);
        if (actor.TenantId != query.Tenant || !(query.Name is { } name ? await CanRead(name).ConfigureAwait(false) :
            await access.AllowsListingAsync(actor, query.Service, actor.TenantId, ct).ConfigureAwait(false)))
        {
            context.Response.StatusCode = 404;
            return;
        }

        var store = context.RequestServices.GetRequiredService<IWorkflowScheduleOperations>() as IWorkflowScheduleDiscovery ??
            throw new InvalidOperationException("The configured schedule journal does not provide discovery.");
        var protector = context.RequestServices.GetRequiredService<IDataProtectionProvider>()
            .CreateProtector("Bifrost.ScheduleDiscovery.v1", actor.ActorId, actor.TenantId, query.Service);
        string? after;
        try
        {
            after = query.Cursor is null ? null : protector.Unprotect(query.Cursor);
        }
        catch (CryptographicException)
        {
            context.Response.StatusCode = 400;
            return;
        }

        var limit = (int)(query.Limit ?? 25);
        var visible = new List<ScheduleDescriptorV1>();
        string? continuation = null;
        if (query.Name is not null)
        {
            visible.AddRange(await store.DiscoverAsync(query.Service, query.Tenant, query.Name, null, 1, ct).ConfigureAwait(false));
        }
        else
        {
            const int batch = 64;
            const int descriptorBudget = 376 * 1024;
            long used = 0;
            while (continuation is null)
            {
                var rows = await store.DiscoverAsync(query.Service, query.Tenant, null, after, batch, ct).ConfigureAwait(false);
                foreach (var row in rows)
                {
                    after = row.Name;
                    if (!await CanRead(row.Name).ConfigureAwait(false)) continue;
                    int size = WireJson.Serialize(row).Length + 1;
                    if (visible.Count == limit || (visible.Count != 0 && used + size > descriptorBudget))
                    {
                        continuation = protector.Protect(visible[^1].Name);
                        break;
                    }

                    visible.Add(row);
                    used += size;
                }

                if (rows.Count < batch) break;
            }
        }

        var page = new ScheduleDiscoveryPageV1(1, query.Service, query.Tenant, visible.ToArray(), continuation);
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(page), ct).ConfigureAwait(false);
    }
}
