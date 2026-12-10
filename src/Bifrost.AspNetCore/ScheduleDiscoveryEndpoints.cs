using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>The most calendars one all-tenants discovery request reads, visible or not.</summary>
    internal const int ServiceListingScanLimit = 1024;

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
        var pooledBody = await ReadPooledRequestAsync(context.Request, 16 * 1024, ct);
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
        if (query.AllTenants == true)
        {
            await RunServiceScheduleDiscoveryAsync(context, actor, access, query, ct);
            return;
        }

        ValueTask<bool> CanRead(string key) => access.AllowsAsync(actor, new ScheduleScope(query.Service, actor.TenantId, key),
            new ScheduleOperatorRequestV1(1, query.Service, actor.TenantId, key, ScheduleOperatorActionV1.State), ct);
        if (actor.TenantId != query.Tenant || !(query.Name is { } name ? await CanRead(name) :
            await access.AllowsListingAsync(actor, query.Service, actor.TenantId, ct)))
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
            visible.AddRange(await store.DiscoverAsync(query.Service, query.Tenant, query.Name, null, 1, ct));
        }
        else
        {
            const int batch = 64;
            const int descriptorBudget = 376 * 1024;
            long used = 0;
            while (continuation is null)
            {
                var rows = await store.DiscoverAsync(query.Service, query.Tenant, null, after, batch, ct);
                foreach (var row in rows)
                {
                    after = row.Name;
                    if (!await CanRead(row.Name)) continue;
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
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(page), ct);
    }

    /// <summary>Pages the service's calendars in every tenant for an actor with a service-wide listing grant.</summary>
    /// <remarks>
    /// The cursor protects the last (tenant, name) pair, separated by a line feed, which no identifier contains.
    /// Each calendar also needs its state-read grant in its own tenant. One request reads at most
    /// <see cref="ServiceListingScanLimit"/> calendars. When it stops there, the cursor names the last calendar read, which the
    /// actor can be unable to see, so a short or empty page can still carry a cursor.
    /// </remarks>
    private static async Task RunServiceScheduleDiscoveryAsync(HttpContext context, JobHttpPrincipal actor, IScheduleOperatorAccess access,
        ScheduleDiscoveryQueryV1 query, CancellationToken ct)
    {
        if (actor.TenantId != query.Tenant || !await access.AllowsServiceListingAsync(actor, query.Service, ct))
        {
            context.Response.StatusCode = 404;
            return;
        }

        var store = context.RequestServices.GetRequiredService<IWorkflowScheduleOperations>() as IWorkflowScheduleServiceDiscovery ??
            throw new InvalidOperationException("The configured schedule journal does not provide a service-wide listing.");
        var protector = context.RequestServices.GetRequiredService<IDataProtectionProvider>()
            .CreateProtector("Bifrost.ScheduleDiscovery.v1", "service", actor.ActorId, actor.TenantId, query.Service);
        string? afterTenant = null;
        string? afterKey = null;
        try
        {
            if (query.Cursor is not null)
            {
                var split = protector.Unprotect(query.Cursor).Split('\n');
                if (split.Length != 2)
                {
                    context.Response.StatusCode = 400;
                    return;
                }

                (afterTenant, afterKey) = (split[0], split[1]);
            }
        }
        catch (CryptographicException)
        {
            context.Response.StatusCode = 400;
            return;
        }

        var limit = (int)(query.Limit ?? 25);
        const int batch = 64;
        const int descriptorBudget = 376 * 1024;
        var visible = new List<ScheduleDescriptorV1>();
        string? continuation = null;
        long used = 0;
        int scanned = 0;
        while (continuation is null)
        {
            var rows = await store.DiscoverServiceAsync(query.Service, afterTenant, afterKey, batch, ct);
            foreach (var row in rows)
            {
                scanned++;
                (afterTenant, afterKey) = (row.Tenant, row.Descriptor.Name);
                var scope = new ScheduleScope(query.Service, row.Tenant, row.Descriptor.Name);
                if (!await access.AllowsAsync(actor, scope,
                    new ScheduleOperatorRequestV1(1, query.Service, row.Tenant, row.Descriptor.Name, ScheduleOperatorActionV1.State), ct))
                {
                    continue;
                }

                var descriptor = row.Descriptor with { Tenant = row.Tenant };
                int size = WireJson.Serialize(descriptor).Length + 1;
                if (visible.Count == limit || (visible.Count != 0 && used + size > descriptorBudget))
                {
                    continuation = protector.Protect(visible[^1].Tenant + "\n" + visible[^1].Name);
                    break;
                }

                visible.Add(descriptor);
                used += size;
            }

            if (rows.Count < batch) break;
            if (continuation is null && scanned >= ServiceListingScanLimit)
            {
                continuation = protector.Protect(afterTenant + "\n" + afterKey);
            }
        }

        var page = new ScheduleDiscoveryPageV1(1, query.Service, query.Tenant, visible.ToArray(), continuation);
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(page), ct);
    }
}
