using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task SearchScopeAsync(HttpContext context, int maxBodyBytes)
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

        JobScopeSearchV1 search;
        var pooledBody = await ReadPooledRequestAsync(context.Request, maxBodyBytes, context.RequestAborted);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                search = WireJson.Deserialize<JobScopeSearchV1>(pooledBody.Memory);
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

        if (!CanReadRegisteredJob(context, principal, principal.TenantId == search.TenantId ? search.Job : null))
        {
            return;
        }

        if (!JobHttpProtocol.IsValid(search))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        string filterDigest = Convert.ToHexStringLower(SHA256.HashData(WireJson.Serialize(search with { Cursor = null })));
        var protector = context.RequestServices.GetRequiredService<IDataProtectionProvider>().CreateProtector(
            "Bifrost.ExactScopeSearch.v1", principal.TenantId, principal.ActorId, filterDigest);
        Guid? after = null;
        if (search.Cursor is { } cursor)
        {
            try
            {
                after = Guid.ParseExact(protector.Unprotect(cursor), "N");
            }
            catch (Exception error) when (error is CryptographicException or FormatException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteWorkflowWorkSearch>();
        if (search.AllVersions == true && reader is LocalWorkManagement)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var query = new WorkflowWorkSearchQuery(search.Job, search.Scope, search.Generation, search.AdmittedFrom,
            search.AdmittedBefore, checked((int)search.Limit), after) { State = search.State, AllVersions = search.AllVersions == true };
        var page = await reader.SearchAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, query, context.RequestAborted);
        if (page is null)
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (page.WindowTooBroad)
        {
            response.StatusCode = StatusCodes.Status422UnprocessableEntity;
            return;
        }

        var result = new JobScopeSearchPageV1(1, ReadableVersions(context, principal, search.Job, page.Items),
            page.NextAfterWorkId is { } next ? protector.Protect(next.ToString("N")) : null);
        if (!JobHttpProtocol.Matches(search, result) ||
            (page.NextAfterWorkId is { } continuation && search.AllVersions != true && result.Items[^1].Receipt.WorkId != continuation.ToString("N")) ||
            (after is { } position && result.Items.Any(item => item.Receipt.WorkId == position.ToString("N"))))
        {
            throw new InvalidOperationException("The job store returned invalid scoped work search results.");
        }

        if (AcceptsNdjson(context.Request))
        {
            await WriteNdjsonAsync(response, result.Items, WireJsonContext.Default.JobStatusV1, result.Cursor, context.RequestAborted);
            return;
        }

        await WriteJsonAsync(response, StatusCodes.Status200OK, WireJson.Serialize(result), context.RequestAborted);
    }
}
