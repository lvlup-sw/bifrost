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
    private static async Task SearchPoolAsync(HttpContext context, int maxBodyBytes, WorkflowWorkClass? workClass = null)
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
        JobPoolSearchV1 search;
        var pooledBody = await ReadPooledRequestAsync(context.Request, maxBodyBytes, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                search = WireJson.Deserialize<JobPoolSearchV1>(pooledBody.Memory);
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

        var services = context.RequestServices;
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
        var protector = services.GetRequiredService<IDataProtectionProvider>().CreateProtector(
            "Bifrost.NativePoolSearch.v1", principal.TenantId, principal.ActorId, filterDigest);
        if (workClass is { } selectedClass)
        {
            protector = protector.CreateProtector(JobHttpProtocol.ClassSearchSegment(selectedClass));
        }

        var caller = new RemoteJobPrincipal { TenantId = principal.TenantId, ActorId = principal.ActorId };
        var filters = new WorkflowPoolWorkSearchQuery(search.Job, search.PhysicalPool, search.AdmittedFrom,
            search.AdmittedBefore, checked((int)search.Limit)) { State = search.State, WorkClass = workClass, AllVersions = search.AllVersions == true };
        WorkflowPoolWorkSearchCursor? after = null;
        if (search.Cursor is { } token)
        {
            try
            {
                var workId = Guid.ParseExact(protector.Unprotect(token), "N");
                after = new(caller, filters, workId);
            }
            catch (Exception error) when (error is CryptographicException or FormatException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }

        var reader = services.GetRequiredService<IRemoteWorkflowPoolWorkSearch>();
        if (search.AllVersions == true && reader is LocalWorkManagement)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var page = await reader.SearchAsync(caller, filters with { Cursor = after }, ct);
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

        var result = new JobPoolSearchPageV1(1, search.PhysicalPool, ReadableVersions(context, principal, search.Job, page.Items),
            page.Next is { } next ? protector.Protect(next.WorkId.ToString("N")) : null);
        if (!JobHttpProtocol.Matches(search, result) ||
            (page.Next is { } continuation && (continuation.Principal != caller || continuation.Filter != filters ||
                (search.AllVersions != true && result.Items[^1].Receipt.WorkId != continuation.WorkId.ToString("N")))) ||
            (after is { } position && result.Items.Any(item => item.Receipt.WorkId == position.WorkId.ToString("N"))))
        {
            throw new InvalidOperationException("The job store returned invalid pool work search results.");
        }

        if (AcceptsNdjson(context.Request))
        {
            await WriteNdjsonAsync(response, result.Items, WireJsonContext.Default.JobStatusV1, result.Cursor, ct);
            return;
        }

        await WriteJsonAsync(response, StatusCodes.Status200OK, WireJson.Serialize(result), ct);
    }
}
