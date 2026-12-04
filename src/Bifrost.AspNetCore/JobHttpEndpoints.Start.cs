using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task HandleStandaloneAsync(HttpContext context, int maxBodyBytes, bool lookup)
    {
        if (ResolvePrincipal(context) is not { } identity)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            context.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        var ct = context.RequestAborted;
        var bytes = await ReadRequestAsync(context.Request, maxBodyBytes, ct).ConfigureAwait(false);
        if (bytes is null)
        {
            context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
            return;
        }

        JobStartV1? start;
        JobStartKeyV1 key;
        try
        {
            start = lookup ? null : WireJson.Deserialize<JobStartV1>(bytes);
            key = start is null ? WireJson.Deserialize<JobStartKeyV1>(bytes) : new(1, start.Job, start.DeliveryKey);
        }
        catch (JsonException)
        {
            await RejectStartAsync(context, JobStartFailure.InvalidRequest).ConfigureAwait(false);
            return;
        }

        var store = context.RequestServices.GetRequiredService<IStandaloneJobStore>();
        var principal = new RemoteJobPrincipal(identity.TenantId, identity.ActorId);
        var decision = start is null ? await store.RecoverAsync(principal, key, ct).ConfigureAwait(false)
            : await store.StartAsync(principal, start, ct).ConfigureAwait(false);
        if (decision is JobStartResult.Rejected rejected)
        {
            if (rejected is { Reason: JobStartFailure.Full, RetryAfter: { } delay } && delay >= TimeSpan.Zero)
            {
                context.Response.Headers.RetryAfter = Math.Ceiling(delay.TotalSeconds).ToString(CultureInfo.InvariantCulture);
            }

            await RejectStartAsync(context, rejected.Reason).ConfigureAwait(false);
            return;
        }

        var accepted = (JobStartResult.Accepted)decision;
        var receipt = accepted.Receipt;
        if ((lookup && !accepted.Replayed) || receipt.TenantId != principal.TenantId || receipt.Job != key.Job ||
            receipt.OperationKey != key.DeliveryKey || !Guid.TryParseExact(receipt.WorkId, "N", out var workId) || workId == Guid.Empty)
        {
            throw new InvalidOperationException("The standalone store returned an inconsistent receipt.");
        }

        context.Response.Headers.Location = context.Request.PathBase + JobHttpProtocol.Prefix + JobHttpProtocol.StandaloneWorkPath(key.Job, workId) + "/status";
        await WriteJsonAsync(context.Response, accepted.Replayed ? 200 : 202, WireJson.Serialize(receipt), ct).ConfigureAwait(false);
    }

    private static async Task ReadCapabilitiesAsync(HttpContext context, JobKeyV1 job)
    {
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden).ConfigureAwait(false);
            return;
        }

        var ct = context.RequestAborted;
        var store = context.RequestServices.GetRequiredService<IStandaloneJobCapabilities>();
        var caps = await store.GetCapabilitiesAsync(new(identity.TenantId, identity.ActorId), job, ct).ConfigureAwait(false);
        if (caps is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound).ConfigureAwait(false);
            return;
        }

        var wire = new JobCapabilitiesV1(1, job, caps.Durable, caps.ReceiptRetention.ToString("c", CultureInfo.InvariantCulture),
            caps.DependencyLimits, caps.ExternalWait, caps.Scheduling, caps.Management);
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(wire), ct).ConfigureAwait(false);
    }

    private static async Task ReadStandaloneStatusAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden).ConfigureAwait(false);
            return;
        }

        var ct = context.RequestAborted;
        var store = context.RequestServices.GetRequiredService<IStandaloneJobStore>();
        var status = await store.GetStatusAsync(new(identity.TenantId, identity.ActorId), job, workId, ct).ConfigureAwait(false);
        if (status is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound).ConfigureAwait(false);
            return;
        }

        if (status.Receipt.TenantId != identity.TenantId || !JobHttpProtocol.Matches(job, workId, status))
        {
            throw new InvalidOperationException("The standalone store returned status outside the requested scope.");
        }

        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(status), ct).ConfigureAwait(false);
    }

    private static async Task ReadStandaloneResultAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden).ConfigureAwait(false);
            return;
        }

        var ct = context.RequestAborted;
        var results = context.RequestServices.GetRequiredService<IStandaloneJobResults>();
        var result = await results.GetResultAsync(new(identity.TenantId, identity.ActorId), job, workId, ct).ConfigureAwait(false);
        if (result is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound).ConfigureAwait(false);
            return;
        }

        if (result.Job != job || result.TenantId != identity.TenantId || result.WorkId != workId.ToString("N"))
        {
            throw new InvalidOperationException("The standalone result is outside the requested scope.");
        }

        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(result), ct).ConfigureAwait(false);
    }

    private static Task RejectStartAsync(HttpContext context, JobStartFailure reason)
    {
        var (status, code) = reason switch
        {
            JobStartFailure.InvalidRequest => (400, "invalid_request"),
            JobStartFailure.Unauthenticated => (401, "unauthenticated"),
            JobStartFailure.Forbidden => (403, "forbidden"),
            JobStartFailure.NotFound => (404, "not_found"),
            JobStartFailure.Expired => (410, "receipt_expired"),
            JobStartFailure.Conflict => (409, "delivery_conflict"),
            JobStartFailure.Full => (429, "capacity_exceeded"),
            JobStartFailure.Unsupported => (501, "unsupported_operation"),
            _ => throw new ArgumentOutOfRangeException(nameof(reason)),
        };
        return WriteJsonAsync(context.Response, status,
            System.Text.Encoding.UTF8.GetBytes("{\"code\":\"" + code + "\"}"), context.RequestAborted);
    }
}
