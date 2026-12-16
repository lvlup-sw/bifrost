// =============================================================================
// <copyright file="JobHttpEndpoints.Start.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static readonly byte[] InvalidRequestJson = "{\"code\":\"invalid_request\"}"u8.ToArray();
    private static readonly byte[] UnauthenticatedJson = "{\"code\":\"unauthenticated\"}"u8.ToArray();
    private static readonly byte[] ForbiddenJson = "{\"code\":\"forbidden\"}"u8.ToArray();
    private static readonly byte[] NotFoundJson = "{\"code\":\"not_found\"}"u8.ToArray();
    private static readonly byte[] ReceiptExpiredJson = "{\"code\":\"receipt_expired\"}"u8.ToArray();
    private static readonly byte[] DeliveryConflictJson = "{\"code\":\"delivery_conflict\"}"u8.ToArray();
    private static readonly byte[] CapacityExceededJson = "{\"code\":\"capacity_exceeded\"}"u8.ToArray();
    private static readonly byte[] UnsupportedOperationJson = "{\"code\":\"unsupported_operation\"}"u8.ToArray();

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
        JobStartV1? start;
        JobStartKeyV1 key;
        var pooledBody = await ReadPooledRequestAsync(context.Request, maxBodyBytes, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                start = lookup ? null : WireJson.Deserialize<JobStartV1>(pooledBody.Memory);
                key = start is null ? WireJson.Deserialize<JobStartKeyV1>(pooledBody.Memory) : new(1, start.Job, start.DeliveryKey);
            }
            catch (JsonException)
            {
                await RejectStartAsync(context, JobStartFailure.InvalidRequest);
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        var store = context.RequestServices.GetRequiredService<IStandaloneJobStore>();
        var principal = new RemoteJobPrincipal { TenantId = identity.TenantId, ActorId = identity.ActorId };
        var decision = start is null ? await store.RecoverAsync(principal, key, ct)
            : await store.StartAsync(principal, start, ct);
        if (decision is JobStartResult.Rejected rejected)
        {
            if (rejected is { Reason: JobStartFailure.Full, RetryAfter: { } delay } && delay >= TimeSpan.Zero)
            {
                context.Response.Headers.RetryAfter = Math.Ceiling(delay.TotalSeconds).ToString(CultureInfo.InvariantCulture);
            }

            await RejectStartAsync(context, rejected.Reason);
            return;
        }

        var accepted = (JobStartResult.Accepted)decision;
        var receipt = accepted.Receipt;
        if ((lookup && !accepted.Replayed) || receipt.TenantId != principal.TenantId || receipt.Job != key.Job ||
            receipt.OperationKey != key.DeliveryKey || !Guid.TryParseExact(receipt.WorkId, "N", out var workId) || workId == Guid.Empty)
        {
            throw new InvalidOperationException("The standalone store returned an inconsistent receipt.");
        }

        context.Response.Headers.Location = string.Concat(
            context.Request.PathBase.ToUriComponent(),
            JobHttpProtocol.Prefix,
            JobHttpProtocol.StandaloneWorkPath(key.Job, workId),
            "/status");
        await WriteJsonAsync(context.Response, accepted.Replayed ? 200 : 202, WireJson.Serialize(receipt), ct);
    }

    private static async Task BatchItemAsync(HttpContext context, JobKeyV1 job, Guid workId, bool cancel)
    {
        context.Response.Headers.CacheControl = NoStoreHeaderValue;
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden);
            return;
        }

        var store = context.RequestServices.GetRequiredService<IBatchItemStore>();
        var caller = new RemoteJobPrincipal { TenantId = identity.TenantId, ActorId = identity.ActorId };
        var status = cancel ? await store.CancelBatchItemAsync(caller, job, workId, context.RequestAborted) :
            await store.GetBatchItemAsync(caller, job, workId, context.RequestAborted);
        if (status is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound);
            return;
        }

        if (status.Status.Receipt.TenantId != caller.TenantId || !JobHttpProtocol.Matches(job, workId, status.Status))
            throw new InvalidOperationException("The batch store returned a foreign receipt.");
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(status), context.RequestAborted);
    }

    private static async Task ReadCapabilitiesAsync(HttpContext context, JobKeyV1 job)
    {
        context.Response.Headers.CacheControl = NoStoreHeaderValue;
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden);
            return;
        }

        var ct = context.RequestAborted;
        var store = context.RequestServices.GetRequiredService<IStandaloneJobCapabilities>();
        var caps = await store.GetCapabilitiesAsync(new() { TenantId = identity.TenantId, ActorId = identity.ActorId }, job, ct);
        if (caps is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound);
            return;
        }

        var wire = new JobCapabilitiesV1(1, job, caps.Durable, caps.ReceiptRetention.ToString("c", CultureInfo.InvariantCulture),
            caps.DependencyLimits, caps.ExternalWait, caps.Scheduling, caps.Management);
        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(wire), ct);
    }

    private static async Task ReadStandaloneStatusAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden);
            return;
        }

        var ct = context.RequestAborted;
        var store = context.RequestServices.GetRequiredService<IStandaloneJobStore>();
        var status = await store.GetStatusAsync(new() { TenantId = identity.TenantId, ActorId = identity.ActorId }, job, workId, ct);
        if (status is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound);
            return;
        }

        if (status.Receipt.TenantId != identity.TenantId || !JobHttpProtocol.Matches(job, workId, status))
        {
            throw new InvalidOperationException("The standalone store returned status outside the requested scope.");
        }

        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(status), ct);
    }

    private static async Task ReadStandaloneResultAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (ResolvePrincipal(context) is not { } identity)
        {
            await RejectStartAsync(context, JobStartFailure.Forbidden);
            return;
        }

        var ct = context.RequestAborted;
        var results = context.RequestServices.GetRequiredService<IStandaloneJobStore>();
        var result = await results.GetResultAsync(new() { TenantId = identity.TenantId, ActorId = identity.ActorId }, job, workId, ct);
        if (result is null)
        {
            await RejectStartAsync(context, JobStartFailure.NotFound);
            return;
        }

        if (result.Job != job || result.TenantId != identity.TenantId || result.WorkId != workId.ToString("N"))
        {
            throw new InvalidOperationException("The standalone result is outside the requested scope.");
        }

        await WriteJsonAsync(context.Response, 200, WireJson.Serialize(result), ct);
    }

    private static Task RejectStartAsync(HttpContext context, JobStartFailure reason)
    {
        var (status, payload) = reason switch
        {
            JobStartFailure.InvalidRequest => (400, InvalidRequestJson),
            JobStartFailure.Unauthenticated => (401, UnauthenticatedJson),
            JobStartFailure.Forbidden => (403, ForbiddenJson),
            JobStartFailure.NotFound => (404, NotFoundJson),
            JobStartFailure.Expired => (410, ReceiptExpiredJson),
            JobStartFailure.Conflict => (409, DeliveryConflictJson),
            JobStartFailure.Full => (429, CapacityExceededJson),
            JobStartFailure.Unsupported => (501, UnsupportedOperationJson),
            _ => throw new ArgumentOutOfRangeException(nameof(reason)),
        };
        return WriteJsonAsync(context.Response, status, payload, context.RequestAborted);
    }
}
