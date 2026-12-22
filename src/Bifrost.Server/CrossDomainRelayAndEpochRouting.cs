// =============================================================================
// <copyright file="CrossDomainRelayAndEpochRouting.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Npgsql;

namespace Bifrost.Server;

internal sealed record CrossDomainInvocationHttpRequest(
    Guid InvocationId,
    string SourceDomain,
    string TargetDomain,
    Guid SourceRunId,
    Guid SourceVisitId,
    long SourceEpoch,
    string ContractDigest,
    string RequestFingerprintBase64,
    string RequestPayloadJson);

internal sealed record CrossDomainInvocationHttpResponse(
    short Status,
    Guid TargetRunId,
    bool Completed,
    string? StoredReplyPayloadJson);

internal sealed record CrossDomainReplyHttpRequest(
    Guid InvocationId,
    string SourceDomain,
    string TargetDomain,
    Guid SourceRunId,
    Guid SourceVisitId,
    string ContractDigest,
    string ReplyFingerprintBase64,
    string ReplyPayloadJson);

internal sealed record CrossDomainReplyHttpResponse(short Status);

/// <summary>
/// Maps Revision 14 Item 2 cross-domain HTTP/2 invocation and reply endpoints and Item 1
/// bucket-epoch stale-writer routing middleware on <see cref="Bifrost.Server"/>.
/// </summary>
internal static class CrossDomainRelayAndEpochRouting
{
    internal const string InvocationsRoute = "/bifrost/v1/domains/invocations";
    internal const string RepliesRoute = "/bifrost/v1/domains/replies";
    internal const string BucketIdHeader = "X-Bifrost-Bucket-Id";
    internal const string BucketEpochHeader = "X-Bifrost-Bucket-Epoch";
    internal const string CurrentEpochHeader = "X-Bifrost-Current-Epoch";
    internal const string CurrentOwnerHeader = "X-Bifrost-Current-Owner";

    internal static IEndpointRouteBuilder MapCrossDomainRelayEndpoints(
        this IEndpointRouteBuilder endpoints,
        NpgsqlDataSource workflowDataSource)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentNullException.ThrowIfNull(workflowDataSource);

        endpoints.MapPost(InvocationsRoute, async (HttpContext http, CancellationToken ct) =>
        {
            CrossDomainInvocationHttpRequest? req =
                await http.Request.ReadFromJsonAsync<CrossDomainInvocationHttpRequest>(cancellationToken: ct);
            if (req is null)
            {
                return Results.BadRequest();
            }

            var envelope = new CrossDomainInvocationEnvelope(
                req.InvocationId,
                req.SourceDomain,
                req.TargetDomain,
                req.SourceRunId,
                req.SourceVisitId,
                req.SourceEpoch,
                req.ContractDigest,
                Convert.FromBase64String(req.RequestFingerprintBase64),
                req.RequestPayloadJson);

            await using var conn = await workflowDataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            CrossDomainAcceptResult result = await WorkflowKernel.AcceptCrossDomainInvocationAsync(tx, envelope, ct);
            await tx.CommitAsync(ct);

            var payload = new CrossDomainInvocationHttpResponse(
                (short)result.Status,
                result.TargetRunId,
                result.Completed,
                result.StoredReplyPayloadJson);

            return result.Status == CrossDomainAcceptStatus.Conflict
                ? Results.Json(payload, statusCode: StatusCodes.Status409Conflict)
                : Results.Ok(payload);
        });

        endpoints.MapPost(RepliesRoute, async (HttpContext http, CancellationToken ct) =>
        {
            CrossDomainReplyHttpRequest? req =
                await http.Request.ReadFromJsonAsync<CrossDomainReplyHttpRequest>(cancellationToken: ct);
            if (req is null)
            {
                return Results.BadRequest();
            }

            var envelope = new CrossDomainReplyEnvelope(
                req.InvocationId,
                req.SourceDomain,
                req.TargetDomain,
                req.SourceRunId,
                req.SourceVisitId,
                req.ContractDigest,
                Convert.FromBase64String(req.ReplyFingerprintBase64),
                req.ReplyPayloadJson);

            await using var conn = await workflowDataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            CrossDomainReplyStatus status = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, envelope, ct);
            await tx.CommitAsync(ct);

            var payload = new CrossDomainReplyHttpResponse((short)status);
            return status switch
            {
                CrossDomainReplyStatus.Conflict => Results.Json(payload, statusCode: StatusCodes.Status409Conflict),
                CrossDomainReplyStatus.SupersededOrUnknown => Results.Json(payload, statusCode: StatusCodes.Status410Gone),
                _ => Results.Ok(payload),
            };
        });

        return endpoints;
    }

    internal static IApplicationBuilder UseBucketEpochRouting(
        this IApplicationBuilder app,
        NpgsqlDataSource controlDataSource,
        string localCellId,
        IReadOnlyDictionary<string, string>? cellEndpoints = null)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentNullException.ThrowIfNull(controlDataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(localCellId);

        return app.Use(async (context, next) =>
        {
            if (context.Request.Headers.TryGetValue(BucketIdHeader, out var bucketValues) &&
                context.Request.Headers.TryGetValue(BucketEpochHeader, out var epochValues) &&
                long.TryParse(epochValues.ToString(), out long requestedEpoch))
            {
                string bucketId = bucketValues.ToString();
                BucketDirectoryEntry? entry;
                await using (var conn = await controlDataSource.OpenConnectionAsync(context.RequestAborted))
                await using (var tx = await conn.BeginTransactionAsync(context.RequestAborted))
                {
                    entry = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, context.RequestAborted);
                    await tx.CommitAsync(context.RequestAborted);
                }

                if (entry is not null)
                {
                    bool staleEpoch = requestedEpoch < entry.Epoch;
                    bool wrongOwner = !string.Equals(entry.OwnerCell, localCellId, StringComparison.Ordinal);
                    bool notActive = entry.Phase != BucketMovePhase.Active;
                    if (staleEpoch || wrongOwner || notActive)
                    {
                        context.Response.Headers[CurrentEpochHeader] = entry.Epoch.ToString(System.Globalization.CultureInfo.InvariantCulture);
                        context.Response.Headers[CurrentOwnerHeader] = entry.OwnerCell;
                        if (wrongOwner &&
                            entry.Phase == BucketMovePhase.Active &&
                            cellEndpoints is not null &&
                            cellEndpoints.TryGetValue(entry.OwnerCell, out string? ownerBaseUrl))
                        {
                            context.Response.StatusCode = StatusCodes.Status307TemporaryRedirect;
                            context.Response.Headers.Location = ownerBaseUrl.TrimEnd('/') + context.Request.Path + context.Request.QueryString;
                        }
                        else
                        {
                            context.Response.StatusCode = StatusCodes.Status409Conflict;
                        }

                        await context.Response.WriteAsJsonAsync(
                            new
                            {
                                error = "stale_bucket_epoch",
                                bucketId = entry.BucketId,
                                currentEpoch = entry.Epoch,
                                currentOwner = entry.OwnerCell,
                                phase = entry.Phase.ToString(),
                            },
                            context.RequestAborted);
                        return;
                    }
                }
            }

            await next();
        });
    }

    internal static async Task<CrossDomainInvocationHttpRequest> BeginCrossDomainInvocationAsync(
        NpgsqlDataSource sourceWorkflowDb,
        string sourceDomain,
        string targetDomain,
        Guid sourceRunId,
        Guid sourceVisitId,
        long sourceEpoch,
        string contractDigest,
        string requestPayloadJson,
        CancellationToken ct = default)
    {
        await using var conn = await sourceWorkflowDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        CrossDomainInvocationEnvelope env = await WorkflowKernel.BeginCrossDomainInvocationAsync(
            tx, sourceDomain, targetDomain, sourceRunId, sourceVisitId, sourceEpoch, contractDigest, requestPayloadJson, ct);
        await tx.CommitAsync(ct);
        return new CrossDomainInvocationHttpRequest(
            env.InvocationId,
            env.SourceDomain,
            env.TargetDomain,
            env.SourceRunId,
            env.SourceVisitId,
            env.SourceEpoch,
            env.ContractDigest,
            Convert.ToBase64String(env.RequestFingerprint),
            env.RequestPayloadJson);
    }

    internal static async Task<CrossDomainReplyHttpRequest> CompleteCrossDomainInvocationAsync(
        NpgsqlDataSource targetWorkflowDb,
        Guid invocationId,
        string replyPayloadJson,
        CancellationToken ct = default)
    {
        await using var conn = await targetWorkflowDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        CrossDomainReplyEnvelope rep = await WorkflowKernel.CompleteCrossDomainInvocationAsync(tx, invocationId, replyPayloadJson, ct);
        await tx.CommitAsync(ct);
        return new CrossDomainReplyHttpRequest(
            rep.InvocationId,
            rep.SourceDomain,
            rep.TargetDomain,
            rep.SourceRunId,
            rep.SourceVisitId,
            rep.ContractDigest,
            Convert.ToBase64String(rep.ReplyFingerprint),
            rep.ReplyPayloadJson);
    }

    internal static string ComputeFingerprintBase64(string payloadJson)
        => Convert.ToBase64String(WorkflowKernel.ComputeCrossDomainFingerprint(payloadJson));

    internal static async Task InitializeBucketAsync(
        NpgsqlDataSource controlDb,
        string bucketId,
        string ownerCell,
        CancellationToken ct = default)
    {
        await using var conn = await controlDb.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await WorkflowKernel.InitializeBucketAsync(tx, bucketId, ownerCell, "{}", 0, ct);
        await tx.CommitAsync(ct);
    }

    internal static async Task ExecuteBucketMoveAsync(
        NpgsqlDataSource directoryAndSourceDb,
        NpgsqlDataSource targetDb,
        string bucketId,
        string sourceCell,
        string targetCell,
        long sourceEpoch,
        CancellationToken ct = default)
    {
        await using var connSrc = await directoryAndSourceDb.OpenConnectionAsync(ct);
        await using var txSrc = await connSrc.BeginTransactionAsync(ct);
        await using var connTgt = await targetDb.OpenConnectionAsync(ct);
        await using var txTgt = await connTgt.BeginTransactionAsync(ct);
        await WorkflowKernel.PrepareBucketMoveAsync(txSrc, bucketId, sourceEpoch, targetCell, ct);
        BucketSnapshotBundle snap = await WorkflowKernel.SealBucketSourceAsync(txSrc, bucketId, sourceCell, sourceEpoch, ct);
        await WorkflowKernel.CopyVerifiedBucketSnapshotAsync(txTgt, txSrc, targetCell, snap, ct);
        await WorkflowKernel.DecideBucketMoveCasAsync(txSrc, bucketId, sourceEpoch, targetCell, snap.SnapshotDigest, ct);
        await WorkflowKernel.EnableBucketTargetAsync(txTgt, txSrc, bucketId, targetCell, sourceEpoch + 1, ct);
        await txTgt.CommitAsync(ct);
        await txSrc.CommitAsync(ct);
    }
}

/// <summary>
/// HTTP/2 cross-domain invocation and reply relay client with idempotent retries (Issue #652 Item 2).
/// </summary>
internal sealed class CrossDomainHttpRelayClient
{
    private readonly HttpClient httpClient;

    internal CrossDomainHttpRelayClient(HttpClient httpClient)
    {
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));
    }

    internal Task<(HttpStatusCode StatusCode, CrossDomainInvocationHttpResponse Body)> RelayInvocationAsync(
        Uri targetBaseUri,
        CrossDomainInvocationHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
        => this.SendWithRetryAsync<CrossDomainInvocationHttpRequest, CrossDomainInvocationHttpResponse>(
            new Uri(targetBaseUri, CrossDomainRelayAndEpochRouting.InvocationsRoute),
            dto,
            maxAttempts,
            ct);

    internal Task<(HttpStatusCode StatusCode, CrossDomainReplyHttpResponse Body)> RelayReplyAsync(
        Uri sourceBaseUri,
        CrossDomainReplyHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
        => this.SendWithRetryAsync<CrossDomainReplyHttpRequest, CrossDomainReplyHttpResponse>(
            new Uri(sourceBaseUri, CrossDomainRelayAndEpochRouting.RepliesRoute),
            dto,
            maxAttempts,
            ct);

    private async Task<(HttpStatusCode StatusCode, TResponse Body)> SendWithRetryAsync<TRequest, TResponse>(
        Uri uri,
        TRequest payload,
        int maxAttempts,
        CancellationToken ct)
    {
        Exception? lastError = null;
        for (int attempt = 1; attempt <= Math.Max(1, maxAttempts); attempt++)
        {
            try
            {
                using var request = new HttpRequestMessage(HttpMethod.Post, uri)
                {
                    Version = HttpVersion.Version20,
                    VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
                    Content = JsonContent.Create(payload),
                };

                using HttpResponseMessage response = await this.httpClient.SendAsync(request, ct);
                if ((int)response.StatusCode >= 500 && attempt < maxAttempts)
                {
                    await Task.Delay(25 * attempt, ct);
                    continue;
                }

                TResponse? body = await response.Content.ReadFromJsonAsync<TResponse>(cancellationToken: ct);
                return (response.StatusCode, body ?? throw new JsonException("Empty cross-domain relay response body."));
            }
            catch (HttpRequestException ex) when (attempt < maxAttempts)
            {
                lastError = ex;
                await Task.Delay(25 * attempt, ct);
            }
        }

        throw lastError ?? new InvalidOperationException("Cross-domain relay failed.");
    }
}
