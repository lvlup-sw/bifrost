// =============================================================================
// <copyright file="CrossDomainRelayAndEpochRouting.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Hosting;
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

internal sealed record EscrowCreditHttpRequest(
    Guid TransferId,
    string Pool,
    string UnitId,
    string SourceCell,
    string TargetCell,
    long PolicyRevision,
    string AuthMacBase64);

internal sealed record EscrowCreditHttpResponse(short Status);

internal sealed record EscrowResizeHttpRequest(
    string Pool,
    int NewTotalBudget,
    int NewProtectedFloor,
    string TargetCellForDelta,
    IReadOnlyList<string> UnitsToAdd);

internal sealed record BucketMoveHttpRequest(
    string SourceCell,
    string TargetCell,
    long SourceEpoch);

internal sealed record BucketRecoverHttpRequest(
    string PromotedCell,
    bool AuthorityPromotedReplica,
    int UncertainPhysicalWorkCount);

internal sealed record BucketReconcileHttpRequest(
    string CellId,
    int ReconciledCount);

/// <summary>
/// Maps Revision 14 Item 2 cross-domain HTTP/2 invocation and reply endpoints, Item 1
/// bucket-epoch stale-writer routing middleware/filters, and Item 3 capacity escrow routes on <see cref="Bifrost.Server"/>.
/// </summary>
internal static class CrossDomainRelayAndEpochRouting
{
    internal const string InvocationsRoute = "/bifrost/v1/domains/invocations";
    internal const string RepliesRoute = "/bifrost/v1/domains/replies";
    internal const string EscrowCreditRoute = "/bifrost/v1/escrow/credit";
    internal const string BucketIdHeader = "X-Bifrost-Bucket-Id";
    internal const string BucketEpochHeader = "X-Bifrost-Bucket-Epoch";
    internal const string CurrentEpochHeader = "X-Bifrost-Current-Epoch";
    internal const string CurrentOwnerHeader = "X-Bifrost-Current-Owner";

    internal static void MapDefaultDistributedR14Routes(
        this RouteGroupBuilder group,
        BifrostServerOptions options,
        NpgsqlDataSource dataSource,
        BucketEpochDirectoryCache directoryCache,
        CapacityEscrowCoordinator escrowCoordinator)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(directoryCache);
        ArgumentNullException.ThrowIfNull(escrowCoordinator);

        group.AddEndpointFilter(async (context, next) =>
        {
            HttpContext http = context.HttpContext;
            if (!http.Request.Headers.TryGetValue(BucketIdHeader, out var bucketValues) ||
                !http.Request.Headers.TryGetValue(BucketEpochHeader, out var epochValues) ||
                !long.TryParse(epochValues.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long requestedEpoch))
            {
                return await next(context);
            }

            string bucketId = bucketValues.ToString();
            if (!directoryCache.TryGet(bucketId, out BucketDirectoryEntry entry))
            {
                BucketDirectoryEntry? loaded = null;
                try
                {
                    await using var conn = await dataSource.OpenConnectionAsync(http.RequestAborted);
                    await using var tx = await conn.BeginTransactionAsync(http.RequestAborted);
                    loaded = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, http.RequestAborted);
                    await tx.CommitAsync(http.RequestAborted);
                }
                catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
                {
                }

                if (loaded is null)
                {
                    return await next(context);
                }

                directoryCache.Upsert(loaded);
                entry = loaded;
            }

            bool staleEpoch = requestedEpoch < entry.Epoch;
            bool wrongOwner = !string.Equals(entry.OwnerCell, options.CellId, StringComparison.Ordinal);
            bool notActive = entry.Phase != BucketMovePhase.Active;
            if (!staleEpoch && !wrongOwner && !notActive)
            {
                return await next(context);
            }

            http.Response.Headers[CurrentEpochHeader] = entry.Epoch.ToString(CultureInfo.InvariantCulture);
            http.Response.Headers[CurrentOwnerHeader] = entry.OwnerCell;
            int statusCode;
            if (wrongOwner &&
                entry.Phase == BucketMovePhase.Active &&
                options.PeerCellEndpoints.TryGetValue(entry.OwnerCell, out Uri? ownerUri))
            {
                statusCode = StatusCodes.Status307TemporaryRedirect;
                http.Response.Headers.Location = ownerUri.ToString().TrimEnd('/') + http.Request.Path + http.Request.QueryString;
            }
            else
            {
                statusCode = StatusCodes.Status409Conflict;
            }

            return Results.Json(
                new
                {
                    error = "stale_bucket_epoch",
                    bucketId = entry.BucketId,
                    currentEpoch = entry.Epoch,
                    currentOwner = entry.OwnerCell,
                    phase = entry.Phase.ToString(),
                },
                statusCode: statusCode);
        });

        group.MapPost("/domains/invocations", async (HttpContext http, CancellationToken ct) =>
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

            await using var conn = await dataSource.OpenConnectionAsync(ct);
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

        group.MapPost("/domains/replies", async (HttpContext http, CancellationToken ct) =>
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

            await using var conn = await dataSource.OpenConnectionAsync(ct);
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

        group.MapPost("/escrow/credit", async (HttpContext http, CancellationToken ct) =>
        {
            EscrowCreditHttpRequest? req =
                await http.Request.ReadFromJsonAsync<EscrowCreditHttpRequest>(cancellationToken: ct);
            if (req is null)
            {
                return Results.BadRequest();
            }

            var cert = new EscrowTransferCertificate(
                req.TransferId,
                req.Pool,
                req.UnitId,
                req.SourceCell,
                req.TargetCell,
                req.PolicyRevision,
                Convert.FromBase64String(req.AuthMacBase64));

            EscrowCreditStatus status = await escrowCoordinator.CreditAsync(dataSource, cert, ct);
            var payload = new EscrowCreditHttpResponse((short)status);
            return status == EscrowCreditStatus.Conflict
                ? Results.Json(payload, statusCode: StatusCodes.Status409Conflict)
                : Results.Ok(payload);
        });

        group.MapPost("/escrow/resize", async (HttpContext http, CancellationToken ct) =>
        {
            EscrowResizeHttpRequest? req =
                await http.Request.ReadFromJsonAsync<EscrowResizeHttpRequest>(cancellationToken: ct);
            if (req is null || string.IsNullOrWhiteSpace(req.Pool))
            {
                return Results.BadRequest();
            }

            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                [options.CellId] = dataSource,
            };
            EscrowResizeOutcome outcome = await escrowCoordinator.CoordinatedOnlineResizeAsync(
                cells,
                req.Pool,
                req.NewTotalBudget,
                req.NewProtectedFloor,
                string.IsNullOrWhiteSpace(req.TargetCellForDelta) ? options.CellId : req.TargetCellForDelta,
                req.UnitsToAdd ?? [],
                ct);
            return outcome.Applied
                ? Results.Ok(outcome)
                : Results.Json(outcome, statusCode: StatusCodes.Status409Conflict);
        });

        group.MapGet("/escrow/audit/{pool}", async (string pool, CancellationToken ct) =>
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            var state = await WorkflowKernel.ReadEscrowCellStateAsync(tx, pool, ct);
            await tx.CommitAsync(ct);
            return Results.Ok(new
            {
                cellId = options.CellId,
                pool,
                policyRevision = state.Rev,
                protectedTenant = state.ProtTenant,
                pendingOutbox = state.PendingOutbox,
                freeUnits = state.FreeUnits.Count,
                grantedUnits = state.Granted,
                protectedGrantedUnits = state.ProtGranted,
            });
        });

        group.MapGet("/buckets/{bucketId}/directory", async (string bucketId, CancellationToken ct) =>
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            BucketDirectoryEntry? entry = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, ct);
            await tx.CommitAsync(ct);
            if (entry is null)
            {
                return Results.NotFound();
            }

            directoryCache.Upsert(entry);
            return Results.Ok(entry);
        });

        group.MapPost("/buckets/{bucketId}/move", async (string bucketId, HttpContext http, CancellationToken ct) =>
        {
            BucketMoveHttpRequest? req =
                await http.Request.ReadFromJsonAsync<BucketMoveHttpRequest>(cancellationToken: ct);
            if (req is null || string.IsNullOrWhiteSpace(req.SourceCell) || string.IsNullOrWhiteSpace(req.TargetCell))
            {
                return Results.BadRequest();
            }

            await ExecuteBucketMoveAsync(dataSource, dataSource, bucketId, req.SourceCell, req.TargetCell, req.SourceEpoch, ct);
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            BucketDirectoryEntry? updated = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, ct);
            await tx.CommitAsync(ct);
            if (updated is not null)
            {
                directoryCache.Upsert(updated);
            }

            return Results.Ok(updated);
        });

        group.MapPost("/buckets/{bucketId}/recover", async (string bucketId, HttpContext http, CancellationToken ct) =>
        {
            BucketRecoverHttpRequest? req =
                await http.Request.ReadFromJsonAsync<BucketRecoverHttpRequest>(cancellationToken: ct);
            if (req is null || string.IsNullOrWhiteSpace(req.PromotedCell))
            {
                return Results.BadRequest();
            }

            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            BucketRecoveryResult result = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                tx,
                bucketId,
                req.PromotedCell,
                req.AuthorityPromotedReplica,
                req.UncertainPhysicalWorkCount,
                ct);
            BucketDirectoryEntry? updated = result.Promoted
                ? await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, ct)
                : null;
            await tx.CommitAsync(ct);
            if (updated is not null)
            {
                directoryCache.Upsert(updated);
            }

            return result.Promoted
                ? Results.Ok(result)
                : Results.Json(result, statusCode: StatusCodes.Status409Conflict);
        });

        group.MapPost("/buckets/{bucketId}/reconcile", async (string bucketId, HttpContext http, CancellationToken ct) =>
        {
            BucketReconcileHttpRequest? req =
                await http.Request.ReadFromJsonAsync<BucketReconcileHttpRequest>(cancellationToken: ct);
            if (req is null || req.ReconciledCount < 0)
            {
                return Results.BadRequest();
            }

            string cellId = string.IsNullOrWhiteSpace(req.CellId) ? options.CellId : req.CellId;
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            int remaining = await WorkflowKernel.ReconcileUncertainBucketWorkAsync(tx, cellId, bucketId, req.ReconciledCount, ct);
            await tx.CommitAsync(ct);
            return Results.Ok(new { bucketId, cellId, uncertainWorkChargesRemaining = remaining });
        });
    }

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
                        context.Response.Headers[CurrentEpochHeader] = entry.Epoch.ToString(CultureInfo.InvariantCulture);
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
/// HTTP/2 cross-domain invocation, reply, and capacity escrow relay client with idempotent retries (Issue #652 Items 2 &amp; 3).
/// </summary>
internal sealed class CrossDomainHttpRelayClient : IDisposable
{
    private readonly HttpClient httpClient;
    private readonly bool ownsClient;

    internal CrossDomainHttpRelayClient(HttpClient httpClient, bool ownsClient = false)
    {
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));
        this.ownsClient = ownsClient;
    }

    public void Dispose()
    {
        if (this.ownsClient)
        {
            this.httpClient.Dispose();
        }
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

    internal Task<(HttpStatusCode StatusCode, EscrowCreditHttpResponse Body)> RelayEscrowCreditAsync(
        Uri targetBaseUri,
        EscrowCreditHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
        => this.SendWithRetryAsync<EscrowCreditHttpRequest, EscrowCreditHttpResponse>(
            new Uri(targetBaseUri, CrossDomainRelayAndEpochRouting.EscrowCreditRoute),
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

/// <summary>
/// Default hosted background relay draining <c>domain_invocation_outbox</c> and undelivered replies
/// over HTTP/2 whenever <see cref="BifrostServerOptions.PeerDomainEndpoints"/> is populated.
/// </summary>
internal sealed class CrossDomainRelayHostedService(
    NpgsqlDataSource dataSource,
    BifrostServerOptions options,
    CrossDomainHttpRelayClient relayClient) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (options.PeerDomainEndpoints.Count > 0)
            {
                try
                {
                    await this.PumpOnceAsync(stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
                {
                }
                catch (Exception)
                {
                }
            }

            try
            {
                await Task.Delay(options.R14RelayPollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task PumpOnceAsync(CancellationToken ct)
    {
        IReadOnlyList<CrossDomainInvocationEnvelope> pendingOutbox;
        IReadOnlyList<CrossDomainReplyEnvelope> pendingReplies;
        await using (var conn = await dataSource.OpenConnectionAsync(ct))
        await using (var tx = await conn.BeginTransactionAsync(ct))
        {
            pendingOutbox = await WorkflowKernel.ReadPendingCrossDomainOutboxAsync(tx, 64, ct);
            pendingReplies = await WorkflowKernel.ReadUndeliveredCrossDomainRepliesAsync(tx, 64, ct);
            await tx.CommitAsync(ct);
        }

        for (int i = 0; i < pendingOutbox.Count; i++)
        {
            CrossDomainInvocationEnvelope env = pendingOutbox[i];
            if (!options.PeerDomainEndpoints.TryGetValue(env.TargetDomain, out Uri? targetUri))
            {
                continue;
            }

            var dto = new CrossDomainInvocationHttpRequest(
                env.InvocationId,
                env.SourceDomain,
                env.TargetDomain,
                env.SourceRunId,
                env.SourceVisitId,
                env.SourceEpoch,
                env.ContractDigest,
                Convert.ToBase64String(env.RequestFingerprint),
                env.RequestPayloadJson);
            var (status, response) = await relayClient.RelayInvocationAsync(targetUri, dto, maxAttempts: 2, ct);
            if (status == HttpStatusCode.OK && response.Completed && response.StoredReplyPayloadJson is not null)
            {
                byte[] replyFp = WorkflowKernel.ComputeCrossDomainFingerprint(response.StoredReplyPayloadJson);
                var reply = new CrossDomainReplyEnvelope(
                    env.InvocationId,
                    env.SourceDomain,
                    env.TargetDomain,
                    env.SourceRunId,
                    env.SourceVisitId,
                    env.ContractDigest,
                    replyFp,
                    response.StoredReplyPayloadJson);
                await using var conn = await dataSource.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                _ = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, reply, ct);
                await tx.CommitAsync(ct);
            }
        }

        for (int i = 0; i < pendingReplies.Count; i++)
        {
            CrossDomainReplyEnvelope rep = pendingReplies[i];
            if (!options.PeerDomainEndpoints.TryGetValue(rep.SourceDomain, out Uri? sourceUri))
            {
                continue;
            }

            var dto = new CrossDomainReplyHttpRequest(
                rep.InvocationId,
                rep.SourceDomain,
                rep.TargetDomain,
                rep.SourceRunId,
                rep.SourceVisitId,
                rep.ContractDigest,
                Convert.ToBase64String(rep.ReplyFingerprint),
                rep.ReplyPayloadJson);
            var (status, _) = await relayClient.RelayReplyAsync(sourceUri, dto, maxAttempts: 2, ct);
            if (status is HttpStatusCode.OK or HttpStatusCode.Gone)
            {
                await using var conn = await dataSource.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.MarkCrossDomainReplyDeliveredAsync(tx, rep.InvocationId, ct);
                await tx.CommitAsync(ct);
            }
        }
    }
}

/// <summary>
/// Default hosted background relay draining <c>capacity_transfer_outbox</c> over HTTP/2 and refreshing
/// <see cref="BucketEpochDirectoryCache"/> whenever <see cref="BifrostServerOptions.PeerCellEndpoints"/> is populated.
/// </summary>
internal sealed class CapacityEscrowOutboxHostedService(
    NpgsqlDataSource dataSource,
    BifrostServerOptions options,
    CrossDomainHttpRelayClient relayClient,
    BucketEpochDirectoryCache directoryCache) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (options.PeerCellEndpoints.Count > 0)
            {
                try
                {
                    await this.PumpOnceAsync(stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
                {
                }
                catch (Exception)
                {
                }
            }

            try
            {
                await Task.Delay(options.R14RelayPollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task PumpOnceAsync(CancellationToken ct)
    {
        await directoryCache.RefreshAsync(dataSource, ct);

        IReadOnlyList<EscrowTransferCertificate> pending;
        await using (var conn = await dataSource.OpenConnectionAsync(ct))
        await using (var tx = await conn.BeginTransactionAsync(ct))
        {
            pending = await WorkflowKernel.ReadAllPendingEscrowOutboxAsync(tx, 64, ct);
            await tx.CommitAsync(ct);
        }

        for (int i = 0; i < pending.Count; i++)
        {
            EscrowTransferCertificate cert = pending[i];
            if (!options.PeerCellEndpoints.TryGetValue(cert.TargetCell, out Uri? targetUri))
            {
                continue;
            }

            var dto = new EscrowCreditHttpRequest(
                cert.TransferId,
                cert.Pool,
                cert.UnitId,
                cert.SourceCell,
                cert.TargetCell,
                cert.PolicyRevision,
                Convert.ToBase64String(cert.AuthMac));
            var (status, _) = await relayClient.RelayEscrowCreditAsync(targetUri, dto, maxAttempts: 2, ct);
            if (status == HttpStatusCode.OK)
            {
                await using var conn = await dataSource.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.EscrowAckTransferAsync(tx, cert.TransferId, ct);
                await tx.CommitAsync(ct);
            }
        }
    }
}
