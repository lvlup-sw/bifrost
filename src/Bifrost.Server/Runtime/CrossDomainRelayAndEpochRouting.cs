// =============================================================================
// <copyright file="CrossDomainRelayAndEpochRouting.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Transport;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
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
    string RequestPayloadJson,
    string? AuthMacBase64 = null);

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
    string ReplyPayloadJson,
    string? AuthMacBase64 = null);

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

internal sealed record EscrowBorrowHttpRequest(
    Guid TransferId,
    string Pool,
    string RequestingCell,
    string AuthMacBase64);

internal sealed record EscrowBorrowHttpResponse(
    short Status,
    EscrowCreditHttpRequest? Certificate);

internal sealed record CrossDomainWorkflowStartPayload(
    [property: System.Text.Json.Serialization.JsonPropertyName("tenant")] string Tenant,
    [property: System.Text.Json.Serialization.JsonPropertyName("workflowName")] string WorkflowName,
    [property: System.Text.Json.Serialization.JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: System.Text.Json.Serialization.JsonPropertyName("scope")] string Scope,
    [property: System.Text.Json.Serialization.JsonPropertyName("deploymentId")] string? DeploymentId,
    [property: System.Text.Json.Serialization.JsonPropertyName("operationKey")] string? OperationKey,
    [property: System.Text.Json.Serialization.JsonPropertyName("initialState")] StateEnvelopeV1 InitialState);

internal sealed record EscrowResizeHttpRequest(
    string Pool,
    int NewTotalBudget,
    int NewProtectedFloor,
    string TargetCellForDelta,
    IReadOnlyList<string> UnitsToAdd);

internal sealed record EscrowLocalGrantHttpRequest(
    string Pool,
    string Tenant,
    Guid HolderId,
    int Count);

internal sealed record EscrowLocalReleaseHttpRequest(
    string Pool,
    Guid HolderId);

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

internal sealed record BucketInitializeHttpRequest(
    string OwnerCell);

internal sealed record EscrowSeedPoolHttpRequest(
    string Pool,
    int TotalBudget,
    string? ProtectedTenant,
    int ProtectedFloor,
    IReadOnlyList<string> LocalUnits);

/// <summary>
/// Maps Revision 14 Item 2 cross-domain HTTP/2 invocation and reply endpoints, Item 1
/// bucket-epoch stale-writer routing middleware/filters, and Item 3 capacity escrow routes on <see cref="Bifrost.Server"/>.
/// </summary>
internal static class CrossDomainRelayAndEpochRouting
{
    internal const string InvocationsRoute = "/bifrost/v1/domains/invocations";
    internal const string RepliesRoute = "/bifrost/v1/domains/replies";
    internal const string EscrowCreditRoute = "/bifrost/v1/escrow/credit";
    internal const string EscrowBorrowRoute = "/bifrost/v1/escrow/borrow";
    internal const string BucketIdHeader = "X-Bifrost-Bucket-Id";
    internal const string BucketEpochHeader = "X-Bifrost-Bucket-Epoch";
    internal const string CurrentEpochHeader = "X-Bifrost-Current-Epoch";
    internal const string CurrentOwnerHeader = "X-Bifrost-Current-Owner";

    internal static void MapDefaultDistributedR14Routes(
        this RouteGroupBuilder group,
        IApplicationBuilder? appBuilder,
        string normalizedPrefix,
        BifrostServerOptions options,
        NpgsqlDataSource dataSource,
        BucketEpochDirectoryCache directoryCache,
        CapacityEscrowCoordinator? escrowCoordinator = null,
        IServiceProvider? services = null)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentException.ThrowIfNullOrWhiteSpace(normalizedPrefix);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(directoryCache);
        if (escrowCoordinator is null && services is null)
        {
            throw new ArgumentNullException(nameof(escrowCoordinator));
        }

        var prefixPath = new PathString(normalizedPrefix);
        var handlers = new DistributedRoutes(options, dataSource, directoryCache, escrowCoordinator, services);
        if (appBuilder is not null)
        {
            var peerEndpoints = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var pair in options.PeerCellEndpoints)
            {
                peerEndpoints[pair.Key] = pair.Value.ToString();
            }

            appBuilder.UseBucketEpochRouting(dataSource, options.CellId, peerEndpoints, directoryCache, prefixPath);
        }
        else
        {
            group.AddEndpointFilter(handlers.FilterRequestAsync);
        }

        group.MapPeerAuthenticatedPost("/domains/invocations", handlers.InvokeAsync);
        group.MapPeerAuthenticatedPost("/domains/replies", handlers.ReplyAsync);
        group.MapPeerAuthenticatedPost("/escrow/seed", handlers.SeedPoolAsync);
        group.MapPeerAuthenticatedPost("/escrow/borrow", handlers.BorrowAsync);
        group.MapPeerAuthenticatedPost("/escrow/credit", handlers.CreditAsync);
        group.MapPeerAuthenticatedPost("/escrow/resize", handlers.ResizeAsync);
        group.MapPeerAuthenticatedPost("/escrow/resize/{pool}:recover", handlers.RecoverResizeAsync);
        group.MapPeerAuthenticatedPost("/escrow/grant-local", handlers.GrantLocalAsync);
        group.MapPeerAuthenticatedPost("/escrow/release-local", handlers.ReleaseLocalAsync);
        group.MapPeerAuthenticatedGet("/escrow/audit/{pool}", handlers.AuditAsync);
        group.MapPeerAuthenticatedGet("/buckets/{bucketId}/directory", handlers.ReadDirectoryAsync);
        group.MapPeerAuthenticatedPost("/buckets/{bucketId}/initialize", handlers.InitializeBucketRouteAsync);
        group.MapPeerAuthenticatedPost("/buckets/{bucketId}/move", handlers.MoveAsync);
        group.MapPeerAuthenticatedPost("/buckets/{bucketId}/recover", handlers.RecoverAsync);
        group.MapPeerAuthenticatedPost("/buckets/{bucketId}/reconcile", handlers.ReconcileAsync);
    }

    private sealed class DistributedRoutes(
        BifrostServerOptions options,
        NpgsqlDataSource dataSource,
        BucketEpochDirectoryCache directoryCache,
        CapacityEscrowCoordinator? escrowCoordinator,
        IServiceProvider? services)
    {
        private CapacityEscrowCoordinator? cachedEscrow = escrowCoordinator;

        private CapacityEscrowCoordinator ResolveEscrow(HttpContext http) =>
            this.cachedEscrow ??= (services ?? http.RequestServices).GetRequiredService<CapacityEscrowCoordinator>();

        private void NotifyEscrow(HttpContext http) =>
            (services ?? http.RequestServices).GetService<CapacityEscrowOutboxHostedService>()?.NotifyEscrowActivity();

        internal ValueTask<object?> FilterRequestAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
        {
            IHeaderDictionary headers = context.HttpContext.Request.Headers;
            if (!headers.TryGetValue(BucketIdHeader, out var bucketValues))
            {
                return next(context);
            }

            if (!headers.TryGetValue(BucketEpochHeader, out var epochValues) ||
                !long.TryParse(epochValues.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long requestedEpoch))
            {
                return ValueTask.FromResult<object?>(Results.BadRequest(new { error = "invalid_bucket_epoch" }));
            }

            return EvaluateBucketEpochFilterAsync(
                context,
                next,
                bucketValues.ToString(),
                requestedEpoch,
                options,
                dataSource,
                directoryCache);
        }

        internal async Task<IResult> InvokeAsync(HttpContext http, CancellationToken ct)
        {
            (CrossDomainInvocationHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<CrossDomainInvocationHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (!TryCreateInvocationEnvelope(req, out CrossDomainInvocationEnvelope? envelope) || req is null || envelope is null)
            {
                return Results.BadRequest();
            }

            if (string.IsNullOrWhiteSpace(req.AuthMacBase64) ||
                !TryDecodeBase64(req.AuthMacBase64, out byte[]? authMac) ||
                authMac is null ||
                !this.ResolveEscrow(http).VerifyCrossDomainInvocation(
                    envelope.InvocationId,
                    envelope.SourceDomain,
                    envelope.TargetDomain,
                    envelope.SourceRunId,
                    envelope.SourceVisitId,
                    envelope.SourceEpoch,
                    envelope.ContractDigest,
                    envelope.RequestFingerprint,
                    authMac))
            {
                return Results.Unauthorized();
            }

            bool hasWorkflowStart = TryParseWorkflowStartPayload(req.RequestPayloadJson, out CrossDomainWorkflowStartPayload? wfStart) &&
                                    wfStart is not null;
            if (hasWorkflowStart &&
                !string.IsNullOrWhiteSpace(options.SingleTenant) &&
                !string.Equals(wfStart!.Tenant, options.SingleTenant, StringComparison.Ordinal))
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            CrossDomainAcceptResult result = await WorkflowKernel.AcceptCrossDomainInvocationAsync(tx, envelope, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);

            bool completed = result.Completed;
            string? storedReplyJson = result.StoredReplyPayloadJson;
            IServiceProvider effectiveServices = services ?? http.RequestServices;
            if ((result.Status == CrossDomainAcceptStatus.Started ||
                 (result.Status == CrossDomainAcceptStatus.IdempotentReplay && !result.Completed)) &&
                hasWorkflowStart &&
                effectiveServices.GetService<ServerWorkflowRuntime>() is { } runtime)
            {
                ServerWorkflowSnapshot started;
                try
                {
                    started = await runtime.StartLocalWorkflowAsync(
                        wfStart!.Tenant,
                        new ServerWorkflowStartRequest
                        {
                            WorkflowName = wfStart.WorkflowName,
                            WorkflowVersion = wfStart.WorkflowVersion,
                            Scope = wfStart.Scope,
                            DeploymentId = wfStart.DeploymentId,
                            OperationKey = wfStart.OperationKey,
                            InitialState = wfStart.InitialState,
                        },
                        ct);
                }
                catch (ArgumentException invalid)
                {
                    return Results.BadRequest(new { error = invalid.Message });
                }
                catch (DeploymentConflictException conflict)
                {
                    return Results.Conflict(new { error = conflict.Message });
                }

                if (ServerWorkflowRuntime.IsSettledForAttach(started.Status))
                {
                    storedReplyJson = JsonSerializer.Serialize(started, ServerWireJson.Options);
                    _ = await CompleteCrossDomainInvocationAsync(dataSource, req.InvocationId, storedReplyJson, ct);
                    completed = true;
                }
                else
                {
                    CancellationToken hostStopping = effectiveServices.GetService<IHostApplicationLifetime>()?.ApplicationStopping ?? CancellationToken.None;
                    ILogger observerLogger = effectiveServices.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.CrossDomainObserver")
                        ?? NullLogger.Instance;
                    EnsureCrossDomainWorkflowObserver(
                        runtime,
                        dataSource,
                        effectiveServices.GetService<CrossDomainRelayHostedService>(),
                        req.InvocationId,
                        wfStart,
                        observerLogger,
                        hostStopping);
                }
            }

            var payload = new CrossDomainInvocationHttpResponse(
                (short)result.Status,
                result.TargetRunId,
                completed,
                storedReplyJson);

            return result.Status == CrossDomainAcceptStatus.Conflict
                ? Results.Json(payload, statusCode: StatusCodes.Status409Conflict)
                : Results.Ok(payload);
        }

        internal async Task<IResult> ReplyAsync(HttpContext http, CancellationToken ct)
        {
            (CrossDomainReplyHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<CrossDomainReplyHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (!TryCreateReplyEnvelope(req, out CrossDomainReplyEnvelope? envelope) || req is null || envelope is null)
            {
                return Results.BadRequest();
            }

            if (string.IsNullOrWhiteSpace(req.AuthMacBase64) ||
                !TryDecodeBase64(req.AuthMacBase64, out byte[] replyMac) ||
                !this.ResolveEscrow(http).VerifyCrossDomainReply(envelope, replyMac))
            {
                return Results.Unauthorized();
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            CrossDomainReplyStatus status = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, envelope, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);

            if (status == CrossDomainReplyStatus.Applied)
            {
                IServiceProvider effectiveServices = services ?? http.RequestServices;
                TryNotifyCrossDomainReplyApplied(
                    effectiveServices.GetService<ServerWorkflowRuntime>(),
                    requestPayloadJson: null,
                    req.ReplyPayloadJson);
            }

            var payload = new CrossDomainReplyHttpResponse((short)status);
            return status switch
            {
                CrossDomainReplyStatus.Conflict => Results.Json(payload, statusCode: StatusCodes.Status409Conflict),
                CrossDomainReplyStatus.SupersededOrUnknown => Results.Json(payload, statusCode: StatusCodes.Status410Gone),
                _ => Results.Ok(payload),
            };
        }

        internal async Task<IResult> BorrowAsync(HttpContext http, CancellationToken ct)
        {
            (EscrowBorrowHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowBorrowHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null ||
                req.TransferId == Guid.Empty ||
                string.IsNullOrWhiteSpace(req.Pool) ||
                string.IsNullOrWhiteSpace(req.RequestingCell) ||
                !TryDecodeBase64(req.AuthMacBase64, out byte[] mac))
            {
                return Results.BadRequest();
            }

            var escrow = this.ResolveEscrow(http);
            if (!escrow.VerifyBorrowRequest(req.TransferId, req.Pool, req.RequestingCell, mac))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var transfers = (services ?? http.RequestServices).GetService<CapacityEscrowTransferLane>();
            (EscrowDebitStatus status, EscrowTransferCertificate? cert) = transfers is not null
                ? await transfers.BorrowAsync(req.Pool, req.TransferId, req.RequestingCell, ct)
                : await escrow.TryDebitSpareUnitForPeerAsync(
                    dataSource, req.Pool, req.TransferId, options.CellId, req.RequestingCell, localReserveFloor: 0, ct);
            if (status == EscrowDebitStatus.Debited && transfers is null)
            {
                this.NotifyEscrow(http);
            }

            EscrowCreditHttpRequest? dto = cert is null
                ? null
                : new EscrowCreditHttpRequest(
                    cert.TransferId,
                    cert.Pool,
                    cert.UnitId,
                    cert.SourceCell,
                    cert.TargetCell,
                    cert.PolicyRevision,
                    Convert.ToBase64String(cert.AuthMac));
            var payload = new EscrowBorrowHttpResponse((short)status, dto);
            return status == EscrowDebitStatus.Conflict
                ? Results.Json(payload, statusCode: StatusCodes.Status409Conflict)
                : Results.Ok(payload);
        }

        internal async Task<IResult> CreditAsync(HttpContext http, CancellationToken ct)
        {
            (EscrowCreditHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowCreditHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null ||
                req.TransferId == Guid.Empty ||
                string.IsNullOrWhiteSpace(req.Pool) ||
                string.IsNullOrWhiteSpace(req.UnitId) ||
                string.IsNullOrWhiteSpace(req.SourceCell) ||
                string.IsNullOrWhiteSpace(req.TargetCell) ||
                !TryDecodeBase64(req.AuthMacBase64, out byte[] mac))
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
                mac);

            var escrow = this.ResolveEscrow(http);
            if (!escrow.VerifyCertificate(cert))
            {
                return Results.Unauthorized();
            }

            if (!string.Equals(cert.TargetCell, options.CellId, StringComparison.Ordinal))
            {
                return Results.Json(new EscrowCreditHttpResponse((short)EscrowCreditStatus.Conflict), statusCode: StatusCodes.Status409Conflict);
            }

            EscrowCreditStatus status = await escrow.CreditAsync(dataSource, cert, ct);
            if (status == EscrowCreditStatus.Credited)
            {
                this.NotifyEscrow(http);
            }

            var payload = new EscrowCreditHttpResponse((short)status);
            return status == EscrowCreditStatus.Conflict
                ? Results.Json(payload, statusCode: StatusCodes.Status409Conflict)
                : Results.Ok(payload);
        }

        internal async Task<IResult> ResizeAsync(HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (EscrowResizeHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowResizeHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null || string.IsNullOrWhiteSpace(req.Pool))
            {
                return Results.BadRequest();
            }

            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                [options.CellId] = dataSource,
            };
            EscrowResizeOutcome outcome = await this.ResolveEscrow(http).CoordinatedOnlineResizeAsync(
                cells,
                req.Pool,
                req.NewTotalBudget,
                req.NewProtectedFloor,
                string.IsNullOrWhiteSpace(req.TargetCellForDelta) ? options.CellId : req.TargetCellForDelta,
                req.UnitsToAdd ?? [],
                ct);
            if (outcome.Applied)
            {
                this.NotifyEscrow(http);
            }

            return outcome.Applied
                ? Results.Ok(outcome)
                : Results.Json(outcome, statusCode: StatusCodes.Status409Conflict);
        }

        internal async Task<IResult> RecoverResizeAsync(string pool, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            if (string.IsNullOrWhiteSpace(pool))
            {
                return Results.BadRequest();
            }

            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                [options.CellId] = dataSource,
            };
            bool recovered = await this.ResolveEscrow(http).RecoverPendingResizeAsync(cells, pool, ct);
            if (recovered)
            {
                this.NotifyEscrow(http);
            }

            return Results.Ok(new { cellId = options.CellId, pool, recovered });
        }

        internal async Task<IResult> GrantLocalAsync(HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (EscrowLocalGrantHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowLocalGrantHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null ||
                string.IsNullOrWhiteSpace(req.Pool) ||
                string.IsNullOrWhiteSpace(req.Tenant) ||
                req.HolderId == Guid.Empty ||
                req.Count <= 0)
            {
                return Results.BadRequest();
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            IReadOnlyList<string> unitIds = await WorkflowKernel.EscrowGrantLocalAsync(
                tx,
                req.Pool,
                req.Tenant,
                req.HolderId,
                req.Count,
                ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (unitIds.Count > 0)
            {
                this.NotifyEscrow(http);
            }

            return Results.Ok(new { cellId = options.CellId, pool = req.Pool, grantedUnitIds = unitIds });
        }

        internal async Task<IResult> ReleaseLocalAsync(HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (EscrowLocalReleaseHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowLocalReleaseHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null || string.IsNullOrWhiteSpace(req.Pool) || req.HolderId == Guid.Empty)
            {
                return Results.BadRequest();
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
            int released = await WorkflowKernel.EscrowReleaseLocalAsync(tx, req.Pool, req.HolderId, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (released > 0)
            {
                this.NotifyEscrow(http);
            }

            return Results.Ok(new { cellId = options.CellId, pool = req.Pool, released });
        }

        internal async Task<IResult> AuditAsync(string pool, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            var state = await WorkflowKernel.ReadEscrowCellStateAsync(tx, pool, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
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
        }

        internal async Task<IResult> ReadDirectoryAsync(string bucketId, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            BucketDirectoryEntry? entry = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (entry is null)
            {
                return Results.NotFound();
            }

            directoryCache.Upsert(entry);
            return Results.Ok(entry);
        }

        internal async Task<IResult> MoveAsync(string bucketId, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (BucketMoveHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<BucketMoveHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null ||
                string.IsNullOrWhiteSpace(req.SourceCell) ||
                string.IsNullOrWhiteSpace(req.TargetCell) ||
                string.Equals(req.SourceCell, req.TargetCell, StringComparison.Ordinal))
            {
                return Results.BadRequest();
            }

            bool moved = await ExecuteBucketMoveAsync(dataSource, dataSource, bucketId, req.SourceCell, req.TargetCell, req.SourceEpoch, ct);
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            BucketDirectoryEntry? updated = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (updated is not null)
            {
                directoryCache.Upsert(updated);
            }

            return moved
                ? Results.Ok(updated)
                : Results.Json(new { error = "bucket_move_rejected", current = updated }, statusCode: StatusCodes.Status409Conflict);
        }

        internal async Task<IResult> RecoverAsync(string bucketId, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (BucketRecoverHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<BucketRecoverHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null || string.IsNullOrWhiteSpace(req.PromotedCell))
            {
                return Results.BadRequest();
            }

            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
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
            await FencedCommit.CommitOnceAsync(tx, ct);
            if (updated is not null)
            {
                directoryCache.Upsert(updated);
            }

            return result.Promoted
                ? Results.Ok(result)
                : Results.Json(result, statusCode: StatusCodes.Status409Conflict);
        }

        internal async Task<IResult> ReconcileAsync(string bucketId, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (BucketReconcileHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<BucketReconcileHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null || req.ReconciledCount < 0)
            {
                return Results.BadRequest();
            }

            string cellId = string.IsNullOrWhiteSpace(req.CellId) ? options.CellId : req.CellId;
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            int remaining = await WorkflowKernel.ReconcileUncertainBucketWorkAsync(tx, cellId, bucketId, req.ReconciledCount, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            return Results.Ok(new { bucketId, cellId, uncertainWorkChargesRemaining = remaining });
        }

        internal async Task<IResult> SeedPoolAsync(HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (EscrowSeedPoolHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<EscrowSeedPoolHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            if (req is null || string.IsNullOrWhiteSpace(req.Pool) || req.TotalBudget < 0 || req.ProtectedFloor < 0)
            {
                return Results.BadRequest();
            }

            await SeedEscrowPoolAsync(dataSource, req.Pool, req.TotalBudget, req.ProtectedTenant, req.ProtectedFloor, req.LocalUnits ?? [], ct);
            this.NotifyEscrow(http);
            return Results.Ok(new { req.Pool, req.TotalBudget });
        }

        internal async Task<IResult> InitializeBucketRouteAsync(string bucketId, HttpContext http, CancellationToken ct)
        {
            if (await AuthorizeR14OperatorRouteAsync(http, options) is { } authFailure)
            {
                return authFailure;
            }

            (BucketInitializeHttpRequest? req, IResult? bodyFailure) = await TryReadJsonBodyAsync<BucketInitializeHttpRequest>(http.Request, ct);
            if (bodyFailure is not null)
            {
                return bodyFailure;
            }

            string ownerCell = string.IsNullOrWhiteSpace(req?.OwnerCell) ? options.CellId : req.OwnerCell;
            await InitializeBucketAsync(dataSource, bucketId, ownerCell, ct);
            return Results.Ok(new { bucketId, ownerCell });
        }
    }

    private static async ValueTask<IResult?> AuthorizeR14OperatorRouteAsync(
        HttpContext http,
        BifrostServerOptions options)
    {
        string? policy = !string.IsNullOrWhiteSpace(options.OperatorAuthorizationPolicy)
            ? options.OperatorAuthorizationPolicy
            : options.AuthorizationPolicy;
        if (options.RequireAuthenticatedCalls || !string.IsNullOrWhiteSpace(policy))
        {
            bool isAuthenticated = http.User.Identities.Any(static id => id.IsAuthenticated);
            if (!isAuthenticated)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            if (!string.IsNullOrWhiteSpace(policy))
            {
                var authz = http.RequestServices.GetService<IAuthorizationService>()
                    ?? throw new InvalidOperationException("BifrostServerOptions authorization policy requires ASP.NET Core authorization services.");
                if (!(await authz.AuthorizeAsync(http.User, null, policy)).Succeeded)
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }
            }
        }

        if (http.RequestServices.GetService<IBifrostTenantContextAccessor>() is not { } tenants)
        {
            return null;
        }

        TenantAuthorizationVerdict verdict = tenants.EvaluateAuthorization(out _);
        if (verdict == TenantAuthorizationVerdict.Forbidden)
        {
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }

        if (options.RequireAuthenticatedCalls && verdict == TenantAuthorizationVerdict.Unauthorized)
        {
            return Results.StatusCode(StatusCodes.Status401Unauthorized);
        }

        return null;
    }

    private static async ValueTask<(T? Body, IResult? Failure)> TryReadJsonBodyAsync<T>(HttpRequest request, CancellationToken ct)
        where T : class
    {
        var read = await BoundedIngress.ReadAsync<T>(request, cancellationToken: ct);
        return read.Match<(T?, IResult?)>(
            accepted => (accepted.Value, null),
            _ => (null, Results.BadRequest()),
            _ => (null, Results.StatusCode(StatusCodes.Status413PayloadTooLarge)));
    }

    private static bool TryDecodeBase64(string? encoded, out byte[] bytes)
    {
        if (string.IsNullOrWhiteSpace(encoded))
        {
            bytes = [];
            return false;
        }

        try
        {
            bytes = Convert.FromBase64String(encoded);
            return bytes.Length > 0;
        }
        catch (FormatException)
        {
            bytes = [];
            return false;
        }
    }

    private static bool TryCreateInvocationEnvelope(
        CrossDomainInvocationHttpRequest? req,
        out CrossDomainInvocationEnvelope? envelope)
    {
        if (req is null ||
            req.InvocationId == Guid.Empty ||
            string.IsNullOrWhiteSpace(req.SourceDomain) ||
            string.IsNullOrWhiteSpace(req.TargetDomain) ||
            req.SourceRunId == Guid.Empty ||
            req.SourceVisitId == Guid.Empty ||
            string.IsNullOrWhiteSpace(req.ContractDigest) ||
            req.RequestPayloadJson is null ||
            !TryDecodeBase64(req.RequestFingerprintBase64, out byte[] fingerprint) ||
            fingerprint.Length != 32)
        {
            envelope = null;
            return false;
        }

        envelope = new CrossDomainInvocationEnvelope(
            req.InvocationId,
            req.SourceDomain,
            req.TargetDomain,
            req.SourceRunId,
            req.SourceVisitId,
            req.SourceEpoch,
            req.ContractDigest,
            fingerprint,
            req.RequestPayloadJson);
        return true;
    }

    private static bool TryCreateReplyEnvelope(
        CrossDomainReplyHttpRequest? req,
        out CrossDomainReplyEnvelope? envelope)
    {
        if (req is null ||
            req.InvocationId == Guid.Empty ||
            string.IsNullOrWhiteSpace(req.SourceDomain) ||
            string.IsNullOrWhiteSpace(req.TargetDomain) ||
            req.SourceRunId == Guid.Empty ||
            req.SourceVisitId == Guid.Empty ||
            string.IsNullOrWhiteSpace(req.ContractDigest) ||
            req.ReplyPayloadJson is null ||
            !TryDecodeBase64(req.ReplyFingerprintBase64, out byte[] fingerprint) ||
            fingerprint.Length != 32)
        {
            envelope = null;
            return false;
        }

        envelope = new CrossDomainReplyEnvelope(
            req.InvocationId,
            req.SourceDomain,
            req.TargetDomain,
            req.SourceRunId,
            req.SourceVisitId,
            req.ContractDigest,
            fingerprint,
            req.ReplyPayloadJson);
        return true;
    }

    private static async ValueTask<object?> EvaluateBucketEpochFilterAsync(
        EndpointFilterInvocationContext context,
        EndpointFilterDelegate next,
        string bucketId,
        long requestedEpoch,
        BifrostServerOptions options,
        NpgsqlDataSource dataSource,
        BucketEpochDirectoryCache directoryCache)
    {
        IResult? fenced = await TryFenceBucketEpochRequestAsync(
            context.HttpContext,
            bucketId,
            requestedEpoch,
            options,
            dataSource,
            directoryCache);
        return fenced ?? await next(context);
    }

    private static async ValueTask<IResult?> TryFenceBucketEpochRequestAsync(
        HttpContext http,
        string bucketId,
        long requestedEpoch,
        BifrostServerOptions options,
        NpgsqlDataSource dataSource,
        BucketEpochDirectoryCache directoryCache)
    {
        if (!directoryCache.TryGet(bucketId, out BucketDirectoryEntry? entry))
        {
            BucketDirectoryEntry? loaded = null;
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, http.RequestAborted);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(http.RequestAborted);
                loaded = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, http.RequestAborted);
                await FencedCommit.CommitOnceAsync(tx, http.RequestAborted);
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
            {
            }

            if (loaded is null)
            {
                return null;
            }

            directoryCache.Upsert(loaded);
            entry = loaded;
        }

        bool staleEpoch = requestedEpoch < entry.Epoch;
        bool wrongOwner = !string.Equals(entry.OwnerCell, options.CellId, StringComparison.Ordinal);
        bool notActive = entry.Phase != BucketMovePhase.Active;
        if (!staleEpoch && !wrongOwner && !notActive)
        {
            return null;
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
    }

    [Bifrost.Conventions.TestSeam(Reason = "Pure HMAC certificate projection used by cross-cell escrow verification tests.")]
    internal static string SignEscrowCertificateBase64(
        byte[] authSigningKey,
        Guid transferId,
        string pool,
        string unitId,
        string sourceCell,
        string targetCell,
        long policyRevision) =>
        Convert.ToBase64String(
            new CapacityEscrowCoordinator(authSigningKey)
                .SignCertificate(transferId, pool, unitId, sourceCell, targetCell, policyRevision));

    internal static IApplicationBuilder UseBucketEpochRouting(
        this IApplicationBuilder app,
        NpgsqlDataSource controlDataSource,
        string localCellId,
        IReadOnlyDictionary<string, string>? cellEndpoints = null,
        BucketEpochDirectoryCache? directoryCache = null,
        PathString? prefixPath = null)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentNullException.ThrowIfNull(controlDataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(localCellId);

        var router = new BucketEpochRouter(controlDataSource, localCellId, cellEndpoints, directoryCache, prefixPath);
        return app.Use(router.InvokeAsync);
    }

    private sealed class BucketEpochRouter(
        NpgsqlDataSource controlDataSource,
        string localCellId,
        IReadOnlyDictionary<string, string>? cellEndpoints,
        BucketEpochDirectoryCache? directoryCache,
        PathString? prefixPath)
    {
        internal async Task InvokeAsync(HttpContext context, RequestDelegate next)
        {
            if ((prefixPath is not { } prefix || context.Request.Path.StartsWithSegments(prefix)) &&
                context.Request.Headers.TryGetValue(BucketIdHeader, out var values) &&
                await this.TryFenceAsync(context, values))
            {
                return;
            }

            await next(context);
        }

        private async ValueTask<bool> TryFenceAsync(HttpContext context, Microsoft.Extensions.Primitives.StringValues bucketValues)
        {
            if (!context.Request.Headers.TryGetValue(BucketEpochHeader, out var epochValues) ||
                !long.TryParse(epochValues.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long requestedEpoch))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                await context.Response.WriteAsJsonAsync(new { error = "invalid_bucket_epoch" }, context.RequestAborted);
                return true;
            }

            string bucketId = bucketValues.ToString();
            BucketEpochDirectoryCache? effectiveCache = directoryCache ?? context.RequestServices.GetService<BucketEpochDirectoryCache>();
            BucketDirectoryEntry? entry = null;
            if (effectiveCache is null || !effectiveCache.TryGet(bucketId, out entry))
            {
                entry = await this.TryReadUncachedBucketEntryAsync(bucketId, effectiveCache, context.RequestAborted);
            }

            if (entry is null)
            {
                return false;
            }

            bool staleEpoch = requestedEpoch < entry.Epoch;
            bool wrongOwner = !string.Equals(entry.OwnerCell, localCellId, StringComparison.Ordinal);
            bool notActive = entry.Phase != BucketMovePhase.Active;
            if (!staleEpoch && !wrongOwner && !notActive)
            {
                return false;
            }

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
            return true;
        }

        private async ValueTask<BucketDirectoryEntry?> TryReadUncachedBucketEntryAsync(
            string bucketId,
            BucketEpochDirectoryCache? effectiveCache,
            CancellationToken cancellationToken)
        {
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(controlDataSource, cancellationToken);
                await using var tx = await connScope.Connection.BeginTransactionAsync(cancellationToken);
                BucketDirectoryEntry? entry = await WorkflowKernel.ReadBucketDirectoryAsync(tx, bucketId, cancellationToken);
                await FencedCommit.CommitOnceAsync(tx, cancellationToken);
                if (entry is not null)
                {
                    effectiveCache?.Upsert(entry);
                }

                return entry;
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
            {
                return null;
            }
        }
    }

    internal static bool TryParseWorkflowStartPayload(string? payloadJson, out CrossDomainWorkflowStartPayload? payload)
    {
        payload = null;
        if (string.IsNullOrWhiteSpace(payloadJson) ||
            !payloadJson.Contains("\"workflowName\"", StringComparison.Ordinal))
        {
            return false;
        }

        try
        {
            CrossDomainWorkflowStartPayload? parsed =
                JsonSerializer.Deserialize<CrossDomainWorkflowStartPayload>(payloadJson, ServerWireJson.Options);
            if (parsed is null ||
                string.IsNullOrWhiteSpace(parsed.Tenant) ||
                string.IsNullOrWhiteSpace(parsed.WorkflowName) ||
                string.IsNullOrWhiteSpace(parsed.Scope) ||
                parsed.InitialState is null)
            {
                return false;
            }

            payload = parsed;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    internal static void TryNotifyCrossDomainReplyApplied(
        ServerWorkflowRuntime? runtime,
        string? requestPayloadJson,
        string? replyPayloadJson)
    {
        if (runtime is null)
        {
            return;
        }

        if (TryParseWorkflowStartPayload(requestPayloadJson, out CrossDomainWorkflowStartPayload? wfStart) && wfStart is not null)
        {
            runtime.NotifyCrossDomainAttachWaiter(wfStart.Tenant, wfStart.WorkflowName, wfStart.WorkflowVersion, wfStart.Scope);
            return;
        }

        if (string.IsNullOrWhiteSpace(replyPayloadJson) ||
            !replyPayloadJson.Contains("\"workflowName\"", StringComparison.Ordinal))
        {
            return;
        }

        try
        {
            ServerWorkflowSnapshot? snapshot =
                JsonSerializer.Deserialize<ServerWorkflowSnapshot>(replyPayloadJson, ServerWireJson.Options);
            if (snapshot is not null &&
                !string.IsNullOrWhiteSpace(snapshot.Tenant) &&
                !string.IsNullOrWhiteSpace(snapshot.WorkflowName) &&
                !string.IsNullOrWhiteSpace(snapshot.Scope))
            {
                runtime.NotifyCrossDomainAttachWaiter(snapshot.Tenant, snapshot.WorkflowName, snapshot.WorkflowVersion, snapshot.Scope);
            }
        }
        catch (JsonException)
        {
        }
    }

    private static readonly ConcurrentDictionary<Guid, object> ActiveCrossDomainObservers = new();

    private static void EnsureCrossDomainWorkflowObserver(
        ServerWorkflowRuntime runtime,
        NpgsqlDataSource dataSource,
        CrossDomainRelayHostedService? relayService,
        Guid invocationId,
        CrossDomainWorkflowStartPayload wfStart,
        ILogger logger,
        CancellationToken stoppingToken)
    {
        object marker = new();
        if (!ActiveCrossDomainObservers.TryAdd(invocationId, marker))
        {
            return;
        }

        _ = ObserveAndCompleteCrossDomainWorkflowAsync(
            runtime,
            dataSource,
            relayService,
            invocationId,
            marker,
            wfStart,
            logger,
            stoppingToken);
    }

    private static async Task ObserveAndCompleteCrossDomainWorkflowAsync(
        ServerWorkflowRuntime runtime,
        NpgsqlDataSource dataSource,
        CrossDomainRelayHostedService? relayService,
        Guid invocationId,
        object marker,
        CrossDomainWorkflowStartPayload wfStart,
        ILogger logger,
        CancellationToken stoppingToken)
    {
        using var observation = new ObserverRegistration(invocationId, marker);
        try
        {
            ServerWorkflowSnapshot? settled = await runtime.AttachWorkflowAsync(
                wfStart.Tenant,
                wfStart.WorkflowName,
                wfStart.WorkflowVersion,
                wfStart.Scope,
                stoppingToken);
            if (settled is null)
            {
                return;
            }

            string replyJson = JsonSerializer.Serialize(settled, ServerWireJson.Options);
            _ = await CompleteCrossDomainInvocationAsync(dataSource, invocationId, replyJson, stoppingToken);
            relayService?.Pulse();
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Cross-domain workflow observer failed for invocation {InvocationId} ({WorkflowName}@{WorkflowVersion}/{Scope}).",
                invocationId,
                wfStart.WorkflowName,
                wfStart.WorkflowVersion,
                wfStart.Scope);
        }
    }

    [ResourcePrimitive]
    private readonly struct ObserverRegistration(Guid invocationId, object marker) : IDisposable
    {
        public void Dispose() => ActiveCrossDomainObservers.TryRemove(KeyValuePair.Create(invocationId, marker));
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(sourceWorkflowDb, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        CrossDomainInvocationEnvelope env = await WorkflowKernel.BeginCrossDomainInvocationAsync(
            tx, sourceDomain, targetDomain, sourceRunId, sourceVisitId, sourceEpoch, contractDigest, requestPayloadJson, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(targetWorkflowDb, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        CrossDomainReplyEnvelope rep = await WorkflowKernel.CompleteCrossDomainInvocationAsync(tx, invocationId, replyPayloadJson, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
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

    [Bifrost.Conventions.TestSeam(Reason = "Pure cross-domain payload fingerprint projection verified by tamper-rejection tests.")]
    internal static string ComputeFingerprintBase64(string payloadJson)
        => Convert.ToBase64String(WorkflowKernel.ComputeCrossDomainFingerprint(payloadJson));

    internal static async Task InitializeBucketAsync(
        NpgsqlDataSource controlDb,
        string bucketId,
        string ownerCell,
        CancellationToken ct = default)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(controlDb, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        await WorkflowKernel.InitializeBucketAsync(tx, bucketId, ownerCell, "{}", 0, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }

    internal static async Task<bool> ExecuteBucketMoveAsync(
        NpgsqlDataSource directoryAndSourceDb,
        NpgsqlDataSource targetDb,
        string bucketId,
        string sourceCell,
        string targetCell,
        long sourceEpoch,
        CancellationToken ct = default)
    {
        if (string.Equals(sourceCell, targetCell, StringComparison.Ordinal))
        {
            return false;
        }

        await using var connSrcScope = await WorkflowConnectionScope.OpenAsync(directoryAndSourceDb, ct);
        var connSrc = connSrcScope.Connection;
        await using var connTgtScope = await WorkflowConnectionScope.OpenAsync(targetDb, ct);
        var connTgt = connTgtScope.Connection;

        var receipt = await CommitBucketMoveAsync(connSrc, connTgt, bucketId, sourceCell, targetCell, sourceEpoch, ct);
        if (receipt is not { } committedReceipt)
        {
            return false;
        }

        await using var txDirVerify = await connSrc.BeginTransactionAsync(ct);
        await using var txEnable = await connTgt.BeginTransactionAsync(ct);
        await WorkflowKernel.EnableBucketTargetAsync(txEnable, txDirVerify, committedReceipt, ct);
        await FencedCommit.CommitOnceAsync(txEnable, ct);
        await FencedCommit.CommitOnceAsync(txDirVerify, ct);
        return true;
    }

    private static async Task<CommittedMoveReceipt?> CommitBucketMoveAsync(
        NpgsqlConnection connSrc,
        NpgsqlConnection connTgt,
        string bucketId,
        string sourceCell,
        string targetCell,
        long sourceEpoch,
        CancellationToken ct)
    {
        await using var txSrc = await connSrc.BeginTransactionAsync(ct);
        await using var txTgt = await connTgt.BeginTransactionAsync(ct);
        if (!await WorkflowKernel.PrepareBucketMoveAsync(txSrc, bucketId, sourceEpoch, targetCell, ct))
        {
            var current = await WorkflowKernel.ReadBucketDirectoryAsync(txSrc, bucketId, ct);
            if (current is null) return null;
            if (current.Phase == BucketMovePhase.Decided &&
                string.Equals(current.OwnerCell, targetCell, StringComparison.Ordinal) &&
                current.Epoch == sourceEpoch + 1)
            {
                return CommittedMoveReceipt.RehydrateDecided(current);
            }

            if (!string.Equals(current.OwnerCell, sourceCell, StringComparison.Ordinal) ||
                !string.Equals(current.TargetCell, targetCell, StringComparison.Ordinal) ||
                current.Epoch != sourceEpoch ||
                current.Phase is not (BucketMovePhase.Preparing or BucketMovePhase.Sealed or BucketMovePhase.Copied))
                return null;
        }

        BucketSnapshotBundle snap = await WorkflowKernel.SealBucketSourceAsync(txSrc, txSrc, bucketId, sourceCell, sourceEpoch, ct);
        await WorkflowKernel.CopyVerifiedBucketSnapshotAsync(txTgt, txSrc, targetCell, snap, ct);
        (bool decided, _, _, CommittedMoveReceipt? casReceipt) = await WorkflowKernel.DecideBucketMoveCasAsync(txSrc, bucketId, sourceEpoch, targetCell, snap.SnapshotDigest, ct);
        if (!decided || casReceipt is not { } validReceipt)
        {
            return null;
        }

        await FencedCommit.CommitOnceAsync(txTgt, ct);
        await FencedCommit.CommitOnceAsync(txSrc, ct);
        return validReceipt;
    }

    internal static async Task SeedEscrowPoolAsync(
        NpgsqlDataSource cellDb,
        string pool,
        int totalBudget,
        string? protectedTenant,
        int protectedFloor,
        IReadOnlyList<string> localUnits,
        CancellationToken ct = default)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(cellDb, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget, protectedTenant, protectedFloor, localUnits, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }
}

/// <summary>
/// HTTP/2 cross-domain invocation, reply, and capacity escrow relay client with idempotent retries (Issue #652 Items 2 &amp; 3).
/// </summary>
internal sealed class CrossDomainHttpRelayClient : IDisposable
{
    private static readonly TimeSpan PerAttemptTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan RetryStep = TimeSpan.FromMilliseconds(25);
    private static readonly JsonSerializerOptions RelayJsonOptions = Bifrost.Buffers.BifrostJsonOptions.WebRelaxed;

    private readonly HttpClient httpClient;
    private readonly bool ownsClient;
    private readonly CapacityEscrowCoordinator? authSigner;
    private readonly TimeProvider clock;

    internal CrossDomainHttpRelayClient(
        HttpClient httpClient,
        byte[] authSigningKey,
        bool ownsClient = false)
        : this(httpClient, ownsClient, new CapacityEscrowCoordinator(authSigningKey))
    {
    }

    internal CrossDomainHttpRelayClient(
        HttpClient httpClient,
        bool ownsClient = false,
        CapacityEscrowCoordinator? authSigner = null,
        TimeProvider? clock = null)
    {
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));
        this.clock = clock ?? TimeProvider.System;
        this.ownsClient = ownsClient;
        this.authSigner = authSigner;
    }

    public void Dispose()
    {
        if (this.ownsClient)
        {
            this.httpClient.Dispose();
        }
    }

    internal static Uri CombineEndpointUri(Uri baseUri, string route)
    {
        ArgumentNullException.ThrowIfNull(baseUri);
        ArgumentException.ThrowIfNullOrWhiteSpace(route);
        string basePath = baseUri.AbsolutePath.TrimEnd('/');
        string relative = route.TrimStart('/');
        var builder = new UriBuilder(baseUri)
        {
            Path = string.IsNullOrEmpty(basePath) ? "/" + relative : basePath + "/" + relative,
            Query = string.Empty,
            Fragment = string.Empty,
        };
        return builder.Uri;
    }

    internal Task<(HttpStatusCode StatusCode, CrossDomainInvocationHttpResponse Body)> RelayInvocationAsync(
        Uri targetBaseUri,
        CrossDomainInvocationHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
    {
        if (dto.AuthMacBase64 is null && this.authSigner is not null)
        {
            byte[] fp = Convert.FromBase64String(dto.RequestFingerprintBase64);
            byte[] mac = this.authSigner.SignCrossDomainInvocation(
                dto.InvocationId,
                dto.SourceDomain,
                dto.TargetDomain,
                dto.SourceRunId,
                dto.SourceVisitId,
                dto.SourceEpoch,
                dto.ContractDigest,
                fp);
            dto = dto with { AuthMacBase64 = Convert.ToBase64String(mac) };
        }

        return this.SendWithRetryAsync<CrossDomainInvocationHttpRequest, CrossDomainInvocationHttpResponse>(
            CombineEndpointUri(targetBaseUri, CrossDomainRelayAndEpochRouting.InvocationsRoute),
            dto,
            maxAttempts,
            ct);
    }

    internal Task<(HttpStatusCode StatusCode, CrossDomainReplyHttpResponse Body)> RelayReplyAsync(
        Uri sourceBaseUri,
        CrossDomainReplyHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
    {
        if (dto.AuthMacBase64 is null && this.authSigner is not null)
        {
            byte[] fp = Convert.FromBase64String(dto.ReplyFingerprintBase64);
            var env = new CrossDomainReplyEnvelope(
                dto.InvocationId,
                dto.SourceDomain,
                dto.TargetDomain,
                dto.SourceRunId,
                dto.SourceVisitId,
                dto.ContractDigest,
                fp,
                dto.ReplyPayloadJson);
            byte[] mac = this.authSigner.SignCrossDomainReply(env);
            dto = dto with { AuthMacBase64 = Convert.ToBase64String(mac) };
        }

        return this.SendWithRetryAsync<CrossDomainReplyHttpRequest, CrossDomainReplyHttpResponse>(
            CombineEndpointUri(sourceBaseUri, CrossDomainRelayAndEpochRouting.RepliesRoute),
            dto,
            maxAttempts,
            ct);
    }

    internal Task<(HttpStatusCode StatusCode, EscrowCreditHttpResponse Body)> RelayEscrowCreditAsync(
        Uri targetBaseUri,
        EscrowCreditHttpRequest dto,
        int maxAttempts = 3,
        CancellationToken ct = default)
        => this.SendWithRetryAsync<EscrowCreditHttpRequest, EscrowCreditHttpResponse>(
            CombineEndpointUri(targetBaseUri, CrossDomainRelayAndEpochRouting.EscrowCreditRoute),
            dto,
            maxAttempts,
            ct);

    internal Task<(HttpStatusCode StatusCode, EscrowBorrowHttpResponse Body)> RequestEscrowBorrowAsync(
        Uri peerBaseUri,
        EscrowBorrowHttpRequest dto,
        int maxAttempts = 2,
        CancellationToken ct = default)
        => this.SendWithRetryAsync<EscrowBorrowHttpRequest, EscrowBorrowHttpResponse>(
            CombineEndpointUri(peerBaseUri, CrossDomainRelayAndEpochRouting.EscrowBorrowRoute),
            dto,
            maxAttempts,
            ct);

    private static TResponse? TryCreateEmptyStatusFallback<TResponse>(HttpStatusCode statusCode)
    {
        if (typeof(TResponse) == typeof(CrossDomainInvocationHttpResponse) && statusCode == HttpStatusCode.Conflict)
        {
            return (TResponse)(object)new CrossDomainInvocationHttpResponse((short)CrossDomainAcceptStatus.Conflict, Guid.Empty, false, null);
        }

        if (typeof(TResponse) == typeof(CrossDomainReplyHttpResponse))
        {
            short code = statusCode == HttpStatusCode.Gone
                ? (short)CrossDomainReplyStatus.SupersededOrUnknown
                : (short)CrossDomainReplyStatus.Conflict;
            return (TResponse)(object)new CrossDomainReplyHttpResponse(code);
        }

        if (typeof(TResponse) == typeof(EscrowCreditHttpResponse) && statusCode == HttpStatusCode.Conflict)
        {
            return (TResponse)(object)new EscrowCreditHttpResponse((short)EscrowCreditStatus.Conflict);
        }

        if (typeof(TResponse) == typeof(EscrowBorrowHttpResponse) && statusCode == HttpStatusCode.Conflict)
        {
            return (TResponse)(object)new EscrowBorrowHttpResponse((short)EscrowDebitStatus.Conflict, null);
        }

        return default;
    }

    private async Task<(HttpStatusCode StatusCode, TResponse Body)> SendWithRetryAsync<TRequest, TResponse>(
        Uri uri,
        TRequest payload,
        int maxAttempts,
        CancellationToken ct)
    {
        var retry = BackoffRetry.Start(this.clock, RetryStep, maxAttempts: Math.Max(1, maxAttempts));
        while (true)
        {
            try
            {
                return await this.SendAttemptAsync<TRequest, TResponse>(uri, payload, ct);
            }
            catch (Exception ex) when (retry.ShouldRetry(ex) && !ct.IsCancellationRequested && IsRetryable(ex))
            {
                await retry.DelayNextAsync(RetryStep * retry.Attempt, ct);
            }
        }
    }

    private static bool IsRetryable(Exception error) => error switch
    {
        HttpRequestException http => http.StatusCode is null || (int)http.StatusCode >= 500,
        TimeoutException or OperationCanceledException => true,
        _ => false,
    };

    private async Task<(HttpStatusCode StatusCode, TResponse Body)> SendAttemptAsync<TRequest, TResponse>(
        Uri uri,
        TRequest payload,
        CancellationToken ct)
    {
        var timeout = this.httpClient.Timeout;
        using var deadline = DeadlineScope.Start(
            ct, timeout == Timeout.InfiniteTimeSpan || timeout > PerAttemptTimeout ? PerAttemptTimeout : timeout);
        using var request = Http2RelayClient.CreateRequest(HttpMethod.Post, uri, JsonContent.Create(payload));
        try
        {
            using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
            if (response.StatusCode is not (HttpStatusCode.OK or HttpStatusCode.Conflict or HttpStatusCode.Gone))
            {
                throw new HttpRequestException(
                    $"Cross-domain relay received HTTP {(int)response.StatusCode} ({response.StatusCode}).",
                    inner: null,
                    statusCode: response.StatusCode);
            }

            int limit = (int)Math.Min(this.httpClient.MaxResponseContentBufferSize, BoundedStreamReader.DefaultMaxBytes);
            using var bytes = await ReadRelayBodyAsync(response.Content, limit, deadline.Token);
            return (response.StatusCode, ReadReply<TResponse>(response.StatusCode, bytes.WrittenSpan));
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(ex, "Cross-domain relay attempt timed out.");
        }
    }

    /// <summary>Keep interrupted body reads retryable, just as HttpClient does for buffered requests.</summary>
    private static async ValueTask<PooledByteBufferWriter> ReadRelayBodyAsync(
        HttpContent content,
        int maxBytes,
        CancellationToken token)
    {
        try
        {
            return await BoundedStreamReader.ReadToPooledWriterAsync(content, maxBytes, token);
        }
        catch (IOException error)
        {
            throw new HttpRequestException("Cross-domain relay response ended during transfer.", error);
        }
    }

    private static TResponse ReadReply<TResponse>(HttpStatusCode status, ReadOnlySpan<byte> bytes)
    {
        if (!bytes.IsEmpty)
        {
            return JsonSerializer.Deserialize<TResponse>(bytes, RelayJsonOptions)
                ?? throw new JsonException("Empty cross-domain relay response body.");
        }

        return TryCreateEmptyStatusFallback<TResponse>(status)
            ?? throw new JsonException("Empty cross-domain relay response body.");
    }
}

/// <summary>
/// Default hosted background relay draining <c>domain_invocation_outbox</c> and undelivered replies
/// over HTTP/2 whenever <see cref="BifrostServerOptions.PeerDomainEndpoints"/> is populated.
/// </summary>
internal sealed class CrossDomainRelayHostedService(
    NpgsqlDataSource dataSource,
    BifrostServerOptions options,
    CrossDomainHttpRelayClient relayClient,
    ServerWorkflowRuntime? runtime = null,
    ILogger? logger = null) : BackgroundService
{
    private readonly AsyncMonotonicWakeSignal wakeSignal = new();

    internal void Pulse() => this.wakeSignal.Notify();

    public override void Dispose()
    {
        base.Dispose();
        this.wakeSignal.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested && !this.wakeSignal.IsCompleted)
        {
            long observed = this.wakeSignal.Observe();
            try
            {
                await this.PumpIfConfiguredAsync(stoppingToken);
                await this.wakeSignal.WaitForNextBoundedAsync(observed, options.R14RelayPollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private async Task PumpIfConfiguredAsync(CancellationToken token)
    {
        if (options.PeerDomainEndpoints.Count == 0)
        {
            return;
        }

        try
        {
            await this.PumpOnceAsync(token);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "Cross-domain relay pump failed on domain {DomainId}.", options.DomainId);
        }
    }

    internal async Task PumpOnceAsync(CancellationToken ct)
    {
        IReadOnlyList<CrossDomainInvocationEnvelope> pendingOutbox;
        IReadOnlyList<CrossDomainReplyEnvelope> pendingReplies;
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
        {
            pendingOutbox = await WorkflowKernel.ReadPendingCrossDomainOutboxAsync(tx, 64, ct);
            pendingReplies = await WorkflowKernel.ReadUndeliveredCrossDomainRepliesAsync(tx, 64, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        for (int i = 0; i < pendingOutbox.Count; i++)
        {
            await RelayOutboxEntryAsync(ct, pendingOutbox, i, dataSource, options, relayClient, runtime, logger);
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
            try
            {
                var (status, _) = await relayClient.RelayReplyAsync(sourceUri, dto, maxAttempts: 2, ct);
                if (status is not (HttpStatusCode.OK or HttpStatusCode.Gone))
                {
                    continue;
                }

                await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.MarkCrossDomainReplyDeliveredAsync(tx, rep.InvocationId, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger?.LogWarning(
                    ex,
                    "Cross-domain reply relay failed for invocation {InvocationId} from {TargetDomain} to {SourceDomain}.",
                    rep.InvocationId,
                    rep.TargetDomain,
                    rep.SourceDomain);
            }
        }

        static async ValueTask RelayOutboxEntryAsync(
            CancellationToken ct,
            IReadOnlyList<CrossDomainInvocationEnvelope> pendingOutbox,
            int i,
            NpgsqlDataSource dataSource,
            BifrostServerOptions options,
            CrossDomainHttpRelayClient relayClient,
            ServerWorkflowRuntime? runtime,
            ILogger? logger)
        {
            CrossDomainInvocationEnvelope env = pendingOutbox[i];
            if (!options.PeerDomainEndpoints.TryGetValue(env.TargetDomain, out Uri? targetUri))
            {
                return;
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
            try
            {
                var (status, response) = await relayClient.RelayInvocationAsync(targetUri, dto, maxAttempts: 2, ct);
                if (status != HttpStatusCode.OK || !response.Completed || response.StoredReplyPayloadJson is null)
                {
                    return;
                }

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
                CrossDomainReplyStatus replyStatus;
                await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct))
                await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
                {
                    replyStatus = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, reply, ct);
                    await FencedCommit.CommitOnceAsync(tx, ct);
                }

                if (replyStatus != CrossDomainReplyStatus.Applied)
                {
                    return;
                }

                CrossDomainRelayAndEpochRouting.TryNotifyCrossDomainReplyApplied(
                    runtime,
                    env.RequestPayloadJson,
                    response.StoredReplyPayloadJson);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger?.LogWarning(
                    ex,
                    "Cross-domain invocation relay failed for invocation {InvocationId} from {SourceDomain} to {TargetDomain}.",
                    env.InvocationId,
                    env.SourceDomain,
                    env.TargetDomain);
            }
        }
    }
}

/// <summary>
/// Default hosted background relay draining <c>capacity_transfer_outbox</c>, borrowing spare peer capacity
/// for saturated local escrow pools, and refreshing <see cref="BucketEpochDirectoryCache"/> whenever
/// <see cref="BifrostServerOptions.PeerCellEndpoints"/> is populated.
/// </summary>
internal sealed class CapacityEscrowOutboxHostedService(
    NpgsqlDataSource dataSource,
    BifrostServerOptions options,
    CrossDomainHttpRelayClient relayClient,
    BucketEpochDirectoryCache directoryCache,
    CapacityEscrowCoordinator? escrowCoordinator = null,
    IPoolWakeNotifier? wakeNotifier = null,
    ILogger? logger = null) : BackgroundService
{
    private readonly AsyncMonotonicWakeSignal wakeSignal = new();
    private long pumpCount;

    /// <summary>Gets the number of completed escrow relay pump iterations.</summary>
    internal long PumpCount => Volatile.Read(ref this.pumpCount);

    /// <summary>Signals the R14 escrow relay loop immediately, bypassing <see cref="BifrostServerOptions.R14RelayPollInterval"/>.</summary>
    internal void NotifyEscrowActivity() => _ = this.wakeSignal.Notify();

    public override void Dispose()
    {
        base.Dispose();
        this.wakeSignal.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await this.RecoverPendingResizeOnStartupAsync(stoppingToken);
        while (!stoppingToken.IsCancellationRequested && !this.wakeSignal.IsCompleted)
        {
            long observed = this.wakeSignal.Observe();
            await this.PumpConfiguredPeersAsync(stoppingToken);
            Interlocked.Increment(ref this.pumpCount);
            try
            {
                await this.wakeSignal.WaitForNextBoundedAsync(observed, options.R14RelayPollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private async Task RecoverPendingResizeOnStartupAsync(CancellationToken stoppingToken)
    {
        if (escrowCoordinator is null || options.PeerCellEndpoints.Count == 0)
        {
            return;
        }

        var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
        {
            [options.CellId] = dataSource,
        };
        await this.TryRecoverPoolResizeAsync(cells, options.DefaultPool, stoppingToken);
        foreach (string pool in options.AdditionalPools.Keys)
        {
            await this.TryRecoverPoolResizeAsync(cells, pool, stoppingToken);
        }
    }

    private async Task TryRecoverPoolResizeAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cells,
        string pool,
        CancellationToken stoppingToken)
    {
        try
        {
            await escrowCoordinator!.RecoverPendingResizeAsync(cells, pool, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Startup capacity escrow resize recovery failed for pool {Pool} on cell {CellId}.", pool, options.CellId);
        }
    }

    private async Task PumpConfiguredPeersAsync(CancellationToken stoppingToken)
    {
        if (options.PeerCellEndpoints.Count == 0) return;
        try
        {
            await this.PumpOnceAsync(stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Capacity escrow relay pump failed on cell {CellId}.", options.CellId);
        }
    }

    internal async Task PumpOnceAsync(CancellationToken ct)
    {
        try
        {
            await directoryCache.RefreshAsync(dataSource, ct);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }

        IReadOnlyList<EscrowTransferCertificate> pending;
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
        {
            pending = await WorkflowKernel.ReadAllPendingEscrowOutboxAsync(tx, 64, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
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
            try
            {
                var (status, _) = await relayClient.RelayEscrowCreditAsync(targetUri, dto, maxAttempts: 2, ct);
                if (status != HttpStatusCode.OK)
                {
                    continue;
                }

                await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.EscrowAckTransferAsync(tx, cert.TransferId, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger?.LogWarning(
                    ex,
                    "Capacity escrow credit relay failed for transfer {TransferId} in pool {Pool} from {SourceCell} to {TargetCell}.",
                    cert.TransferId,
                    cert.Pool,
                    cert.SourceCell,
                    cert.TargetCell);
            }
        }

        if (escrowCoordinator is null || options.PeerCellEndpoints.Count == 0)
        {
            return;
        }

        IReadOnlyList<string> saturatedPools;
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
        {
            saturatedPools = await WorkflowKernel.ReadSaturatedEscrowPoolsAsync(tx, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        for (int p = 0; p < saturatedPools.Count; p++)
        {
            string pool = saturatedPools[p];
            await RequestCapacityAsync(ct, pool, dataSource, options, relayClient, escrowCoordinator, wakeNotifier, logger);
        }

        static async ValueTask RequestCapacityAsync(
            CancellationToken ct,
            string pool,
            NpgsqlDataSource dataSource,
            BifrostServerOptions options,
            CrossDomainHttpRelayClient relayClient,
            CapacityEscrowCoordinator escrowCoordinator,
            IPoolWakeNotifier? wakeNotifier,
            ILogger? logger)
        {
            foreach ((string peerCell, Uri peerUri) in options.PeerCellEndpoints)
            {
                if (string.Equals(peerCell, options.CellId, StringComparison.Ordinal))
                {
                    continue;
                }

                Guid transferId = Guid.CreateVersion7();
                byte[] borrowMac = escrowCoordinator.SignBorrowRequest(transferId, pool, options.CellId);
                var borrowReq = new EscrowBorrowHttpRequest(
                    transferId,
                    pool,
                    options.CellId,
                    Convert.ToBase64String(borrowMac));
                try
                {
                    (HttpStatusCode borrowHttpStatus, EscrowBorrowHttpResponse borrowResp) =
                        await relayClient.RequestEscrowBorrowAsync(peerUri, borrowReq, maxAttempts: 2, ct);
                    if (borrowHttpStatus != HttpStatusCode.OK ||
                        borrowResp.Certificate is not { } dto ||
                        (EscrowDebitStatus)borrowResp.Status is not (EscrowDebitStatus.Debited or EscrowDebitStatus.IdempotentReplay))
                    {
                        continue;
                    }

                    var cert = new EscrowTransferCertificate(
                        dto.TransferId,
                        dto.Pool,
                        dto.UnitId,
                        dto.SourceCell,
                        dto.TargetCell,
                        dto.PolicyRevision,
                        Convert.FromBase64String(dto.AuthMacBase64));
                    EscrowCreditStatus creditStatus = await escrowCoordinator.CreditAsync(dataSource, cert, ct);
                    if (creditStatus is not (EscrowCreditStatus.Credited or EscrowCreditStatus.IdempotentReplay))
                    {
                        continue;
                    }

                    wakeNotifier?.ScheduleNotify(pool);
                    break;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    logger?.LogWarning(
                        ex,
                        "Capacity escrow borrow request {TransferId} failed for pool {Pool} from cell {RequestingCell} to peer {PeerCell}.",
                        transferId,
                        pool,
                        options.CellId,
                        peerCell);
                }
            }
        }
    }
}
