// =============================================================================
// <copyright file="BifrostInspectorExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Bifrost.Inspector;

/// <summary>
/// Registers and maps the Bifrost Inspector web console, SVG workflow graph endpoints, keyed pool matrix, and approval console.
/// </summary>
public static class BifrostInspectorExtensions
{
    private const string ContentSecurityPolicyValue =
        "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

    /// <summary>
    /// Registers Bifrost Inspector services. Automatically selects <see cref="DurableInspectorStateProvider"/> when
    /// a durable <see cref="IWorkflowInspectionSource"/> is registered in DI, falling back to <see cref="InMemoryInspectorStateProvider"/>
    /// for local hosts.
    /// </summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="service">The compiled Bifrost service graph to inspect.</param>
    /// <param name="configure">Optional callback configuring <see cref="BifrostInspectorOptions"/>.</param>
    /// <returns>The same service collection for chaining.</returns>
    public static IServiceCollection AddBifrostInspector(
        this IServiceCollection services,
        CompiledService service,
        Action<BifrostInspectorOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(service);

        services.AddSingleton(new BifrostInspectorCatalog(service));
        var optionsBuilder = services.AddOptions<BifrostInspectorOptions>();
        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddSingleton(provider => new InMemoryInspectorStateProvider(
            provider.GetRequiredService<BifrostInspectorCatalog>().Service,
            provider.GetService<LocalDispatcher>(),
            provider.GetService<TimeProvider>()));
        services.TryAddSingleton<IBifrostInspectorStateProvider>(provider =>
        {
            var durableSource = provider.GetService<IWorkflowInspectionSource>();
            if (durableSource is not null)
            {
                return new DurableInspectorStateProvider(
                    provider.GetRequiredService<BifrostInspectorCatalog>().Service,
                    durableSource,
                    provider.GetService<TimeProvider>());
            }

            return provider.GetRequiredService<InMemoryInspectorStateProvider>();
        });

        return services;
    }

    /// <summary>
    /// Registers Bifrost Inspector explicitly backed by <see cref="DurableInspectorStateProvider"/> over a registered
    /// <see cref="IWorkflowInspectionSource"/>.
    /// </summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="service">The compiled Bifrost service graph to inspect.</param>
    /// <param name="configure">Optional callback configuring <see cref="BifrostInspectorOptions"/>.</param>
    /// <returns>The same service collection for chaining.</returns>
    public static IServiceCollection AddBifrostDurableInspector(
        this IServiceCollection services,
        CompiledService service,
        Action<BifrostInspectorOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(service);

        services.AddSingleton(new BifrostInspectorCatalog(service));
        var optionsBuilder = services.AddOptions<BifrostInspectorOptions>();
        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.AddSingleton(provider => new DurableInspectorStateProvider(
            provider.GetRequiredService<BifrostInspectorCatalog>().Service,
            provider.GetRequiredService<IWorkflowInspectionSource>(),
            provider.GetService<TimeProvider>()));
        services.AddSingleton<IBifrostInspectorStateProvider>(
            provider => provider.GetRequiredService<DurableInspectorStateProvider>());

        return services;
    }

    /// <summary>
    /// Maps the Fluent v5 Aspire-themed Bifrost Inspector UI and typed JSON/SVG/SSE routes beneath <paramref name="prefix"/>.
    /// </summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="prefix">The URL prefix where Inspector is served (defaults to <c>/bifrost</c>).</param>
    /// <returns>The configured route group builder.</returns>
    public static RouteGroupBuilder MapBifrostInspector(
        this IEndpointRouteBuilder endpoints,
        string prefix = "/bifrost")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);

        var normalizedPrefix = NormalizePrefix(prefix);
        var catalog = endpoints.ServiceProvider.GetRequiredService<BifrostInspectorCatalog>();
        var options = endpoints.ServiceProvider.GetService<IOptions<BifrostInspectorOptions>>()?.Value
            ?? new BifrostInspectorOptions();
        var environment = endpoints.ServiceProvider.GetRequiredService<IHostEnvironment>();
        bool isAllowed = environment.IsDevelopment() || options.AllowProductionHosting;
        bool requireAuthenticatedOperator = isAllowed && !environment.IsDevelopment() && !options.AllowAnonymousInProduction;

        var group = endpoints.MapGroup(normalizedPrefix);
        if (!string.IsNullOrWhiteSpace(options.AuthorizationPolicy))
        {
            group.RequireAuthorization(options.AuthorizationPolicy);
        }
        else if (requireAuthenticatedOperator)
        {
            if (endpoints.ServiceProvider.GetService<IAuthorizationService>() is null)
            {
                throw new InvalidOperationException(
                    "Enabling Bifrost Inspector outside Development requires ASP.NET Core authentication and authorization services, or explicit BifrostInspectorOptions.AllowAnonymousInProduction = true.");
            }

            group.RequireAuthorization();
        }

        group.AddEndpointFilter(async (invocationContext, next) =>
        {
            var http = invocationContext.HttpContext;
            ApplySecurityHeaders(http.Response);

            if (!isAllowed)
            {
                return WriteProblem(
                    StatusCodes.Status403Forbidden,
                    "Bifrost Inspector is disabled in this environment.",
                    "Set BifrostInspectorOptions.AllowProductionHosting = true to enable Bifrost Inspector outside Development.");
            }

            if (requireAuthenticatedOperator && !http.User.Identities.Any(identity => identity.IsAuthenticated))
            {
                return WriteProblem(
                    StatusCodes.Status401Unauthorized,
                    "An authenticated operator is required.",
                    "Authenticate before accessing Bifrost Inspector outside Development.");
            }

            try
            {
                return await next(invocationContext);
            }
            catch (UnauthorizedAccessException denied)
            {
                bool forbidden = denied.Data["BifrostStatusCode"] is StatusCodes.Status403Forbidden
                    || http.User.Identities.Any(identity => identity.IsAuthenticated);
                return WriteProblem(
                    forbidden ? StatusCodes.Status403Forbidden : StatusCodes.Status401Unauthorized,
                    forbidden ? "Forbidden tenant inspection access." : "Authorized tenant context required.",
                    denied.Message);
            }
        });

        group.MapGet(string.Empty, (HttpRequest request) => ReadHtmlAsset(normalizedPrefix, options.EnableOperations, request.PathBase));
        group.MapGet("/assets/inspector.css", () => ReadEmbeddedAsset("inspector.css", "text/css; charset=utf-8"));
        group.MapGet("/assets/inspector.js", () => ReadEmbeddedAsset("inspector.js", "text/javascript; charset=utf-8"));

        group.MapGet("/api/overview", async (IBifrostInspectorStateProvider state, CancellationToken cancellationToken) =>
        {
            var approvals = await state.GetApprovalsAsync(includeResolved: false, cancellationToken);
            var pools = await state.GetPoolsAsync(cancellationToken);
            var response = new InspectorOverviewResponse(
                Title: options.Title,
                ServiceKey: catalog.Service.Graph.ServiceKey,
                GraphDigest: catalog.Service.Digest,
                Environment: environment.EnvironmentName,
                WorkflowCount: catalog.Service.Transitions.Length,
                PoolCount: pools.Count,
                JobCount: catalog.Service.Graph.Jobs.Length,
                PendingApprovals: approvals.Count);
            return Results.Json(response, InspectorJsonContext.Default.InspectorOverviewResponse);
        });

        group.MapGet("/api/workflows", async (IBifrostInspectorStateProvider state, CancellationToken cancellationToken) =>
        {
            var items = new List<InspectorWorkflowResponse>(catalog.Service.Transitions.Length);
            foreach (var table in catalog.Service.Transitions
                .OrderBy(t => t.Key.Name, StringComparer.Ordinal)
                .ThenBy(t => t.Key.Version))
            {
                var runtime = await state.GetWorkflowRuntimeAsync(table.Key, cancellationToken);
                var layout = WorkflowSvgGraphLayout.Compute(table, runtime);
                var layoutMap = layout.Nodes.ToDictionary(n => n.Key, StringComparer.Ordinal);

                var nodes = table.Nodes.Values
                    .OrderBy(n => layoutMap.TryGetValue(n.Key, out var l) ? l.Rank : int.MaxValue)
                    .ThenBy(n => layoutMap.TryGetValue(n.Key, out var l) ? l.Order : int.MaxValue)
                    .ThenBy(n => n.Key, StringComparer.Ordinal)
                    .Select(node =>
                    {
                        var positioned = layoutMap.GetValueOrDefault(node.Key);
                        var edges = node.Edges.IsDefault
                            ? Array.Empty<InspectorEdgeResponse>()
                            : node.Edges.Select(e => new InspectorEdgeResponse(
                                Kind: e.Kind.ToString(),
                                Label: e.Label,
                                Target: e.Target ?? (e.Kind == EdgeKind.ReviewRequired ? "(suspended)" : "(completed)"),
                                Guard: e.Function?.Id)).ToArray();

                        return new InspectorNodeResponse(
                            Key: node.Key,
                            Kind: node.Kind.ToString(),
                            IsEntry: StringComparer.Ordinal.Equals(node.Key, table.Entry),
                            Rank: positioned?.Rank ?? 0,
                            Order: positioned?.Order ?? 0,
                            Detail: positioned?.Detail ?? node.Kind.ToString(),
                            StateSchema: table.StateSchema,
                            ApprovalGrant: node.ApprovalGrant,
                            MaxIterations: node.MaxIterations,
                            TimeoutSeconds: node.Timeout?.TotalSeconds,
                            Retry: node.Retry is { } r ? new InspectorRetryResponse(r.MaxAttempts, r.Delay.TotalSeconds) : null,
                            DispatchJob: node.Dispatch is { } d ? $"{d.Job.Name}@{d.Job.Version}" : null,
                            Subworkflow: node.Subworkflow is { } s ? $"{s.Workflow.Name}@{s.Workflow.Version}" : null,
                            JoinSources: node.JoinSources.IsDefaultOrEmpty ? Array.Empty<string>() : node.JoinSources.ToArray(),
                            Compensation: node.Compensation?.Key,
                            EmitSchema: node.Emit?.Projection.OutputSchema,
                            ActiveCount: positioned?.ActiveCount ?? 0,
                            ParkedCount: positioned?.ParkedCount ?? 0,
                            VisitCount: positioned?.VisitCount ?? 0L,
                            Edges: edges);
                    })
                    .ToArray();

                items.Add(new InspectorWorkflowResponse(
                    Name: table.Key.Name,
                    Version: table.Key.Version,
                    StateSchema: table.StateSchema,
                    Entry: table.Entry,
                    NodeCount: nodes.Length,
                    EdgeCount: layout.Edges.Count,
                    Nodes: nodes,
                    ActiveRuns: runtime.ActiveRuns));
            }

            return Results.Json(
                (IReadOnlyList<InspectorWorkflowResponse>)items,
                InspectorJsonContext.Default.IReadOnlyListInspectorWorkflowResponse);
        });

        group.MapGet("/api/workflows/{workflow}/svg", async (
            string workflow,
            int? version,
            IBifrostInspectorStateProvider state,
            CancellationToken cancellationToken) =>
        {
            var table = FindWorkflowTable(catalog.Service, workflow, version);
            if (table is null)
            {
                return Results.NotFound();
            }

            var runtime = await state.GetWorkflowRuntimeAsync(table.Key, cancellationToken);
            var svg = WorkflowSvgGraphLayout.RenderSvg(table, runtime);
            return Results.Content(svg, "image/svg+xml; charset=utf-8");
        });

        group.MapGet("/api/workflows/{workflow}/layout", async (
            string workflow,
            int? version,
            IBifrostInspectorStateProvider state,
            CancellationToken cancellationToken) =>
        {
            var table = FindWorkflowTable(catalog.Service, workflow, version);
            if (table is null)
            {
                return Results.NotFound();
            }

            var runtime = await state.GetWorkflowRuntimeAsync(table.Key, cancellationToken);
            var layout = WorkflowSvgGraphLayout.Compute(table, runtime);
            return Results.Json(layout, InspectorJsonContext.Default.WorkflowGraphLayout);
        });

        group.MapGet("/api/pools", async (IBifrostInspectorStateProvider state, CancellationToken cancellationToken) =>
        {
            var pools = await state.GetPoolsAsync(cancellationToken);
            return Results.Json(pools, InspectorJsonContext.Default.IReadOnlyListInspectorPoolSnapshot);
        });

        group.MapGet("/api/approvals", async (
            bool? includeResolved,
            IBifrostInspectorStateProvider state,
            CancellationToken cancellationToken) =>
        {
            var approvals = await state.GetApprovalsAsync(includeResolved == true, cancellationToken);
            return Results.Json(approvals, InspectorJsonContext.Default.IReadOnlyListInspectorApprovalItem);
        });

        group.MapPost("/api/approvals/{approvalId}/decide", async (
            string approvalId,
            HttpContext http,
            IBifrostInspectorStateProvider state,
            CancellationToken cancellationToken) =>
        {
            InspectorApprovalDecisionRequest? request;
            try
            {
                request = await JsonSerializer.DeserializeAsync(
                    http.Request.Body,
                    InspectorJsonContext.Default.InspectorApprovalDecisionRequest,
                    cancellationToken);
            }
            catch (JsonException)
            {
                return WriteProblem(StatusCodes.Status400BadRequest, "Invalid JSON payload.", null);
            }

            if (request is null)
            {
                return WriteProblem(StatusCodes.Status400BadRequest, "Decision body is required.", null);
            }

            if (!http.User.Identities.Any(identity => identity.IsAuthenticated))
            {
                return WriteProblem(StatusCodes.Status401Unauthorized, "An authenticated operator is required.", null);
            }

            var outcome = await state.DecideApprovalAsync(approvalId, request with { Actor = null }, http.User, cancellationToken);
            return outcome.Disposition switch
            {
                InspectorApprovalDisposition.Committed => Results.Json(
                    outcome.Receipt!,
                    InspectorJsonContext.Default.InspectorApprovalDecisionReceipt),
                InspectorApprovalDisposition.NotFound => WriteProblem(
                    StatusCodes.Status404NotFound,
                    "Approval not found.",
                    outcome.ErrorMessage),
                InspectorApprovalDisposition.Forbidden => WriteProblem(
                    StatusCodes.Status403Forbidden,
                    "The operator is not authorized for this approval.",
                    outcome.ErrorMessage),
                InspectorApprovalDisposition.Conflict => WriteProblem(
                    StatusCodes.Status409Conflict,
                    "Approval already decided.",
                    outcome.ErrorMessage),
                _ => WriteProblem(
                    StatusCodes.Status400BadRequest,
                    "Invalid approval decision.",
                    outcome.ErrorMessage),
            };
        });

        group.MapPost("/api/commands/burst-probe", async (
            HttpContext http,
            CancellationToken cancellationToken) =>
        {
            if (options.BurstProbeHandler is { } handler)
            {
                string summary = await handler(http.RequestServices, cancellationToken);
                return Results.Json(
                    new InspectorCommandResponse("Executed", summary),
                    InspectorJsonContext.Default.InspectorCommandResponse);
            }

            return WriteProblem(StatusCodes.Status501NotImplemented, "No burst probe handler is configured.", null);
        });

        group.MapMethods("/api/commands/refresh-health", ["GET", "POST"], async (
            IBifrostInspectorStateProvider state,
            CancellationToken cancellationToken) =>
        {
            var pools = await state.GetPoolsAsync(cancellationToken);
            var approvals = await state.GetApprovalsAsync(includeResolved: false, cancellationToken);
            return Results.Json(
                new InspectorHealthResponse(
                    Status: "Healthy",
                    ServiceKey: catalog.Service.Graph.ServiceKey,
                    RefreshedAt: DateTimeOffset.UtcNow,
                    Pools: pools.Count,
                    PendingApprovals: approvals.Count),
                InspectorJsonContext.Default.InspectorHealthResponse);
        });

        group.MapGet("/api/events", async (
            HttpContext http,
            IBifrostInspectorStateProvider state,
            IHostApplicationLifetime lifetime,
            CancellationToken cancellationToken) =>
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.ApplicationStopping);
            var token = linked.Token;

            http.Response.ContentType = "text/event-stream; charset=utf-8";
            await http.Response.StartAsync(token);

            if (state is InMemoryInspectorStateProvider inMemory)
            {
                await foreach (var rev in inMemory.WatchRevisionsAsync(token))
                {
                    string payload = string.Create(
                        CultureInfo.InvariantCulture,
                        $"id: {rev}\nevent: revision\ndata: {{\"revision\":{rev}}}\n\n");
                    await http.Response.WriteAsync(payload, token);
                    await http.Response.Body.FlushAsync(token);
                }
            }
            else if (state is DurableInspectorStateProvider durable)
            {
                await foreach (var rev in durable.WatchRevisionsAsync(token))
                {
                    string payload = string.Create(
                        CultureInfo.InvariantCulture,
                        $"id: {rev}\nevent: revision\ndata: {{\"revision\":{rev}}}\n\n");
                    await http.Response.WriteAsync(payload, token);
                    await http.Response.Body.FlushAsync(token);
                }
            }
            else
            {
                await http.Response.WriteAsync("id: 1\nevent: revision\ndata: {\"revision\":1}\n\n", token);
                await http.Response.Body.FlushAsync(token);
            }
        });

        return group;
    }

    private static IResult WriteProblem(int statusCode, string title, string? detail) =>
        Results.Json(
            new InspectorProblemResponse(title, statusCode, detail),
            InspectorJsonContext.Default.InspectorProblemResponse,
            contentType: "application/problem+json",
            statusCode: statusCode);

    private static WorkflowTransitionTable? FindWorkflowTable(
        CompiledService service,
        string workflow,
        int? version)
    {
        var matches = service.Transitions
            .Where(t => StringComparer.Ordinal.Equals(t.Key.Name, workflow)
                && (version is null || t.Key.Version == version.Value))
            .OrderByDescending(t => t.Key.Version)
            .ToArray();

        return matches.Length == 0 ? null : matches[0];
    }

    private static void ApplySecurityHeaders(HttpResponse response)
    {
        response.Headers.CacheControl = "no-store";
        response.Headers.ContentSecurityPolicy = ContentSecurityPolicyValue;
        response.Headers.XContentTypeOptions = "nosniff";
    }

    private static IResult ReadHtmlAsset(string normalizedPrefix, bool operations, PathString pathBase)
    {
        var assembly = typeof(BifrostInspectorExtensions).Assembly;
        using var stream = assembly.GetManifestResourceStream("Bifrost.Inspector.Assets.inspector.html")
            ?? throw new InvalidOperationException("Missing embedded Inspector asset 'inspector.html'.");
        using var reader = new StreamReader(stream);
        var template = reader.ReadToEnd();
        var root = pathBase.ToUriComponent();
        var basePath = root + (normalizedPrefix == "/" ? string.Empty : normalizedPrefix);
        var html = template.Replace("{{BASE_PATH}}", System.Text.Encodings.Web.HtmlEncoder.Default.Encode(basePath), StringComparison.Ordinal)
            .Replace("{{APP_ROOT}}", System.Text.Encodings.Web.HtmlEncoder.Default.Encode(root), StringComparison.Ordinal)
            .Replace("{{OPERATIONS}}", operations ? "enabled" : "disabled", StringComparison.Ordinal);
        return Results.Content(html, "text/html; charset=utf-8");
    }

    private static IResult ReadEmbeddedAsset(string fileName, string contentType)
    {
        var assembly = typeof(BifrostInspectorExtensions).Assembly;
        var stream = assembly.GetManifestResourceStream("Bifrost.Inspector.Assets." + fileName)
            ?? throw new InvalidOperationException($"Missing embedded Inspector asset '{fileName}'.");
        return Results.Stream(stream, contentType);
    }

    private static string NormalizePrefix(string prefix)
    {
        var trimmed = prefix.Trim();
        if (!trimmed.StartsWith('/'))
        {
            trimmed = "/" + trimmed;
        }

        return trimmed.Length > 1 ? trimmed.TrimEnd('/') : trimmed;
    }
}
