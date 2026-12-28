// =============================================================================
// <copyright file="ServerEndpointSecurityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Server.Tests;

/// <summary>
/// Reflects 100% of <see cref="EndpointDataSource"/> routes mapped by <c>Bifrost.Server</c> and asserts
/// every route carries an explicit <see cref="RouteAuthClassification"/> (DR-29, BFI017).
/// </summary>
public sealed class ServerEndpointSecurityTests
{
    [Test]
    public async Task EveryMappedServerEndpointCarriesExplicitAuthClassificationAndRestrictsPublicHealth()
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=5432;Database=bifrost_route_probe;Username=postgres;Password=postgres");
        var builder = WebApplication.CreateSlimBuilder();
        builder.Services.AddBifrostServer(dataSource);
        builder.Services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(5));

        await using var app = builder.Build();
        app.MapBifrostServer();
        app.MapBifrostOperations(new OperationsStore(dataSource, "bifrost_ops_probe", new byte[32]));

        var endpoints = ((IEndpointRouteBuilder)app).DataSources
            .SelectMany(static source => source.Endpoints)
            .OfType<RouteEndpoint>()
            .ToArray();

        await Assert.That(endpoints.Length).IsGreaterThan(30);

        var unclassified = new List<string>();
        var publicHealthRoutes = new List<string>();
        foreach (var endpoint in endpoints)
        {
            var pattern = endpoint.RoutePattern.RawText ?? endpoint.DisplayName ?? "<unknown>";
            var classification = endpoint.Metadata.GetMetadata<RouteAuthClassification>();
            if (classification is null)
            {
                unclassified.Add(pattern);
                continue;
            }

            if (classification.Kind == RouteAuthKind.PublicHealth)
            {
                publicHealthRoutes.Add(pattern);
            }
        }

        await Assert.That(unclassified).IsEmpty();
        await Assert.That(publicHealthRoutes.OrderBy(static p => p, StringComparer.Ordinal).ToArray())
            .IsEquivalentTo(["/bifrost/v1/health/live", "/bifrost/v1/health/ready"]);
    }
}
