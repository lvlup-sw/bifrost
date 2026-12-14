// =============================================================================
// <copyright file="ServerOrderCatalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace BifrostServerStarter.Catalog;

/// <summary>Immutable order request payload.</summary>
/// <param name="OrderId">Logical order identifier.</param>
/// <param name="AmountCents">Order total in cents.</param>
public sealed record ServerOrderRequest(string OrderId, int AmountCents);

/// <summary>Immutable workflow state contract for <see cref="ServerOrderCatalog"/>.</summary>
/// <param name="OrderId">Logical order identifier.</param>
/// <param name="AmountCents">Order total in cents.</param>
/// <param name="Fulfilled">Whether fulfillment succeeded.</param>
public sealed record ServerOrderState(string OrderId, int AmountCents, bool Fulfilled);

/// <summary>Portable service graph compiled once and shared between the server inspector and handler worker.</summary>
public static class ServerOrderCatalog
{
    /// <summary>The workflow name.</summary>
    public const string WorkflowName = "fulfill-order";

    /// <summary>The portable state schema identifier.</summary>
    public const string StateSchemaId = "orders.state";

    /// <summary>The catalog job name.</summary>
    public const string FulfillJobName = "fulfill-order-step";

    /// <summary>Gets the compiled portable service definition.</summary>
    public static CompiledService CompiledService { get; } = ServiceCompiler.Compile(new ServiceDefinition(
        ServiceKey: "orders-server",
        FormatVersion: ServiceCompiler.FormatVersion,
        Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 32, 32, 1, 32)],
        Jobs: [],
        Workflows:
        [
            new WorkflowDefinition(
                new VersionedKey(WorkflowName, 1),
                StateSchemaId,
                "fulfill",
                [
                    new NodeDefinition(
                        "fulfill",
                        NodeKind.Step,
                        [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                        Function: new BindingReference("orders.fulfill", [StateSchemaId], StateSchemaId)),
                    new NodeDefinition("done", NodeKind.End, []),
                ]),
        ],
        Schedules: [],
        RequiredCapabilities: [],
        RoleContracts: [],
        Imports: [])
    {
        NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
    }).Service!;
}
