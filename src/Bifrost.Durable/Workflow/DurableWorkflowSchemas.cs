// =============================================================================
// <copyright file="DurableWorkflowSchemas.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable.Workflow;

/// <summary>Names the PostgreSQL schemas that hold durable workflow documents, messages and queues.</summary>
/// <remarks>
/// Each name is a plain PostgreSQL identifier. Hosts that share one database give each service its own names, and
/// the schema tool and the host must agree on them.
/// </remarks>
public sealed record DurableWorkflowSchemas
{
    /// <summary>Gets the Marten document schema.</summary>
    public required string Documents { get; init; }

    /// <summary>Gets the Wolverine inbox and outbox schema.</summary>
    public required string Messages { get; init; }

    /// <summary>Gets the Wolverine transport schema for the PostgreSQL queues.</summary>
    public required string Queues { get; init; }
}
