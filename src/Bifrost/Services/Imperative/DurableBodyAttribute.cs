// =============================================================================
// <copyright file="DurableBodyAttribute.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Services;

/// <summary>
/// Identifies a private static async workflow declaration method lowered by the Bifrost service compiler
/// into a portable <see cref="ServiceDefinition"/> workflow graph.
/// </summary>
/// <param name="key">The stable portable workflow key.</param>
/// <param name="version">The positive workflow version.</param>
/// <param name="stateSchema">The portable state schema identifier.</param>
[AttributeUsage(AttributeTargets.Method)]
public sealed class DurableBodyAttribute(string key, int version, string stateSchema) : Attribute
{
    /// <summary>Gets the stable portable workflow key.</summary>
    public string Key { get; } = PortableIdentity.RequireIdentifier(key);

    /// <summary>Gets the positive workflow version.</summary>
    public int Version { get; } = version > 0
        ? version
        : throw new ArgumentOutOfRangeException(nameof(version), version, "Workflow version must be positive.");

    /// <summary>Gets the portable state schema identifier.</summary>
    public string StateSchema { get; } = string.IsNullOrWhiteSpace(stateSchema)
        ? throw new ArgumentException("State schema must be non-empty.", nameof(stateSchema))
        : stateSchema;
}
