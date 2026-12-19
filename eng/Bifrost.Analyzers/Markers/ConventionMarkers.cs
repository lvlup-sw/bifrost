// =============================================================================
// <copyright file="ConventionMarkers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Conventions;

/// <summary>
/// Marks a type as a closed outcome (U-19). BFI009 rejects a discard, <c>default</c> or
/// catch-all arm that consumes it, so an added case fails the build at each consumer.
/// The scope file can also name a closed outcome; removing this attribute from a type
/// that the scope file names does not remove the obligation.
/// </summary>
/// <remarks>
/// The project that owns the declarations links this file in. The analyzer matches the
/// attributes by fully qualified name, so each assembly keeps its own internal copy.
/// </remarks>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Enum | System.AttributeTargets.Interface, Inherited = false)]
internal sealed class ClosedOutcomeAttribute : System.Attribute
{
}

/// <summary>
/// Marks an enum as the one declaration of durable positions (U-12). Every member must
/// carry <see cref="DurablePositionAttribute"/>; BFI007 checks the bindings against
/// <see cref="Bindings"/>.
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Enum, Inherited = false)]
internal sealed class DurablePositionCatalogAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="DurablePositionCatalogAttribute"/> class.</summary>
    /// <param name="bindings">The type whose methods discover and recover each position.</param>
    public DurablePositionCatalogAttribute(System.Type bindings)
    {
        this.Bindings = bindings;
    }

    /// <summary>Gets the type whose methods discover and recover each position.</summary>
    public System.Type Bindings { get; }
}

/// <summary>
/// Declares one durable position: the evidence committed with it, the method that
/// discovers it on a fresh host and the method that recovers it (U-12, BFI007).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Field, Inherited = false)]
internal sealed class DurablePositionAttribute : System.Attribute
{
    /// <summary>Gets or sets the type of the evidence committed with the position.</summary>
    public System.Type? Evidence { get; set; }

    /// <summary>Gets or sets the name of the discovery method on the catalog's binding type.</summary>
    public string? Discovery { get; set; }

    /// <summary>Gets or sets the name of the recovery method on the catalog's binding type.</summary>
    public string? Recovery { get; set; }
}
