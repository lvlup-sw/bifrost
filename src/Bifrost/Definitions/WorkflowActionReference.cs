// =============================================================================
// <copyright file="WorkflowActionReference.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Definitions;
#endif

/// <summary>
/// Language-neutral identity of an ontology action performed by one workflow step occurrence.
/// </summary>
/// <remarks>
/// The reference intentionally carries names only. It never retains CLR
/// <see cref="System.Type"/> handles, so it can cross the workflow wire-contract boundary
/// without coupling consumers to the producer's type system.
/// </remarks>
public sealed record WorkflowActionReference
{
    /// <summary>Initializes a new action reference from its three names.</summary>
    /// <param name="domainName">The ontology domain name.</param>
    /// <param name="objectTypeName">The ontology object type name.</param>
    /// <param name="actionName">The ontology action name.</param>
    /// <exception cref="System.ArgumentException">
    /// Thrown when any identity component is empty or whitespace.
    /// </exception>
    [System.Text.Json.Serialization.JsonConstructor]
    public WorkflowActionReference(string domainName, string objectTypeName, string actionName)
    {
#if BIFROST_ANALYZER
        if (string.IsNullOrWhiteSpace(domainName))
        {
            throw new System.ArgumentException("Value cannot be null or whitespace.", nameof(domainName));
        }

        if (string.IsNullOrWhiteSpace(objectTypeName))
        {
            throw new System.ArgumentException("Value cannot be null or whitespace.", nameof(objectTypeName));
        }

        if (string.IsNullOrWhiteSpace(actionName))
        {
            throw new System.ArgumentException("Value cannot be null or whitespace.", nameof(actionName));
        }
#else
        ArgumentException.ThrowIfNullOrWhiteSpace(domainName, nameof(domainName));
        ArgumentException.ThrowIfNullOrWhiteSpace(objectTypeName, nameof(objectTypeName));
        ArgumentException.ThrowIfNullOrWhiteSpace(actionName, nameof(actionName));
#endif

        DomainName = domainName;
        ObjectTypeName = objectTypeName;
        ActionName = actionName;
    }

    /// <summary>Gets the ontology domain name.</summary>
    public string DomainName { get; }

    /// <summary>Gets the ontology object type name.</summary>
    public string ObjectTypeName { get; }

    /// <summary>Gets the ontology action name.</summary>
    public string ActionName { get; }

    /// <summary>Deconstructs the reference into its three identity names.</summary>
    /// <param name="domainName">The ontology domain name.</param>
    /// <param name="objectTypeName">The ontology object type name.</param>
    /// <param name="actionName">The ontology action name.</param>
    public void Deconstruct(out string domainName, out string objectTypeName, out string actionName)
    {
        domainName = DomainName;
        objectTypeName = ObjectTypeName;
        actionName = ActionName;
    }
}
