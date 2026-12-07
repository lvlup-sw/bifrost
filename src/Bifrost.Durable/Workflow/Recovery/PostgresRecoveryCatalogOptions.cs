// =============================================================================
// <copyright file="PostgresRecoveryCatalogOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Configuration;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>
/// Configuration options for <see cref="PostgresRecoveryCatalog"/>.
/// </summary>
public sealed class PostgresRecoveryCatalogOptions
{
    /// <summary>
    /// Gets or sets the opt-in version-tagged blob compression options for persisted
    /// recovery point snapshots (<c>bifrost_recovery.point.payload</c>) and artifact registrations
    /// (<c>bifrost_recovery.artifact_registration.reference</c>).
    /// </summary>
    public BlobCompressionOptions Compression { get; set; } = new();
}
