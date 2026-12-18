// =============================================================================
// <copyright file="BifrostInspectorOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services.Compilation;

namespace Bifrost.Inspector;

/// <summary>
/// Configures hosting, authorization, and operator hooks for the Bifrost Inspector endpoints.
/// </summary>
public sealed class BifrostInspectorOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether Bifrost Inspector endpoints may serve requests outside the <c>Development</c> environment.
    /// </summary>
    /// <remarks>
    /// Defaults to <see langword="false"/> so non-Development hosts fail closed with HTTP 403 unless explicitly opted in.
    /// </remarks>
    public bool AllowProductionHosting { get; set; }

    /// <summary>
    /// Gets or sets an optional ASP.NET Core authorization policy name applied to all Inspector routes.
    /// </summary>
    public string? AuthorizationPolicy { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether anonymous requests are permitted when <see cref="AllowProductionHosting"/>
    /// is enabled outside the <c>Development</c> environment and <see cref="AuthorizationPolicy"/> is not specified.
    /// </summary>
    /// <remarks>
    /// Defaults to <see langword="false"/> so non-Development hosts require an authenticated principal on every Inspector route.
    /// </remarks>
    public bool AllowAnonymousInProduction { get; set; }

    /// <summary>Shows authenticated run search and job tracking when the host maps Bifrost operations endpoints.</summary>
    public bool EnableOperations { get; set; }

    /// <summary>
    /// Gets or sets the title displayed in the Inspector header.
    /// </summary>
    public string Title { get; set; } = "Bifrost Inspector";

    /// <summary>
    /// Gets or sets an optional callback executed when the Aspire Dashboard <c>bifrost-burst-probe</c> HTTP command is triggered.
    /// </summary>
    public Func<IServiceProvider, CancellationToken, ValueTask<string>>? BurstProbeHandler { get; set; }
}

/// <summary>
/// Holds the compiled service graph inspected by the host.
/// </summary>
/// <param name="Service">The compiled Bifrost service artifact.</param>
public sealed record BifrostInspectorCatalog(CompiledService Service);
