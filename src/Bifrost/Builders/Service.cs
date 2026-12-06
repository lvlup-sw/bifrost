// =============================================================================
// <copyright file="Service.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Services;

namespace Strategos.Builders;

/// <summary>Starts a Strategos service declaration.</summary>
internal static class Service
{
    /// <summary>Creates an authoring builder for the specified stable service key.</summary>
    /// <param name="serviceKey">The stable service key.</param>
    /// <returns>A builder for the service's capabilities and workflows.</returns>
    public static ServiceBuilder Create(string serviceKey) => new(serviceKey);
}
