// =============================================================================
// <copyright file="ServerPoolOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Server;

/// <summary>
/// Configures pool-wide and per-tenant concurrency limits for a server pool added via
/// <see cref="BifrostServerOptions.AddPool(string, Action{ServerPoolOptions})"/>.
/// </summary>
public sealed class ServerPoolOptions
{
    private int capacity = 128;
    private int? perTenantCapacity;

    /// <summary>Initializes a new instance of the <see cref="ServerPoolOptions"/> class.</summary>
    public ServerPoolOptions()
    {
    }

    /// <summary>Gets or sets the total concurrent steps permitted on this pool (at least 1). Defaults to 128.</summary>
    public int Capacity
    {
        get => this.capacity;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, nameof(value));
            this.capacity = value;
        }
    }

    /// <summary>
    /// Gets or sets the per-tenant concurrency cap on this pool. When <see langword="null"/>, a single tenant may use
    /// up to <see cref="Capacity"/> concurrent slots. When set, it must be between 1 and <see cref="Capacity"/>.
    /// </summary>
    public int? PerTenantCapacity
    {
        get => this.perTenantCapacity;
        set
        {
            if (value is { } perTenant)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(perTenant, 1, nameof(value));
            }

            this.perTenantCapacity = value;
        }
    }

    internal int ResolvePerTenantCapacity()
    {
        int resolved = this.perTenantCapacity ?? this.capacity;
        if (resolved > this.capacity)
        {
            throw new ArgumentOutOfRangeException(
                nameof(this.PerTenantCapacity),
                resolved,
                $"PerTenantCapacity ({resolved}) cannot exceed Capacity ({this.capacity}).");
        }

        return resolved;
    }
}
