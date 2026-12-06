// =============================================================================
// <copyright file="PoolBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel;
#else
namespace Strategos.Services;
#endif

/// <summary>Configures portable policy and bounds for a declared pool.</summary>
internal sealed class PoolBuilder
{
    private PoolOrdering ordering;
    private int capacity = 64;
    private int concurrency = 1;
    private int minimumCapacity = 1;
    private int maximumCapacity = 64;

    internal PoolBuilder(ServiceBuilder service, string key)
    {
        this.Service = service;
        this.Key = key;
    }

    internal ServiceBuilder Service { get; }

    internal BindingReference? TenantSelector { get; set; }

    internal BindingReference? FairnessSelector { get; set; }

    /// <summary>The stable pool key.</summary>
    public string Key { get; }

    /// <summary>Sets the ordering contract for this pool.</summary>
    public PoolBuilder OrderBy(PoolOrdering ordering)
    {
        this.ordering = ordering;
        return this;
    }

    /// <summary>Sets the maximum in-flight work per tenant.</summary>
    public PoolBuilder PerTenantConcurrency(int concurrency)
    {
        PortablePlatform.ThrowIfNegativeOrZero(concurrency, nameof(concurrency));
        this.concurrency = concurrency;
        return this;
    }

    /// <summary>Sets the default pending capacity and the limits for a deployment override.</summary>
    public PoolBuilder PendingCapacity(int defaultCapacity, int minimum, int maximum)
    {
        PortablePlatform.ThrowIfNegativeOrZero(minimum, nameof(minimum));
        PortablePlatform.ThrowIfLessThan(defaultCapacity, minimum, nameof(defaultCapacity));
        PortablePlatform.ThrowIfLessThan(maximum, defaultCapacity, nameof(maximum));
        this.capacity = defaultCapacity;
        this.minimumCapacity = minimum;
        this.maximumCapacity = maximum;
        return this;
    }

    /// <summary>Declares a static tenant projection when ingress does not supply tenant identity.</summary>
    public PoolBuilder Tenant<T>(string binding, Schema<T> input, Func<T, string> selector)
    {
        PortablePlatform.ThrowIfNull(input, nameof(input));
        this.TenantSelector = ServiceBuilder.Bind(binding, selector, PlatformSchemas.Tenant, input.Id);
        return this;
    }

    /// <summary>Declares an optional fairness-key projection in addition to tenant identity.</summary>
    public PoolBuilder FairnessKey<T>(string binding, Schema<T> input, Func<T, string> selector)
    {
        PortablePlatform.ThrowIfNull(input, nameof(input));
        this.FairnessSelector = ServiceBuilder.Bind(binding, selector, PlatformSchemas.FairnessKey, input.Id);
        return this;
    }

    internal PoolDefinition Build() => new(
        this.Key, this.ordering, this.capacity, this.concurrency, this.minimumCapacity, this.maximumCapacity, this.TenantSelector, this.FairnessSelector);
}
