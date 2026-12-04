// =============================================================================
// <copyright file="WorkerDemand.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable;

/// <summary>A consistent snapshot of demand for one durable work pool.</summary>
/// <param name="Active">Unexpired durable claims, including those owned by a previous dispatcher.</param>
/// <param name="Runnable">Maximum simultaneous starts that fit tenant slots and shared dependency budgets in the snapshot.</param>
/// <param name="Blocked">Due work waiting for a tenant slot or a dependency permit.</param>
public readonly record struct WorkerDemand(long Active, long Runnable, long Blocked);

/// <summary>Reads pool demand from the durable store.</summary>
public interface IWorkerDemandSource
{
    /// <summary>Reads active, runnable and blocked demand in one snapshot.</summary>
    /// <param name="pool">The configured pool name.</param>
    /// <param name="tenantConcurrency">Maximum live claims per tenant.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>Demand across the pool, including work beyond any local prefetch.</returns>
    Task<WorkerDemand> GetDemandAsync(string pool, int tenantConcurrency, CancellationToken cancellationToken = default);
}
