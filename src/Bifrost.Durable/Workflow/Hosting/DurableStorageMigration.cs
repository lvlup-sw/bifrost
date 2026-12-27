// =============================================================================
// <copyright file="DurableStorageMigration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable.Workflow;

/// <summary>
/// A storage step that a package on top of the durable runtime adds to <see cref="DurableWorkflowRegistration.MigrateBifrostWorkflowStorageAsync"/>.
/// </summary>
/// <remarks>
/// The migration runs each registered step after the workflow, allocation, store and messaging schemas are ready.
/// A step is idempotent and opens its own connection, because its storage can be in another database.
/// </remarks>
internal interface IDurableStorageMigration
{
    /// <summary>Applies this step's storage.</summary>
    /// <param name="services">The built host's service provider.</param>
    /// <param name="cancellationToken">Cancellation for the step.</param>
    /// <returns>A task that completes when the storage is ready.</returns>
    ValueTask ApplyAsync(IServiceProvider services, CancellationToken cancellationToken);
}
