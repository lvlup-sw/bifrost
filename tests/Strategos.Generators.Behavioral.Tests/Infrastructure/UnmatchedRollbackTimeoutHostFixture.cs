// -----------------------------------------------------------------------
// <copyright file="UnmatchedRollbackTimeoutHostFixture.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using JasperFx.Resources;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Generators.Behavioral.Tests.Workflows;

using Wolverine;
using Wolverine.Marten;

namespace Strategos.Generators.Behavioral.Tests.Infrastructure;

/// <summary>
/// Wolverine and Marten host for the unmatched rollback-timeout proof. Saga
/// storage is the same Marten integration the generated compensation runtime uses.
/// </summary>
public sealed class UnmatchedRollbackTimeoutHostFixture : IAsyncInitializer, IAsyncDisposable
{
    private readonly PostgresFixture postgres = new();

    private IHost? host;

    /// <summary>Gets the shared step-invocation log.</summary>
    public WorkflowInvocationLog Invocations { get; } = new();

    /// <summary>Gets the running host.</summary>
    public IHost Host =>
        this.host ?? throw new InvalidOperationException("Host not initialized.");

    /// <summary>Gets the Marten document store backing saga persistence.</summary>
    public IDocumentStore Store => this.Host.Services.GetRequiredService<IDocumentStore>();

    /// <summary>Starts PostgreSQL and the Wolverine host.</summary>
    /// <returns>A task that completes when the host is running.</returns>
    public async Task InitializeAsync()
    {
        await this.postgres.InitializeAsync().ConfigureAwait(false);

        this.host = await Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.Durability.ScheduledJobPollingTime = TimeSpan.FromMilliseconds(100);

                opts.Services
                    .AddMarten(storeOptions =>
                    {
                        storeOptions.Connection(this.postgres.ConnectionString);
                        storeOptions.AutoCreateSchemaObjects = JasperFx.AutoCreate.All;
                    })
                    .IntegrateWithWolverine()
                    .ApplyAllDatabaseChangesOnStartup();

                opts.Services.AddUnmatchedRollbackTimeoutProofWorkflow();
                opts.Services.AddSingleton(this.Invocations);
                opts.Services.AddResourceSetupOnStartup();
            })
            .StartAsync()
            .ConfigureAwait(false);
    }

    /// <summary>Stops the host and the database.</summary>
    /// <returns>A value task that completes when teardown finishes.</returns>
    public async ValueTask DisposeAsync()
    {
        UnmatchedRollbackGate.ReleaseAll();
        UnmatchedRollbackFailures.Clear();

        if (this.host is not null)
        {
            await this.host.StopAsync().ConfigureAwait(false);
            this.host.Dispose();
        }

        await this.postgres.DisposeAsync().ConfigureAwait(false);
    }
}
