// -----------------------------------------------------------------------
// <copyright file="UnboundStepStartHostFixture.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Diagnostics;

using JasperFx.Resources;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Generators.Behavioral.Tests.Workflows;

using Wolverine;
using Wolverine.Marten;
using Wolverine.Tracking;

namespace Strategos.Generators.Behavioral.Tests.Infrastructure;

/// <summary>
/// Wolverine + Marten host for the unbound step-start workflows. Each workflow
/// is registered the same way the product registers a consumer workflow: the
/// generated <c>Add*Workflow()</c> extension plus handler discovery.
/// </summary>
public sealed class UnboundStepStartHostFixture : IAsyncInitializer, IAsyncDisposable
{
    private readonly PostgresFixture postgres = new();

    private IHost? host;

    /// <summary>Gets the shared step-invocation log.</summary>
    public WorkflowInvocationLog Invocations { get; } = new();

    /// <summary>Starts Postgres and the host.</summary>
    /// <returns>A task that completes when the host is running.</returns>
    public async Task InitializeAsync()
    {
        await this.postgres.InitializeAsync();

        try
        {
            this.host = await Host.CreateDefaultBuilder()
                .UseWolverine(opts =>
                {
                    opts.Services
                        .AddMarten(storeOptions =>
                        {
                            storeOptions.Connection(this.postgres.ConnectionString);
                            storeOptions.AutoCreateSchemaObjects = JasperFx.AutoCreate.All;
                        })
                        .IntegrateWithWolverine()
                        .ApplyAllDatabaseChangesOnStartup();

                    opts.Services.AddUnboundOrdinaryWorkflow();
                    opts.Services.AddUnboundValidatedWorkflow();
                    opts.Services.AddUnboundTimedWorkflow();
                    opts.Services.AddUnboundCompensatedWorkflow();
                    opts.Services.AddUnboundFailureWorkflow();
                    opts.Services.AddUnboundInvalidWorkflow();

                    opts.Discovery.IncludeType(typeof(UnboundOrdinaryApprovalBroker));
                    opts.Discovery.IncludeType(typeof(UnboundValidatedApprovalBroker));
                    opts.Discovery.IncludeType(typeof(UnboundTimedApprovalBroker));
                    opts.Discovery.IncludeType(typeof(UnboundCompensatedApprovalBroker));
                    opts.Discovery.IncludeType(typeof(UnboundFailureApprovalBroker));

                    opts.Services.AddSingleton(this.Invocations);
                    opts.Services.AddResourceSetupOnStartup();
                })
                .StartAsync();
        }
        catch
        {
            await this.postgres.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// Publishes a message on the host bus and waits for the tracked cascade.
    /// A parked saga ends the cascade without completing, which surfaces as a
    /// timeout and is not an error.
    /// </summary>
    /// <param name="command">The command or event to publish.</param>
    /// <param name="timeout">The tracked-activity budget.</param>
    /// <returns>A task that completes when the cascade settles or the budget elapses.</returns>
    public async Task PublishAndWaitAsync(object command, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(command);

        try
        {
            await this.RequireHost()
                .TrackActivity()
                .Timeout(timeout ?? TimeSpan.FromSeconds(30))
                .PublishMessageAndWaitAsync(command);
        }
        catch (TimeoutException)
        {
        }
    }

    /// <summary>Reads the saga phase name, or null when the document is gone.</summary>
    /// <typeparam name="TSaga">The generated saga document type.</typeparam>
    /// <param name="workflowId">The saga identity.</param>
    /// <returns>The phase name, or null.</returns>
    public async Task<string?> ReadPhaseAsync<TSaga>(Guid workflowId)
        where TSaga : class
    {
        var store = this.RequireHost().Services.GetRequiredService<IDocumentStore>();
        await using var query = store.QuerySession();
        var saga = await query.LoadAsync<TSaga>(workflowId);
        if (saga is null)
        {
            return null;
        }

        var phase = typeof(TSaga).GetProperty("Phase")
            ?? throw new InvalidOperationException($"{typeof(TSaga).Name} has no Phase property.");
        return phase.GetValue(saga)?.ToString();
    }

    /// <summary>Polls until the saga's phase equals <paramref name="phase"/>.</summary>
    /// <typeparam name="TSaga">The generated saga document type.</typeparam>
    /// <param name="workflowId">The saga identity.</param>
    /// <param name="phase">The expected phase name.</param>
    /// <param name="timeout">The poll budget.</param>
    /// <returns>A task that completes when the phase matches.</returns>
    public async Task WaitForPhaseAsync<TSaga>(
        Guid workflowId,
        string phase,
        TimeSpan? timeout = null)
        where TSaga : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(phase);

        var budget = timeout ?? TimeSpan.FromSeconds(30);
        var stopwatch = Stopwatch.StartNew();
        while (true)
        {
            var observed = await this.ReadPhaseAsync<TSaga>(workflowId);
            if (string.Equals(observed, phase, StringComparison.Ordinal))
            {
                return;
            }

            if (stopwatch.Elapsed >= budget)
            {
                throw new TimeoutException(
                    $"saga {typeof(TSaga).Name} {workflowId:N} phase was '{observed ?? "<missing>"}', expected '{phase}'.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }
    }

    /// <summary>Stops the host and the database fixture.</summary>
    /// <returns>A task that completes when teardown finishes.</returns>
    public async ValueTask DisposeAsync()
    {
        if (this.host is not null)
        {
            await this.host.StopAsync();
            this.host.Dispose();
        }

        await this.postgres.DisposeAsync();
    }

    private IHost RequireHost() =>
        this.host ?? throw new InvalidOperationException("Host not initialized.");
}
