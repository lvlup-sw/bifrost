// -----------------------------------------------------------------------
// <copyright file="DiagnosticForkBypassHostFixture.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Diagnostics;
using System.Text.Json;

using JasperFx.Resources;

using Marten;
using Marten.Exceptions;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Generators.Behavioral.Tests.Workflows;

using Wolverine;
using Wolverine.ErrorHandling;
using Wolverine.Marten;
using Wolverine.Tracking;

namespace Strategos.Generators.Behavioral.Tests.Infrastructure;

/// <summary>
/// Wolverine and Marten host for the diagnostic-fork bypass proofs. Publishes the
/// generated fork command through the same bus the saga listens on.
/// </summary>
public sealed class DiagnosticForkBypassHostFixture : IAsyncInitializer, IAsyncDisposable
{
    private readonly PostgresFixture postgres = new();

    private IHost? host;

    /// <summary>Gets the shared step-invocation log.</summary>
    public WorkflowInvocationLog Invocations { get; } = new();

    /// <summary>Starts Postgres and a Wolverine host with every bypass workflow registered.</summary>
    /// <returns>A task that completes when the host is running.</returns>
    public async Task InitializeAsync()
    {
        await this.postgres.InitializeAsync();

        this.host = await Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                var concurrencyCooldown = new[]
                {
                    TimeSpan.FromMilliseconds(50),
                    TimeSpan.FromMilliseconds(100),
                    TimeSpan.FromMilliseconds(200),
                    TimeSpan.FromMilliseconds(400),
                    TimeSpan.FromMilliseconds(800),
                };

                opts.OnException(ex =>
                        ex is ConcurrentUpdateException
                        || ex.GetType().Name.Contains("EventStreamUnexpected", StringComparison.Ordinal))
                    .RetryWithCooldown(concurrencyCooldown);

                opts.Services
                    .AddMarten(storeOptions =>
                    {
                        storeOptions.Connection(this.postgres.ConnectionString);
                        storeOptions.AutoCreateSchemaObjects = JasperFx.AutoCreate.All;
                    })
                    .IntegrateWithWolverine()
                    .ApplyAllDatabaseChangesOnStartup();

                opts.Services.AddDiagnosticForkProofWorkflow();
                opts.Services.AddSplitForkProofWorkflow();
                opts.Services.AddFailureForkProofWorkflow();
                opts.Services.AddDocForkProofWorkflow();
                opts.Services.AddDocFailureForkProofWorkflow();
                opts.Services.AddSingleton(this.Invocations);
                opts.Services.AddResourceSetupOnStartup();
            })
            .StartAsync();
    }

    /// <summary>Persists a saga document so a later fork command routes to that live instance.</summary>
    /// <typeparam name="TSaga">The generated saga document type.</typeparam>
    /// <param name="saga">The saga document to persist.</param>
    /// <returns>A task that completes when the saga is persisted.</returns>
    public async Task SeedSagaAsync<TSaga>(TSaga saga)
        where TSaga : class
    {
        ArgumentNullException.ThrowIfNull(saga);

        var runtime = this.RequireHost();
        await using var session = runtime.Services.GetRequiredService<IDocumentStore>().LightweightSession();
        session.Store(saga);
        await session.SaveChangesAsync();
    }

    /// <summary>
    /// Appends one anchor-completion event to the workflow stream and returns that event's
    /// Marten identity. The payload does not contain caller-supplied fork evidence.
    /// </summary>
    /// <param name="workflowId">The workflow stream identity.</param>
    /// <param name="state">The state carried on the completion event.</param>
    /// <returns>The appended event's identity.</returns>
    public async Task<Guid> AppendAnchorCompletionAsync(Guid workflowId, DiagnosticForkState state)
    {
        ArgumentNullException.ThrowIfNull(state);

        var runtime = this.RequireHost();
        await using var session = runtime.Services.GetRequiredService<IDocumentStore>().LightweightSession();
        session.Events.StartStream(
            workflowId,
            new DfAnchorStepCompleted(
                workflowId,
                Guid.NewGuid(),
                state,
                Confidence: null,
                DateTimeOffset.UtcNow));
        await session.SaveChangesAsync();

        await using var query = runtime.Services.GetRequiredService<IDocumentStore>().QuerySession();
        var events = await query.Events.FetchStreamAsync(workflowId);
        return events[0].Id;
    }

    /// <summary>
    /// Publishes a fork command on the Wolverine bus and waits until the tracked cascade
    /// settles, then polls until a caller-supplied effect appears or the budget elapses.
    /// </summary>
    /// <param name="forkCommand">The generated fork command.</param>
    /// <param name="effectLanded">Returns true once an attacker-visible effect is durable.</param>
    /// <param name="timeout">Optional wait budget.</param>
    /// <returns>A task that completes when the effect has landed or the budget has elapsed.</returns>
    public async Task PublishForkAsync(
        object forkCommand,
        Func<Task<bool>> effectLanded,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(forkCommand);
        ArgumentNullException.ThrowIfNull(effectLanded);

        var runtime = this.RequireHost();
        var budget = timeout ?? TimeSpan.FromSeconds(20);

        try
        {
            await runtime
                .TrackActivity()
                .Timeout(budget)
                .DoNotAssertOnExceptionsDetected()
                .PublishMessageAndWaitAsync(forkCommand);
        }
        catch (TimeoutException)
        {
            // Durable inbox delivery can outlive the tracked window. The poll below is authoritative.
        }

        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < budget)
        {
            if (await effectLanded())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100));
        }
    }

    /// <summary>Reloads a saga document.</summary>
    /// <typeparam name="TSaga">The generated saga document type.</typeparam>
    /// <param name="workflowId">The saga identity.</param>
    /// <returns>The saga document, or null when it is absent.</returns>
    public async Task<TSaga?> LoadSagaAsync<TSaga>(Guid workflowId)
        where TSaga : class
    {
        var runtime = this.RequireHost();
        await using var query = runtime.Services.GetRequiredService<IDocumentStore>().QuerySession();
        return await query.LoadAsync<TSaga>(workflowId);
    }

    /// <summary>
    /// Returns true when any event in the workflow stream serializes to text containing
    /// <paramref name="token"/>.
    /// </summary>
    /// <param name="workflowId">The workflow stream identity.</param>
    /// <param name="token">The caller-supplied value that must not have been persisted.</param>
    /// <returns>True when the token is present in the stream.</returns>
    public async Task<bool> StreamContainsAsync(Guid workflowId, string token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token);

        var runtime = this.RequireHost();
        await using var query = runtime.Services.GetRequiredService<IDocumentStore>().QuerySession();
        IReadOnlyList<object> payloads;
        try
        {
            var events = await query.Events.FetchStreamAsync(workflowId);
            payloads = events
                .Select(evt => evt.Data)
                .Where(data => data is not null)
                .Cast<object>()
                .ToList();
        }
        catch (Exception ex) when (ex.GetType().Name.Contains("NonExistentStream", StringComparison.Ordinal))
        {
            return false;
        }

        foreach (var data in payloads)
        {
            var json = JsonSerializer.Serialize(data);
            if (json.Contains(token, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Stops the host and the Postgres fixture.</summary>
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
        this.host ?? throw new InvalidOperationException(
            "Host not initialized. Ensure InitializeAsync ran (TUnit IAsyncInitializer).");
}
