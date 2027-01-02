// =============================================================================
// <copyright file="BifrostServerRegistration.Fetch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Server;

public static partial class BifrostServerRegistration
{
    /// <summary>
    /// Runs replay-safe, direct embedded jobs without callbacks on a private Fetch binding. Register durable workflow storage
    /// and the ordinary in-process worker for the remaining jobs. No server runtime is started.
    /// </summary>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostFetchHandlers(
        this IServiceCollection services, FetchHandlerBinding binding, Action<BifrostServerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentNullException.ThrowIfNull(configure);
        if (binding.Callbacks)
            throw new DeploymentPreflightException("Signed memo and effect callbacks require Bifrost Server's carrier and recovery protocol.");
        if (services.Any(x => x.ServiceType == typeof(BifrostServerOptions)))
            throw new InvalidOperationException("For a Bifrost server set FetchHandler in AddBifrostServer.");
        if (services.Any(x => x.ServiceType == typeof(IStepExecutor)) &&
            !services.Any(x => x.ServiceType == typeof(InProcessWorkerHosting)))
            throw new InvalidOperationException("Fetch handlers require the default embedded step executor.");

        var options = new BifrostServerOptions { SingleTenant = binding.Tenant };
        options.AllowedHandlerAddresses.Add(binding.Address.GetLeftPart(UriPartial.Authority));
        configure(options);
        options.FetchHandler = binding;
        services.AddSingleton(options);
        var registration = new FetchRegistration(binding, options);
        services.TryAddSingleton(static provider => new ServerMemoWriteLane(
            DurableWorkflowRegistration.DataSource(provider),
            provider.GetService<TimeProvider>()));
        services.AddSingleton(registration.CreateLeaseCodec);
        services.AddSingleton(registration.CreateDispatcher);
        services.AddSingleton<IStepExecutor>(static provider => provider.GetRequiredService<FetchDispatcher>());
        services.AddSingleton<IHostedService>(static provider => provider.GetRequiredService<FetchDispatcher>());
        return services;
    }

    private sealed class FetchRegistration(FetchHandlerBinding binding, BifrostServerOptions options)
    {
        internal ServerLeaseTokenCodec CreateLeaseCodec(IServiceProvider provider) =>
            new(ResolveValidatedSigningKey(provider, options));

        internal FetchDispatcher CreateDispatcher(IServiceProvider provider)
        {
            ValidateTransportSecurity(provider, options);
            var clock = provider.GetService<TimeProvider>() ?? TimeProvider.System;
            var codec = provider.GetRequiredService<ServerLeaseTokenCodec>();
            using var client = ResourceAcquisition.Own(CreateHandlerClient(
                options, clock, HandlerAddressAllowlist.Create(options, isDevelopment: false)));
            return client.TransferTo(new FetchDispatcher(provider, client.Value, binding, options.HandlerUnaryTimeout,
                new ServerStepStore(DurableWorkflowRegistration.DataSource(provider), codec, clock, provider.GetRequiredService<ServerMemoWriteLane>()),
                codec, provider.GetService<InProcessStepExecutor>(), provider.GetService<DurableWorkerDrain>(), clock));
        }
    }

    // A policy on a sibling job can move the entire physical pool off IStepExecutor.
    // Check resolved services after all deployment registrations, before any hosted service starts.
    internal static async Task CheckEmbeddedFetchAsync(IServiceProvider services, FetchHandlerBinding binding)
    {
        var routes = services.GetService<DurableDispatchRoutes>()
            ?? throw new DeploymentPreflightException("Embedded Fetch needs a durable dispatcher route for each job.");
        var activations = services.GetService<WorkflowActivationCatalog>();
        var launchers = services.GetService<IsolatedWorkerLaunchers>();
        var customReconciler = await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(services);
        var manual = services.GetService<StepExecutionOptions>() is null &&
            services.GetService<SupervisorPollingPolicy>() is null && services.GetService<ManualSupervisionMarker>() is not null;
        bool recovery = services.GetService<RecoveryRuntimeSession>() is not null;
        bool timed = DurableDispatchRoutes.IsKernelTimedRetriesEnabled(services);
        foreach (var contract in binding.Jobs)
        {
            var key = new VersionedKey(contract.JobName, contract.JobVersion);
            bool found = false;
            foreach (var (route, job) in routes.JobRoutes)
            {
                if (route.Job != key) continue;
                found = true;
                if (manual || routes.PoolRequiresSupervision(route.Pool, launchers, recovery, activations, customReconciler, timed))
                    throw new DeploymentPreflightException($"Embedded Fetch job '{key}' needs a direct pool. '{route.Pool}' requires supervision.");
                if (job.Recovery != JobRecovery.Idempotent || job.InputSchema != contract.RequestSchemaId ||
                    HasMismatchedSchemas(activations, contract, route))
                    throw new DeploymentPreflightException($"Embedded Fetch job '{key}' must be idempotent and match its pinned schemas.");
            }

            if (!found) throw new DeploymentPreflightException($"Missing durable route for embedded Fetch job '{key}'.");
        }
    }

    private static bool HasMismatchedSchemas(WorkflowActivationCatalog? activations, HandlerJobContractV1 contract, DurableJobRoute route)
    {
        if (activations is null)
        {
            return false;
        }

        foreach (var activation in activations.Activations)
        {
            if (activation.Manifest.GraphDigest != route.GraphDigest)
            {
                continue;
            }

            foreach (var job in activation.Coordinator.Jobs)
            {
                if (job.Key == route.Job && (job.InputSchema != contract.RequestSchemaId || job.ResultSchema != contract.ResultSchemaId))
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <remarks>The host adds its web server last and so stops it first. The stop waits for the open attempts, so a stream that is open can still end.</remarks>
    private sealed class FetchDispatcher(
        IServiceProvider services, HttpClient client, FetchHandlerBinding binding, TimeSpan timeout, ServerStepStore store,
        ServerLeaseTokenCodec codec, InProcessStepExecutor? local, DurableWorkerDrain? drain, TimeProvider clock)
        : IStepExecutor, IHostedLifecycleService, IDisposable
    {
        private readonly HttpStepExecutor remote = new(client, true, new ServerHandlerEndpointRegistry(binding.Address),
            store, codec, allowDuplexSessions: false) { FetchHandler = binding, SessionClock = clock, FetchTimeout = timeout };

        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            if (!ReferenceEquals(services.GetRequiredService<IStepExecutor>(), this))
                throw new DeploymentPreflightException("A different step executor would bypass the embedded Fetch handler.");
            await CheckEmbeddedFetchAsync(services, binding);
            using var deadline = DeadlineScope.Start(cancellationToken, timeout, clock);
            try
            {
                await binding.DiscoverAsync(client, WireOptions, deadline.Token);
            }
            catch (OperationCanceledException error) when (deadline.IsTimeout(error))
            {
                throw deadline.Translate(error, "Embedded Fetch discovery exceeded the handler timeout.");
            }
        }

        public async ValueTask<StepExecutionOutcome> ExecuteAsync(StepExecutionRequest request, CancellationToken cancellationToken = default)
        {
            if (!binding.Contains(request))
            {
                if (local is null) throw new InvalidOperationException("No local worker is registered for this job.");
                return await local.ExecuteAsync(request, cancellationToken);
            }

            using var activity = drain?.TryBeginActivity();
            if (drain is not null && activity is null)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Draining"),
                    YieldRecheckAt = clock.GetUtcNow(),
                    YieldReason = "Draining",
                };
            }

            return await this.remote.ExecuteCoreAsync(request, request.AttemptNumber, request.ActivationId, null,
                cancellationToken: cancellationToken);
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) =>
            drain?.DrainActivitiesAsync(cancellationToken) ?? Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public void Dispose() => this.remote.Dispose();
    }
}
