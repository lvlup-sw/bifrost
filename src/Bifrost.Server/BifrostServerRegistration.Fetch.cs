// =============================================================================
// <copyright file="BifrostServerRegistration.Fetch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Collections;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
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
        services.AddSingleton(provider => new ServerLeaseTokenCodec(ResolveValidatedSigningKey(provider, options)));
        services.AddSingleton(provider =>
        {
            ValidateTransportSecurity(provider, options);
            var client = CreateHandlerClient(options, provider.GetService<TimeProvider>(),
                HandlerAddressAllowlist.Create(options, isDevelopment: false));
            var clock = provider.GetService<TimeProvider>() ?? TimeProvider.System;
            var codec = provider.GetRequiredService<ServerLeaseTokenCodec>();
            return new FetchDispatcher(provider, client, binding, options.HandlerUnaryTimeout,
                new ServerStepStore(DurableWorkflowRegistration.DataSource(provider), codec, clock),
                codec, provider.GetService<InProcessStepExecutor>(), provider.GetService<DurableWorkerDrain>(), clock);
        });
        services.AddSingleton<IStepExecutor>(provider => provider.GetRequiredService<FetchDispatcher>());
        services.AddSingleton<IHostedService>(provider => provider.GetRequiredService<FetchDispatcher>());
        return services;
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
                    activations?.Activations.Any((contract, key, route), static (state, activation) => activation.Manifest.GraphDigest == state.route.GraphDigest &&
                        activation.Coordinator.Jobs.Any(state, static (state, j) => j.Key == state.key &&
                            (j.InputSchema != state.contract.RequestSchemaId || j.ResultSchema != state.contract.ResultSchemaId))) == true)
                    throw new DeploymentPreflightException($"Embedded Fetch job '{key}' must be idempotent and match its pinned schemas.");
            }

            if (!found) throw new DeploymentPreflightException($"Missing durable route for embedded Fetch job '{key}'.");
        }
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
            using var deadline = new CancellationTokenSource(timeout, clock);
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
            await binding.DiscoverAsync(client, WireOptions, limit.Token);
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
