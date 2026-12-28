using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution.Scheduling;

using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution;

/// <summary>Configures a host with explicit in-process dispatch and worker roles.</summary>
public static partial class LocalExecutionRegistration
{
    /// <summary>Adds the local roles and validates them during host startup.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="compiled">The compiled service graph and role manifests.</param>
    /// <param name="worker">The frozen worker bindings for this service.</param>
    /// <param name="limits">The deployed pool limits.</param>
    /// <param name="capabilities">The registered capabilities of these roles.</param>
    /// <param name="schedules">The typed local schedule bindings; when omitted, the bindings generated for the service catalog are used.</param>
    /// <param name="source">Where preflight diagnostics say this registration came from.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostLocalExecution(this IServiceCollection services, CompiledService compiled,
        BoundWorker worker, IReadOnlyDictionary<string, LocalPoolLimits> limits, IReadOnlySet<string>? capabilities = null,
        LocalScheduleBindings? schedules = null, HostConfigurationSource? source = null) =>
        AddLocalExecution(services, compiled, worker, limits, capabilities, schedules, [], source ?? HostConfigurationSource.Unspecified);

    /// <summary>Adds local roles with the typed projections for their declared fairness keys.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="compiled">The compiled service graph and role manifests.</param>
    /// <param name="worker">The frozen worker bindings for this service.</param>
    /// <param name="limits">The deployed pool limits.</param>
    /// <param name="fairness">The typed projection binding for each declared local fairness key.</param>
    /// <param name="capabilities">The registered capabilities of these roles.</param>
    /// <param name="schedules">The typed local schedule bindings; when omitted, the bindings generated for the service catalog are used.</param>
    /// <param name="source">Where preflight diagnostics say this registration came from.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostKeyedLocalExecution(this IServiceCollection services, CompiledService compiled,
        BoundWorker worker, IReadOnlyDictionary<string, LocalPoolLimits> limits, IEnumerable<LocalFairnessBinding> fairness,
        IReadOnlySet<string>? capabilities = null, LocalScheduleBindings? schedules = null, HostConfigurationSource? source = null)
    {
        ArgumentNullException.ThrowIfNull(fairness);
        return AddLocalExecution(services, compiled, worker, limits, capabilities, schedules, fairness.ToArray(),
            source ?? HostConfigurationSource.Unspecified);
    }

    private static IServiceCollection AddLocalExecution(IServiceCollection services, CompiledService compiled, BoundWorker worker,
        IReadOnlyDictionary<string, LocalPoolLimits> limits, IReadOnlySet<string>? capabilities,
        LocalScheduleBindings? schedules, LocalFairnessBinding[] fairnessBindings, HostConfigurationSource source)
    {
        ArgumentNullException.ThrowIfNull(worker);
        return AddLocalExecution(services, compiled, worker.Manifest, ServiceFactory.Bind(worker, static (_, worker) => worker), limits, capabilities, schedules, fairnessBindings, source);
    }

    internal static IServiceCollection AddLocalExecution(IServiceCollection services, CompiledService compiled, WorkerManifest manifest,
        Func<IServiceProvider, BoundWorker> createWorker,
        IReadOnlyDictionary<string, LocalPoolLimits> limits, IReadOnlySet<string>? capabilities,
        LocalScheduleBindings? schedules, LocalFairnessBinding[] fairnessBindings, HostConfigurationSource source, TimeSpan? receiptLifetime = null,
        JsonSerializerOptions? serializers = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(limits);
        schedules ??= LocalScheduleBindings.CreateGenerated(compiled, serializers);
        if (services.Any(service => service.ServiceType == typeof(LocalDispatcher)))
        {
            throw new InvalidOperationException("A Bifrost host can register only one local dispatcher.");
        }

        var configuredLimits = limits.ToDictionary(StringComparer.Ordinal);
        var registeredCapabilities = new HashSet<string>(capabilities ?? Enumerable.Empty<string>(), StringComparer.Ordinal);
        var workerRequirements = RoleArtifacts.Requirements(compiled.Worker);
        var workerRegistration = RoleArtifacts.Requirements(manifest);
        services.AddBifrostHostPreflight(new(workerRequirements,
            new(HostExecutionMode.Local, workerRegistration.Bindings, workerRegistration.SchemaIds, [.. registeredCapabilities], []),
            ServiceRole.Worker, compiled.Worker.Header.GraphDigest, source, RequiredMode: HostExecutionMode.Local));

        if (schedules is not null && !schedules.Matches(compiled.Dispatcher))
        {
            throw new ArgumentException("The local schedule bindings do not match the compiled dispatcher.", nameof(schedules));
        }

        var dispatcherRequirements = RoleArtifacts.Requirements(compiled.Dispatcher);
        var projections = (schedules?.Projections ?? []).Concat(fairnessBindings.Select(binding => binding.Requirement))
            .DistinctBy(binding => binding.Id, StringComparer.Ordinal).ToArray();
        var schemas = compiled.Dispatcher.Jobs.Select(job => job.InputSchema)
            .Concat(projections.SelectMany(projection => projection.InputSchemas.Append(projection.OutputSchema)))
            .Distinct(StringComparer.Ordinal);
        var dependencies = configuredLimits.Values.SelectMany(pool => (pool.DependencyLimits?.Keys ?? [])
            .Concat(pool.OperationQuotas?.Keys ?? []))
            .Distinct(StringComparer.Ordinal).Select(dependency => new LogicalResource(LogicalResourceKind.Dependency, dependency));
        var resources = configuredLimits.Keys.Select(pool => new LogicalResource(LogicalResourceKind.Pool, pool))
            .Concat(dependencies).Concat(schedules?.Resources ?? []);
        services.AddBifrostHostPreflight(new(dispatcherRequirements,
            new(HostExecutionMode.Local, [.. projections], [.. schemas], [.. registeredCapabilities], [.. resources]),
            ServiceRole.Dispatcher, compiled.Dispatcher.Header.GraphDigest, source, RequiredMode: HostExecutionMode.Local)
        {
            WorkerGraphDigest = compiled.Worker.Header.GraphDigest,
        });

        services.AddSingleton(createWorker);
        services.AddSingleton(ServiceFactory.Bind((compiled, schedules, fairnessBindings, receiptLifetime, configuredLimits, registeredCapabilities), static (provider, state) => new LocalDispatcher(state.compiled.Dispatcher, provider.GetRequiredService<BoundWorker>(), state.compiled.Dispatcher.Header.GraphDigest,
            state.configuredLimits, provider.GetService<TimeProvider>(), state.registeredCapabilities, state.schedules, state.fairnessBindings, state.receiptLifetime)));
        services.AddHostedService(ServiceFactory.Bind(compiled, static (provider, compiled) => new LocalStartup(provider, compiled.Dispatcher)));
        var autoscaling = configuredLimits.Where(pool => pool.Value.Autoscaling is not null)
            .Select(pool => (pool.Key, pool.Value.Autoscaling!.CheckInterval)).ToArray();
        if (autoscaling.Length != 0)
        {
            services.AddHostedService(ServiceFactory.Bind(autoscaling, static (provider, autoscaling) => new LocalAutoscalingHost(
                provider.GetRequiredService<LocalDispatcher>(), autoscaling,
                provider.GetService<TimeProvider>() ?? TimeProvider.System,
                provider.GetRequiredService<ILogger<LocalAutoscalingHost>>())));
        }

        if (schedules is not null)
        {
            if (services.Any(descriptor => descriptor.ServiceType == typeof(IWorkflowScheduleJournal)))
            {
                throw new InvalidOperationException("Local schedule delivery requires its own in-memory journal.");
            }

            services.AddSingleton(schedules);
            services.TryAddSingleton<WorkflowScheduleCadences>();
            services.AddSingleton(provider => new InMemoryWorkflowScheduleJournal(
                provider.GetService<WorkflowScheduleLimits>() ?? new(), provider.GetService<WorkflowScheduleCadences>(),
                provider.GetService<TimeProvider>() ?? TimeProvider.System, provider.GetService<LocalScheduleEventLog>()));
            services.AddSingleton<IWorkflowScheduleJournal>(provider => provider.GetRequiredService<InMemoryWorkflowScheduleJournal>());
            services.AddSingleton<IWorkflowScheduleOperations>(provider => provider.GetRequiredService<InMemoryWorkflowScheduleJournal>());
            services.AddSingleton<IWorkflowScheduleHistory>(provider => provider.GetRequiredService<InMemoryWorkflowScheduleJournal>());
            services.AddSingleton<IWorkflowScheduleArchive>(provider => provider.GetRequiredService<InMemoryWorkflowScheduleJournal>());
            services.AddSingleton<LocalScheduleDelivery>();
            services.AddSingleton(provider => new LocalScheduleHealth(
                provider.GetService<LocalScheduleRestartPolicy>() is null
                    ? TimeProvider.System : provider.GetService<TimeProvider>() ?? TimeProvider.System));
            services.AddHostedService<LocalScheduleHost>();
        }

        return services;
    }

    private sealed partial class LocalScheduleHost(LocalScheduleDelivery delivery, ILogger<LocalScheduleHost> logger,
        LocalScheduleHealth health, LocalScheduleRestartPolicy? restart = null) : BackgroundService
    {
        private enum PollOutcome
        {
            WaitTickRunning,
            WaitTickRetrying,
            ContinueImmediately,
            Stop,
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var clock = health.Clock;
            using var timer = new PeriodicTimer(LocalScheduleHealth.PollingInterval, clock);
            using var stoppedScope = new StoppedHealthScope(health);
            var restarts = new Queue<long>();
            while (!stoppingToken.IsCancellationRequested)
            {
                var outcome = await this.RunPollIterationAsync(clock, restarts, stoppingToken);
                if (outcome == PollOutcome.Stop)
                {
                    return;
                }

                if (outcome == PollOutcome.ContinueImmediately)
                {
                    continue;
                }

                var waiting = outcome == PollOutcome.WaitTickRunning
                    ? LocalScheduleHealthState.Running
                    : LocalScheduleHealthState.Retrying;
                health.Transition(waiting, LocalScheduleHealth.PollingInterval);
                if (!await timer.WaitForNextTickAsync(stoppingToken))
                {
                    return;
                }
            }
        }

        [Bifrost.Conventions.RetryPolicy]
        private async Task<PollOutcome> RunPollIterationAsync(
            TimeProvider clock,
            Queue<long> restarts,
            CancellationToken stoppingToken)
        {
            health.Transition(LocalScheduleHealthState.Running);
            try
            {
                await delivery.RunDueForHostAsync(32, health, stoppingToken);
                return PollOutcome.WaitTickRunning;
            }
            catch (Exception error) when (!stoppingToken.IsCancellationRequested)
            {
                return await this.HandleHostFaultAsync(error, clock, restarts, stoppingToken);
            }
        }

        [Bifrost.Conventions.RetryPolicy]
        private async Task<PollOutcome> HandleHostFaultAsync(
            Exception error,
            TimeProvider clock,
            Queue<long> restarts,
            CancellationToken stoppingToken)
        {
            string errorType = error.GetType().Name;
            delivery.NotifyHostFault(errorType);
            if (restart is null)
            {
                LogScheduleRetry(logger, errorType);
                return PollOutcome.WaitTickRetrying;
            }

            var now = clock.GetTimestamp();
            while (restarts.TryPeek(out long prior) && clock.GetElapsedTime(prior, now) > restart.Window)
            {
                restarts.Dequeue();
            }

            if (restarts.Count == restart.MaxRestartsInWindow)
            {
                health.Transition(LocalScheduleHealthState.Faulted);
                LogScheduleStopped(logger, errorType, restart.MaxRestartsInWindow);
                return PollOutcome.Stop;
            }

            restarts.Enqueue(now);
            LogScheduleRetry(logger, errorType);
            if (restarts.Count == 1)
            {
                return PollOutcome.ContinueImmediately;
            }

            if (restart.Backoff > TimeSpan.Zero)
            {
                health.Transition(LocalScheduleHealthState.Retrying, restart.Backoff);
                await Task.Delay(restart.Backoff, clock, stoppingToken);
                return PollOutcome.ContinueImmediately;
            }

            return PollOutcome.WaitTickRetrying;
        }

        [LoggerMessage(Level = LogLevel.Warning, Message = "Local scheduled delivery will retry recoverable claims after {ErrorType}")]
        private static partial void LogScheduleRetry(ILogger logger, string errorType);

        [LoggerMessage(Level = LogLevel.Error, Message = "Local scheduled delivery stopped after {MaxRestarts} restarts with {ErrorType}")]
        private static partial void LogScheduleStopped(ILogger logger, string errorType, int maxRestarts);

        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        private readonly struct StoppedHealthScope(LocalScheduleHealth health) : IDisposable
        {
            public void Dispose() => health.Transition(LocalScheduleHealthState.Stopped);
        }
    }

    private sealed class LocalStartup(IServiceProvider services, DispatcherManifest manifest) : IHostedLifecycleService
    {
        private LocalDispatcher? dispatcher;
        private Task? drained;

        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            services.GetService<WorkflowScheduleCadences>()?.Validate(manifest.Schedules);
            this.dispatcher = services.GetRequiredService<LocalDispatcher>();
            return Task.CompletedTask;
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken)
        {
            this.drained = this.dispatcher?.DisposeAsync().AsTask();
            return Task.CompletedTask;
        }

        // The host deadline ends graceful draining. Signal all handlers before returning to the host.
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (this.drained is null) return;
            try
            {
                await this.drained.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await this.dispatcher!.AbortAsync(cancellationToken);
                throw;
            }
        }

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
