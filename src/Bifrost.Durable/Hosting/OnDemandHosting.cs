// =============================================================================
// <copyright file="OnDemandHosting.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;
using Bifrost.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Durable.Hosting;

/// <summary>
/// The external lifecycle owner of a deployment. Implementations persist accepted ingress,
/// serialize wake hints with suspension and independently repair missing alarms from PostgreSQL.
/// </summary>
public interface IWorkflowHostController
{
    /// <summary>Reads a one-use ticket before the host samples storage.</summary>
    /// <returns>An opaque generation ticket, or null while ingress or a restart is pending.</returns>
    ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Installs the next alarm and records a pending stop only if the ticket is current.
    /// Null delay means that only externally signalled work remains. The adapter must
    /// retain later arrivals for the replacement process through shutdown. Repeating
    /// the same ticket and delay must return the original decision after reply loss.
    /// Return false only if this ticket cannot commit, even if an older request arrives
    /// later. Throw on uncertain outcomes. Honor cancellation on each exchange.
    /// </summary>
    /// <returns>True only after the durable handoff is acknowledged.</returns>
    ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default);
}

/// <summary>Configures idle detection for a single workflow deployment.</summary>
public sealed class OnDemandHostingOptions
{
    /// <summary>Gets or sets the minimum quiet interval before a shutdown attempt.</summary>
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the time to keep the host warm ahead of an imminent deadline.</summary>
    public TimeSpan KeepWarmFor { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or sets the limit on a controller exchange, including its storage read.</summary>
    public TimeSpan HandoffTimeout { get; set; } = TimeSpan.FromSeconds(5);
}

/// <summary>Enables coordinated suspension of the existing .NET workflow host.</summary>
public static class OnDemandHostingRegistration
{
    /// <summary>
    /// Registers a singleton lifecycle adapter and the coordinated stop loop. Register one
    /// workflow deployment and track custom ingress through <see cref="DurableWorkerDrain.TryBeginActivity"/>.
    /// </summary>
    /// <typeparam name="TController">The deployment's external controller adapter.</typeparam>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostOnDemandHosting<TController>(
        this IServiceCollection services, Action<OnDemandHostingOptions>? configure = null)
        where TController : class, IWorkflowHostController
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(item => item.ServiceType == typeof(IWorkflowHostController)))
        {
            throw new InvalidOperationException("Register only one controller per workflow host.");
        }

        var options = services.AddOptions<OnDemandHostingOptions>();
        if (configure is not null) options.Configure(configure);
        options.Validate(static value =>
            ValidDelay(value.IdleTimeout) && ValidDelay(value.HandoffTimeout) &&
            value.KeepWarmFor >= TimeSpan.Zero,
            "Supply idle and handoff timeouts of at least one millisecond and a nonnegative warm interval.")
            .ValidateOnStart();
        if (!services.Any(item => item.ServiceType == typeof(DurableWorkerDrain)))
        {
            services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(10));
        }

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<IWorkflowHostController, TController>();
        services.AddHostedService<OnDemandWorkflowHost>();
        return services;
    }

    // Register on the dependent component so the validation works in either DI registration order.
    internal static void RequireResident(IServiceCollection services, string message) =>
        services.AddOptions<OnDemandHostingOptions>().Validate<IServiceProviderIsService>(
            static (_, provider) => !provider.IsService(typeof(IWorkflowHostController)), message);

    private static bool ValidDelay(TimeSpan value) => value.TotalMilliseconds is >= 1 and <= int.MaxValue;
}

// The physical queue bounds in storage do not determine execution capacity.
internal readonly record struct WorkflowWakePool(string Name, int Slots, int PerTenant)
{
    internal static WorkflowWakePool From(string name, AllocationLimits limits) =>
        new(name, limits.Pool, limits.PerTenant);
}

// Source discovery is owned by the relevant host. A caller cannot shorten
// the list of pools or queues by supplying a second deployment manifest.
internal sealed record WorkflowWakeScope(NpgsqlDataSource Source, string ServiceSchema, Func<WorkflowWakePool[]> Pools,
    string[] Queues, Func<bool> Quiescent, string? SupervisorBudget = null, TimeSpan? CheckpointGrace = null);

internal abstract record WorkflowWakePlan
{
    private WorkflowWakePlan() { }

    internal sealed record Ready(DateTime ObservedAt, string ServiceSchema) : WorkflowWakePlan;
    internal sealed record Scheduled(DateTime ObservedAt, string ServiceSchema, TimeSpan Delay) : WorkflowWakePlan;
    internal sealed record Idle(DateTime ObservedAt, string ServiceSchema) : WorkflowWakePlan;
    internal sealed record Unavailable(string Reason) : WorkflowWakePlan;

    internal T Match<T>(Func<T> ready, Func<TimeSpan, T> scheduled, Func<T> idle, Func<string, T> unavailable) =>
        this switch
        {
            Ready => ready(),
            Scheduled next => scheduled(next.Delay),
            Idle => idle(),
            Unavailable missing => unavailable(missing.Reason),
            _ => throw new InvalidOperationException("Unknown workflow wake plan."),
        };

    internal static async ValueTask<WorkflowWakePlan> ReadAsync(
        WorkflowWakeScope scope, string? scheduleService, CancellationToken cancellationToken)
    {
        var pools = scope.Pools();
        if (pools.Length == 0) return new Unavailable("No ready workflow pools.");
        try
        {
            return await WorkflowKernel.ReadWakePlanAsync(scope, pools, scheduleService, cancellationToken);
        }
        catch (NpgsqlException ex) when (!cancellationToken.IsCancellationRequested)
        {
            return new Unavailable($"Cannot sample the primary ({ex.SqlState ?? "transport"}).");
        }
    }
}

internal sealed partial class OnDemandWorkflowHost(
    IEnumerable<WorkflowWakeScope> deployments, DurableWorkerDrain drain, IWorkflowHostController controller,
    IHostApplicationLifetime lifetime, IOptions<OnDemandHostingOptions> options, TimeProvider clock,
    ILogger<OnDemandWorkflowHost> logger, IServiceProvider services) : BackgroundService
{
    private readonly WorkflowWakeScope scope = deployments.SingleOrDefault() ??
        throw new InvalidOperationException("On-demand hosting requires a registered PostgreSQL workflow deployment.");
    private readonly OnDemandHostingOptions policy = options.Value;
    private WorkflowScheduleRunner? schedules;
    private string? scheduleService;

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        var journal = services.GetService<IWorkflowScheduleJournal>();
        var delivery = services.GetService<PostgresScheduleDeliveryOptions>();
        if (journal is not null || delivery is not null)
        {
            if (journal is not PostgresWorkflowScheduleJournal postgres ||
                delivery is null ||
                !ReferenceEquals(postgres.Database, this.scope.Source) ||
                !postgres.UsesRecoverySession(services.GetService<RecoveryRuntimeSession>()))
            {
                throw new InvalidOperationException("On-demand schedules require AddBifrostPostgresScheduleDelivery and a PostgreSQL journal on the same workload and recovery session.");
            }

            this.scheduleService = delivery.Service;
            this.schedules = services.GetRequiredService<WorkflowScheduleRunner>();
        }

        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = lifetime.ApplicationStarted.Register(static signal => (signal as TaskCompletionSource)?.TrySetResult(), started);
        await started.Task.WaitAsync(stoppingToken);
        var state = new IdleMonitorState(clock.GetTimestamp(), null);
        var interval = TimeSpan.FromMilliseconds(Math.Min(1000, this.policy.IdleTimeout.TotalMilliseconds));
        while (!stoppingToken.IsCancellationRequested && !drain.Stopping.IsCancellationRequested)
        {
            var completed = await this.RunIdleCheckCycleAsync(state, stoppingToken);
            if (completed)
            {
                return;
            }

            await Task.Delay(interval, clock, stoppingToken);
        }
    }

    private async ValueTask<bool> RunIdleCheckCycleAsync(IdleMonitorState state, CancellationToken stoppingToken)
    {
        try
        {
            return await this.EvaluateIdleAndSuspendAsync(state, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return true;
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested)
        {
            LogWakeFailure(logger, error);
            state.QuietSince = clock.GetTimestamp();
            return false;
        }
    }

    private async ValueTask<bool> EvaluateIdleAndSuspendAsync(IdleMonitorState state, CancellationToken stoppingToken)
    {
        if (this.schedules is not null)
        {
            var sample = await WorkflowKernel.ReadPrimaryTimeAsync(this.scope.Source, stoppingToken);
            var service = this.scheduleService ?? throw new InvalidOperationException("Missing schedule service for wake reconciliation.");
            await this.schedules.WakeDueAtAsync(service, 64, sample, stoppingToken);
        }

        var version = drain.IdleVersion;
        if (!version.HasValue || version != state.LastVersion || !this.scope.Quiescent())
        {
            state.LastVersion = version;
            state.QuietSince = clock.GetTimestamp();
            return false;
        }

        if (clock.GetElapsedTime(state.QuietSince) < this.policy.IdleTimeout)
        {
            return false;
        }

        using var handoff = DeadlineScope.Start(stoppingToken, this.policy.HandoffTimeout, clock);
        bool suspended;
        try
        {
            suspended = await this.TrySuspendAsync(version.Value, handoff.Token, stoppingToken);
        }
        catch (OperationCanceledException ex) when (!stoppingToken.IsCancellationRequested)
        {
            throw handoff.Translate(ex);
        }

        if (suspended)
        {
            lifetime.StopApplication();
            return true;
        }

        state.QuietSince = clock.GetTimestamp();
        return false;
    }

    internal async ValueTask<bool> TrySuspendAsync(long version, CancellationToken cancellationToken, CancellationToken stoppingToken = default)
    {
        var ticket = await controller.GetSuspensionTicketAsync(cancellationToken);
        if (string.IsNullOrWhiteSpace(ticket) || !await drain.TryPauseAsync(version, cancellationToken)) return false;
        using var pauseScope = new SuspensionPauseScope(drain, version);
        if (!this.scope.Quiescent()) return false;
        var start = clock.GetTimestamp();
        var plan = await WorkflowWakePlan.ReadAsync(this.scope, this.scheduleService, cancellationToken);
        TimeSpan? delay = plan switch
        {
            WorkflowWakePlan.Ready => TimeSpan.Zero,
            WorkflowWakePlan.Scheduled scheduled => scheduled.Delay - clock.GetElapsedTime(start),
            WorkflowWakePlan.Idle => null,
            WorkflowWakePlan.Unavailable unavailable => throw new InvalidOperationException(unavailable.Reason),
            _ => throw new InvalidOperationException("Unknown workflow wake plan."),
        };
        if (delay <= this.policy.KeepWarmFor || !this.scope.Quiescent()) return false;
        cancellationToken.ThrowIfCancellationRequested();
        pauseScope.MarkDrainingOnExit();
        var accepted = await this.ConfirmHandoffAsync(ticket, delay, cancellationToken, stoppingToken);
        if (!accepted)
        {
            pauseScope.MarkResumeOnExit();
        }

        return accepted;
    }

    private static readonly TimeSpan HandoffRecheckDelay = TimeSpan.FromSeconds(1);

    // An acknowledgement can be lost after the stop commits. Keep the pause until the same
    // ticket is resolved. A new sample or a different delay would describe a different decision.
    private async ValueTask<bool> ConfirmHandoffAsync(string ticket, TimeSpan? delay,
        CancellationToken first, CancellationToken stoppingToken)
    {
        using var stopLink = DeadlineScope.Link(stoppingToken, drain.Stopping);
        using var shutdown = DeadlineScope.Link(stopLink.Token, lifetime.ApplicationStopping);
        var retry = BackoffRetry.Start(clock, HandoffRecheckDelay);
        while (true)
        {
            shutdown.Token.ThrowIfCancellationRequested();
            bool initial = retry.Attempt == 1;
            var (resolved, accepted) = await this.TryCommitHandoffOnceAsync(ticket, delay, initial, first, shutdown.Token);
            if (resolved)
            {
                return accepted;
            }

            await retry.DelayNextAsync(initial ? TimeSpan.Zero : HandoffRecheckDelay, shutdown.Token);
        }
    }

    private async ValueTask<(bool Resolved, bool Accepted)> TryCommitHandoffOnceAsync(
        string ticket,
        TimeSpan? delay,
        bool includeFirstToken,
        CancellationToken first,
        CancellationToken shutdownToken)
    {
        using var baseLink = includeFirstToken
            ? DeadlineScope.Link(shutdownToken, first)
            : DeadlineScope.Link(shutdownToken, CancellationToken.None);
        using var attemptDeadline = DeadlineScope.Start(baseLink.Token, this.policy.HandoffTimeout, clock);
        try
        {
            var decision = controller.TryCommitSuspensionAsync(ticket, delay, attemptDeadline.Token);
            return (true, await decision.AsTask().WaitAsync(attemptDeadline.Token));
        }
        catch (OperationCanceledException ex) when (!shutdownToken.IsCancellationRequested)
        {
            LogLostReply(logger, attemptDeadline.Translate(ex));
            return (false, false);
        }
        catch (Exception error) when (!shutdownToken.IsCancellationRequested)
        {
            LogLostReply(logger, error);
            return (false, false);
        }
    }

    private sealed class IdleMonitorState(long quietSince, long? lastVersion)
    {
        public long QuietSince { get; set; } = quietSince;

        public long? LastVersion { get; set; } = lastVersion;
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class SuspensionPauseScope(DurableWorkerDrain drain, long version) : IDisposable
    {
        private DurableWorkerDrain? target = drain;
        private bool drainOnExit;

        public void MarkDrainingOnExit() => this.drainOnExit = true;

        public void MarkResumeOnExit() => this.drainOnExit = false;

        public void Dispose()
        {
            var active = Interlocked.Exchange(ref this.target, null);
            if (active is null)
            {
                return;
            }

            if (this.drainOnExit)
            {
                active.BeginDrain();
            }
            else
            {
                active.Resume(version);
            }
        }
    }

    [LoggerMessage(2, LogLevel.Warning, "Suspension outcome unknown. Admission remains paused while the controller is rechecked.")]
    private static partial void LogLostReply(ILogger logger, Exception error);

    [LoggerMessage(1, LogLevel.Warning, "Could not establish a complete wake plan. The host will retry.")]
    private static partial void LogWakeFailure(ILogger logger, Exception error);
}
