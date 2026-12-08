using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Runs supervised launches on the handlers bound in this process, for a trusted single-image host.</summary>
/// <remarks>
/// <para>
/// The launcher gives up the isolation of a separate worker: step code shares the supervisor's process, credentials and
/// launch authority. Use it only when every bound handler is trusted to run beside the supervisor.
/// </para>
/// <para>
/// Each launch runs under its own cancellation, which ends at the request's execution deadline, when the supervisor stops
/// the launch, or when the host disposes the launcher. Provider permits and spend stay with the supervisor, which reserves
/// them for every launch exactly as it does for an isolated runner, including any dependency quota of the job's route.
/// </para>
/// <para>
/// Launch state lives in memory and is dropped once the launch's execution deadline has passed, when the supervisor no
/// longer looks it up. After a process restart a reserved launch reads as missing, and the supervisor starts it
/// again under the same effect identity, so handlers must be idempotent on <see cref="Execution.JobAttemptContext.EffectId"/>.
/// </para>
/// </remarks>
public sealed class InProcessWorkerLauncher : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IDisposable
{
    private const string ObjectVersion = "in-process";
    private static readonly TimeSpan RetainedStop = TimeSpan.FromDays(1);
    private readonly DurableWorkerHandlers handlers;
    private readonly IServiceScopeFactory scopes;
    private readonly TimeProvider clock;
    private readonly ConcurrentDictionary<Guid, Launch> launches = new();
    private readonly ConcurrentDictionary<Guid, DateTimeOffset> stopped = new();
    private readonly CancellationTokenSource disposal = new();

    /// <summary>Runs launches on the bound handlers and verifies each launch's authority against the supervisor first.</summary>
    public InProcessWorkerLauncher(DurableWorkerHandlers handlers, IServiceScopeFactory scopes, TimeProvider? clock = null)
    {
        this.handlers = handlers ?? throw new ArgumentNullException(nameof(handlers));
        this.scopes = scopes ?? throw new ArgumentNullException(nameof(scopes));
        this.clock = clock ?? TimeProvider.System;
    }

    /// <inheritdoc/>
    public bool EnforcesLaunchAuthority => true;

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken)
    {
        if (this.stopped.ContainsKey(launchId))
        {
            return ValueTask.FromResult(Stopped());
        }

        return ValueTask.FromResult(this.launches.TryGetValue(launchId, out var launch)
            ? Observe(launch) : new IsolatedWorkerObservation(IsolatedWorkerState.Missing));
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(authority);
        ObjectDisposedException.ThrowIf(this.disposal.IsCancellationRequested, this);
        this.Prune();
        if (this.stopped.ContainsKey(request.LaunchId))
        {
            return Stopped();
        }

        if (this.launches.TryGetValue(request.LaunchId, out var existing))
        {
            return Observe(existing);
        }

        var remaining = request.ExecutionDeadline - this.clock.GetUtcNow();
        if (remaining <= TimeSpan.Zero || !await this.VerifyAuthorityAsync(authority, request.LaunchId, cancellationToken))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        var lifetime = CancellationTokenSource.CreateLinkedTokenSource(this.disposal.Token);
        var candidate = new Launch(request, lifetime);
        var launch = this.launches.GetOrAdd(request.LaunchId, candidate);
        if (!ReferenceEquals(launch, candidate))
        {
            lifetime.Dispose();
            return Observe(launch);
        }

        lifetime.CancelAfter(remaining);
        launch.Run(this.handlers);
        return Observe(launch);
    }

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken) =>
        this.StopCoreAsync(launchId, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken) =>
        this.StopCoreAsync(launchId, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(artifact);
        return ValueTask.FromResult(this.launches.TryGetValue(request.LaunchId, out var launch) && launch.Request.EffectId == request.EffectId &&
            launch.Output is { Value: var output } && artifact == CreateArtifact(request, output) && JsonElement.DeepEquals(output, result));
    }

    /// <summary>Cancels every running launch when the host shuts down.</summary>
    public void Dispose() => this.disposal.Cancel();

    private async ValueTask<IsolatedWorkerObservation> StopCoreAsync(Guid launchId, CancellationToken cancellationToken)
    {
        if (!this.launches.TryGetValue(launchId, out var launch))
        {
            this.stopped.TryAdd(launchId, this.clock.GetUtcNow() + RetainedStop);
            return Stopped();
        }

        this.stopped.TryAdd(launchId, launch.Request.ExecutionDeadline);
        await launch.Lifetime.CancelAsync();
        if (launch.Execution is not { } execution)
        {
            return Stopped();
        }

        try
        {
            await execution.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new(IsolatedWorkerState.Unknown);
        }
        catch (Exception) when (execution.IsCompleted)
        {
        }

        return Stopped();
    }

    private async Task<bool> VerifyAuthorityAsync(SupervisedClaim authority, Guid launchId, CancellationToken cancellationToken)
    {
        await using var scope = this.scopes.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>()
            .VerifyLaunchAuthorityAsync(authority, launchId, cancellationToken);
    }

    private void Prune()
    {
        var now = this.clock.GetUtcNow();
        foreach (var (id, launch) in this.launches)
        {
            if (launch.Request.ExecutionDeadline < now && launch.Execution is { IsCompleted: true } &&
                this.launches.TryRemove(new KeyValuePair<Guid, Launch>(id, launch)))
            {
                launch.Lifetime.Dispose();
            }
        }

        foreach (var (id, until) in this.stopped)
        {
            if (until < now)
            {
                this.stopped.TryRemove(new KeyValuePair<Guid, DateTimeOffset>(id, until));
            }
        }
    }

    private static IsolatedWorkerObservation Stopped() => new(IsolatedWorkerState.Stopped, ActualSpend: 0);

    private static IsolatedWorkerObservation Observe(Launch launch)
    {
        if (launch.Output is { Value: var output })
        {
            return new(IsolatedWorkerState.Succeeded, 0, CreateArtifact(launch.Request, output), output,
                launch.Request.ActivationId, launch.Request.Executable.ArtifactDigest);
        }

        return launch.Execution is { IsCompleted: true }
            ? new(IsolatedWorkerState.Failed, ActualSpend: 0) : new(IsolatedWorkerState.Running);
    }

    private static WorkerResultArtifact CreateArtifact(IsolatedWorkerRequest request, JsonElement result)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(result, DurableDefaultJsonContext.Default.JsonElement);
        return new(new ArtifactRefV1(1, $"in-process/{request.LaunchId:N}", Convert.ToHexStringLower(SHA256.HashData(bytes)),
            "application/json", bytes.Length), ObjectVersion);
    }

    private sealed class Launch(IsolatedWorkerRequest request, CancellationTokenSource lifetime)
    {
        private StrongBox<JsonElement>? output;

        public IsolatedWorkerRequest Request { get; } = request;

        public CancellationTokenSource Lifetime { get; } = lifetime;

        public Task? Execution { get; private set; }

        public StrongBox<JsonElement>? Output => Volatile.Read(ref this.output);

        public void Run(DurableWorkerHandlers handlers)
        {
            var token = this.Lifetime.Token;
            this.Execution = Task.Run(async () =>
                Volatile.Write(ref this.output, new((await handlers.InvokeAsync(this.Request, token)).Clone())), token);
        }
    }
}

/// <summary>Registers the in-process worker launcher on a trusted single-image supervisor host.</summary>
public static class InProcessWorkerRegistration
{
    /// <summary>Runs every supervised launch on the handlers bound with <c>AddBifrostDurableWorker</c> in this process.</summary>
    /// <remarks>
    /// Call it before <c>UseBifrostWorkflowSupervisor</c>, which then accepts the worker role on the same host. Register an
    /// <see cref="IWorkerEffectReconciler"/> and an <see cref="IDurableResultReader"/> as for any supervised host.
    /// The launcher verifies the launches it runs. A job routed with <c>AddBifrostIsolatedWorkerLauncher</c> is verified by its
    /// own launcher when that launcher implements <see cref="IWorkerArtifactVerifier"/>, and otherwise by a host verifier that
    /// you can register before or after this call.
    /// </remarks>
    public static IServiceCollection AddBifrostInProcessWorker(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(service => service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            return services;
        }

        if (services.Any(service => service.ServiceType == typeof(IIsolatedWorkerLauncher)))
        {
            throw new InvalidOperationException("The in-process worker replaces the host's default launcher. Register only one.");
        }

        services.AddSingleton(provider => new InProcessWorkerLauncher(provider.GetRequiredService<DurableWorkerHandlers>(),
            provider.GetRequiredService<IServiceScopeFactory>(), provider.GetService<TimeProvider>()));
        services.AddSingleton<IIsolatedWorkerLauncher>(provider => provider.GetRequiredService<InProcessWorkerLauncher>());
        services.TryAddSingleton<IWorkerArtifactVerifier>(provider => provider.GetRequiredService<InProcessWorkerLauncher>());
        services.AddSingleton<InProcessWorkerHosting>();
        return services;
    }
}

/// <summary>Marks a host whose supervisor runs worker handlers in its own process.</summary>
internal sealed class InProcessWorkerHosting;
