using System.Globalization;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.WorkerRunner.Testing;

/// <summary>One named check of the isolation contract.</summary>
/// <remarks>The kit owns every case. Read them from <see cref="WorkerIsolationConformance.Cases"/>.</remarks>
public sealed record WorkerIsolationConformanceCase
{
    internal WorkerIsolationConformanceCase(string name, string description)
    {
        this.Name = name;
        this.Description = description;
    }

    /// <summary>Gets the stable case name, usable as a test display name.</summary>
    public string Name { get; }

    /// <summary>Gets what the backend must do.</summary>
    public string Description { get; }

    internal Func<ConformanceRun, Task> Body { get; init; } = _ => Task.CompletedTask;

    /// <summary>Runs the case against a target and throws <see cref="WorkerIsolationConformanceException"/> on a breach.</summary>
    /// <remarks>
    /// The case has a budget of eight times <see cref="WorkerIsolationConformanceTarget.Timeout"/>, and each wait or stop has
    /// one <see cref="WorkerIsolationConformanceTarget.Timeout"/>. A backend call that does not return in its budget fails the
    /// case. After the case, the kit stops every launch it made, with a separate budget. A launch that does not stop fails a
    /// case that otherwise passed.
    /// </remarks>
    /// <param name="target">The backend under test.</param>
    /// <param name="cancellationToken">Cancels the case.</param>
    /// <returns>A task that completes when the case passes.</returns>
    public async Task RunAsync(WorkerIsolationConformanceTarget target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        using var budget = DeadlineScope.Start(cancellationToken, target.Timeout * 8);
        try
        {
            await using var run = new ConformanceRun(this.Name, target, budget.Token);
            await this.Body(run);
            run.MarkPassed();
        }
        catch (OperationCanceledException error) when (budget.IsTimeout(error))
        {
            throw budget.Translate(
                error,
                () => new WorkerIsolationConformanceException(
                    $"{this.Name}: a backend call did not return within the case budget of {target.Timeout * 8}.", error));
        }
    }

    /// <inheritdoc/>
    public override string ToString() => this.Name;
}

/// <summary>The executable isolation contract that every <see cref="IWorkerIsolationBackend"/> must meet.</summary>
/// <remarks>
/// Enumerate <see cref="Cases"/> as data for a parameterized test and call
/// <see cref="WorkerIsolationConformanceCase.RunAsync"/> with a <see cref="WorkerIsolationConformanceTarget"/>.
/// </remarks>
public static class WorkerIsolationConformance
{
    private static readonly Func<CancellationToken, ValueTask<bool>> Refuse = _ => ValueTask.FromResult(false);

    /// <summary>Gets every conformance case, in a stable order.</summary>
    public static IReadOnlyList<WorkerIsolationConformanceCase> Cases { get; } =
    [
        new("lookup-unknown-launch-is-missing", "A lookup of a launch ID that never started reports Missing.")
        {
            Body = async run =>
            {
                var observed = run.Check(await run.Backend().LookupAsync(Guid.NewGuid(), run.Token));
                run.Expect(observed.State == IsolatedWorkerState.Missing, $"lookup reported {observed.State}, not Missing");
            },
        },
        new("duplicate-start-accepts-once", "A second start of the same launch, also from a new instance, accepts nothing new.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Wait);
                var acceptance = new AcceptanceProbe();
                var first = run.Check(await run.Backend().StartAsync(launch, acceptance.Allow, run.Token));
                run.Expect(first.State is IsolatedWorkerState.Running or IsolatedWorkerState.Unknown,
                    $"the first start reported {first.State}");
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Running);
                var second = run.Check(await run.Backend(fresh: true).StartAsync(launch, acceptance.Allow, run.Token));
                run.Expect(second.State == IsolatedWorkerState.Running, $"the second start reported {second.State}, not Running");
                run.Expect(acceptance.Calls == 1, $"the backend asked for acceptance {acceptance.Calls} times, not once");
                if (first.ExternalReference is { } a && second.ExternalReference is { } b)
                {
                    run.Expect(a == b, "the two starts reported different external references");
                }

                await run.StopAsync(launch);
            },
        },
        new("refused-acceptance-runs-nothing", "A start whose acceptance check returns false runs nothing.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Succeed);
                var observed = run.Check(await run.Backend().StartAsync(launch, Refuse, run.Token));
                run.Expect(observed.State is IsolatedWorkerState.Unknown or IsolatedWorkerState.Missing,
                    $"a refused start reported {observed.State}");
                await Task.Delay(run.Target.PollInterval * 2, run.Token);
                var after = run.Check(await run.Backend().LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State == IsolatedWorkerState.Missing, $"after a refused start the lookup reported {after.State}");
            },
        },
        new("success-reports-result-and-provenance", "A succeeding worker reports its result, an artifact and its provenance.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Succeed);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                var done = await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Succeeded);
                run.Expect(done.Result.ValueKind == JsonValueKind.Object &&
                    done.Result.TryGetProperty("echo", out var echo) && echo.ValueKind == JsonValueKind.String &&
                    echo.GetString() == run.Nonce(launch), "the result does not echo the request nonce");
                run.Expect(done.Artifact is not null, "the success has no artifact");
                run.Expect(done.ActivationId == launch.Request.ActivationId, "the success reports another activation ID");
                run.Expect(done.ExecutableDigest == launch.Request.Executable.ArtifactDigest,
                    "the success reports another executable digest");
                run.Expect(done.ActualSpend is >= 0 && done.ActualSpend <= launch.Request.SpendLimit,
                    "the success reports no spend within the limit");
                await run.StopAsync(launch);
            },
        },
        new("failure-reports-failed", "A worker that exits with an error reports Failed.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Fail);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Failed);
                await run.StopAsync(launch);
            },
        },
        new("stop-running-launch-tombstones", "A stop of a running launch reports Stopped with its spend, and lookups keep it.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Wait);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Running);
                var stopped = await run.StopAsync(launch);
                run.Expect(stopped.ActualSpend is >= 0 && stopped.ActualSpend <= launch.Request.SpendLimit,
                    "the stop reports no spend within the limit");
                var after = run.Check(await run.Backend().LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State == IsolatedWorkerState.Stopped, $"after the stop the lookup reported {after.State}");
            },
        },
        new("stop-before-start-fences-start", "A stop of a launch that never started fences every later start.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Succeed);
                await run.StopAsync(launch);
                var acceptance = new AcceptanceProbe();
                var started = run.Check(await run.Backend().StartAsync(launch, acceptance.Allow, run.Token));
                run.Expect(started.State is not (IsolatedWorkerState.Running or IsolatedWorkerState.Succeeded),
                    $"a start after the stop reported {started.State}");
                run.Expect(acceptance.Calls == 0, "a start after the stop asked for acceptance");
                var after = run.Check(await run.Backend().LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State == IsolatedWorkerState.Stopped, $"after the fenced start the lookup reported {after.State}");
            },
        },
        new("tombstone-survives-restart", "After a stop, a new backend instance runs nothing for that launch.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Wait);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Running);
                await run.StopAsync(launch);
                var restarted = run.Backend(fresh: true);
                var acceptance = new AcceptanceProbe();
                var started = run.Check(await restarted.StartAsync(launch, acceptance.Allow, run.Token));
                run.Expect(started.State is not (IsolatedWorkerState.Running or IsolatedWorkerState.Succeeded),
                    $"a start after the restart reported {started.State}");
                run.Expect(acceptance.Calls == 0, "a start after the restart asked for acceptance");
                var after = run.Check(await restarted.LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State == IsolatedWorkerState.Stopped, $"after the restart the lookup reported {after.State}");
            },
        },
        new("repeated-stop-returns-tombstone", "A repeated stop returns the first tombstone.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Wait);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Running);
                var first = await run.StopAsync(launch);
                var second = await run.StopAsync(launch, run.Backend(fresh: true));
                run.Expect(first.ActualSpend == second.ActualSpend, "the repeated stop reports another spend");
            },
        },
        new("refused-stop-leaves-launch", "A stop whose acceptance check returns false does not stop the launch.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Wait);
                run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                await run.WaitForAsync(run.Backend(), launch, IsolatedWorkerState.Running);
                var refused = run.Check(await run.Backend().StopAsync(launch.Request.LaunchId, launch.Request.RecoveryEpoch, Refuse, run.Token));
                run.Expect(refused.State != IsolatedWorkerState.Stopped, "a refused stop reported Stopped");
                var after = run.Check(await run.Backend().LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State == IsolatedWorkerState.Running, $"after a refused stop the lookup reported {after.State}");
                await run.StopAsync(launch);
            },
        },
        new("expired-deadline-runs-nothing", "A start at or after the execution deadline runs nothing.")
        {
            Body = async run =>
            {
                var launch = run.Launch(WorkerConformanceBehavior.Succeed, expired: true);
                var observed = run.Check(await run.Backend().StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                run.Expect(observed.State is not (IsolatedWorkerState.Running or IsolatedWorkerState.Succeeded),
                    $"a start after the deadline reported {observed.State}");
                await Task.Delay(run.Target.PollInterval * 2, run.Token);
                var after = run.Check(await run.Backend().LookupAsync(launch.Request.LaunchId, run.Token));
                run.Expect(after.State is IsolatedWorkerState.Missing or IsolatedWorkerState.Failed,
                    $"after a start past the deadline the lookup reported {after.State}");
            },
        },
        new("deferred-worker-reports-deferred-without-external-reference", "A deferred worker reports Deferred with RetryAt and no ExternalReference.")
        {
            Body = async run =>
            {
                var backend = run.Backend();
                var launch = run.Launch(WorkerConformanceBehavior.Defer);
                var started = run.Check(await backend.StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                var observed = started.State == IsolatedWorkerState.Deferred
                    ? started
                    : await run.WaitForAsync(backend, launch, IsolatedWorkerState.Deferred);
                run.Expect(observed.State == IsolatedWorkerState.Deferred, $"deferred worker reported {observed.State}, not Deferred");
                run.Expect(observed.RecheckAt is not null, "deferred worker reported no RecheckAt");
                run.Expect(observed.ExternalReference is null, "deferred worker reported an ExternalReference, which blocks supervisor lookup deferral");
            },
        },
        new("final-failure-worker-reports-final-failure", "A non-retryable worker failure reports Failed with IsFinalFailure set.")
        {
            Body = async run =>
            {
                var backend = run.Backend();
                var launch = run.Launch(WorkerConformanceBehavior.FinalFailure);
                var started = run.Check(await backend.StartAsync(launch, AcceptanceProbe.AllowAll, run.Token));
                var observed = started.State == IsolatedWorkerState.Failed
                    ? started
                    : await run.WaitForAsync(backend, launch, IsolatedWorkerState.Failed);
                run.Expect(observed.State == IsolatedWorkerState.Failed, $"final-failure worker reported {observed.State}, not Failed");
                run.Expect(observed.IsFinalFailure, "final-failure worker did not set IsFinalFailure");
                run.Expect(!string.IsNullOrWhiteSpace(observed.FailureReason), "final-failure worker reported no FailureReason");
            },
        },
    ];

    /// <summary>Finds one case by its name.</summary>
    /// <param name="name">The case name.</param>
    /// <returns>The case.</returns>
    public static WorkerIsolationConformanceCase Find(string name) =>
        Cases.FirstOrDefault(entry => entry.Name == name) ??
        throw new ArgumentException($"No conformance case is named '{name}'.", nameof(name));

    internal static string Digest(string value) => Utf8Sha256.HexLower(value);
}

/// <summary>Counts acceptance checks.</summary>
internal sealed class AcceptanceProbe
{
    private int calls;

    internal static Func<CancellationToken, ValueTask<bool>> AllowAll { get; } = _ => ValueTask.FromResult(true);

    internal int Calls => Volatile.Read(ref this.calls);

    internal ValueTask<bool> Allow(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref this.calls);
        return ValueTask.FromResult(true);
    }
}

/// <summary>The state of one case run: its backends, launches and clean-up.</summary>
/// <remarks>Each wait and stop has its own budget of <see cref="WorkerIsolationConformanceTarget.Timeout"/>.</remarks>
internal sealed class ConformanceRun(string name, WorkerIsolationConformanceTarget target, CancellationToken token)
    : IAsyncDisposable
{
    private bool passed;
    private readonly RecoveryEpoch? epoch = target.Epoch;
    private readonly List<IWorkerIsolationBackend> backends = [];
    private readonly List<WorkerIsolationLaunch> launches = [];
    private readonly Dictionary<Guid, string> nonces = [];

    internal WorkerIsolationConformanceTarget Target { get; } = target;

    internal CancellationToken Token { get; } = token;

    /// <summary>A clean-up failure is reported only after the case itself succeeded.</summary>
    internal void MarkPassed() => this.passed = true;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        var unresolved = await this.CleanUpAsync();
        if (this.passed && unresolved.Count != 0)
        {
            throw new WorkerIsolationConformanceException($"{name}: the clean-up did not stop {string.Join("; ", unresolved)}.");
        }
    }

    internal IWorkerIsolationBackend Backend(bool fresh = false)
    {
        if (fresh || this.backends.Count == 0)
        {
            this.backends.Add(this.Target.CreateBackend() ??
                throw new WorkerIsolationConformanceException($"{name}: the target created no backend."));
        }

        var backend = this.backends[^1];
        this.Expect(this.epoch is null || backend.EnforcesRecoveryEpoch, "the backend does not enforce the requested recovery epoch");
        return backend;
    }

    internal string Nonce(WorkerIsolationLaunch launch) => this.nonces[launch.Request.LaunchId];

    internal WorkerIsolationLaunch Launch(WorkerConformanceBehavior behavior, bool expired = false)
    {
        var launchId = Guid.NewGuid();
        string nonce = Guid.NewGuid().ToString("N");
        string behaviorName = behavior.ToString().ToLowerInvariant();
        var input = JsonSerializer.SerializeToElement(new Dictionary<string, string>
        {
            ["conformance"] = behaviorName,
            ["nonce"] = nonce,
        });
        var now = this.Target.TimeProvider.GetUtcNow();
        var executable = new ActivatedJobExecutable(new VersionedKey("conformance-" + behaviorName, 1), "conformance",
            WorkerIsolationConformance.Digest("artifact:" + behaviorName), WorkerIsolationConformance.Digest("handler"),
            WorkerIsolationConformance.Digest("input"), WorkerIsolationConformance.Digest("result"));
        var request = new IsolatedWorkerRequest(launchId, new DispatchAddress("conformance", "isolation", 1, Guid.NewGuid()),
            Guid.NewGuid(), "conformance-activation", executable, "conformance-input/v1", "conformance-result/v1", input,
            expired ? now - TimeSpan.FromMinutes(1) : now + this.Target.Timeout + TimeSpan.FromMinutes(5), 1000)
        {
            WorkId = Guid.NewGuid(),
            RecoveryEpoch = this.epoch,
            OperationKey = "conformance:" + launchId.ToString("N", CultureInfo.InvariantCulture),
        };
        var deployment = this.Target.Deployment(behavior, request) ??
            throw new WorkerIsolationConformanceException($"{name}: the target returned no deployment.");
        var launch = new WorkerIsolationLaunch(request, deployment);
        this.nonces[launchId] = nonce;
        this.launches.Add(launch);
        return launch;
    }

    internal IsolatedWorkerObservation Check(IsolatedWorkerObservation observation)
    {
        this.Expect(this.epoch is null || observation.State is IsolatedWorkerState.Missing or IsolatedWorkerState.Unknown ||
            observation.RecoveryEpoch == this.epoch, "the backend returned an observation for a different recovery epoch");
        return observation;
    }

    internal void Expect(bool condition, string breach)
    {
        if (!condition)
        {
            throw new WorkerIsolationConformanceException($"{name}: {breach}.");
        }
    }

    internal async Task<IsolatedWorkerObservation> WaitForAsync(IWorkerIsolationBackend backend, WorkerIsolationLaunch launch,
        IsolatedWorkerState expected)
    {
        var deadline = DateTimeOffset.UtcNow + this.Target.Timeout;
        using var limit = DeadlineScope.Start(this.Token, this.Target.Timeout);
        IsolatedWorkerObservation observed;
        do
        {
            observed = this.Check(await this.BoundedAsync(limit, "a lookup", ct => backend.LookupAsync(launch.Request.LaunchId, ct)));
            if (observed.State == expected)
            {
                return observed;
            }

            bool settled = observed.State is IsolatedWorkerState.Succeeded or IsolatedWorkerState.Failed or IsolatedWorkerState.Stopped;
            if (settled)
            {
                break;
            }

            await this.BoundedAsync(limit, "a wait", async ct =>
            {
                await Task.Delay(this.Target.PollInterval, ct);
                return true;
            });
        }
        while (DateTimeOffset.UtcNow < deadline);

        throw new WorkerIsolationConformanceException($"{name}: the launch reached {observed.State}, not {expected}.");
    }

    internal async Task<IsolatedWorkerObservation> StopAsync(WorkerIsolationLaunch launch, IWorkerIsolationBackend? backend = null)
    {
        var deadline = DateTimeOffset.UtcNow + this.Target.Timeout;
        var stopper = backend ?? this.Backend();
        using var limit = DeadlineScope.Start(this.Token, this.Target.Timeout);
        IsolatedWorkerObservation stopped;
        do
        {
            stopped = this.Check(await this.BoundedAsync(limit, "a stop",
                ct => stopper.StopAsync(launch.Request.LaunchId, this.epoch, AcceptanceProbe.AllowAll, ct)));
            if (stopped.State == IsolatedWorkerState.Stopped)
            {
                this.Expect(stopped.ActualSpend is not null, "the stop reported no actual spend");
                return stopped;
            }

            await this.BoundedAsync(limit, "a wait", async ct =>
            {
                await Task.Delay(this.Target.PollInterval, ct);
                return true;
            });
        }
        while (DateTimeOffset.UtcNow < deadline);

        throw new WorkerIsolationConformanceException($"{name}: the stop reported {stopped.State}, not Stopped.");
    }

    /// <summary>Stops every launch of the run with a separate budget, then disposes every backend.</summary>
    /// <returns>A description of each launch that did not stop.</returns>
    private async Task<IReadOnlyList<string>> CleanUpAsync()
    {
        await using var cleanup = new BackendCleanupScope(this.backends);
        var unresolved = new List<string>();
        if (this.backends.Count == 0)
        {
            return unresolved;
        }

        var backend = this.backends[^1];
        foreach (var launch in this.launches)
        {
            string? problem = await this.StopForCleanUpAsync(backend, launch.Request.LaunchId);
            if (problem is not null)
            {
                unresolved.Add($"launch {launch.Request.LaunchId:D} ({problem})");
            }
        }

        return unresolved;
    }

    private async Task<string?> StopForCleanUpAsync(IWorkerIsolationBackend backend, Guid launchId)
    {
        using var limit = DeadlineScope.Start(CancellationToken.None, this.Target.Timeout);
        IsolatedWorkerState state = IsolatedWorkerState.Unknown;
        try
        {
            while (!limit.Token.IsCancellationRequested)
            {
                state = this.Check(await backend.StopAsync(launchId, this.epoch, AcceptanceProbe.AllowAll, limit.Token)).State;
                if (state == IsolatedWorkerState.Stopped)
                {
                    return null;
                }

                await Task.Delay(this.Target.PollInterval, limit.Token);
            }
        }
        catch (OperationCanceledException error)
        {
            if (limit.Translate(error) is not TimeoutException)
            {
                return $"{error.GetType().Name}: {error.Message}";
            }
        }
        catch (Exception error) when (error is not (OutOfMemoryException or OperationCanceledException))
        {
            return $"{error.GetType().Name}: {error.Message}";
        }

        return $"no Stopped within {this.Target.Timeout}, last {state}";
    }

    private async Task<T> BoundedAsync<T>(DeadlineScope limit, string call, Func<CancellationToken, ValueTask<T>> action)
    {
        try
        {
            return await action(limit.Token);
        }
        catch (OperationCanceledException error) when (limit.IsTimeout(error))
        {
            throw limit.Translate(
                error,
                () => new WorkerIsolationConformanceException($"{name}: {call} did not return within {this.Target.Timeout}.", error));
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct BackendCleanupScope(List<IWorkerIsolationBackend> backends) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            foreach (var backend in backends)
            {
                await DisposeBackendAsync(backend);
            }
        }

        private static async ValueTask DisposeBackendAsync(IWorkerIsolationBackend backend)
        {
            if (backend is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync();
                return;
            }

            if (backend is IDisposable disposable)
            {
                disposable.Dispose();
            }
        }
    }
}
