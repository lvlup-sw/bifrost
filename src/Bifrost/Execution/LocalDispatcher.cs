using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Concurrency;
using Bifrost.Collections;
using Bifrost.Execution.Scheduling;

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>Dispatches explicitly bound jobs through in-process pools.</summary>
/// <remarks>Callers own retries, operation deduplication and workflow supersession. Disposal drains accepted work.</remarks>
public sealed partial class LocalDispatcher : IAsyncDisposable
{
    private static readonly TimeSpan MaximumAttemptTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
    private readonly BoundWorker worker;
    private readonly FrozenDictionary<VersionedKey, DispatchJobContract> jobs;
    private readonly FrozenDictionary<string, LocalPool> pools;
    private readonly FrozenDictionary<string, LocalFairnessBinding> fairness;
    private readonly FrozenDictionary<VersionedKey, CompiledJobRoute> routes;
    private readonly CompiledJobRoute? soleRoute;
    private readonly LocalDependency[] metered;

    /// <summary>Checks the compiled role, worker bindings, and supported deployment policy.</summary>
    /// <param name="manifest">The compiled dispatcher manifest.</param>
    /// <param name="worker">The frozen worker bindings.</param>
    /// <param name="expectedDigest">The graph identity selected by the host.</param>
    /// <param name="limits">The explicit limits for each compiled pool.</param>
    /// <param name="clock">The host clock for admission and virtual time.</param>
    /// <param name="capabilities">The capabilities registered by the host.</param>
    /// <param name="schedules">The explicit typed local schedule bindings when the role declares schedules.</param>
    public LocalDispatcher(DispatcherManifest manifest, BoundWorker worker, string expectedDigest,
        IReadOnlyDictionary<string, LocalPoolLimits> limits, TimeProvider? clock = null,
        IReadOnlySet<string>? capabilities = null, LocalScheduleBindings? schedules = null)
        : this(manifest, worker, expectedDigest, limits, clock, capabilities, schedules, [])
    {
    }

    /// <summary>Checks the compiled role, worker bindings, and supported deployment policy.</summary>
    /// <param name="manifest">The compiled dispatcher manifest.</param>
    /// <param name="worker">The frozen worker bindings.</param>
    /// <param name="expectedDigest">The graph identity selected by the host.</param>
    /// <param name="limits">The explicit limits for each compiled pool.</param>
    /// <param name="clock">The host clock for admission and virtual time.</param>
    /// <param name="capabilities">The capabilities registered by the host.</param>
    /// <param name="schedules">The explicit typed local schedule bindings when the role declares schedules.</param>
    /// <param name="fairness">The explicitly bound fairness projections for keyed local pools.</param>
    public LocalDispatcher(DispatcherManifest manifest, BoundWorker worker, string expectedDigest,
        IReadOnlyDictionary<string, LocalPoolLimits> limits, TimeProvider? clock,
        IReadOnlySet<string>? capabilities, LocalScheduleBindings? schedules, IEnumerable<LocalFairnessBinding> fairness)
    : this(manifest, worker, expectedDigest, limits, clock, capabilities, schedules, fairness, null)
    {
    }

    /// <summary>
    /// Tells whether a dispatcher and a worker belong to one compiled service. A legacy service gives both roles the digest
    /// of its graph, so the two digests are equal. A format 4 program gives each role the digest of its own manifest
    /// (task 2.5), so the two digests differ. When either header carries the digest of its own manifest, both must:
    /// that proves that neither manifest was changed after it was compiled, and the job contracts of the two manifests
    /// are then compared one by one. A format 4 role with a legacy role is a mismatch.
    /// </summary>
    private static bool SameService(DispatcherManifest dispatcher, WorkerManifest worker)
    {
        if (!StringComparer.Ordinal.Equals(dispatcher.Header.ServiceKey, worker.Header.ServiceKey))
        {
            return false;
        }

        bool ownDispatcher = RoleArtifacts.CarriesOwnDigest(dispatcher);
        bool ownWorker = RoleArtifacts.CarriesOwnDigest(worker);
        return ownDispatcher || ownWorker
            ? ownDispatcher && ownWorker
            : StringComparer.Ordinal.Equals(dispatcher.Header.GraphDigest, worker.Header.GraphDigest);
    }

    internal LocalDispatcher(DispatcherManifest manifest, BoundWorker worker, string expectedDigest,
        IReadOnlyDictionary<string, LocalPoolLimits> limits, TimeProvider? clock, IReadOnlySet<string>? capabilities,
        LocalScheduleBindings? schedules, IEnumerable<LocalFairnessBinding> fairness, TimeSpan? receiptLifetime)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(worker);
        ArgumentNullException.ThrowIfNull(limits);
        ExecutionRole.Require(manifest.Header, ServiceRole.Dispatcher, expectedDigest, capabilities);
        if (!SameService(manifest, worker.Manifest))
        {
            throw new InvalidOperationException("The dispatcher and worker must belong to the same compiled service.");
        }

        if ((!manifest.Schedules.IsDefaultOrEmpty && schedules is null) ||
            (schedules is not null && !schedules.Matches(manifest)))
        {
            throw new NotSupportedException("Local schedule delivery requires explicit bindings for this dispatcher graph.");
        }

        this.jobs = manifest.Jobs.ToFrozenDictionary(job => job.Key);
        ArgumentNullException.ThrowIfNull(fairness);
        this.fairness = fairness.ToFrozenDictionary(binding => binding.Pool, StringComparer.Ordinal);
        var workerJobs = worker.Manifest.Jobs.ToImmutableDictionary(job => job.Key);
        var availablePools = manifest.Pools.Select(pool => pool.Key).ToImmutableHashSet(StringComparer.Ordinal);
        if (limits.Count != availablePools.Count || this.jobs.Count != workerJobs.Count)
        {
            throw new InvalidOperationException("The deployment and worker binding must cover the declared pools and jobs exactly.");
        }

        foreach (var job in this.jobs.Values)
        {
            if (!availablePools.Contains(job.Pool) || !workerJobs.TryGetValue(job.Key, out var handler) ||
                !StringComparer.Ordinal.Equals(job.InputSchema, handler.InputSchema) ||
                (RoleArtifacts.CarriesOwnDigest(manifest) && job.ResultSchema is null) ||
                (job.ResultSchema is not null && !StringComparer.Ordinal.Equals(job.ResultSchema, handler.ResultSchema)))
            {
                throw new InvalidOperationException("The dispatcher job route or worker schema does not match.");
            }

            if (job.Batch != handler.Batch || (job.Batch is not null &&
                (!manifest.Header.RequiredCapabilities.Contains(BatchPolicy.Capability) || this.fairness.ContainsKey(job.Pool) ||
                 (job.Batch.FlushBeforeDeadline > TimeSpan.Zero && !manifest.Header.RequiredCapabilities.Contains(BatchPolicy.DeadlineCapability)))))
                throw new ArgumentException("Batch jobs require matching roles and a pool without an item-level fairness key.", nameof(manifest));

            if (job.OperationDependencies.IsDefault != handler.OperationDependencies.IsDefault ||
                (!job.OperationDependencies.IsDefault && (job.OperationDependencies.IsEmpty ||
                    job.OperationDependencies.Contains(job.Dependency!) ||
                    !job.OperationDependencies.SequenceEqual(handler.OperationDependencies) ||
                    !manifest.Header.RequiredCapabilities.Contains(OperationDependency.Capability) ||
                    !worker.Manifest.Header.RequiredCapabilities.Contains(OperationDependency.Capability))))
            {
                throw new ArgumentException("Both roles must support metering and declare the same operations, distinct from launch.", nameof(manifest));
            }

            if (job.ReceiptRetention is { } required && (receiptLifetime is null || required > receiptLifetime))
            {
                throw new NotSupportedException("Local dispatch requires a sufficient receipt retention policy.");
            }
        }

        this.worker = worker;
        var actualClock = clock ?? TimeProvider.System;
        this.batchClock = actualClock;
        var dependencyGate = new Lock();
        var dependencies = new Dictionary<string, (int Limit, LocalDependency Permit)>(StringComparer.Ordinal);
        var sharedMemoizer = new InMemoryAttemptStepMemoizer();
        this.StepMemoizer = sharedMemoizer;
        var quotas = new Dictionary<string, LocalOperationQuota>(StringComparer.Ordinal);
        foreach (var pool in manifest.Pools)
        {
            var configured = this.CheckLimits(pool, limits);
            var required = this.jobs.Values.Where(pool, static (pool, job) => job.Pool == pool.Key && !job.OperationDependencies.IsDefaultOrEmpty)
                .SelectMany(job => job.OperationDependencies).ToHashSet(StringComparer.Ordinal);
            if (!required.SetEquals(configured.OperationQuotas?.Keys ?? []))
            {
                throw new ArgumentException($"Pool '{pool.Key}' requires an exact quota for each operation dependency.", nameof(limits));
            }

            foreach (var name in required)
            {
                var quota = configured.OperationQuotas![name];
                ArgumentNullException.ThrowIfNull(quota);
                quota.Validate();
                if (quotas.TryGetValue(name, out var existing) && quota != existing)
                    throw new ArgumentException($"Pools disagree on the quota for '{name}'.", nameof(limits));
                quotas[name] = quota;
                if (dependencies.ContainsKey(name))
                {
                    continue;
                }

                dependencies.Add(name, (quota.MaximumConcurrent,
                    new LocalDependency(quota.MaximumConcurrent, dependencyGate, actualClock, quota)));
            }
        }

        var operations = quotas.Count > 0 ? new LocalOperations(sharedMemoizer) : null;
        var pools = new Dictionary<string, LocalPool>(StringComparer.Ordinal);
        foreach (var pool in manifest.Pools)
        {
            pools.Add(pool.Key, this.CreatePool(pool, limits, actualClock, dependencies, dependencyGate, sharedMemoizer));
        }

        this.metered = dependencies.Values.Select(static item => item.Permit).ToArray();
        this.pools = pools.ToFrozenDictionary(StringComparer.Ordinal);
        if (this.fairness.Keys.Any(pool => !this.pools.ContainsKey(pool)))
        {
            throw new ArgumentException("A fairness projection names an unknown dispatcher pool.", nameof(fairness));
        }

        var probe = new LocalDispatchRequest<object?>("probe", Guid.Empty, new("probe"), default, null);
        var compiledRoutes = new Dictionary<VersionedKey, CompiledJobRoute>(this.jobs.Count);
        foreach (var job in this.jobs.Values)
        {
            var route = new CompiledJobRoute(
                job.Pool,
                this.pools[job.Pool],
                this.fairness.GetValueOrDefault(job.Pool),
                !ReferenceEquals(this.worker.ApplyBudget(job.Key, probe), probe));
            if (!job.OperationDependencies.IsDefaultOrEmpty)
            {
                route.Operations = operations;
                route.Resources = ResolveResources(job.OperationDependencies, dependencies);
            }

            compiledRoutes.Add(job.Key, route);
        }

        this.routes = compiledRoutes.ToFrozenDictionary();
        this.soleRoute = this.routes.Count == 1 && this.routes.Values[0].Operations is null ? this.routes.Values[0] : null;
    }

    private static FrozenDictionary<string, LocalDependency> ResolveResources(
        ImmutableArray<string> names, Dictionary<string, (int Limit, LocalDependency Permit)> dependencies)
    {
        var resources = new Dictionary<string, LocalDependency>(names.Length, StringComparer.Ordinal);
        foreach (var name in names)
        {
            resources[name] = dependencies[name].Permit;
        }

        return resources.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private LocalPool CreatePool(
        PoolDefinition pool,
        IReadOnlyDictionary<string, LocalPoolLimits> limits,
        TimeProvider actualClock,
        Dictionary<string, (int Limit, LocalDependency Permit)> dependencies,
        Lock dependencyGate,
        InMemoryAttemptStepMemoizer sharedMemoizer)
    {
        var configured = limits[pool.Key];
        var topology = pool.Ordering == PoolOrdering.TenantRotationRelaxedPriority
            ? new RelaxedDispatchTopology(Environment.ProcessorCount, configured.RelaxedStripeCount)
            : null;
        var required = this.jobs.Values.Where(pool, static (pool, job) => job.Pool == pool.Key && job.Dependency is not null).ToArray();
        var declared = configured.DependencyLimits;
        if (required.Select(job => job.Dependency!).Distinct(StringComparer.Ordinal).Count() != (declared?.Count ?? 0))
        {
            throw new ArgumentException($"Pool '{pool.Key}' must configure each compiled dependency.", nameof(limits));
        }

        var permits = new Dictionary<VersionedKey, LocalDependency>();
        foreach (var job in required)
        {
            var name = job.Dependency!;
            if (declared is null || !declared.TryGetValue(name, out int limit) || limit <= 0)
            {
                throw new ArgumentException($"Pool '{pool.Key}' needs a positive limit for dependency '{name}'.", nameof(limits));
            }

            if (!dependencies.TryGetValue(name, out var shared))
            {
                dependencies.Add(name, (limit, new LocalDependency(limit, dependencyGate, actualClock, null)));
                shared = dependencies[name];
            }
            else if (shared.Limit != limit)
            {
                throw new ArgumentException($"Pools disagree on the service limit for dependency '{name}'.", nameof(limits));
            }

            permits.Add(job.Key, shared.Permit);
        }

        var inline = configured.OperationQuotas?.Keys.Select(dependencies, static (dependencies, name) => dependencies[name].Permit) ?? [];
        return RegisterPool(new LocalPool(pool.PerTenantConcurrency, configured, actualClock, topology, pool.Ordering,
            permits.Count == 0 && configured.OperationQuotas is not { Count: > 0 } ? new Lock() : dependencyGate, permits, sharedMemoizer),
            permits.Values.Concat(inline));
    }

    private static LocalPool RegisterPool(LocalPool local, IEnumerable<LocalDependency> dependencies)
    {
        foreach (var permit in dependencies.Distinct())
        {
            permit.Register(local);
        }

        return local;
    }

    /// <summary>Gets the shared in-process sub-step memoizer attached to every local job attempt context.</summary>
    public IAttemptStepMemoizer StepMemoizer { get; }

    /// <summary>Attempts to admit one request without waiting for a pending slot.</summary>
    /// <typeparam name="TRequest">Input type.</typeparam>
    /// <typeparam name="TResult">Result type.</typeparam>
    /// <param name="job">The exact compiled job handle.</param>
    /// <param name="request">The trusted dispatch data.</param>
    /// <param name="cancellationToken">Cancels queued or running work.</param>
    /// <returns>The admission disposition and an optional typed completion ticket.</returns>
    public LocalAdmission<TResult> TryDispatch<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);

        return this.Dispatch(job, request, null, cancellationToken);
    }

    /// <summary>Attempts to admit one request without waiting, returning a pooled value-task ticket when eligible.</summary>
    /// <typeparam name="TRequest">Input type.</typeparam>
    /// <typeparam name="TResult">Result type.</typeparam>
    /// <param name="job">The exact compiled job handle.</param>
    /// <param name="request">The trusted dispatch data.</param>
    /// <param name="cancellationToken">Cancels queued or running work.</param>
    /// <returns>The admission disposition and a single-consumption typed value ticket when accepted.</returns>
    public LocalValueAdmission<TResult> TryDispatchValue<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken = default)
    {
        if (this.batchesClosed) return new(LocalAdmissionOutcome.Stopped);
        var (route, key, handler) = this.Prepare(job, request);
        if (route.HasRetry)
        {
            request = this.worker.ApplyBudget(job.Key, request);
        }

        if (request.AttemptTimeout is null && request.HandlerRetry is null &&
            !route.Pool.HasTerminalTransitions)
        {
            var valueAdmission = route.Pool.AdmitValue(job.Key, request, key, handler, route.GetValueSlab<TRequest, TResult>(), cancellationToken);
            ExecutionTelemetry.ObserveAdmission(request.Class, valueAdmission.Outcome);
            return valueAdmission;
        }

        var fallback = route.Pool.Admit(job.Key, request, key, handler, cancellationToken, null, null,
            route.Pool.Observer?.CapturePayload(request.Input) ?? default);
        ExecutionTelemetry.ObserveAdmission(request.Class, fallback.Outcome);
        return fallback.Ticket is { } ticket
            ? new(fallback.Outcome, new(ticket.WorkId, new ValueTask<TResult>(ticket.Completion)))
            : new(fallback.Outcome);
    }

    /// <summary>Retains a frozen typed command for operator replacement of work cancelled before its handler ran.</summary>
    public LocalAdmission<TResult> TryDispatchRetained<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, JsonTypeInfo<TRequest> metadata, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(request);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(request.Input, metadata);
        if (bytes.Length > 1_048_576)
        {
            throw new ArgumentException("A retained local command must fit within one MiB.", nameof(request));
        }

        var command = new RetainedCommand<TRequest>(
            request with { Input = default!, ResultSnapshot = null }, request.EffectId ?? request.InvocationId, bytes, metadata);
        return this.Dispatch(job, request with { Input = command.ReadInput() }, command.Restore, cancellationToken);
    }

    private sealed class RetainedCommand<TRequest>(
        LocalDispatchRequest<TRequest> original, Guid effect, byte[] bytes, JsonTypeInfo<TRequest> metadata)
    {
        internal TRequest ReadInput() => JsonSerializer.Deserialize(bytes, metadata)!;

        internal LocalDispatchRequest<TRequest> Restore() => original with
        {
            InvocationId = Guid.NewGuid(),
            EffectId = effect,
            Input = this.ReadInput(),
        };
    }

    private LocalAdmission<TResult> Dispatch<TRequest, TResult>(TypedJob<TRequest, TResult> job, LocalDispatchRequest<TRequest> request,
        Func<LocalDispatchRequest<TRequest>>? restore, CancellationToken cancellationToken)
    {
        if (this.batchesClosed) return new(LocalAdmissionOutcome.Stopped);
        var (route, key, handler) = this.Prepare(job, request);
        if (route.HasRetry)
        {
            request = this.worker.ApplyBudget(job.Key, request);
        }

        var admission = route.Pool.Admit(job.Key, request, key, handler, cancellationToken, restore, null,
            route.Pool.Observer?.CapturePayload(request.Input) ?? default);
        ExecutionTelemetry.ObserveAdmission(request.Class, admission.Outcome);
        return admission;
    }

    /// <summary>Waits for a pending slot until the request deadline, cancellation or pool shutdown.</summary>
    /// <remarks>Each pool can hold up to its configured pending capacity in waiting producers.
    /// Pools with explicit priority admission always return immediately. Further callers receive the current full disposition. Accepted tickets retain the caller's cancellation token.</remarks>
    public ValueTask<LocalAdmission<TResult>> DispatchAsync<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        if (this.batchesClosed) return new(new LocalAdmission<TResult>(LocalAdmissionOutcome.Stopped));
        return this.DispatchAcceptedAsync(job, request, cancellationToken);
    }

    internal ValueTask<LocalAdmission<TResult>> DispatchAcceptedAsync<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken)
    {
        var (route, key, handler) = this.Prepare(job, request);
        if (route.HasRetry)
        {
            request = this.worker.ApplyBudget(job.Key, request);
        }

        var pending = route.Pool.AdmitAsync(job.Key, request, key, handler, cancellationToken,
            route.Pool.Observer?.CapturePayload(request.Input) ?? default);
        if (pending.IsCompletedSuccessfully)
        {
            var immediate = pending.Result;
            ExecutionTelemetry.ObserveAdmission(request.Class, immediate.Outcome);
            return new(immediate);
        }

        return ObserveSlowAsync(pending, request.Class);
    }

    /// <summary>Waits for a pending slot until the request deadline, cancellation or pool shutdown, returning a value-task ticket.</summary>
    /// <typeparam name="TRequest">Input type.</typeparam>
    /// <typeparam name="TResult">Result type.</typeparam>
    /// <param name="job">The exact compiled job handle.</param>
    /// <param name="request">The trusted dispatch data.</param>
    /// <param name="cancellationToken">Cancels waiting, queued or running work.</param>
    /// <returns>The admission disposition and a single-consumption typed value ticket when accepted.</returns>
    public ValueTask<LocalValueAdmission<TResult>> DispatchValueAsync<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken = default)
    {
        if (this.batchesClosed) return new(new LocalValueAdmission<TResult>(LocalAdmissionOutcome.Stopped));
        var (route, key, handler) = this.Prepare(job, request);
        if (route.HasRetry)
        {
            request = this.worker.ApplyBudget(job.Key, request);
        }

        if (request.AttemptTimeout is null && request.HandlerRetry is null &&
            !route.Pool.HasTerminalTransitions)
        {
            var fastPending = route.Pool.AdmitValueAsync(job.Key, request, key, handler, route.GetValueSlab<TRequest, TResult>(), cancellationToken);
            if (fastPending.IsCompletedSuccessfully)
            {
                var immediateValue = fastPending.Result;
                ExecutionTelemetry.ObserveAdmission(request.Class, immediateValue.Outcome);
                return new(immediateValue);
            }

            return ObserveValueSlowAsync(fastPending, request.Class);
        }

        var pending = route.Pool.AdmitAsync(job.Key, request, key, handler, cancellationToken,
            route.Pool.Observer?.CapturePayload(request.Input) ?? default);
        if (pending.IsCompletedSuccessfully)
        {
            var immediate = pending.Result;
            ExecutionTelemetry.ObserveAdmission(request.Class, immediate.Outcome);
            return new(immediate.Ticket is { } ticket
                ? new LocalValueAdmission<TResult>(immediate.Outcome, new(ticket.WorkId, new ValueTask<TResult>(ticket.Completion)))
                : new LocalValueAdmission<TResult>(immediate.Outcome));
        }

        return WrapSlowValueAsync(pending, request.Class);
    }

    private static async ValueTask<LocalValueAdmission<TResult>> ObserveValueSlowAsync<TResult>(
        ValueTask<LocalValueAdmission<TResult>> pending, PoolWorkClass workClass)
    {
        var admission = await pending;
        ExecutionTelemetry.ObserveAdmission(workClass, admission.Outcome);
        return admission;
    }

    private static async ValueTask<LocalValueAdmission<TResult>> WrapSlowValueAsync<TResult>(
        ValueTask<LocalAdmission<TResult>> pending, PoolWorkClass workClass)
    {
        var admission = await pending;
        ExecutionTelemetry.ObserveAdmission(workClass, admission.Outcome);
        return admission.Ticket is { } ticket
            ? new(admission.Outcome, new(ticket.WorkId, new ValueTask<TResult>(ticket.Completion)))
            : new(admission.Outcome);
    }

    private static async ValueTask<LocalAdmission<TResult>> ObserveSlowAsync<TResult>(
        ValueTask<LocalAdmission<TResult>> pending, PoolWorkClass workClass)
    {
        var admission = await pending;
        ExecutionTelemetry.ObserveAdmission(workClass, admission.Outcome);
        return admission;
    }

    private (CompiledJobRoute Route, string Key, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> Handler)
        Prepare<TRequest, TResult>(TypedJob<TRequest, TResult> job, LocalDispatchRequest<TRequest> request)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Tenant);
        ArgumentNullException.ThrowIfNull(request.Operation);
        if (request.InvocationId == Guid.Empty || request.EffectId == Guid.Empty ||
            request.Class is not (PoolWorkClass.Batch or PoolWorkClass.Interactive or PoolWorkClass.Default) || request.Generation is < 1 or > 9007199254740991 ||
            request.Tenant.Contains('\0') || (request.Tenant.Length > 170 && Encoding.UTF8.GetByteCount(request.Tenant) > 512) ||
            (request.Scope is { } scope && (string.IsNullOrWhiteSpace(scope) || scope.Contains('\0') || (scope.Length > 170 && Encoding.UTF8.GetByteCount(scope) > 512))))
        {
            throw new ArgumentException("Dispatch requires a valid tenant, optional workflow scope, generation, invocation, effect identity and supported class.", nameof(request));
        }

        if (request.AttemptTimeout is { } timeout && (timeout <= TimeSpan.Zero || timeout > MaximumAttemptTimeout))
        {
            throw new ArgumentOutOfRangeException(nameof(request), "The local attempt timeout must be positive and fit a timer.");
        }

        if (this.soleRoute is { } only && request.ActivationId is null && request.Executable is null &&
            Volatile.Read(ref only.CachedUnactivated) is { } soleCached && ReferenceEquals(soleCached.Job, job))
        {
            string soleKey = only.Fairness is { } soleFairness ? soleFairness.Select(request.Input) : string.Empty;
            var soleHandler = (Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>>)soleCached.Handler;
            return (only, soleKey, soleHandler);
        }

        if (!this.routes.TryGetValue(job.Key, out var route))
        {
            throw new InvalidOperationException("The dispatcher has no route for this job version.");
        }

        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler;
        if (request.ActivationId is null && request.Executable is null &&
            Volatile.Read(ref route.CachedUnactivated) is { } cached && ReferenceEquals(cached.Job, job))
        {
            handler = (Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>>)cached.Handler;
        }
        else
        {
            this.worker.RequireActivation(job, request.ActivationId, request.Executable);
            handler = this.worker.Resolve(job);
            if (request.ActivationId is null && request.Executable is null)
            {
                Volatile.Write(ref route.CachedUnactivated, new(job, handler));
            }
        }

        string key = route.Fairness is { } binding ? binding.Select(request.Input) : string.Empty;
        if (route.Operations is { } operations)
            handler = operations.Bind(route.Resources!, handler, route.Pool, key);
        return (route, key, handler);
    }

    /// <summary>Finds the history-enabled compiled pool for the selected service and job.</summary>
    public string? FindManagedPool(string service, VersionedKey job) =>
        this.worker.Manifest.Header.ServiceKey == service && this.routes.TryGetValue(job, out var route) && route.Pool.HasHistory
            ? route.PoolKey : null;

    /// <summary>Reads retained state counts across jobs for an authorized tenant in this process.</summary>
    public LocalWorkCounts ReadWorkCounts(string pool, string tenant) => this[pool].TenantCounts(tenant);

    /// <summary>Returns retained work in admission-time and work-ID order, or null if the cursor was evicted.</summary>
    public IReadOnlyList<LocalWorkSnapshot>? SearchAdmissions(string pool, string tenant, LocalWorkQuery query,
        string? scope, long generation, Guid? afterWorkId, int limit, bool newestFirst) =>
        this[pool].SearchAdmissions(tenant, query, scope, generation, afterWorkId, limit, newestFirst);

    /// <summary>Gets the effective relaxed priority topology for a compiled pool, if enabled.</summary>
    public RelaxedDispatchTopology? GetRelaxedTopology(string pool) => this[pool].Topology;

    /// <summary>Gets the trusted in-process observer when configured for this pool.</summary>
    public LocalPoolObserver? GetPoolObserver(string pool) => this[pool].Observer;

    /// <summary>Reads current execution identities and retiring capacity for an observed pool in this trusted host.</summary>
    public LocalWorkerSnapshot? ReadPoolWorkers(string pool) => this[pool].ReadWorkers();

    /// <summary>Retires the named observed slot after its current assignment and lowers the pool target once.</summary>
    public bool TryRetirePoolWorker(string pool, Guid workerId) => this[pool].TryRetireWorker(workerId);

    /// <summary>Reads the target and current active worker slots for the exact compiled pool key.</summary>
    public LocalPoolConcurrency ReadPoolConcurrency(string pool) => this[pool].ReadConcurrency();

    /// <summary>Reads the retained status and transitions for an authorized tenant and pool.</summary>
    public LocalWorkSnapshot? FindWork(string pool, string tenant, Guid workId) => this[pool].FindWork(tenant, workId);

    /// <summary>Stops an exact queued work revision for a trusted operator, or replays its retained decision.</summary>
    public LocalWorkSnapshot? StopQueuedWork(string pool, string tenant, Guid workId, LocalWorkDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this[pool].StopQueuedWork(tenant, workId, decision);
    }

    /// <summary>Reissues a frozen command only when the original was cancelled before execution. Exact replay returns the same child.</summary>
    public LocalWorkReplacement? RerunStoppedWork(string pool, string tenant, Guid workId, LocalWorkDecision decision) =>
        this.TryRerunStoppedWork(pool, tenant, workId, decision).Replacement;

    /// <summary>Replays a retained unstarted command, reporting full, expired, conflict or ineligible distinctly.</summary>
    public LocalWorkRerunResult TryRerunStoppedWork(string pool, string tenant, Guid workId, LocalWorkDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this[pool].RerunStoppedWork(tenant, workId, decision);
    }

    /// <summary>Pages through retained local work in an authorized tenant and pool.</summary>
    public LocalWorkPage SearchWork(string pool, string tenant, LocalWorkQuery query, int limit = 50, LocalWorkCursor? cursor = null) =>
        this[pool].SearchWork(tenant, query, limit, cursor);

    /// <summary>Reads queued work across classes for a trusted tenant and compiled pool.</summary>
    public int ReadTenantPending(string pool, string tenant)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this[pool].ReadTenantPending(tenant);
    }

    /// <summary>Finds aggregate health for an exact compiled pool key.</summary>
    public LocalPoolHealthSnapshot? FindPoolHealth(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        if (!this.pools.TryGetValue(pool, out var queue)) return null;
        var health = queue.ReadHealth();
        return this.batchesClosed ? health with { Accepting = false } : health;
    }

    /// <summary>Sets the active concurrency target for the exact compiled local pool.</summary>
    /// <param name="pool">The compiled pool key.</param>
    /// <param name="target">The target from zero through the configured ceiling.</param>
    /// <remarks>Only the trusted local host should call this method. Lowering the target lets active work finish and
    /// leaves pending work queued. A zero target holds queued attempts and suspends autoscaling until the target
    /// increases or the dispatcher drains.</remarks>
    public void SetPoolConcurrencyTarget(string pool, int target) => this[pool].SetConcurrencyTarget(target);

    /// <summary>Abandons queued admissions, signals active handlers and waits for those handlers to exit.</summary>
    /// <remarks>Cancelling the wait leaves the abort in progress. Repeated calls join the same termination.</remarks>
    public Task AbortAsync(CancellationToken cancellationToken = default) =>
        Task.WhenAll(Task.WhenAll(this.pools.Values.Select(pool => pool.AbortAsync())), this.DisposeBatchQueuesAsync()).WaitAsync(cancellationToken);

    /// <summary>Stops admitting new work and waits for previously accepted attempts to settle.</summary>
    /// <returns>A task that completes when all pools have drained.</returns>
    public async ValueTask DisposeAsync()
    {
        try
        {
            var batches = this.DisposeBatchQueuesAsync();
            await batches.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await Task.WhenAll(batches, TrackedLoopOwner.DisposeAllAsync(this.pools.Values));
        }
        finally
        {
            foreach (var resource in this.metered) resource.Dispose();
        }
    }

    internal Task WaitForIdleAsync(CancellationToken cancellationToken) =>
        Task.WhenAll(this.pools.Values.Select(cancellationToken, static (cancellationToken, pool) => pool.WaitForIdleAsync(cancellationToken)));

    internal int ReadRetainedTenantCount(string pool) => this[pool].ReadRetainedTenantCount();

    internal void EvaluatePoolAutoscaling(string pool) => this[pool].EvaluateAutoscaling();

    internal int ReadLiveGrants(string pool) => this[pool].CurrentLiveGrants;

    internal LocalPool GetPoolForTest(string pool) => this[pool];

    /// <summary>Borrows a compiled pool. Its lifetime belongs to this dispatcher.</summary>
    private LocalPool this[string pool]
    {
        get
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(pool);
            return this.pools.TryGetValue(pool, out var queue)
                ? queue
                : throw new ArgumentException("The dispatcher has no compiled pool with this key.", nameof(pool));
        }
    }

    private LocalPoolLimits CheckLimits(PoolDefinition pool, IReadOnlyDictionary<string, LocalPoolLimits> limits)
    {
        if (pool.Ordering is not (PoolOrdering.FirstInFirstOut or PoolOrdering.PoolWidePriority or PoolOrdering.TenantRotation or PoolOrdering.TenantRotationRelaxedPriority) || pool.Tenant is not null)
        {
            throw new NotSupportedException("Local dispatch requires trusted ingress tenancy and a supported ordering policy.");
        }

        if (!limits.TryGetValue(pool.Key, out var configured) || configured.Pending < pool.MinimumCapacity ||
            configured.Pending > pool.MaximumCapacity || configured.Pending <= 0 || configured.PendingPerTenant <= 0 ||
            configured.TerminalHistoryCapacity < 0 || configured.BatchPendingPerTenant is <= 0 || configured.BatchPendingPerTenant > configured.PendingPerTenant ||
            configured.PendingPerTenant > configured.Pending || configured.Concurrency <= 0 || pool.PerTenantConcurrency <= 0 ||
            configured.BatchPenalty < TimeSpan.Zero || configured.BatchPenalty > TimeSpan.FromDays(365) ||
            configured.InteractiveBoost < TimeSpan.Zero || configured.InteractiveBoost > TimeSpan.FromDays(365))
        {
            throw new ArgumentException($"Pool '{pool.Key}' is missing valid deployment limits.", nameof(limits));
        }

        if (configured.PriorityAdmission is { } priority)
        {
            if (pool.Ordering is not (PoolOrdering.PoolWidePriority or PoolOrdering.TenantRotationRelaxedPriority) || pool.FairnessKey is not null)
            {
                throw new ArgumentException("Priority admission requires explicit exact or relaxed priority ordering without a fairness key.", nameof(limits));
            }

            priority.Validate();
        }

        bool relaxed = pool.Ordering == PoolOrdering.TenantRotationRelaxedPriority;
        if (configured.RelaxedStripeCount is not null && !relaxed)
        {
            throw new ArgumentException("Stripe sizing requires a compiled relaxed priority pool.", nameof(limits));
        }

        var binding = this.fairness.GetValueOrDefault(pool.Key);
        if ((pool.FairnessKey is null) != (binding is null) || (binding is null) != (configured.FairnessKey is null) ||
            (pool.FairnessKey is { } contract && (!binding!.Matches(contract) ||
                this.jobs.Values.Any((pool, contract), static (state, job) => job.Pool == state.pool.Key && !state.contract.InputSchemas.SequenceEqual([job.InputSchema])))))
        {
            throw new ArgumentException("The dispatcher needs a matching fairness projection and key limits for each keyed pool.", nameof(limits));
        }

        if (configured.FairnessKey is { } key && (key.Pending <= 0 || key.Concurrency <= 0 ||
            key.Pending > configured.PendingPerTenant || key.Concurrency > pool.PerTenantConcurrency))
        {
            throw new ArgumentException("Fairness-key limits must be positive and within the tenant limits.", nameof(limits));
        }

        if (configured.Capacity is { } policy)
        {
            if (pool.Ordering != PoolOrdering.TenantRotation)
                throw new ArgumentException("Tenant capacity requires exact tenant rotation.", nameof(limits));
            var plan = new CapacityPlan(policy, configured.Concurrency, pool.PerTenantConcurrency, configured.FairnessKey?.Concurrency);
            if (configured.Autoscaling?.MinimumConcurrency < plan.Minimum)
                throw new ArgumentException("Autoscaling cannot reduce the pool below its guarantees.", nameof(limits));
        }

        configured.Autoscaling?.Validate(configured.Concurrency);
        return configured;
    }

    private sealed record CachedUnactivatedRoute(object Job, Delegate Handler);

    private sealed class CompiledJobRoute(string poolKey, LocalPool pool, LocalFairnessBinding? fairness, bool hasRetry)
    {
        internal string PoolKey { get; } = poolKey;

        internal LocalPool Pool { get; } = pool;

        internal LocalFairnessBinding? Fairness { get; } = fairness;

        internal bool HasRetry { get; } = hasRetry;

        internal LocalOperations? Operations { get; set; }

        internal FrozenDictionary<string, LocalDependency>? Resources { get; set; }

        internal CachedUnactivatedRoute? CachedUnactivated;

        private object? valueSlab;

        internal object GetValueSlab<TRequest, TResult>()
        {
            if (Volatile.Read(ref this.valueSlab) is { } existing)
            {
                return existing;
            }

            var created = LocalPool.CreateValueSlab<TRequest, TResult>();
            return Interlocked.CompareExchange(ref this.valueSlab, created, null) ?? created;
        }
    }
}
