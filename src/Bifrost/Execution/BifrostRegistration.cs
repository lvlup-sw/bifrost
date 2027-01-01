using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Collections;
using Bifrost.Services.Routes;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Bifrost.Execution.Portable;
using Bifrost.Execution.Scheduling;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>Composes the declared job catalog with application-owned typed handlers and authorization.</summary>
public static class BifrostRegistration
{
    /// <summary>Registers a producer for an installed store. The application supplies its authenticated scoped principal.</summary>
    public static IServiceCollection AddBifrostJobClient(this IServiceCollection services, JsonSerializerOptions serializers)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(serializers);
        var effective = Bifrost.Buffers.BifrostJsonOptions.EnsureRelaxedEscaping(serializers);
        services.TryAddScoped<IJobStartTransport, ScopedJobTransport>();
        services.TryAddScoped<IJobClient>(ServiceFactory.Bind(effective, static (provider, options) => new JobClient(provider.GetRequiredService<IJobStartTransport>(), options)));
        return services;
    }

    /// <summary>Registers a producer for an installed store with the application's source-generated JSON metadata.</summary>
    public static IServiceCollection AddBifrostJobClient(this IServiceCollection services, JsonSerializerContext serializers)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        return services.AddBifrostJobClient(serializers.Options);
    }

    /// <summary>Uses the same compiled service graph and application JSON metadata for all producer bindings.</summary>
    public static BifrostServiceBuilder AddBifrost(this IServiceCollection services, CompiledService compiled, JsonSerializerOptions serializers)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(serializers);
        return new(services, compiled, serializers);
    }

    /// <summary>Uses the compiled service graph with the application's source-generated JSON metadata.</summary>
    public static BifrostServiceBuilder AddBifrost(this IServiceCollection services, CompiledService compiled, JsonSerializerContext serializers)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        return services.AddBifrost(compiled, serializers.Options);
    }
}

/// <summary>Configures the in-process dispatcher and worker of one compiled service.</summary>
/// <remarks>Every pool starts from the limits its declaration compiles to. Change only what the deployment needs.</remarks>
public sealed class LocalExecutionOptions
{
    private readonly List<(string Pool, Func<LocalPoolLimits, LocalPoolLimits> Configure)> pools = [];

    /// <summary>Gets or sets how many delivery keys keep their receipts. The default is 4096.</summary>
    public int ReceiptCapacity { get; set; } = 4096;

    /// <summary>Gets or sets how long a receipt stays readable. The default is one hour; expired keys stay reserved until the host exits.</summary>
    public TimeSpan ReceiptLifetime { get; set; } = TimeSpan.FromHours(1);

    /// <summary>Gets or sets the typed schedule bindings. When unset, the bindings generated for the service catalog are used.</summary>
    public LocalScheduleBindings? Schedules { get; set; }

    /// <summary>Gets the capabilities this host provides to the compiled roles.</summary>
    public ISet<string> Capabilities { get; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Gets or sets where preflight diagnostics say the registration came from, such as <see cref="HostConfigurationSource.CSharp"/>.</summary>
    public HostConfigurationSource? Source { get; set; }

    /// <summary>Adjusts the limits of a declared pool, starting from its compiled defaults.</summary>
    /// <param name="pool">The pool as the service catalog declares it.</param>
    /// <param name="configure">Returns the limits to use, typically a <see langword="with"/> copy of the defaults it receives.</param>
    /// <returns>The same options.</returns>
    public LocalExecutionOptions ConfigurePool(Pool pool, Func<LocalPoolLimits, LocalPoolLimits> configure)
    {
        ArgumentNullException.ThrowIfNull(pool);
        return this.ConfigurePool(pool.Key, configure);
    }

    /// <summary>Adjusts the limits of a pool declared in a portable service, starting from its compiled defaults.</summary>
    /// <param name="poolKey">The portable pool key.</param>
    /// <param name="configure">Returns the limits to use, typically a <see langword="with"/> copy of the defaults it receives.</param>
    /// <returns>The same options.</returns>
    public LocalExecutionOptions ConfigurePool(string poolKey, Func<LocalPoolLimits, LocalPoolLimits> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(poolKey);
        ArgumentNullException.ThrowIfNull(configure);
        this.pools.Add((poolKey, configure));
        return this;
    }

    internal Dictionary<string, LocalPoolLimits> ResolvePools(CompiledService service)
    {
        var limits = service.Dispatcher.Pools.ToDictionary(pool => pool.Key, pool => new LocalPoolLimits
        {
            Pending = pool.Capacity,
            PendingPerTenant = pool.Capacity,
            Concurrency = BifrostServiceBuilder.ResolveDefaultPoolConcurrency(pool, Environment.ProcessorCount),
            TerminalHistoryCapacity = this.ReceiptCapacity,
        }, StringComparer.Ordinal);
        foreach (var (pool, configure) in this.pools)
        {
            if (!limits.TryGetValue(pool, out var current))
            {
                throw new InvalidOperationException($"The compiled service declares no pool '{pool}'.");
            }

            limits[pool] = configure(current) ?? throw new InvalidOperationException($"The limits configured for pool '{pool}' are null.");
        }

        return limits;
    }
}

/// <summary>Registers execution roles for one compiled service.</summary>
public sealed class BifrostServiceBuilder
{
    private readonly Dictionary<JobKeyV1, LocalStartBinding> bindings = [];
    private readonly LocalWorkflowJobs workflowJobs = new();
    private bool local;
    private ServiceDescriptor? defaultPrincipal;
    private readonly Lock gate = new();
    private IReadOnlyDictionary<JobKeyV1, LocalStartBinding>? frozen;

    internal BifrostServiceBuilder(IServiceCollection services, CompiledService service, JsonSerializerOptions serializers)
    {
        this.Services = services;
        this.Service = service;
        this.Serializers = Bifrost.Buffers.BifrostJsonOptions.EnsureRelaxedEscaping(serializers);
    }

    /// <summary>Gets the host service collection.</summary>
    public IServiceCollection Services { get; }

    /// <summary>Gets the compiled service graph and role manifests.</summary>
    public CompiledService Service { get; }

    /// <summary>The application serializer metadata shared by producer and carrier registrations.</summary>
    public JsonSerializerOptions Serializers { get; }

    /// <summary>Starts the in-process dispatcher with the compiled pool limits and validates every worker binding before accepting work.</summary>
    /// <remarks>
    /// Producers in the same process can start jobs at once: unless the application registers its own
    /// <see cref="RemoteJobPrincipal"/> and <see cref="IJobStartPolicy"/>, an in-process principal is allowed and every other caller is denied.
    /// </remarks>
    public BifrostServiceBuilder UseLocalExecution() => this.UseLocalExecution(static _ => { });

    /// <summary>Starts the in-process dispatcher with adjusted options and validates every worker binding before accepting work.</summary>
    /// <param name="configure">Adjusts receipts, pool limits, schedules and capabilities.</param>
    public BifrostServiceBuilder UseLocalExecution(Action<LocalExecutionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new LocalExecutionOptions();
        configure(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.ReceiptCapacity, nameof(options.ReceiptCapacity));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.ReceiptLifetime, TimeSpan.Zero, nameof(options.ReceiptLifetime));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.ReceiptLifetime, TimeSpan.FromDays(365), nameof(options.ReceiptLifetime));
        var receipts = new LocalReceiptOptions(options.ReceiptCapacity, options.ReceiptLifetime);
        var limitsByPool = options.ResolvePools(this.Service);
        if (limitsByPool.Values.Any(limit => limit.TerminalHistoryCapacity <= 0))
        {
            throw new ArgumentException("Standalone status requires bounded terminal history for every local pool.", nameof(configure));
        }

        var capabilities = options.Capabilities.Count == 0 ? null : options.Capabilities.ToFrozenSet(StringComparer.Ordinal);
        var explicitPrincipal = this.Services.Any(item => !item.IsKeyedService && item.ServiceType == typeof(RemoteJobPrincipal));
        InProcessJobAccess.AddDefaults(this.Services);
        if (!explicitPrincipal)
        {
            this.defaultPrincipal = this.Services.Last(item => !item.IsKeyedService && item.ServiceType == typeof(RemoteJobPrincipal));
        }

        LocalExecutionRegistration.AddLocalExecution(this.Services, this.Service, this.Service.Worker, ServiceFactory.Bind((owner: this, capabilities), static (provider, state) =>
        {
            var (owner, capabilities) = state;
            InProcessJobAccess.Validate(owner.Services);
            var worker = new WorkerBindings(owner.Service.Worker, owner.Service.Worker.Header.GraphDigest, capabilities);
            var scopes = provider.GetRequiredService<IServiceScopeFactory>();
            foreach (var binding in owner.Freeze().Values)
            {
                binding.Bind(worker, scopes);
            }

            return worker.Build();
        }), limitsByPool, capabilities, options.Schedules, [], options.Source ?? HostConfigurationSource.Unspecified, receipts.Lifetime,
            this.Serializers);
        this.Services.AddSingleton(ServiceFactory.Bind((owner: this, receipts), static (provider, state) => new LocalStartLedger(state.owner.Freeze(), state.receipts, provider.GetRequiredService<LocalDispatcher>(),
            provider.GetService<TimeProvider>() ?? TimeProvider.System)));
        this.Services.AddScoped<LocalStandaloneJobs>();
        this.Services.AddScoped<IStandaloneJobStore>(p => p.GetRequiredService<LocalStandaloneJobs>());
        this.Services.AddBifrostJobClient(this.Serializers);
        this.Services.AddScoped<IStandaloneJobCapabilities>(p => p.GetRequiredService<LocalStandaloneJobs>());
        this.Services.AddScoped<IJobCapabilities, ScopedJobCapabilities>();
        this.local = true;
        return this;
    }

    /// <summary>Registers typed local workflow operations using this service's handler and signal metadata.</summary>
    /// <remarks>
    /// Register an authenticated RemoteJobPrincipal and IJobStartPolicy before UseLocalExecution. The default
    /// in-process job identity cannot start workflows. Resolve IWorkflowRunClient in the caller's scope.
    /// Local snapshots expose the latest root state. History requires a durable host. A compensable dispatch
    /// drains before cancellation unwinds committed visits. A compensable dispatch cannot set an attempt
    /// timeout because the local pool discards results returned after timeout, leaving no visit to unwind.
    /// Compensation on non-dispatch nodes and child workflows with their own compensation stack
    /// are unsupported on this host. During graceful host shutdown, runs drain while the dispatcher
    /// can still accept compensating jobs. The host shutdown deadline bounds the graceful drain.
    /// Synchronous disposal initiates shutdown. Asynchronous disposal also awaits
    /// active operations unless called from an operation that would wait on its own lease.
    /// </remarks>
    /// <typeparam name="TAccess">The scoped authorization policy for every operation.</typeparam>
    /// <param name="bindings">The generated continuation bindings and signal readers for this catalog.</param>
    /// <param name="capacity">Maximum retained runs per host and unique signals per run. Keys live until host disposal.</param>
    /// <returns>This builder.</returns>
    public BifrostServiceBuilder AddLocalWorkflows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TAccess>(
        IContinuationBindings bindings, int capacity = 4096)
        where TAccess : class, IWorkflowRunAccess
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        if (!this.local || this.Services.Any(item => item.ServiceType == typeof(IWorkflowRunClient)))
        {
            throw new InvalidOperationException("Call UseLocalExecution then AddLocalWorkflows once for this service.");
        }

        var principal = this.Services.LastOrDefault(item => !item.IsKeyedService && item.ServiceType == typeof(RemoteJobPrincipal));
        if (principal is null || principal == this.defaultPrincipal)
        {
            throw new InvalidOperationException("Register an authenticated RemoteJobPrincipal and an IJobStartPolicy before AddLocalWorkflows.");
        }

        if (this.Service.Transitions.Any(table => table.Nodes.Values.Any(node => node.Kind == NodeKind.Approval)))
        {
            throw new InvalidOperationException("Use LocalWorkflowRunner with an explicit approval handler for approval workflows.");
        }

        if (this.Service.Transitions.Any(table => table.Nodes.Values.Any(node =>
            node.Compensation is not null && node.Kind != NodeKind.Dispatch)))
        {
            throw new InvalidOperationException("Local workflow compensation requires a dispatch node.");
        }

        foreach (var table in this.Service.Transitions)
        {
            foreach (var node in table.Nodes.Values)
            {
                if (node.Compensation is not null && node.Timeout is not null)
                {
                    throw new InvalidOperationException(
                        $"Compensable dispatch '{node.Key}' in '{table.Key.Name}@{table.Key.Version}' cannot use an attempt timeout on the local host.");
                }
            }
        }

        var children = this.Service.Transitions.SelectMany(table => table.Nodes.Values)
            .Where(node => node.Subworkflow is not null).Select(node => node.Subworkflow!.Workflow).ToHashSet();
        if (this.Service.Transitions.Any(children, static (children, table) => children.Contains(table.Key) && table.Nodes.Values.Any(node => node.Compensation is not null)))
        {
            throw new InvalidOperationException("A child workflow with compensation requires a durable host.");
        }

        var signals = new WorkflowSignalCatalog(this.Service, bindings);
        signals.Validate();
        LocalExecutionRegistration.DrainWorkflowsBeforeDispatcher(this.Services);
        this.Services.AddScoped<IWorkflowRunAccess, TAccess>();
        this.Services.AddSingleton(ServiceFactory.Bind((owner: this, bindings, capacity, signals), static (provider, state) => new LocalWorkflowRegistry(state.owner.Service, state.owner.Serializers, state.bindings, state.signals,
            state.owner.workflowJobs, provider.GetRequiredService<LocalDispatcher>(), provider.GetService<TimeProvider>() ?? TimeProvider.System, state.capacity)));
        this.Services.AddScoped<IWorkflowRunClient, LocalWorkflowClient>();
        return this;
    }

    /// <summary>Selects the typed job for a scoped worker implementation.</summary>
    public ScopedJobBinding<TRequest, TResult> For<TRequest, TResult>(JobHandle<TRequest, TResult> job) =>
        new(this, job ?? throw new ArgumentNullException(nameof(job)));

    /// <summary>Resolves dependencies in a fresh scope for each handler invocation.</summary>
    /// <remarks>The job runs in <see cref="PoolWorkClass.Default"/>. Use the overload with a work class to select <see cref="PoolWorkClass.Interactive"/> or <see cref="PoolWorkClass.Batch"/>.</remarks>
    public BifrostServiceBuilder Bind<TRequest, TResult>(JobHandle<TRequest, TResult> job,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, Func<TRequest, bool>? validate = null)
        => this.Bind(job, PoolWorkClass.Default, handler, validate);

    /// <summary>Binds a standalone producer job to the work class selected by its trusted host.</summary>
    public BifrostServiceBuilder Bind<TRequest, TResult>(JobHandle<TRequest, TResult> job, PoolWorkClass workClass,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, Func<TRequest, bool>? validate = null)
        => this.BindCore(job, handler, validate, null, workClass);

    /// <summary>Wraps a typed handler in application decorators, with an optional single retry budget.</summary>
    /// <remarks>The job runs in <see cref="PoolWorkClass.Default"/>. Use the overload with a work class to select <see cref="PoolWorkClass.Interactive"/> or <see cref="PoolWorkClass.Batch"/>.</remarks>
    public BifrostServiceBuilder BindPipeline<TRequest, TResult>(JobHandle<TRequest, TResult> job,
        LocalJobHandler<TRequest, TResult> handler, IReadOnlyList<LocalJobDecorator<TRequest, TResult>> decorators,
        LocalHandlerRetry? retry = null, Func<TRequest, bool>? validate = null)
        => this.BindPipeline(job, PoolWorkClass.Default, handler, decorators, retry, validate);

    /// <summary>Binds a decorated standalone producer job with the work class selected by its trusted host.</summary>
    public BifrostServiceBuilder BindPipeline<TRequest, TResult>(JobHandle<TRequest, TResult> job, PoolWorkClass workClass,
        LocalJobHandler<TRequest, TResult> handler, IReadOnlyList<LocalJobDecorator<TRequest, TResult>> decorators,
        LocalHandlerRetry? retry = null, Func<TRequest, bool>? validate = null)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(decorators);
        retry?.Validate();
        for (int index = decorators.Count - 1; index >= 0; --index)
        {
            ArgumentNullException.ThrowIfNull(decorators[index]);
            handler = decorators[index](handler) ?? throw new ArgumentException("A decorator returned no handler.", nameof(decorators));
        }

        return this.BindCore(job, handler.Invoke, validate, retry, workClass);
    }

    private BifrostServiceBuilder BindCore<TRequest, TResult>(JobHandle<TRequest, TResult> job,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler,
        Func<TRequest, bool>? validate, LocalHandlerRetry? retry, PoolWorkClass workClass)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(handler);
        if (!Enum.IsDefined(workClass))
        {
            throw new ArgumentOutOfRangeException(nameof(workClass));
        }

        var declaration = this.Service.Worker.Jobs.SingleOrDefault(job, static (job, item) => item.Key.Name == job.Key.Job && item.Key.Version == job.Key.Version);
        if (job.Key.Service != this.Service.Graph.ServiceKey || declaration?.InputSchema != job.InputSchema || declaration.ResultSchema != job.ResultSchema)
        {
            throw new ArgumentException("The handle does not match a job and both schemas in the service declaration.", nameof(job));
        }

        var route = this.Service.Dispatcher.Jobs.Single(declaration, static (declaration, item) => item.Key == declaration.Key);
        if (retry is { MaximumAttempts: > 1 } && route.Recovery != JobRecovery.Idempotent)
        {
            throw new ArgumentException("Multiple local attempts require an explicitly idempotent job.", nameof(retry));
        }

        var typed = new TypedJob<TRequest, TResult>(declaration.Key, new(job.InputSchema), new(job.ResultSchema));
        var input = (JsonTypeInfo<TRequest>)this.Serializers.GetTypeInfo(typeof(TRequest));
        var output = (JsonTypeInfo<TResult>)this.Serializers.GetTypeInfo(typeof(TResult));
        HostPreflight.ValidateSerializerContract(input);
        HostPreflight.ValidateSerializerContract(output);
        if (PortableFunctions.IsPortable(this.Service))
        {
            HostPreflight.ValidatePortableProfile(input);
            HostPreflight.ValidatePortableProfile(output);
        }

        var binding = new LocalStartBinding<TRequest, TResult>(typed, route.Pool, declaration.Handler.Id,
            input, output, handler, validate, retry, workClass);
        lock (this.gate)
        {
            if (this.frozen is not null || !this.bindings.TryAdd(job.Key, binding))
            {
                throw new InvalidOperationException("The worker catalog is frozen or this job already has a handler.");
            }

            this.workflowJobs.Bind(typed, input, output);
        }

        return this;
    }

    internal static int ResolveDefaultPoolConcurrency(PoolDefinition pool, int processorCount)
    {
        ArgumentNullException.ThrowIfNull(pool);
        int boundedProcessors = Math.Max(1, processorCount);
        return Math.Max(pool.PerTenantConcurrency, Math.Min(pool.Capacity, boundedProcessors));
    }

    private IReadOnlyDictionary<JobKeyV1, LocalStartBinding> Freeze()
    {
        lock (this.gate)
        {
            return this.frozen ??= this.bindings.ToDictionary();
        }
    }
}

public static partial class LocalExecutionRegistration
{
    internal static void DrainWorkflowsBeforeDispatcher(IServiceCollection services)
    {
        for (int index = 0; index < services.Count; index++)
        {
            var descriptor = services[index];
            if (!(!descriptor.IsKeyedService && descriptor.ServiceType == typeof(IHostedService) &&
                descriptor.ImplementationFactory is Func<IServiceProvider, LocalStartup> create))
            {
                continue;
            }

            services[index] = CreateWorkflowStartupDescriptor(create);
            return;
        }

        throw new InvalidOperationException("Local workflow shutdown requires the local dispatcher lifecycle.");
    }

    private static ServiceDescriptor CreateWorkflowStartupDescriptor(Func<IServiceProvider, LocalStartup> create) =>
        ServiceDescriptor.Singleton<IHostedService>(ServiceFactory.Bind(create, static (provider, create) => new WorkflowStartup(create(provider), provider)));

    private sealed class WorkflowStartup(LocalStartup dispatcher, IServiceProvider services) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => dispatcher.StartingAsync(cancellationToken);

        public Task StartAsync(CancellationToken cancellationToken) => dispatcher.StartAsync(cancellationToken);

        public Task StartedAsync(CancellationToken cancellationToken) => dispatcher.StartedAsync(cancellationToken);

        public async Task StoppingAsync(CancellationToken cancellationToken)
        {
            await using var stopScope = new DispatcherStoppingScope(dispatcher, cancellationToken);
            var registry = services.GetRequiredService<LocalWorkflowRegistry>();
            await registry.DisposeAsync().AsTask().WaitAsync(cancellationToken);
        }

        public Task StopAsync(CancellationToken cancellationToken) => dispatcher.StopAsync(cancellationToken);

        public Task StoppedAsync(CancellationToken cancellationToken) => dispatcher.StoppedAsync(cancellationToken);

        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        private readonly struct DispatcherStoppingScope(LocalStartup dispatcher, CancellationToken cancellationToken) : IAsyncDisposable
        {
            public ValueTask DisposeAsync() => new(dispatcher.StoppingAsync(cancellationToken));
        }
    }
}

internal sealed class ScopedJobTransport(RemoteJobPrincipal caller, IStandaloneJobStore store) : IJobStartTransport, IBatchItemTransport
{
    private IBatchItemStore BatchStore => store as IBatchItemStore ??
        throw new NotSupportedException("The active job store does not support batching.");

    public ValueTask<BatchItemStatusV1?> GetBatchItemAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default) =>
        this.BatchStore.GetBatchItemAsync(caller, job, workId, cancellationToken);

    public ValueTask<BatchItemStatusV1?> CancelBatchItemAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default) =>
        this.BatchStore.CancelBatchItemAsync(caller, job, workId, cancellationToken);

    public ValueTask<JobStartResult> StartAsync(JobStartV1 start, CancellationToken cancellationToken) => store.StartAsync(caller, start, cancellationToken);

    public ValueTask<JobStartResult> RecoverAsync(JobStartKeyV1 key, CancellationToken cancellationToken) => store.RecoverAsync(caller, key, cancellationToken);

    public ValueTask<JobStatusV1?> GetStatusAsync(JobKeyV1 job, Guid id, CancellationToken cancellationToken) => store.GetStatusAsync(caller, job, id, cancellationToken);

    public ValueTask<JobResultV1?> GetResultAsync(JobKeyV1 job, Guid id, CancellationToken cancellationToken) =>
        store.GetResultAsync(caller, job, id, cancellationToken);
}
