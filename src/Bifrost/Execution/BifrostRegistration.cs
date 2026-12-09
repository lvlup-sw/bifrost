using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Bifrost.Execution.Scheduling;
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
        services.TryAddScoped<IJobStartTransport, ScopedJobTransport>();
        services.TryAddScoped<IJobClient>(provider => new JobClient(provider.GetRequiredService<IJobStartTransport>(), serializers));
        return services;
    }

    /// <summary>Uses the same compiled service graph and application JSON metadata for all producer bindings.</summary>
    public static BifrostServiceBuilder AddBifrost(this IServiceCollection services, CompiledService compiled, JsonSerializerOptions serializers)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(serializers);
        return new(services, compiled, serializers);
    }
}

/// <summary>Bounds standalone receipts in one local host. Expired keys stay reserved until the host exits.</summary>
public sealed record LocalReceiptOptions(int KeyCapacity, TimeSpan Lifetime);

/// <summary>Registers execution roles for one compiled service.</summary>
public sealed class BifrostServiceBuilder
{
    private readonly Dictionary<JobKeyV1, LocalStartBinding> bindings = [];
    private readonly Lock gate = new();
    private IReadOnlyDictionary<JobKeyV1, LocalStartBinding>? frozen;

    internal BifrostServiceBuilder(IServiceCollection services, CompiledService service, JsonSerializerOptions serializers)
    {
        this.Services = services;
        this.Service = service;
        this.Serializers = serializers;
    }

    public IServiceCollection Services { get; }

    public CompiledService Service { get; }

    /// <summary>The application serializer metadata shared by producer and carrier registrations.</summary>
    public JsonSerializerOptions Serializers { get; }

    /// <summary>Starts the normal in-process dispatcher and validates every worker binding before accepting work.</summary>
    public BifrostServiceBuilder UseLocalExecution(IReadOnlyDictionary<string, LocalPoolLimits>? limits = null,
        LocalReceiptOptions? receipts = null, LocalScheduleBindings? schedules = null, IReadOnlySet<string>? capabilities = null,
        [CallerFilePath] string file = "", [CallerLineNumber] int line = 0)
    {
        receipts ??= new(4096, TimeSpan.FromHours(1));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(receipts.KeyCapacity);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(receipts.Lifetime, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(receipts.Lifetime, TimeSpan.FromDays(365));
        var limitsByPool = limits ?? this.Service.Dispatcher.Pools.ToDictionary(pool => pool.Key, pool =>
            new LocalPoolLimits(
                pool.Capacity,
                pool.Capacity,
                ResolveDefaultPoolConcurrency(pool, Environment.ProcessorCount),
                TimeSpan.Zero)
            {
                TerminalHistoryCapacity = receipts.KeyCapacity,
            }, StringComparer.Ordinal);
        if (limitsByPool.Values.Any(limit => limit.TerminalHistoryCapacity <= 0))
        {
            throw new ArgumentException("Standalone status requires bounded terminal history for every local pool.", nameof(limits));
        }

        LocalExecutionRegistration.AddLocalExecution(this.Services, this.Service, this.Service.Worker, provider =>
        {
            if (provider.GetRequiredService<IServiceProviderIsService>().IsService(typeof(IJobStartPolicy)) is false)
            {
                throw new InvalidOperationException("Standalone admission requires an application IJobStartPolicy.");
            }

            var worker = new WorkerBindings(this.Service.Worker, this.Service.Digest, capabilities);
            var scopes = provider.GetRequiredService<IServiceScopeFactory>();
            foreach (var binding in this.Freeze().Values)
            {
                binding.Bind(worker, scopes);
            }

            return worker.Build();
        }, limitsByPool, capabilities, schedules, [], file, line, receipts.Lifetime);
        this.Services.AddSingleton(provider => new LocalStartLedger(this.Freeze(), receipts, provider.GetRequiredService<LocalDispatcher>(),
            provider.GetService<TimeProvider>() ?? TimeProvider.System));
        this.Services.AddScoped<LocalStandaloneJobs>();
        this.Services.AddScoped<IStandaloneJobResults>(p => p.GetRequiredService<LocalStandaloneJobs>());
        this.Services.AddScoped<IStandaloneJobStore>(p => p.GetRequiredService<LocalStandaloneJobs>());
        this.Services.AddBifrostJobClient(this.Serializers);
        this.Services.AddScoped<IStandaloneJobCapabilities>(p => p.GetRequiredService<LocalStandaloneJobs>());
        this.Services.AddScoped<IJobCapabilities, ScopedJobCapabilities>();
        return this;
    }

    /// <summary>Selects the typed job for a scoped worker implementation.</summary>
    public ScopedJobBinding<TRequest, TResult> For<TRequest, TResult>(JobHandle<TRequest, TResult> job) =>
        new(this, job ?? throw new ArgumentNullException(nameof(job)));

    /// <summary>Resolves dependencies in a fresh scope for each handler invocation.</summary>
    public BifrostServiceBuilder Bind<TRequest, TResult>(JobHandle<TRequest, TResult> job,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, Func<TRequest, bool>? validate = null)
        => this.Bind(job, PoolWorkClass.Batch, handler, validate);

    /// <summary>Binds a standalone producer job to the work class selected by its trusted host.</summary>
    public BifrostServiceBuilder Bind<TRequest, TResult>(JobHandle<TRequest, TResult> job, PoolWorkClass workClass,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, Func<TRequest, bool>? validate = null)
        => this.BindCore(job, handler, validate, null, workClass);

    /// <summary>Wraps a typed handler in application decorators, with an optional single retry budget.</summary>
    public BifrostServiceBuilder BindPipeline<TRequest, TResult>(JobHandle<TRequest, TResult> job,
        LocalJobHandler<TRequest, TResult> handler, IReadOnlyList<LocalJobDecorator<TRequest, TResult>> decorators,
        LocalHandlerRetry? retry = null, Func<TRequest, bool>? validate = null)
        => this.BindPipeline(job, PoolWorkClass.Batch, handler, decorators, retry, validate);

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

        var declaration = this.Service.Worker.Jobs.SingleOrDefault(item => item.Key.Name == job.Key.Job && item.Key.Version == job.Key.Version);
        if (job.Key.Service != this.Service.Graph.ServiceKey || declaration?.InputSchema != job.InputSchema || declaration.ResultSchema != job.ResultSchema)
        {
            throw new ArgumentException("The handle does not match a job and both schemas in the service declaration.", nameof(job));
        }

        var route = this.Service.Dispatcher.Jobs.Single(item => item.Key == declaration.Key);
        if (retry is { MaximumAttempts: > 1 } && route.Recovery != JobRecovery.Idempotent)
        {
            throw new ArgumentException("Multiple local attempts require an explicitly idempotent job.", nameof(retry));
        }

        var binding = new LocalStartBinding<TRequest, TResult>(new(declaration.Key, new(job.InputSchema), new(job.ResultSchema)),
            route.Pool, declaration.Handler.Id, (JsonTypeInfo<TRequest>)this.Serializers.GetTypeInfo(typeof(TRequest)),
            (JsonTypeInfo<TResult>)this.Serializers.GetTypeInfo(typeof(TResult)), handler, validate, retry, workClass);
        lock (this.gate)
        {
            if (this.frozen is not null || !this.bindings.TryAdd(job.Key, binding))
            {
                throw new InvalidOperationException("The worker catalog is frozen or this job already has a handler.");
            }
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

internal sealed class ScopedJobTransport(RemoteJobPrincipal caller, IStandaloneJobStore store, IServiceProvider services)
    : IJobStartTransport, IJobResultTransport
{
    public ValueTask<JobStartResult> StartAsync(JobStartV1 start, CancellationToken cancellationToken) => store.StartAsync(caller, start, cancellationToken);

    public ValueTask<JobStartResult> RecoverAsync(JobStartKeyV1 key, CancellationToken cancellationToken) => store.RecoverAsync(caller, key, cancellationToken);

    public ValueTask<JobStatusV1?> GetStatusAsync(JobKeyV1 job, Guid id, CancellationToken cancellationToken) => store.GetStatusAsync(caller, job, id, cancellationToken);

    public ValueTask<JobResultV1?> GetResultAsync(JobKeyV1 job, Guid id, CancellationToken cancellationToken) =>
        (services.GetService<IStandaloneJobResults>() ?? throw new NotSupportedException("This store does not expose job results."))
            .GetResultAsync(caller, job, id, cancellationToken);
}
