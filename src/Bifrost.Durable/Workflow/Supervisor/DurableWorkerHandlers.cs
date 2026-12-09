using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Binds application handlers in an isolated worker using only its role manifest and deployment pins.</summary>
public static class DurableWorkerRegistration
{
    /// <summary>Registers typed invocation for launches accepted by the trusted isolation provider.</summary>
    public static DurableWorkerHandlerBuilder AddBifrostDurableWorker(this IServiceCollection services, WorkerManifest role,
        ActivationManifest activation, IEnumerable<ActivatedJobExecutable> deployed, JsonSerializerOptions serializers,
        IReadOnlySet<string>? capabilities = null)
    {
        var builder = new DurableWorkerHandlerBuilder(services, role, activation, deployed, serializers, capabilities);
        services.AddSingleton(provider => builder.Build(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetService<IAttemptStepMemoizer>()));
        services.AddHostedService<WorkerStartup>();
        return builder;
    }

    private sealed class WorkerStartup(IServiceProvider services) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _ = services.GetRequiredService<DurableWorkerHandlers>();
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

/// <summary>Collects the same typed job handles and scoped handlers used for local execution.</summary>
public sealed class DurableWorkerHandlerBuilder
{
    private readonly WorkerManifest role;
    private readonly ActivationManifest activation;
    private readonly ActivatedJobExecutable[] deployed;
    private readonly JsonSerializerOptions serializers;
    private readonly IReadOnlySet<string>? capabilities;
    private readonly Dictionary<VersionedKey, IHandlerBinding> registrations = [];

    internal DurableWorkerHandlerBuilder(IServiceCollection services, WorkerManifest role, ActivationManifest activation,
        IEnumerable<ActivatedJobExecutable> deployed, JsonSerializerOptions serializers, IReadOnlySet<string>? capabilities)
    {
        this.Services = services;
        this.role = role;
        this.activation = activation;
        this.deployed = deployed.ToArray();
        this.serializers = serializers;
        this.capabilities = capabilities;
    }

    /// <summary>Gets the worker host's service collection.</summary>
    public IServiceCollection Services { get; }

    /// <summary>Selects the generated handle for a scoped isolated worker.</summary>
    public ScopedDurableJobBinding<TRequest, TResult> For<TRequest, TResult>(JobHandle<TRequest, TResult> job) =>
        new(this, job ?? throw new ArgumentNullException(nameof(job)));

    /// <summary>Registers the application's typed handler under its declared version and schemas.</summary>
    public DurableWorkerHandlerBuilder Bind<TRequest, TResult>(JobHandle<TRequest, TResult> handle,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler)
    {
        return BindCore(handle, handler, null, null);
    }

    /// <summary>Binds separate first-call and resume callbacks to the exact deployment policy pinned in the request.</summary>
    public DurableWorkerHandlerBuilder BindResumable<TRequest, TResult>(JobHandle<TRequest, TResult> handle, string policy,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> first,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> resume)
    {
        _ = new OperationKey(policy);
        ArgumentNullException.ThrowIfNull(resume);
        return BindCore(handle, first, policy, resume);
    }

    private DurableWorkerHandlerBuilder BindCore<TRequest, TResult>(JobHandle<TRequest, TResult> handle,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, string? policy,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>>? resume)
    {
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(handler);
        var contract = this.role.Jobs.SingleOrDefault(job => job.Key.Name == handle.Key.Job && job.Key.Version == handle.Key.Version);
        if (handle.Key.Service != this.role.Header.ServiceKey || contract?.InputSchema != handle.InputSchema || contract.ResultSchema != handle.ResultSchema)
        {
            throw new ArgumentException("The typed job handle does not match this worker manifest.", nameof(handle));
        }

        var typed = new TypedJob<TRequest, TResult>(contract.Key, new(handle.InputSchema), new(handle.ResultSchema));
        var executable = this.activation.GetExecutable(contract.Key);
        var input = (JsonTypeInfo<TRequest>)this.serializers.GetTypeInfo(typeof(TRequest));
        var output = (JsonTypeInfo<TResult>)this.serializers.GetTypeInfo(typeof(TResult));
        this.registrations.Add(contract.Key, new HandlerBinding<TRequest, TResult>(typed, contract, executable, input, output, handler, policy, resume));
        return this;
    }

    internal DurableWorkerHandlers Build(IServiceScopeFactory scopes, IAttemptStepMemoizer? stepMemoizer = null)
    {
        var worker = new WorkerBindings(this.role, this.role.Header.GraphDigest, this.activation, this.deployed, this.capabilities);
        foreach (var registration in this.registrations.Values)
        {
            registration.Register(worker, scopes);
        }

        var bound = worker.Build();
        return new(this.activation.Identity, this.registrations.Values.Select(registration => registration.CreateInvoker(bound)), stepMemoizer);
    }

    private interface IHandlerBinding
    {
        void Register(WorkerBindings worker, IServiceScopeFactory scopes);

        DurableJobInvoker CreateInvoker(BoundWorker worker);
    }

    private sealed record HandlerBinding<TRequest, TResult>(TypedJob<TRequest, TResult> Job, WorkerJobContract Contract,
        ActivatedJobExecutable Executable, JsonTypeInfo<TRequest> Input, JsonTypeInfo<TResult> Output,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> Handler, string? Policy,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>>? Resume) : IHandlerBinding
    {
        public void Register(WorkerBindings worker, IServiceScopeFactory scopes) =>
            worker.Bind(this.Job, this.Contract.Handler.Id, async (context, request, ct) =>
            {
                await using var scope = scopes.CreateAsyncScope();
                var execute = context.PreviousYield is null ? Handler : Resume ?? throw new InvalidOperationException("No resume binding.");
                return await execute(scope.ServiceProvider, request, context, ct);
            });

        public DurableJobInvoker CreateInvoker(BoundWorker worker) => new(this.Contract, Policy,
            worker.CreateJsonInvoker(this.Job, this.Input, this.Output, this.Executable.InputReaderDigest, this.Executable.ResultReaderDigest));
    }
}

/// <summary>Binds an isolated worker to the existing durable attempt scope.</summary>
public sealed class ScopedDurableJobBinding<TRequest, TResult>
{
    private readonly DurableWorkerHandlerBuilder builder;
    private readonly JobHandle<TRequest, TResult> job;

    internal ScopedDurableJobBinding(DurableWorkerHandlerBuilder builder, JobHandle<TRequest, TResult> job)
    {
        this.builder = builder;
        this.job = job;
    }

    /// <summary>Invokes the worker in the scope of each issued launch, registering it as scoped unless the application already registered it.</summary>
    public DurableWorkerHandlerBuilder Use<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorker>() where TWorker : class, IJobHandler<TRequest, TResult>
    {
        this.builder.Services.TryAddScoped<TWorker>();
        return this.builder.Bind(this.job, static (services, request, context, ct) =>
            services.GetRequiredService<TWorker>().HandleAsync(request, context, ct));
    }
}

internal sealed record DurableJobInvoker(WorkerJobContract Job, string? Policy, Func<JobAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> Invoke);

/// <summary>Runs a scoped typed handler on an isolated worker after the provider accepts its fenced launch.</summary>
public sealed class DurableWorkerHandlers
{
    private readonly string activation;
    private readonly FrozenDictionary<VersionedKey, DurableJobInvoker> jobs;
    private readonly IAttemptStepMemoizer? stepMemoizer;

    internal DurableWorkerHandlers(string activation, IEnumerable<DurableJobInvoker> jobs, IAttemptStepMemoizer? stepMemoizer = null)
    {
        this.activation = activation;
        this.jobs = jobs.ToFrozenDictionary(job => job.Job.Key);
        this.stepMemoizer = stepMemoizer;
    }

    /// <summary>Validates the issued execution identity and schemas and serializes the typed result for the trusted provider.</summary>
    public ValueTask<JsonElement> InvokeAsync(IsolatedWorkerRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.WorkId == Guid.Empty || request.Address.InvocationId == Guid.Empty || request.EffectId == Guid.Empty ||
            request.LaunchId == Guid.Empty || request.OperationKey is null || request.ActivationId != this.activation ||
            !this.jobs.TryGetValue(request.Executable.Job, out var handler) ||
            request.HandlerReentryPolicy != handler.Policy || (request.PreviousYield.HasValue && handler.Policy is null) ||
            request.InputSchema != handler.Job.InputSchema || request.ResultSchema != handler.Job.ResultSchema)
        {
            throw new InvalidOperationException("The launch does not match an issued job in this worker activation.");
        }

        var context = new JobAttemptContext(request.Address.Tenant, request.Address.InvocationId, request.LaunchId,
            request.EffectId, new(request.OperationKey))
        {
            SubmittedWork = request.SubmittedWork,
            WorkId = request.WorkId,
            ActivationId = request.ActivationId,
            Executable = request.Executable,
            DurableProgress = request.DurableProgress,
            PreviousYield = request.PreviousYield,
            StepMemoizer = this.stepMemoizer,
        };
        return handler.Invoke(context, request.Input, cancellationToken);
    }
}
