using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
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
    /// <remarks>Declare the worker capabilities, when the activation needs them, with <see cref="DurableWorkerHandlerBuilder.WithCapabilities"/>.</remarks>
    public static DurableWorkerHandlerBuilder AddBifrostDurableWorker(this IServiceCollection services, WorkerManifest role,
        ActivationManifest activation, IEnumerable<ActivatedJobExecutable> deployed, JsonSerializerOptions serializers)
    {
        var builder = new DurableWorkerHandlerBuilder(services, role, activation, deployed, serializers);
        services.AddSingleton(ServiceFactory.Bind(builder, static (provider, binding) => binding.Build(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetService<IAttemptStepMemoizer>())));
        services.AddHostedService<WorkerStartup>();
        return builder;
    }

    /// <summary>Registers typed invocation with the application's source-generated JSON metadata.</summary>
    public static DurableWorkerHandlerBuilder AddBifrostDurableWorker(this IServiceCollection services, WorkerManifest role,
        ActivationManifest activation, IEnumerable<ActivatedJobExecutable> deployed, JsonSerializerContext serializers)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        return services.AddBifrostDurableWorker(role, activation, deployed, serializers.Options);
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
/// <remarks>
/// A worker serves its current activation and every activation registered with <see cref="Retain"/>. A handler bound for a
/// job serves that job in each registered activation whose worker role declares the same job version and schemas. A job
/// that only a retained role declares binds with that retained catalog's handle. Startup fails when any registered role
/// has a job that no binding serves.
/// </remarks>
public sealed partial class DurableWorkerHandlerBuilder
{
    private readonly List<ServedActivation> activations = [];
    internal FrozenSet<VersionedKey>? TrustedJobs { get; set; }
    private readonly JsonSerializerOptions serializers;
    private IReadOnlySet<string>? capabilities;
    private readonly Dictionary<(VersionedKey Key, string Input, string Result), IHandlerBinding> registrations = [];

    internal DurableWorkerHandlerBuilder(IServiceCollection services, WorkerManifest role, ActivationManifest activation,
        IEnumerable<ActivatedJobExecutable> deployed, JsonSerializerOptions serializers)
    {
        this.Services = services;
        this.activations.Add(new(role, activation, deployed.ToArray()));
        this.serializers = Bifrost.Buffers.BifrostJsonOptions.EnsureRelaxedEscaping(serializers);
    }

    /// <summary>Gets the worker host's service collection.</summary>
    public IServiceCollection Services { get; }

    /// <summary>Serves launches of an older activation of the same service beside the current one.</summary>
    /// <remarks>
    /// Retain the activation that the coordinator retains in its <see cref="Execution.Continuation.WorkflowActivationCatalog"/>,
    /// so runs started on the older graph can finish after the graph changes. A handler bound once runs for every served
    /// activation that declares its job with the same schemas, so a retained launch runs the current handler code. The attempt
    /// context still reports the retained executable. A handler that must keep the old behavior reads the activation from its context.
    /// </remarks>
    /// <param name="role">The retained graph's worker role manifest.</param>
    /// <param name="activation">The retained activation that its runs are pinned to.</param>
    /// <param name="deployed">The executables deployed for the retained activation's jobs.</param>
    /// <returns>The same builder.</returns>
    /// <exception cref="ArgumentException">The role belongs to another service or graph, or the activation is already served.</exception>
    public DurableWorkerHandlerBuilder Retain(WorkerManifest role, ActivationManifest activation, IEnumerable<ActivatedJobExecutable> deployed)
    {
        ArgumentNullException.ThrowIfNull(role);
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentNullException.ThrowIfNull(deployed);
        if (this.TrustedJobs is not null)
        {
            throw new InvalidOperationException("A retained deployment needs its own explicit worker placements.");
        }

        var current = this.activations[0];
        if (role.Header.ServiceKey != current.Role.Header.ServiceKey || activation.Service != current.Activation.Service)
        {
            throw new ArgumentException("A retained worker role must belong to the same service as the current role.", nameof(role));
        }

        if (activation.GraphDigest != role.Header.GraphDigest)
        {
            throw new ArgumentException("The retained activation does not belong to the retained worker role's graph.", nameof(activation));
        }

        if (this.activations.Any(activation, static (activation, served) => served.Activation.Identity == activation.Identity))
        {
            throw new ArgumentException("The worker already serves this activation.", nameof(activation));
        }

        this.activations.Add(new(role, activation, deployed.ToArray()));
        return this;
    }

    /// <summary>Declares the capabilities that this worker host provides. A later call replaces an earlier one.</summary>
    /// <remarks>The worker admits only launches whose activation requires capabilities from this set.</remarks>
    public DurableWorkerHandlerBuilder WithCapabilities(IReadOnlySet<string> capabilities)
    {
        ArgumentNullException.ThrowIfNull(capabilities);
        this.capabilities = capabilities;
        return this;
    }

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
        var contract = this.FindDeclared(handle);
        if (handle.Key.Service != this.activations[0].Role.Header.ServiceKey || contract is null)
        {
            throw new ArgumentException("The typed job handle does not match this worker manifest.", nameof(handle));
        }

        var typed = new TypedJob<TRequest, TResult>(contract.Key, new(handle.InputSchema), new(handle.ResultSchema));
        var input = DurableSerializerContracts.Reader<TRequest>(this.serializers);
        var output = DurableSerializerContracts.Reader<TResult>(this.serializers);
        this.registrations.Add((contract.Key, contract.InputSchema, contract.ResultSchema), new HandlerBinding<TRequest, TResult>(typed, input, output, handler, policy, resume));
        return this;
    }

    internal DurableWorkerHandlers Build(IServiceScopeFactory scopes, IAttemptStepMemoizer? stepMemoizer = null)
    {
        var invokers = new List<(string Activation, DurableJobInvoker Invoker)>();
        foreach (var served in this.activations)
        {
            var worker = new WorkerBindings(served.Role, served.Role.Header.GraphDigest, served.Activation, served.Deployed, this.capabilities);
            var bound = new List<(IHandlerBinding Binding, WorkerJobContract Contract)>();
            foreach (var contract in served.Role.Jobs)
            {
                if (!this.registrations.TryGetValue((contract.Key, contract.InputSchema, contract.ResultSchema), out var registration) ||
                    !registration.Serves(contract))
                {
                    continue;
                }

                registration.Register(worker, contract, scopes);
                bound.Add((registration, contract));
            }

            BoundWorker built;
            try
            {
                built = worker.Build(this.TrustedJobs);
            }
            catch (InvalidOperationException missing) when (!ReferenceEquals(served, this.activations[0]))
            {
                throw new InvalidOperationException($"{missing.Message} Retained activation {served.Activation.Identity} needs a handler for each of its jobs.", missing);
            }

            foreach (var (binding, contract) in bound)
            {
                var executable = served.Activation.GetExecutable(contract.Key);
                var invoker = binding.CreateInvoker(built, contract, executable) with { Graph = served.Activation.GraphDigest };
                invokers.Add((served.Activation.Identity, invoker));
            }
        }

        return new(invokers, stepMemoizer);
    }

    private WorkerJobContract? FindDeclared<TRequest, TResult>(JobHandle<TRequest, TResult> handle)
    {
        foreach (var served in this.activations)
        {
            if (Declared(served.Role, handle.Key.Job, handle.Key.Version, handle.InputSchema, handle.ResultSchema) is not { } contract)
            {
                continue;
            }

            if (this.TrustedJobs is not null && !this.TrustedJobs.Contains(contract.Key))
            {
                throw new InvalidOperationException("Do not bind an isolated job in the coordinator.");
            }

            return contract;
        }

        return null;
    }

    private static WorkerJobContract? Declared(WorkerManifest role, string job, long version, string inputSchema, string resultSchema) =>
        role.Jobs.SingleOrDefault((job, version, inputSchema, resultSchema), static (state, contract) => contract.Key.Name == state.job && contract.Key.Version == state.version &&
            contract.InputSchema == state.inputSchema && contract.ResultSchema == state.resultSchema);

    internal string GraphFor(string activationId) =>
        this.activations.Single(activationId, static (activationId, item) => item.Activation.Identity == activationId).Role.Header.GraphDigest;

    private sealed record ServedActivation(WorkerManifest Role, ActivationManifest Activation, ActivatedJobExecutable[] Deployed);

    private interface IHandlerBinding
    {
        bool Serves(WorkerJobContract contract);

        void Register(WorkerBindings worker, WorkerJobContract contract, IServiceScopeFactory scopes);

        DurableJobInvoker CreateInvoker(BoundWorker worker, WorkerJobContract contract, ActivatedJobExecutable executable);
    }

    private sealed record HandlerBinding<TRequest, TResult>(TypedJob<TRequest, TResult> Job, JsonTypeInfo<TRequest> Input,
        JsonTypeInfo<TResult> Output, Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> Handler,
        string? Policy, Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>>? Resume) : IHandlerBinding
    {
        public bool Serves(WorkerJobContract contract) =>
            contract.InputSchema == this.Job.Input.Id && contract.ResultSchema == this.Job.Result.Id;

        public void Register(WorkerBindings worker, WorkerJobContract contract, IServiceScopeFactory scopes)
        {
            var scoped = new ScopedHandler(this, scopes);
            if (contract.OperationDependencies.IsDefaultOrEmpty)
            {
                worker.Bind(this.Job, contract.Handler.Id, scoped.InvokeAsync);
                return;
            }

            if (Policy is null || Resume is null)
            {
                throw new InvalidOperationException("Metered jobs require an explicit re-entry policy and resume binding.");
            }

            worker.BindResumable(this.Job, contract.Handler.Id, scoped.InvokeAsync);
        }

        private sealed class ScopedHandler(HandlerBinding<TRequest, TResult> binding, IServiceScopeFactory scopes)
        {
            internal async ValueTask<TResult> InvokeAsync(JobAttemptContext context, TRequest request, CancellationToken ct)
            {
                await using var scope = scopes.CreateAsyncScope();
                var execute = context.PreviousYield is null
                    ? binding.Handler
                    : binding.Resume ?? throw new InvalidOperationException("No resume binding.");
                return await execute(scope.ServiceProvider, request, context, ct);
            }
        }

        public DurableJobInvoker CreateInvoker(BoundWorker worker, WorkerJobContract contract, ActivatedJobExecutable executable) => new(contract, Policy,
            worker.CreateJsonInvoker(this.Job, this.Input, this.Output, executable.InputReaderDigest, executable.ResultReaderDigest));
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
        this.builder.Bind(this.job, static (services, request, context, ct) =>
            services.GetRequiredService<TWorker>().HandleAsync(request, context, ct));
        this.builder.Services.TryAddScoped<TWorker>();
        return this.builder;
    }
}

internal sealed record DurableJobInvoker(WorkerJobContract Job, string? Policy, Func<JobAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> Invoke)
{
    internal string? Graph { get; init; }
}

/// <summary>Runs a scoped typed handler on an isolated worker after the provider accepts its fenced launch.</summary>
public sealed class DurableWorkerHandlers
{
    private readonly FrozenDictionary<string, FrozenDictionary<VersionedKey, DurableJobInvoker>> activations;
    private readonly IAttemptStepMemoizer? stepMemoizer;

    internal DurableWorkerHandlers(IEnumerable<(string Activation, DurableJobInvoker Invoker)> jobs, IAttemptStepMemoizer? stepMemoizer = null)
    {
        this.activations = jobs.GroupBy(job => job.Activation, StringComparer.Ordinal).ToFrozenDictionary(
            group => group.Key, group => group.ToFrozenDictionary(job => job.Invoker.Job.Key, job => job.Invoker), StringComparer.Ordinal);
        this.stepMemoizer = stepMemoizer;
    }

    /// <summary>Validates the issued execution identity and schemas and serializes the typed result for the trusted provider.</summary>
    /// <remarks>
    /// A handler that defers its attempt throws <see cref="JobDeferredException"/> out of this call. The provider reports it as
    /// <see cref="IsolatedWorkerObservation.Deferred"/> with the exception's time and reason, not as a failure.
    /// </remarks>
    public ValueTask<JsonElement> InvokeAsync(IsolatedWorkerRequest request, CancellationToken cancellationToken = default) =>
        this.InvokeAsync(request, null, null, cancellationToken);

    internal bool SupportsOperations(DurableJobRoute route)
    {
        if (this.stepMemoizer is not PostgresAttemptStepMemoizer) return false;
        bool found = false;
        foreach (var jobs in this.activations.Values)
        {
            if (!jobs.TryGetValue(route.Job, out var job) || job.Graph != route.GraphDigest) continue;
            if (job.Policy != route.HandlerReentryPolicy || job.Job.OperationDependencies.IsDefaultOrEmpty ||
                !job.Job.OperationDependencies.ToHashSet(StringComparer.Ordinal).SetEquals(route.OperationBindings.Keys))
                return false;
            found = true;
        }

        return found;
    }

    internal ValueTask<JsonElement> InvokeAsync(IsolatedWorkerRequest request, IServiceScopeFactory? scopes,
        SupervisedClaim? claim, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (claim is not null && (claim.Address != request.Address || claim.WorkId != request.WorkId || claim.LeaseId == Guid.Empty))
        {
            throw new InvalidOperationException("The supervisor claim does not own this launch.");
        }

        if (request.WorkId == Guid.Empty || request.Address.InvocationId == Guid.Empty || request.EffectId == Guid.Empty ||
            request.LaunchId == Guid.Empty || request.OperationKey is null || request.ActivationId is null ||
            !this.activations.TryGetValue(request.ActivationId, out var jobs) ||
            !jobs.TryGetValue(request.Executable.Job, out var handler) ||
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
            Fence = claim is null ? null : new(claim.Address, claim.WorkId, claim.LeaseId, request.LaunchId, request.EffectId),
            ActivationId = request.ActivationId,
            Executable = request.Executable,
            DurableProgress = request.DurableProgress,
            PreviousYield = request.PreviousYield,
            StepMemoizer = this.stepMemoizer,
        };
        if (request.IsBatch != (handler.Job.Batch is not null))
            throw new InvalidOperationException("A batch requires a supervisor-issued envelope.");
        if (request.IsBatch)
        {
            return InvokeBatchAsync(scopes, claim, request, handler, context, cancellationToken);
        }

        if (handler.Job.OperationDependencies.IsDefaultOrEmpty)
            return handler.Invoke(context, request.Input, cancellationToken);
        if (scopes is null || claim is null || handler.Policy is null || this.stepMemoizer is not PostgresAttemptStepMemoizer)
            throw new InvalidOperationException("Metered operations require a supervised launch with durable replay.");

        return InvokeMeteredAsync(scopes, claim, request, handler, context, request.Input, cancellationToken);
    }

    private static async ValueTask<JsonElement> InvokeBatchAsync(
        IServiceScopeFactory? scopes, SupervisedClaim? claim, IsolatedWorkerRequest request,
        DurableJobInvoker handler, JobAttemptContext context, CancellationToken cancellationToken)
    {
        if (scopes is null || claim is null)
        {
            throw new InvalidOperationException("A batch requires a live supervisor claim.");
        }

        await using var scope = scopes.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().Operations;
        var batch = await store.BeginBatchAsync(claim, request, cancellationToken);
        if (batch.Members.IsEmpty)
        {
            return JsonSerializer.SerializeToElement([], DurableDefaultJsonContext.Default.BatchOutputs);
        }

        var payload = JsonSerializer.SerializeToElement(batch, DurableDefaultJsonContext.Default.BatchInput);
        return handler.Job.OperationDependencies.IsDefaultOrEmpty
            ? await handler.Invoke(context, payload, cancellationToken)
            : await InvokeMeteredAsync(scopes, claim, request, handler, context, payload, cancellationToken);
    }

    private static async ValueTask<JsonElement> InvokeMeteredAsync(
        IServiceScopeFactory scopes, SupervisedClaim claim, IsolatedWorkerRequest request, DurableJobInvoker handler,
        JobAttemptContext context, JsonElement input, CancellationToken cancellationToken)
    {
        await using var operations = new OperationAuthority(scopes, claim, request, context, cancellationToken);
        var result = await handler.Invoke(context with { Operations = operations }, input, cancellationToken);
        await operations.DrainAsync();
        operations.ThrowIfDeferred();
        return result;
    }
}
