using System.Diagnostics.CodeAnalysis;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Bifrost.Execution;

/// <summary>Handles a typed job in the dependency injection scope of one attempt.</summary>
public interface IJobHandler<in TRequest, TResult>
{
    /// <summary>Runs the attempt with the dispatcher-provided context and cancellation token.</summary>
    ValueTask<TResult> HandleAsync(TRequest request, JobAttemptContext context, CancellationToken cancellationToken);
}

/// <summary>Selects a registered worker type for a generated job handle.</summary>
public sealed class ScopedJobBinding<TRequest, TResult>
{
    private readonly BifrostServiceBuilder builder;
    private readonly JobHandle<TRequest, TResult> job;

    internal ScopedJobBinding(BifrostServiceBuilder builder, JobHandle<TRequest, TResult> job)
    {
        this.builder = builder;
        this.job = job;
    }

    /// <summary>Binds a handler resolved in the scope of each attempt, registering it as scoped unless the application already registered it.</summary>
    public BifrostServiceBuilder Use<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorker>() where TWorker : class, IJobHandler<TRequest, TResult>
    {
        this.builder.Services.TryAddScoped<TWorker>();
        return this.builder.Bind(this.job, static (services, request, context, ct) =>
            services.GetRequiredService<TWorker>().HandleAsync(request, context, ct));
    }
}
