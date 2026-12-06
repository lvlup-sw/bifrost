using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace Strategos.Execution;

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

    /// <summary>Binds a DI-registered handler using the existing scoped execution pipeline.</summary>
    public BifrostServiceBuilder Use<TWorker>() where TWorker : class, IJobHandler<TRequest, TResult> =>
        this.builder.Bind(this.job, static (services, request, context, ct) =>
            services.GetRequiredService<TWorker>().HandleAsync(request, context, ct));
}
