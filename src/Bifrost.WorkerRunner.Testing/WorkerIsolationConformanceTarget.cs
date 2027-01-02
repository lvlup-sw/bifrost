using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.WorkerRunner.Testing;

/// <summary>The worker behavior that a conformance case asks the deployment for.</summary>
/// <remarks>
/// The kit also writes the behavior into the request input as <c>{"conformance":"succeed","nonce":"..."}</c>, so one image
/// can read its behavior from <c>/bifrost/request.json</c>. A succeeding worker writes <c>{"echo":"&lt;nonce&gt;"}</c> as its
/// result. A failing worker exits with a nonzero code. A waiting worker runs until it is stopped.
/// </remarks>
public enum WorkerConformanceBehavior
{
    /// <summary>The worker writes <c>{"echo":"&lt;nonce&gt;"}</c> and exits with code 0.</summary>
    Succeed,

    /// <summary>The worker exits with a nonzero code and no result.</summary>
    Fail,

    /// <summary>The worker runs until it is stopped.</summary>
    Wait,

    /// <summary>The worker defers execution with a retry time and exits without spending an attempt.</summary>
    Defer,

    /// <summary>The worker reports a non-retryable final failure and exits.</summary>
    FinalFailure,
}

/// <summary>The backend under test and the deployments its conformance workers use.</summary>
public abstract class WorkerIsolationConformanceTarget
{
    /// <summary>Creates a new backend instance over the same durable storage as every other instance.</summary>
    /// <remarks>Each call is a restart: a case that creates a second instance checks that durable state survives it.
    /// The kit disposes an instance that implements <see cref="IDisposable"/> or <see cref="IAsyncDisposable"/>.</remarks>
    /// <returns>A new backend instance.</returns>
    public abstract IWorkerIsolationBackend CreateBackend();

    /// <summary>Returns the pinned deployment whose worker shows the behavior.</summary>
    /// <param name="behavior">The behavior that the case needs.</param>
    /// <param name="request">The request that the case starts.</param>
    /// <returns>The deployment for the launch.</returns>
    public abstract WorkerIsolationDeployment Deployment(WorkerConformanceBehavior behavior, IsolatedWorkerRequest request);

    /// <summary>Gets the fixed recovery epoch for one managed case, or null for a backend without recovery.</summary>
    /// <remarks>The kit uses it for every launch and stop, including refused stops and cleanup after failure.</remarks>
    public virtual RecoveryEpoch? Epoch => null;

    /// <summary>Gets the longest time a case waits for a worker to reach a state.</summary>
    public virtual TimeSpan Timeout => TimeSpan.FromSeconds(60);

    /// <summary>Gets the delay between two lookups while a case waits.</summary>
    public virtual TimeSpan PollInterval => TimeSpan.FromMilliseconds(200);

    /// <summary>Gets the clock that the backend uses for execution deadlines.</summary>
    public virtual TimeProvider TimeProvider => TimeProvider.System;
}

/// <summary>A backend broke the isolation contract in one conformance case.</summary>
public sealed class WorkerIsolationConformanceException : Exception
{
    /// <summary>Creates an exception with no message.</summary>
    public WorkerIsolationConformanceException()
    {
    }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">What the backend did.</param>
    public WorkerIsolationConformanceException(string message)
        : base(message)
    {
    }

    /// <summary>Creates an exception with a message and its cause.</summary>
    /// <param name="message">What the backend did.</param>
    /// <param name="innerException">The cause.</param>
    public WorkerIsolationConformanceException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
