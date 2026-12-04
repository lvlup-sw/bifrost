using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Contracts;

/// <summary>A declared job and its application-owned schemas, independent of its carrier.</summary>
public sealed record JobHandle<TRequest, TResult>(JobKeyV1 Key, string InputSchema, string ResultSchema);

/// <summary>Standalone admission and lookup failures.</summary>
public enum JobStartFailure
{
    /// <summary>The envelope or input is invalid.</summary>
    InvalidRequest,

    /// <summary>An accepted key belongs to a different request.</summary>
    Conflict,

    /// <summary>Capacity prevented admission.</summary>
    Full,

    /// <summary>The caller has no authenticated identity.</summary>
    Unauthenticated,

    /// <summary>The identity lacks the required grant.</summary>
    Forbidden,

    /// <summary>The resource is absent or concealed.</summary>
    NotFound,

    /// <summary>The original delivery key outlived its receipt guarantee.</summary>
    Expired,

    /// <summary>The installed carrier lacks the operation.</summary>
    Unsupported,
}

/// <summary>The committed receipt or the reason admission was rejected.</summary>
public abstract record JobStartResult
{
    private JobStartResult() { }

    /// <summary>A new admission or an authorized read of its retained receipt.</summary>
    public sealed record Accepted(ReceiptV1 Receipt, bool Replayed) : JobStartResult;

    /// <summary>The decision and optional capacity retry delay returned by the carrier.</summary>
    public sealed record Rejected(JobStartFailure Reason, TimeSpan? RetryAfter = null) : JobStartResult;
}

/// <summary>Standalone operations bound to the authenticated scope by the host or HTTP client.</summary>
public interface IJobStartTransport
{
    /// <summary>Commits or replays a standalone admission.</summary>
    ValueTask<JobStartResult> StartAsync(JobStartV1 start, CancellationToken cancellationToken);

    /// <summary>Recovers a retained receipt without admitting work.</summary>
    ValueTask<JobStartResult> RecoverAsync(JobStartKeyV1 key, CancellationToken cancellationToken);

    /// <summary>Reads the status of visible work.</summary>
    ValueTask<JobStatusV1?> GetStatusAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken);
}

/// <summary>The application-facing standalone producer bound to an authenticated scope.</summary>
public interface IJobClient
{
    /// <summary>Starts or replays a typed job with a stable delivery key.</summary>
    ValueTask<JobStartResult> StartJobAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, TRequest request,
        string deliveryKey, CancellationToken cancellationToken = default);

    /// <summary>Looks up an authorized receipt after a lost response.</summary>
    ValueTask<JobStartResult> RecoverAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, string deliveryKey,
        CancellationToken cancellationToken = default);

    /// <summary>Observes an admission by its work ID.</summary>
    ValueTask<JobStatusV1?> GetStatusAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, Guid workId,
        CancellationToken cancellationToken = default);
}

/// <summary>Submits through the scoped carrier using application-provided serialization metadata.</summary>
public sealed class JobClient(IJobStartTransport transport, JsonSerializerOptions serializers) : IJobClient
{
    /// <inheritdoc/>
    public ValueTask<JobStartResult> StartJobAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, TRequest request,
        string deliveryKey, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        cancellationToken.ThrowIfCancellationRequested();
        var metadata = (JsonTypeInfo<TRequest>)serializers.GetTypeInfo(typeof(TRequest));
        JobStartV1 start;
        try
        {
            start = new(1, job.Key, deliveryKey, job.InputSchema, JsonSerializer.SerializeToElement(request, metadata));
            _ = WireJson.Serialize(start);
        }
        catch (JsonException)
        {
            return ValueTask.FromResult<JobStartResult>(new JobStartResult.Rejected(JobStartFailure.InvalidRequest));
        }

        return transport.StartAsync(start, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<JobStartResult> RecoverAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, string deliveryKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        cancellationToken.ThrowIfCancellationRequested();
        var key = new JobStartKeyV1(1, job.Key, deliveryKey);
        try
        {
            _ = WireJson.Serialize(key);
        }
        catch (JsonException)
        {
            return ValueTask.FromResult<JobStartResult>(new JobStartResult.Rejected(JobStartFailure.InvalidRequest));
        }

        return transport.RecoverAsync(key, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<JobStatusV1?> GetStatusAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, Guid workId,
        CancellationToken cancellationToken = default) => transport.GetStatusAsync(job.Key, workId, cancellationToken);
}
