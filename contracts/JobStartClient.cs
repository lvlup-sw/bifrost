using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Contracts;

/// <summary>A declared job and its application-owned schemas, independent of its carrier.</summary>
public sealed record JobHandle<TRequest, TResult>(JobKeyV1 Key, string InputSchema, string ResultSchema)
{
    /// <summary>Names the work that a receipt for this job admitted.</summary>
    /// <exception cref="ArgumentException">The receipt belongs to another job or carries no valid work ID.</exception>
    public JobTicket<TResult> Ticket(ReceiptV1 receipt)
    {
        ArgumentNullException.ThrowIfNull(receipt);
        if (receipt.Job != this.Key)
        {
            throw new ArgumentException("The receipt belongs to a different job than the handle.", nameof(receipt));
        }

        return Guid.TryParse(receipt.WorkId, out var workId)
            ? this.Ticket(workId)
            : throw new ArgumentException("The receipt carries no valid work ID.", nameof(receipt));
    }

    /// <summary>Names stored work of this job, such as a scheduled occurrence or a work ID kept from an earlier receipt.</summary>
    public JobTicket<TResult> Ticket(Guid workId) => new(this.Key, workId, this.ResultSchema);
}

/// <summary>Names one admitted unit of work and the result type its job declares.</summary>
/// <remarks>Create one with <see cref="JobHandle{TRequest, TResult}.Ticket(ReceiptV1)"/>. It parses the receipt's work ID once.</remarks>
public sealed record JobTicket<TResult>(JobKeyV1 Job, Guid WorkId, string ResultSchema);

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

/// <summary>The typed ticket of an accepted start, or the reason the carrier rejected it.</summary>
/// <typeparam name="TResult">The result type that the job declares.</typeparam>
public abstract record JobStartResult<TResult>
{
    private JobStartResult() { }

    /// <summary>A new admission or an authorized read of its retained receipt, with the ticket that names its work.</summary>
    public sealed record Accepted(JobTicket<TResult> Ticket, ReceiptV1 Receipt, bool Replayed) : JobStartResult<TResult>;

    /// <summary>The decision and optional capacity retry delay returned by the carrier.</summary>
    public sealed record Rejected(JobStartFailure Reason, TimeSpan? RetryAfter = null) : JobStartResult<TResult>;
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

    /// <summary>Reads the terminal result visible to the scoped caller.</summary>
    ValueTask<JobResultV1?> GetResultAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken);
}

/// <summary>Optional transport for per-item inspection and cancellation on capable carriers.</summary>
public interface IBatchItemTransport
{
    /// <summary>Reads a member with its current batch and flush reason.</summary>
    ValueTask<BatchItemStatusV1?> GetBatchItemAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default);

    /// <summary>Suppresses an unsent member or requests cancellation after a possible send.</summary>
    ValueTask<BatchItemStatusV1?> CancelBatchItemAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default);
}

/// <summary>A terminal observation with a typed inline value or an immutable artifact.</summary>
public sealed record JobObservation<TResult>(OutcomeKindV1 Outcome, TResult? Value, ArtifactRefV1? Artifact, long Revision);

/// <summary>The application-facing standalone producer bound to an authenticated scope.</summary>
/// <remarks>
/// An accepted start or recovery returns a <see cref="JobTicket{TResult}"/>. Reads take that ticket, which names the job, its work
/// and its result type.
/// </remarks>
public interface IJobClient
{
    /// <summary>Reads current batch membership for the caller's item.</summary>
    ValueTask<BatchItemStatusV1?> GetBatchItemAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This carrier does not expose batch items.");

    /// <summary>Requests item cancellation and returns its current state.</summary>
    ValueTask<BatchItemStatusV1?> CancelBatchItemAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This carrier does not expose batch cancellation.");

    /// <summary>Starts or replays a typed job with a stable delivery key.</summary>
    /// <exception cref="InvalidDataException">The carrier accepted the start with a receipt for another job or with no valid work ID.</exception>
    ValueTask<JobStartResult<TResult>> StartJobAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, TRequest request,
        string deliveryKey, CancellationToken cancellationToken = default);

    /// <summary>Looks up an authorized receipt after a lost response.</summary>
    /// <exception cref="InvalidDataException">The carrier returned a receipt for another job or with no valid work ID.</exception>
    ValueTask<JobStartResult<TResult>> RecoverAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, string deliveryKey,
        CancellationToken cancellationToken = default);

    /// <summary>Reads the typed terminal output of the work when it is available to the caller.</summary>
    ValueTask<JobObservation<TResult>?> GetResultAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default);

    /// <summary>Observes the work.</summary>
    ValueTask<JobStatusV1?> GetStatusAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default);
}

/// <summary>Submits through the scoped carrier using application-provided serialization metadata.</summary>
public sealed class JobClient(IJobStartTransport transport, JsonSerializerOptions serializers) : IJobClient
{
    /// <inheritdoc/>
    public async ValueTask<JobStartResult<TResult>> StartJobAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, TRequest request,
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
            return new JobStartResult<TResult>.Rejected(JobStartFailure.InvalidRequest);
        }

        return Typed(job, await transport.StartAsync(start, cancellationToken));
    }

    /// <inheritdoc/>
    public async ValueTask<JobStartResult<TResult>> RecoverAsync<TRequest, TResult>(JobHandle<TRequest, TResult> job, string deliveryKey,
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
            return new JobStartResult<TResult>.Rejected(JobStartFailure.InvalidRequest);
        }

        return Typed(job, await transport.RecoverAsync(key, cancellationToken));
    }

    /// <inheritdoc/>
    public async ValueTask<JobObservation<TResult>?> GetResultAsync<TResult>(JobTicket<TResult> ticket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        var wire = await transport.GetResultAsync(ticket.Job, ticket.WorkId, cancellationToken);
        if (wire is null)
        {
            return null;
        }

        if (wire.Job != ticket.Job || !Guid.TryParse(wire.WorkId, out var stored) || stored != ticket.WorkId ||
            (wire.Result.ValueKind != JsonValueKind.Undefined && wire.ResultSchema != ticket.ResultSchema))
        {
            throw new InvalidDataException("The stored result does not match the declared job, work ID and result schema.");
        }

        var value = wire.Result.ValueKind == JsonValueKind.Undefined ? default :
            wire.Result.Deserialize((JsonTypeInfo<TResult>)serializers.GetTypeInfo(typeof(TResult)));
        return new(wire.Outcome, value, wire.Artifact, wire.OutcomeRevision);
    }

    /// <inheritdoc/>
    public ValueTask<JobStatusV1?> GetStatusAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        return transport.GetStatusAsync(ticket.Job, ticket.WorkId, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<BatchItemStatusV1?> GetBatchItemAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        return Batches.GetBatchItemAsync(ticket.Job, ticket.WorkId, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<BatchItemStatusV1?> CancelBatchItemAsync<TResult>(JobTicket<TResult> ticket, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        return Batches.CancelBatchItemAsync(ticket.Job, ticket.WorkId, cancellationToken);
    }

    private IBatchItemTransport Batches => transport as IBatchItemTransport ??
        throw new NotSupportedException("This carrier does not support batch items.");

    /// <summary>Maps a carrier result to the typed result and parses the work ID of an accepted receipt one time.</summary>
    private static JobStartResult<TResult> Typed<TRequest, TResult>(JobHandle<TRequest, TResult> job, JobStartResult result)
    {
        ArgumentNullException.ThrowIfNull(result);
        switch (result)
        {
            case JobStartResult.Accepted accepted:
                JobTicket<TResult> ticket;
                try
                {
                    ticket = job.Ticket(accepted.Receipt);
                }
                catch (ArgumentException exception)
                {
                    throw new InvalidDataException("The carrier returned a receipt that does not match the declared job or that carries no valid work ID.", exception);
                }

                return new JobStartResult<TResult>.Accepted(ticket, accepted.Receipt, accepted.Replayed);
            case JobStartResult.Rejected rejected:
                return new JobStartResult<TResult>.Rejected(rejected.Reason, rejected.RetryAfter);
            default:
                throw new InvalidDataException("The carrier returned an unknown start result.");
        }
    }
}
