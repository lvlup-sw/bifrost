// =============================================================================
// <copyright file="IDurableMessagingSeams.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Post-commit handle that flushes outgoing outbox messages staged within a database transaction.</summary>
public interface IOutboxFlushHandle
{
    /// <summary>Flushes staged outgoing messages to their transport.</summary>
    Task FlushAsync(CancellationToken cancellationToken = default);
}

/// <summary>Transport-neutral envelope descriptor for inbound durable message deduplication and tracing.</summary>
/// <param name="Id">Unique envelope identifier.</param>
/// <param name="Destination">Destination queue URI, when persisted in a durable inbox.</param>
/// <param name="Body">Raw serialized payload bytes.</param>
/// <param name="PersistedInInbox">Whether the envelope was persisted in a durable inbox prior to dispatch.</param>
/// <param name="Headers">Optional propagation headers.</param>
/// <param name="NativeEnvelope">Optional underlying transport envelope object.</param>
public sealed record DurableMessageEnvelope(
    Guid Id,
    Uri? Destination = null,
    ReadOnlyMemory<byte> Body = default,
    bool PersistedInInbox = false,
    IReadOnlyDictionary<string, string?>? Headers = null,
    object? NativeEnvelope = null);

/// <summary>Thrown when an inbound message has already been marked handled in the durable inbox.</summary>
public sealed class DuplicateDurableMessageException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="DuplicateDurableMessageException"/> class.</summary>
    public DuplicateDurableMessageException()
        : base("The inbound durable message has already been handled.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DuplicateDurableMessageException"/> class.</summary>
    /// <param name="message">Exception message.</param>
    public DuplicateDurableMessageException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DuplicateDurableMessageException"/> class.</summary>
    /// <param name="message">Exception message.</param>
    /// <param name="innerException">Inner exception.</param>
    public DuplicateDurableMessageException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DuplicateDurableMessageException"/> class.</summary>
    /// <param name="messageId">Duplicate message identifier.</param>
    public DuplicateDurableMessageException(Guid messageId)
        : base($"Durable message '{messageId:N}' has already been handled.")
    {
        this.MessageId = messageId;
    }

    /// <summary>Gets the duplicate message identifier.</summary>
    public Guid MessageId { get; }
}

/// <summary>Transactional outbox session enlisted on a single <see cref="NpgsqlTransaction"/>.</summary>
public interface IDurableOutboxSession
{
    /// <summary>Stages an outgoing message on the enlisted PostgreSQL transaction.</summary>
    ValueTask SendAsync<T>(
        T message,
        DateTimeOffset? scheduledTime = null,
        IReadOnlyDictionary<string, string?>? headers = null,
        CancellationToken cancellationToken = default)
        where T : class;

    /// <summary>Publishes an outgoing message on the enlisted PostgreSQL transaction.</summary>
    ValueTask PublishAsync<T>(
        T message,
        DateTimeOffset? scheduledTime = null,
        IReadOnlyDictionary<string, string?>? headers = null,
        CancellationToken cancellationToken = default)
        where T : class =>
        this.SendAsync(message, scheduledTime, headers, cancellationToken);

    /// <summary>Flushes staged outgoing messages after the PostgreSQL transaction commits.</summary>
    Task FlushOutgoingMessagesAsync(CancellationToken cancellationToken = default);
}

/// <summary>Factory that enlists an <see cref="IDurableOutboxSession"/> on an open <see cref="NpgsqlTransaction"/>.</summary>
public interface IDurableTransactionOutbox
{
    /// <summary>Enlists a new outbox session on <paramref name="transaction"/>.</summary>
    ValueTask<IDurableOutboxSession> EnlistAsync(
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default);
}

/// <summary>Stages workflow terminal <c>End.Emit</c> messages in a transactional outbox.</summary>
public interface ITerminalOutboxEmitter
{
    /// <summary>Validates that <paramref name="messageType"/> has a configured durable route and returns its destination URI.</summary>
    Uri ValidateRoute(Type messageType, string schema);

    /// <summary>Configures any underlying durable transport tables before emission preflight.</summary>
    Task ConfigureTransportAsync(CancellationToken cancellationToken = default);

    /// <summary>Stages <paramref name="message"/> inside <paramref name="context"/>.</summary>
    Task StageInContextAsync(
        WorkflowTransactionContext context,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        CancellationToken cancellationToken = default);

    /// <summary>Stages <paramref name="message"/> directly on <paramref name="transaction"/> and returns a post-commit flush handle.</summary>
    Task<IOutboxFlushHandle> StageInTransactionAsync(
        NpgsqlTransaction transaction,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        Func<ValueTask>? observeEnvelopeStaged = null,
        CancellationToken cancellationToken = default);
}

/// <summary>Deduplicates inbound durable messages atomically within the workflow handler's PostgreSQL transaction.</summary>
public interface IDurableInboxTransaction
{
    /// <summary>Gets the retention duration for handled inbox message receipts.</summary>
    TimeSpan KeepAfterHandling { get; }

    /// <summary>Returns whether <paramref name="incoming"/> belongs to a configured durable inbox.</summary>
    bool IsValidIncoming(DurableMessageEnvelope incoming);

    /// <summary>Marks <paramref name="incoming"/> as handled inside <paramref name="transaction"/>.</summary>
    Task MarkHandledAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        DurableMessageEnvelope incoming,
        DateTimeOffset keepUntil,
        CancellationToken cancellationToken = default);

    /// <summary>Updates in-memory envelope state after the PostgreSQL transaction commits.</summary>
    void ConfirmCommitted(DurableMessageEnvelope incoming);
}
