// =============================================================================
// <copyright file="WolverineDurableMessaging.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Services;
using JasperFx;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Postgresql.Transport;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Wolverine;

/// <summary>
/// Wolverine implementation of <see cref="ITerminalOutboxEmitter"/> that stages workflow terminal <c>End.Emit</c>
/// envelopes on an enlisted <see cref="DatabaseEnvelopeTransaction"/> for atomic PostgreSQL commit and
/// <c>DurabilityAgent</c> recovery.
/// </summary>
/// <remarks>
/// The terminal relay of <c>LevelUp.Bifrost.Durable</c> calls it after the commit of the transition, in the transaction that
/// marks the receipt as sent. Each envelope carries the emission id as its <see cref="Envelope.DeduplicationId"/>.
/// </remarks>
[Bifrost.Conventions.ProviderCapability(
    "terminal-outbox",
    RequiredMember = nameof(ValidateRoute),
    TestBinding = "Bifrost.Durable.Wolverine.Tests.WolverineDurableMessagingTests")]
public sealed class WolverineTerminalOutboxEmitter : ITerminalOutboxEmitter
{
    private readonly IWolverineRuntime runtime;

    /// <summary>Initializes a new instance of the <see cref="WolverineTerminalOutboxEmitter"/> class.</summary>
    public WolverineTerminalOutboxEmitter(IWolverineRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        this.runtime = runtime;
    }

    /// <inheritdoc />
    public Uri ValidateRoute(Type messageType, string schema)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        var routes = this.runtime.ExplainRoutingFor(messageType).FinalRoutes;
        var endpoint = routes.Count == 1
            ? this.runtime.Options.Transports.AllEndpoints().SingleOrDefault(item => item.Uri == routes[0].Endpoint)
            : null;
        if (endpoint?.Mode != EndpointMode.Durable || endpoint.Uri.Scheme != "postgresql")
        {
            throw new InvalidOperationException($"Terminal message {schema} requires exactly one durable PostgreSQL route.");
        }

        return endpoint.Uri;
    }

    /// <inheritdoc />
    public async Task ConfigureTransportAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var transport = this.runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        await transport.ConfigureAsync(this.runtime);
    }

    /// <inheritdoc />
    public async Task StageInContextAsync(
        WorkflowTransactionContext context,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(expectedDestination);
        if (context.Outbox is WolverineTransactionOutbox.OutboxSession wolverineOutbox)
        {
            var outbox = wolverineOutbox.NativeOutbox;
            cancellationToken.ThrowIfCancellationRequested();
            await outbox.SendAsync(message, CreateTerminalDeliveryOptions(message));
            var envelope = outbox.Outstanding.Single(sent => ReferenceEquals(sent.Message, message));
            if (envelope.Destination != expectedDestination || envelope.DeduplicationId != MessageIdentity(message) ||
                !expectedBodyUtf8.Span.SequenceEqual(envelope.Body.Span))
            {
                throw new InvalidDataException("The staged Wolverine envelope differs from the pinned terminal codec or route.");
            }

            await context.ObserveWriteAsync("terminal-envelope", cancellationToken);
            return;
        }

        var handle = await context.RunEnlistedAsync(transaction => this.StageInTransactionAsync(
            transaction,
            message,
            expectedDestination,
            expectedBodyUtf8,
            () => context.ObserveWriteAsync("terminal-envelope", cancellationToken),
            cancellationToken));
        _ = handle;
    }

    /// <inheritdoc />
    public async Task<IOutboxFlushHandle> StageInTransactionAsync(
        NpgsqlTransaction transaction,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        Func<ValueTask>? observeEnvelopeStaged = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(expectedDestination);
        if (this.runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        var outbox = new MessageContext(this.runtime);
        cancellationToken.ThrowIfCancellationRequested();
        await outbox.EnlistInOutboxAsync(new DatabaseEnvelopeTransaction(database, transaction));
        cancellationToken.ThrowIfCancellationRequested();
        await outbox.SendAsync(message, CreateTerminalDeliveryOptions(message));
        var envelope = outbox.Outstanding.Single(sent => ReferenceEquals(sent.Message, message));
        if (envelope.Destination != expectedDestination || envelope.DeduplicationId != MessageIdentity(message) ||
            !expectedBodyUtf8.Span.SequenceEqual(envelope.Body.Span))
        {
            throw new InvalidDataException("The staged Wolverine envelope differs from the pinned terminal codec or route.");
        }

        if (observeEnvelopeStaged is not null)
        {
            await observeEnvelopeStaged();
        }

        return new FlushHandle(outbox);
    }

    /// <summary>Returns the identity of a terminal message on the wire: its emission id in the "N" format.</summary>
    /// <remarks>
    /// The emission id is the same for each send of one receipt, also after a crash or an ambiguous acknowledgement. Wolverine
    /// carries it as <see cref="Envelope.DeduplicationId"/>, so a receiver with <c>[Deduplicated]</c> drops a second send, and
    /// any receiver can drop it by the <see cref="IWorkflowTerminalMessage.EmissionId"/> of the message.
    /// </remarks>
    internal static string MessageIdentity(IWorkflowTerminalMessage message) => message.EmissionId.ToString("N");

    private static DeliveryOptions CreateTerminalDeliveryOptions(IWorkflowTerminalMessage message)
    {
        var options = CreateDeliveryOptions(scheduledTime: null, headers: null);
        options.DeduplicationId = MessageIdentity(message);
        return options;
    }

    internal static DeliveryOptions CreateDeliveryOptions(
        DateTimeOffset? scheduledTime,
        IReadOnlyDictionary<string, string?>? headers)
    {
        var options = new DeliveryOptions();
        if (scheduledTime is { } due)
        {
            options.ScheduledTime = due;
        }

        if (headers is not null)
        {
            foreach (var pair in headers)
            {
                options.Headers[pair.Key] = pair.Value;
            }
        }
        else if (Activity.Current is { IdFormat: ActivityIdFormat.W3C, Id: { Length: > 0 } traceParent } current)
        {
            options.Headers["traceparent"] = traceParent;
            if (!string.IsNullOrWhiteSpace(current.TraceStateString))
            {
                options.Headers["tracestate"] = current.TraceStateString;
            }
        }

        return options;
    }

    private sealed class FlushHandle(MessageContext outbox) : IOutboxFlushHandle
    {
        public Task FlushAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return outbox.FlushOutgoingMessagesAsync();
        }
    }
}

/// <summary>
/// Wolverine implementation of <see cref="IDurableInboxTransaction"/> backed by
/// <c>MessageDatabase&lt;NpgsqlConnection&gt;.MarkIncomingEnvelopeAsHandledInTransactionAsync</c>.
/// </summary>
public sealed class WolverineDurableInboxTransaction : IDurableInboxTransaction
{
    private readonly IWolverineRuntime runtime;

    /// <summary>Initializes a new instance of the <see cref="WolverineDurableInboxTransaction"/> class.</summary>
    public WolverineDurableInboxTransaction(IWolverineRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        this.runtime = runtime;
    }

    /// <inheritdoc />
    public TimeSpan KeepAfterHandling => this.runtime.Options.Durability.KeepAfterMessageHandling;

    /// <inheritdoc />
    public bool IsValidIncoming(DurableMessageEnvelope incoming) =>
        incoming is not null &&
        (incoming.NativeEnvelope is Envelope { WasPersistedInInbox: true, Destination: not null });

    /// <inheritdoc />
    public async Task MarkHandledAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        DurableMessageEnvelope incoming,
        DateTimeOffset keepUntil,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(incoming);
        if (this.runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        if (incoming.NativeEnvelope is not Envelope { WasPersistedInInbox: true, Destination: not null } env)
        {
            throw new InvalidOperationException("Expected a Wolverine Envelope in DurableMessageEnvelope.NativeEnvelope.");
        }

        bool byDestination = this.runtime.Options.Durability.MessageIdentity == MessageIdentity.IdAndDestination;
        var inbox = PgIdentifier.Qualify(database.SchemaName, "wolverine_incoming_envelopes");
        await using (var lockCmd = new NpgsqlCommand(
            byDestination
                ? $"SELECT status FROM {inbox} WHERE id = $1 AND received_at = $2 FOR UPDATE"
                : $"SELECT status FROM {inbox} WHERE id = $1 FOR UPDATE",
            connection,
            transaction))
        {
            PgParamBuilder.For(lockCmd.Parameters).Uuid(env.Id);
            if (byDestination)
            {
                PgParamBuilder.For(lockCmd.Parameters).Text(env.Destination.ToString());
            }

            if (await lockCmd.ExecuteScalarAsync(cancellationToken) is string currentStatus &&
                string.Equals(currentStatus, nameof(EnvelopeStatus.Handled), StringComparison.OrdinalIgnoreCase))
            {
                throw new DuplicateDurableMessageException(incoming.Id);
            }
        }

        await database.MarkIncomingEnvelopeAsHandledInTransactionAsync(
            connection,
            transaction,
            env,
            keepUntil,
            cancellationToken);
    }

    /// <inheritdoc />
    public void ConfirmCommitted(DurableMessageEnvelope incoming)
    {
        if (incoming?.NativeEnvelope is Envelope env)
        {
            env.Status = EnvelopeStatus.Handled;
        }
    }
}

/// <summary>
/// Wolverine implementation of <see cref="IDurableTransactionOutbox"/> that enlists a Wolverine
/// <see cref="MessageContext"/> on the active <see cref="NpgsqlTransaction"/>.
/// </summary>
public sealed class WolverineTransactionOutbox : IDurableTransactionOutbox
{
    private readonly IWolverineRuntime runtime;

    /// <summary>Initializes a new instance of the <see cref="WolverineTransactionOutbox"/> class.</summary>
    public WolverineTransactionOutbox(IWolverineRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        this.runtime = runtime;
    }

    /// <inheritdoc />
    public async ValueTask<IDurableOutboxSession> EnlistAsync(
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        cancellationToken.ThrowIfCancellationRequested();
        if (this.runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        var outbox = new MessageContext(this.runtime);
        cancellationToken.ThrowIfCancellationRequested();
        await outbox.EnlistInOutboxAsync(new DatabaseEnvelopeTransaction(database, transaction));
        return new OutboxSession(outbox, this.runtime);
    }

    internal sealed class OutboxSession(MessageContext outbox, IWolverineRuntime runtime) : IDurableOutboxSession
    {
        internal MessageContext NativeOutbox => outbox;

        public ValueTask SendAsync<T>(
            T message,
            DateTimeOffset? scheduledTime = null,
            IReadOnlyDictionary<string, string?>? headers = null,
            CancellationToken cancellationToken = default)
            where T : class
        {
            ArgumentNullException.ThrowIfNull(message);
            cancellationToken.ThrowIfCancellationRequested();
            var routes = runtime.ExplainRoutingFor(message.GetType()).FinalRoutes;
            if (routes.Count != 1 || !runtime.Options.Transports.AllEndpoints().Any(
                endpoint => endpoint.Uri == routes[0].Endpoint && endpoint.Mode == EndpointMode.Durable))
            {
                throw new InvalidOperationException("The transactional outbox requires one durable destination.");
            }

            return outbox.SendAsync(message, WolverineTerminalOutboxEmitter.CreateDeliveryOptions(scheduledTime, headers));
        }

        public ValueTask PublishAsync<T>(
            T message,
            DateTimeOffset? scheduledTime = null,
            IReadOnlyDictionary<string, string?>? headers = null,
            CancellationToken cancellationToken = default)
            where T : class
        {
            ArgumentNullException.ThrowIfNull(message);
            cancellationToken.ThrowIfCancellationRequested();
            return outbox.PublishAsync(message, WolverineTerminalOutboxEmitter.CreateDeliveryOptions(scheduledTime, headers));
        }

        public Task FlushOutgoingMessagesAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return outbox.FlushOutgoingMessagesAsync();
        }
    }
}

/// <summary>Registration and conversion extensions for <c>LevelUp.Bifrost.Durable.Wolverine</c>.</summary>
public static class WolverineDurableServiceCollectionExtensions
{
    /// <summary>
    /// Registers Wolverine's PostgreSQL transactional outbox, durable inbox deduplicator, and Wolverine storage
    /// migration step for <c>LevelUp.Bifrost.Durable</c>.
    /// </summary>
    public static WolverineOptions AddBifrostWolverineMessaging(this WolverineOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Services.TryAddSingleton<DurableWorkflowRegistration.ExternalMessageTransport>();
        options.Services.Replace(ServiceDescriptor.Singleton<ITerminalOutboxEmitter, WolverineTerminalOutboxEmitter>());
        options.Services.Replace(ServiceDescriptor.Singleton<IDurableInboxTransaction, WolverineDurableInboxTransaction>());
        options.Services.Replace(ServiceDescriptor.Singleton<IDurableTransactionOutbox, WolverineTransactionOutbox>());
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IDurableStorageMigration, WolverineStorageMigrationStep>());
        return options;
    }

    /// <summary>Wraps a Wolverine <see cref="Envelope"/> as a transport-neutral <see cref="DurableMessageEnvelope"/>.</summary>
    public static DurableMessageEnvelope CreateDurableEnvelope(Envelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        return new DurableMessageEnvelope(
            envelope.Id,
            envelope.Destination,
            envelope.Body,
            envelope.WasPersistedInInbox,
            envelope.Headers,
            envelope);
    }

    private sealed class WolverineStorageMigrationStep : IDurableStorageMigration
    {
        public async ValueTask ApplyAsync(IServiceProvider services, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var runtime = services.GetRequiredService<IWolverineRuntime>();
            var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
            await transport.ConfigureAsync(runtime);
            await runtime.Storage.Admin.MigrateAsync(AutoCreate.CreateOrUpdate);
        }
    }
}
