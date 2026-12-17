// =============================================================================
// <copyright file="IDurableMessagingSeams.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Postgresql.Transport;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Workflow;

internal interface IOutboxFlushHandle
{
    Task FlushAsync();
}

internal interface ITerminalOutboxEmitter
{
    Uri ValidateRoute(Type messageType, string schema);

    Task ConfigureTransportAsync(CancellationToken cancellationToken);

    Task StageInContextAsync(
        WorkflowTransactionContext context,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        CancellationToken cancellationToken);

    Task<IOutboxFlushHandle> StageInTransactionAsync(
        NpgsqlTransaction transaction,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        Func<ValueTask>? observeEnvelopeStaged,
        CancellationToken cancellationToken);
}

internal interface IDurableInboxTransaction
{
    TimeSpan KeepAfterHandling { get; }

    bool IsValidIncoming(Envelope incoming);

    Task MarkHandledAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        Envelope incoming,
        DateTimeOffset keepUntil,
        CancellationToken cancellationToken);

    void ConfirmCommitted(Envelope incoming);
}

internal sealed class WolverineTerminalOutboxEmitter(IWolverineRuntime runtime) : ITerminalOutboxEmitter
{
    public Uri ValidateRoute(Type messageType, string schema)
    {
        var routes = runtime.ExplainRoutingFor(messageType).FinalRoutes;
        var endpoint = routes.Count == 1
            ? runtime.Options.Transports.AllEndpoints().SingleOrDefault(item => item.Uri == routes[0].Endpoint)
            : null;
        if (endpoint?.Mode != EndpointMode.Durable || endpoint.Uri.Scheme != "postgresql")
        {
            throw new InvalidOperationException($"Terminal message {schema} requires exactly one durable PostgreSQL route.");
        }

        return endpoint.Uri;
    }

    public async Task ConfigureTransportAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        await transport.ConfigureAsync(runtime);
    }

    public async Task StageInContextAsync(
        WorkflowTransactionContext context,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        CancellationToken cancellationToken)
    {
        await context.Outbox.SendAsync(message, DurableTracing.CreateOutboxOptions());
        var envelope = context.Outbox.Outstanding.Single(sent => ReferenceEquals(sent.Message, message));
        if (envelope.Destination != expectedDestination || !expectedBodyUtf8.Span.SequenceEqual(envelope.Body.Span))
        {
            throw new InvalidDataException("The staged Wolverine envelope differs from the pinned terminal codec or route.");
        }

        await context.ObserveWriteAsync("terminal-envelope", cancellationToken);
    }

    public async Task<IOutboxFlushHandle> StageInTransactionAsync(
        NpgsqlTransaction transaction,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        Func<ValueTask>? observeEnvelopeStaged,
        CancellationToken cancellationToken)
    {
        if (runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        var outbox = new MessageContext(runtime);
        await outbox.EnlistInOutboxAsync(new DatabaseEnvelopeTransaction(database, transaction));
        await outbox.SendAsync(message, DurableTracing.CreateOutboxOptions());
        var envelope = outbox.Outstanding.Single(sent => ReferenceEquals(sent.Message, message));
        if (envelope.Destination != expectedDestination || !expectedBodyUtf8.Span.SequenceEqual(envelope.Body.Span))
        {
            throw new InvalidDataException("The staged Wolverine envelope differs from the pinned terminal codec or route.");
        }

        if (observeEnvelopeStaged is not null)
        {
            await observeEnvelopeStaged();
        }

        return new WolverineOutboxFlushHandle(outbox);
    }

    private sealed class WolverineOutboxFlushHandle(MessageContext outbox) : IOutboxFlushHandle
    {
        public Task FlushAsync() => outbox.FlushOutgoingMessagesAsync();
    }
}

internal sealed class WolverineDurableInboxTransaction(IWolverineRuntime runtime) : IDurableInboxTransaction
{
    public TimeSpan KeepAfterHandling => runtime.Options.Durability.KeepAfterMessageHandling;

    public bool IsValidIncoming(Envelope incoming) =>
        incoming.WasPersistedInInbox && incoming.Destination is not null;

    public Task MarkHandledAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        Envelope incoming,
        DateTimeOffset keepUntil,
        CancellationToken cancellationToken)
    {
        if (runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        return database.MarkIncomingEnvelopeAsHandledInTransactionAsync(
            connection, transaction, incoming, keepUntil, cancellationToken);
    }

    public void ConfirmCommitted(Envelope incoming) =>
        incoming.Status = EnvelopeStatus.Handled;
}
