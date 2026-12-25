// =============================================================================
// <copyright file="PostgresDurableMessageTransport.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal sealed class NoOpTerminalOutboxEmitter : ITerminalOutboxEmitter
{
    public static NoOpTerminalOutboxEmitter Instance { get; } = new();

    public Uri ValidateRoute(Type messageType, string schema) =>
        throw new InvalidOperationException(
            $"Terminal message '{schema}' ('{messageType.FullName}') requires an ITerminalOutboxEmitter registration (for example, LevelUp.Bifrost.Durable.Wolverine).");

    public Task ConfigureTransportAsync(CancellationToken cancellationToken = default) =>
        Task.CompletedTask;

    public Task StageInContextAsync(
        WorkflowTransactionContext context,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Install LevelUp.Bifrost.Durable.Wolverine or register a custom ITerminalOutboxEmitter to emit terminal messages.");

    public Task<IOutboxFlushHandle> StageInTransactionAsync(
        NpgsqlTransaction transaction,
        IWorkflowTerminalMessage message,
        Uri expectedDestination,
        ReadOnlyMemory<byte> expectedBodyUtf8,
        Func<ValueTask>? observeEnvelopeStaged = null,
        CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Install LevelUp.Bifrost.Durable.Wolverine or register a custom ITerminalOutboxEmitter to emit terminal messages.");
}

/// <summary>
/// Built-in PostgreSQL transactional wake queue and durable inbox deduplicator backed by
/// <c>bifrost_allocation.internal_message</c> and <c>bifrost_allocation.handled_message</c> (#575, #593).
/// </summary>
public sealed partial class PostgresDurableMessageTransport : IDurableTransactionOutbox, IDurableInboxTransaction, IHostedService, IDisposable
{
    private const string AdmissionQueueName = DurableWorkflowRegistration.AdmissionQueue;
    private const string OutcomeQueueName = DurableWorkflowRegistration.OutcomeQueue;
    private static readonly TimeSpan ListeningEmptyQueueIdleDelay = TimeSpan.FromSeconds(5);

    private readonly NpgsqlDataSource dataSource;
    private readonly string serviceSchema;
    private readonly string wakeKey;
    private readonly IServiceScopeFactory? scopeFactory;
    private readonly ILogger<PostgresDurableMessageTransport> logger;
    private volatile bool internalMessageTablePresent;
    private volatile bool handledMessageTablePresent;
    private readonly Func<IServiceProvider, string, string, DurableMessageEnvelope, CancellationToken, Task>? customDispatcher;
    private readonly string[] subscribedQueues;
    private readonly SemaphoreSlim wakeSignal = new(0, int.MaxValue);
    private CancellationTokenSource? workerCts;
    private Task? workerLoop;
    private long lastHandledPurgeTicks;
    private long observedNextDueUtcTicks;
    private int disposed;

    /// <summary>Initializes a new instance of the <see cref="PostgresDurableMessageTransport"/> class.</summary>
    public PostgresDurableMessageTransport(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        ILogger<PostgresDurableMessageTransport> logger,
        IServiceScopeFactory? scopeFactory = null,
        IEnumerable<string>? subscribedQueues = null,
        TimeSpan? keepAfterHandling = null,
        Func<IServiceProvider, string, string, DurableMessageEnvelope, CancellationToken, Task>? customDispatcher = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(serviceSchema);
        ArgumentNullException.ThrowIfNull(logger);
        this.dataSource = dataSource;
        this.serviceSchema = serviceSchema;
        this.wakeKey = $"internal_msg:{serviceSchema}";
        this.logger = logger;
        this.scopeFactory = scopeFactory;
        this.customDispatcher = customDispatcher;
        this.subscribedQueues = subscribedQueues is null ? [AdmissionQueueName, OutcomeQueueName] : [.. subscribedQueues];
        this.KeepAfterHandling = keepAfterHandling ?? TimeSpan.FromMinutes(5);
    }

    internal bool IsRunning => this.workerLoop is { IsCompleted: false };

    /// <inheritdoc />
    public TimeSpan KeepAfterHandling { get; }

    /// <inheritdoc />
    public ValueTask<IDurableOutboxSession> EnlistAsync(
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return ValueTask.FromResult<IDurableOutboxSession>(new Session(this, transaction));
    }

    /// <inheritdoc />
    public bool IsValidIncoming(DurableMessageEnvelope incoming) =>
        incoming is { PersistedInInbox: true, Destination: not null };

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
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.handled_message (service_schema, message_id, keep_until, handled_at)
            VALUES ($1, $2, $3, clock_timestamp())
            ON CONFLICT (service_schema, message_id) DO NOTHING
            RETURNING message_id
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(this.serviceSchema);
        cmd.Parameters.AddWithValue(incoming.Id);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = keepUntil.ToUniversalTime() });
        object? inserted = await cmd.ExecuteScalarAsync(cancellationToken);
        if (inserted is null)
        {
            throw new DuplicateDurableMessageException(incoming.Id);
        }
    }

    /// <inheritdoc />
    public void ConfirmCommitted(DurableMessageEnvelope incoming)
    {
        _ = incoming;
    }

    /// <summary>Pulses the background drain loop immediately after a transaction commits.</summary>
    public void Pulse()
    {
        if (Volatile.Read(ref this.disposed) != 0)
        {
            return;
        }

        PostgresWakeNotifier.SharedFor(this.dataSource).PulseLocal(this.wakeKey);
        if (this.wakeSignal.CurrentCount == 0)
        {
            try
            {
                this.wakeSignal.Release();
            }
            catch (ObjectDisposedException)
            {
            }
            catch (SemaphoreFullException)
            {
            }
        }
    }

    /// <summary>Drains up to <paramref name="batchSize"/> due messages across subscribed queues once.</summary>
    public async Task<int> DrainOnceAsync(int batchSize = 32, CancellationToken cancellationToken = default)
    {
        if (this.subscribedQueues.Length == 0 || (this.scopeFactory is null && this.customDispatcher is null))
        {
            return 0;
        }

        await this.MaybePurgeExpiredHandledMessagesAsync(cancellationToken);

        List<ClaimedInternalMessage>? claimed = null;
        long nextDueTicks = 0;
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            if (!this.internalMessageTablePresent)
            {
                await using var checkCmd = new NpgsqlCommand(
                    "SELECT to_regclass('bifrost_allocation.internal_message') IS NOT NULL",
                    conn);
                if (await checkCmd.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    Volatile.Write(ref this.observedNextDueUtcTicks, 0);
                    return 0;
                }

                this.internalMessageTablePresent = true;
            }

            await using var cmd = new NpgsqlCommand(
                """
                WITH due AS (
                    SELECT message_id
                    FROM bifrost_allocation.internal_message
                    WHERE service_schema = $1
                      AND queue_name = ANY($2::text[])
                      AND not_before <= clock_timestamp()
                      AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                    ORDER BY not_before ASC, created_at ASC
                    LIMIT $3
                    FOR UPDATE SKIP LOCKED
                ),
                claimed AS (
                    UPDATE bifrost_allocation.internal_message AS m
                    SET attempts = m.attempts + 1,
                        lease_until = clock_timestamp() + interval '30 seconds'
                    FROM due
                    WHERE m.service_schema = $1 AND m.message_id = due.message_id
                    RETURNING m.message_id, m.queue_name, m.message_kind, m.payload::text AS payload_text, m.attempts, m.headers::text AS headers_text
                )
                SELECT true AS is_row, message_id, queue_name, message_kind, payload_text, attempts, headers_text, NULL::timestamptz AS next_due
                FROM claimed
                UNION ALL
                SELECT false AS is_row, NULL::uuid, NULL::text, NULL::text, NULL::text, 0, NULL::text,
                       (SELECT MIN(COALESCE(lease_until, not_before))
                        FROM bifrost_allocation.internal_message
                        WHERE service_schema = $1 AND queue_name = ANY($2::text[]))
                WHERE NOT EXISTS (SELECT 1 FROM claimed)
                """,
                conn);
            cmd.Parameters.AddWithValue(this.serviceSchema);
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = this.subscribedQueues });
            cmd.Parameters.AddWithValue(batchSize);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.GetBoolean(0))
                {
                    (claimed ??= []).Add(new ClaimedInternalMessage(
                        reader.GetGuid(1),
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetString(4),
                        reader.GetInt32(5),
                        await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6)));
                }
                else if (!await reader.IsDBNullAsync(7, cancellationToken))
                {
                    DateTimeOffset nextDue = await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
                    nextDueTicks = nextDue.UtcTicks;
                }
            }
        }

        if (claimed is null || claimed.Count == 0)
        {
            Volatile.Write(ref this.observedNextDueUtcTicks, nextDueTicks);
            return 0;
        }

        int processed = 0;
        bool hadBackoff = false;
        for (int i = 0; i < claimed.Count; i++)
        {
            var item = claimed[i];
            if (i > 0 && !await this.TryRefreshClaimedLeaseAsync(item.MessageId, item.Attempts, cancellationToken))
            {
                continue;
            }

            IReadOnlyDictionary<string, string?>? parsedHeaders = string.IsNullOrWhiteSpace(item.HeadersJson)
                ? null
                : JsonSerializer.Deserialize(item.HeadersJson, DurableDefaultJsonContext.Default.DictionaryStringNullableString);
            byte[] utf8 = Encoding.UTF8.GetBytes(item.PayloadJson);
            var envelope = new DurableMessageEnvelope(
                item.MessageId,
                new Uri($"postgresql://bifrost/{item.QueueName}"),
                utf8,
                PersistedInInbox: true,
                Headers: parsedHeaders);
            bool deleteFromQueue = false;
            try
            {
                await this.DispatchMessageAsync(item.MessageKind, item.PayloadJson, envelope, cancellationToken);
                deleteFromQueue = true;
                processed++;
            }
            catch (DuplicateDurableMessageException)
            {
                deleteFromQueue = true;
                processed++;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                LogInternalDispatchFailure(this.logger, item.MessageKind, item.MessageId, item.Attempts, ex);
                await this.BackoffFailedMessageAsync(item.MessageId, item.Attempts, CancellationToken.None);
                hadBackoff = true;
            }

            if (deleteFromQueue)
            {
                await this.DeleteQueueMessageAsync(item.MessageId, item.Attempts, CancellationToken.None);
            }
        }

        if (hadBackoff)
        {
            Volatile.Write(ref this.observedNextDueUtcTicks, DateTimeOffset.UtcNow.AddMilliseconds(100).UtcTicks);
        }

        return processed;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (this.subscribedQueues.Length == 0 || (this.scopeFactory is null && this.customDispatcher is null))
        {
            return Task.CompletedTask;
        }

        this.workerCts = new CancellationTokenSource();
        var token = this.workerCts.Token;
        this.workerLoop = Task.Run(() => this.RunLoopAsync(token), CancellationToken.None);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (this.workerCts is { } cts)
        {
            await cts.CancelAsync();
        }

        if (this.workerLoop is { } loop)
        {
            try
            {
                await loop.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        this.workerCts?.Cancel();
        this.workerCts?.Dispose();
        this.wakeSignal.Dispose();
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        var wakeNotifier = PostgresWakeNotifier.SharedFor(this.dataSource);
        await using var wakeScope = wakeNotifier.AcquireScope();
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                long observedEpoch = wakeNotifier.ReadEpoch(this.wakeKey);
                int drained;
                do
                {
                    drained = await this.DrainOnceAsync(32, cancellationToken);
                }
                while (drained >= 32 && !cancellationToken.IsCancellationRequested);

                long dueTicks = Volatile.Read(ref this.observedNextDueUtcTicks);
                TimeSpan idleDelay;
                if (dueTicks > 0)
                {
                    TimeSpan remaining = TimeSpan.FromTicks(Math.Max(0, dueTicks - DateTimeOffset.UtcNow.UtcTicks));
                    idleDelay = remaining < TimeSpan.FromMilliseconds(5)
                        ? TimeSpan.FromMilliseconds(5)
                        : (remaining < DurableWorkflowRegistration.DefaultQueuePollingInterval
                            ? remaining
                            : DurableWorkflowRegistration.DefaultQueuePollingInterval);
                }
                else
                {
                    idleDelay = wakeNotifier.IsListening
                        ? ListeningEmptyQueueIdleDelay
                        : DurableWorkflowRegistration.DefaultQueuePollingInterval;
                }

                _ = await wakeNotifier.WaitForWakeAsync(this.wakeKey, observedEpoch, idleDelay, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogWorkerPollFailure(this.logger, ex);
                await Task.Delay(TimeSpan.FromMilliseconds(250), cancellationToken);
            }
        }
    }

    private async Task DispatchMessageAsync(
        string messageKind,
        string payloadJson,
        DurableMessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        if (this.scopeFactory is not null)
        {
            await using var scope = this.scopeFactory.CreateAsyncScope();
            if (this.customDispatcher is not null)
            {
                await this.customDispatcher(scope.ServiceProvider, messageKind, payloadJson, envelope, cancellationToken);
                return;
            }

            await DispatchBuiltInAsync(scope.ServiceProvider, messageKind, payloadJson, envelope, cancellationToken);
            return;
        }

        await this.customDispatcher!(EmptyServiceProvider.Instance, messageKind, payloadJson, envelope, cancellationToken);
    }

    private async Task<bool> TryRefreshClaimedLeaseAsync(Guid messageId, int attempts, CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.internal_message
            SET lease_until = clock_timestamp() + interval '30 seconds'
            WHERE service_schema = $1
              AND message_id = $2
              AND attempts = $3
              AND lease_until > clock_timestamp()
            RETURNING 1
            """,
            conn);
        cmd.Parameters.AddWithValue(this.serviceSchema);
        cmd.Parameters.AddWithValue(messageId);
        cmd.Parameters.AddWithValue(attempts);
        return await cmd.ExecuteScalarAsync(cancellationToken) is not null;
    }

    private async Task MaybePurgeExpiredHandledMessagesAsync(CancellationToken cancellationToken)
    {
        long nowTicks = Environment.TickCount64;
        long previous = Volatile.Read(ref this.lastHandledPurgeTicks);
        if (previous != 0 && nowTicks - previous < 60_000)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref this.lastHandledPurgeTicks, nowTicks, previous) != previous)
        {
            return;
        }

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        if (!this.handledMessageTablePresent)
        {
            await using var checkCmd = new NpgsqlCommand(
                "SELECT to_regclass('bifrost_allocation.handled_message') IS NOT NULL",
                conn);
            if (await checkCmd.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return;
            }

            this.handledMessageTablePresent = true;
        }

        await using var delCmd = new NpgsqlCommand(
            """
            DELETE FROM bifrost_allocation.handled_message AS h
            WHERE h.service_schema = $1 AND h.keep_until < clock_timestamp()
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.internal_message AS m
                              WHERE m.service_schema = h.service_schema AND m.message_id = h.message_id)
            """,
            conn);
        delCmd.Parameters.AddWithValue(this.serviceSchema);
        await delCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static Task DispatchBuiltInAsync(
        IServiceProvider provider,
        string messageKind,
        string payloadJson,
        DurableMessageEnvelope envelope,
        CancellationToken cancellationToken) =>
        messageKind switch
        {
            "admission" => provider.GetRequiredService<DurableDispatcher>().DispatchNextAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableAdmissionMessage)!,
                envelope,
                cancellationToken),
            "outcome" => provider.GetRequiredService<DurableCoordinator>().ResumeAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableOutcomeMessage)!.Notification,
                envelope,
                cancellationToken),
            "child_outcome" => provider.GetRequiredService<DurableCoordinator>().ResumeChildAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableChildOutcomeMessage)!,
                envelope,
                cancellationToken),
            "approval_timeout" => provider.GetRequiredService<DurableCoordinator>().ExpireApprovalAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableApprovalTimeout)!,
                envelope,
                cancellationToken),
            "sleep_wake" => provider.GetRequiredService<DurableCoordinator>().CompleteSleepAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableSleepWake)!,
                envelope,
                cancellationToken),
            "signal_timeout" => provider.GetRequiredService<DurableCoordinator>().ExpireSignalAsync(
                JsonSerializer.Deserialize(payloadJson, DurableDefaultJsonContext.Default.DurableSignalTimeout)!,
                envelope,
                cancellationToken),
            _ => throw new NotSupportedException($"Unsupported internal durable message kind '{messageKind}'."),
        };

    private async Task DeleteQueueMessageAsync(Guid messageId, int attempts, CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.internal_message WHERE service_schema = $1 AND message_id = $2 AND attempts = $3",
            conn);
        cmd.Parameters.AddWithValue(this.serviceSchema);
        cmd.Parameters.AddWithValue(messageId);
        cmd.Parameters.AddWithValue(attempts);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task BackoffFailedMessageAsync(Guid messageId, int attempts, CancellationToken cancellationToken)
    {
        int backoffMs = Math.Min(5000, 100 * (1 << Math.Min(attempts, 6)));
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.internal_message
            SET lease_until = NULL,
                not_before = clock_timestamp() + ($3::int * interval '1 millisecond')
            WHERE service_schema = $1
              AND message_id = $2
              AND attempts = $4
            """,
            conn);
        cmd.Parameters.AddWithValue(this.serviceSchema);
        cmd.Parameters.AddWithValue(messageId);
        cmd.Parameters.AddWithValue(backoffMs);
        cmd.Parameters.AddWithValue(attempts);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private (string Queue, string Kind, string Json) ClassifyAndSerialize<T>(T message) where T : class => message switch
    {
        DurableAdmissionMessage m => (AdmissionQueueName, "admission", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableAdmissionMessage)),
        DurableOutcomeMessage m => (OutcomeQueueName, "outcome", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableOutcomeMessage)),
        DurableChildOutcomeMessage m => (OutcomeQueueName, "child_outcome", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableChildOutcomeMessage)),
        DurableApprovalTimeout m => (OutcomeQueueName, "approval_timeout", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableApprovalTimeout)),
        DurableSleepWake m => (OutcomeQueueName, "sleep_wake", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableSleepWake)),
        DurableSignalTimeout m => (OutcomeQueueName, "signal_timeout", JsonSerializer.Serialize(m, DurableDefaultJsonContext.Default.DurableSignalTimeout)),
        _ when this.customDispatcher is not null && this.subscribedQueues.Contains("custom", StringComparer.Ordinal) =>
            ("custom", typeof(T).FullName ?? typeof(T).Name, JsonSerializer.Serialize(message)),
        _ => throw new InvalidOperationException(
            $"Custom durable message type '{typeof(T).FullName ?? typeof(T).Name}' requires a customDispatcher subscribed to the 'custom' queue."),
    };

    private sealed class EmptyServiceProvider : IServiceProvider
    {
        public static readonly EmptyServiceProvider Instance = new();

        public object? GetService(Type serviceType) => null;
    }

    [LoggerMessage(EventId = 1251, Level = LogLevel.Warning,
        Message = "Internal durable message {MessageKind} ({MessageId}, attempt {Attempts}) failed; backing off")]
    private static partial void LogInternalDispatchFailure(
        ILogger logger, string messageKind, Guid messageId, int attempts, Exception exception);

    [LoggerMessage(EventId = 1252, Level = LogLevel.Warning,
        Message = "Internal durable message drain poll failed")]
    private static partial void LogWorkerPollFailure(ILogger logger, Exception exception);

    private readonly record struct ClaimedInternalMessage(
        Guid MessageId,
        string QueueName,
        string MessageKind,
        string PayloadJson,
        int Attempts,
        string? HeadersJson);

    private sealed class Session(PostgresDurableMessageTransport owner, NpgsqlTransaction transaction) : IDurableOutboxSession
    {
        private int stagedCount;

        public async ValueTask SendAsync<T>(
            T message,
            DateTimeOffset? scheduledTime = null,
            IReadOnlyDictionary<string, string?>? headers = null,
            CancellationToken cancellationToken = default)
            where T : class
        {
            ArgumentNullException.ThrowIfNull(message);
            var (queue, kind, json) = owner.ClassifyAndSerialize(message);
            string? headersJson = null;
            if (headers is { Count: > 0 })
            {
                var headerCopy = headers as Dictionary<string, string?> ?? new Dictionary<string, string?>(headers, StringComparer.Ordinal);
                headersJson = JsonSerializer.Serialize(headerCopy, DurableDefaultJsonContext.Default.DictionaryStringNullableString);
            }

            Guid messageId = Guid.CreateVersion7();
            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.internal_message
                    (service_schema, message_id, queue_name, message_kind, payload, not_before, attempts, lease_until, created_at, headers)
                VALUES ($1, $2, $3, $4, $5::jsonb, COALESCE($6, clock_timestamp()), 0, NULL, clock_timestamp(), $7::jsonb)
                """,
                transaction.Connection!,
                transaction);
            cmd.Parameters.AddWithValue(owner.serviceSchema);
            cmd.Parameters.AddWithValue(messageId);
            cmd.Parameters.AddWithValue(queue);
            cmd.Parameters.AddWithValue(kind);
            cmd.Parameters.AddWithValue(json);
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.TimestampTz,
                Value = scheduledTime is { } due ? due.ToUniversalTime() : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Jsonb,
                Value = (object?)headersJson ?? DBNull.Value,
            });
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            this.stagedCount++;
        }

        public Task FlushOutgoingMessagesAsync(CancellationToken cancellationToken = default)
        {
            _ = cancellationToken;
            if (this.stagedCount > 0)
            {
                owner.Pulse();
                PostgresWakeNotifier.SharedFor(owner.dataSource).ScheduleNotify(owner.wakeKey);
            }

            return Task.CompletedTask;
        }
    }
}
