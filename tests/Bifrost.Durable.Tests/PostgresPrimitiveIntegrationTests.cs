// =============================================================================
// <copyright file="PostgresPrimitiveIntegrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions.Shared;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using NpgsqlTypes;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class PostgresPrimitiveIntegrationTests
{
    [Test]
    [NotInParallel]
    public async Task ReentrancyFollowsTheAwaitingCallerAndEndsWithTheCheckout()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        using var detection = new PoolDetection();
        await using (var outer = await WorkflowConnectionScope.OpenAsync(source))
        {
            await Task.Yield();
            await Assert.That(() => CheckoutAsync(source)).Throws<PoolReentrancyException>();
            await Assert.That(() => RetainedCheckoutAsync(source)).Throws<PoolReentrancyException>();
        }

        await RetainedCheckoutAsync(source);
        await CheckoutAsync(source);
    }

    [Test]
    [NotInParallel]
    public async Task IndependentSourcesAndUnpooledSessionsDoNotShareARegistration(CancellationToken token)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var first = CreatePool(database.ConnectionString);
        await using var second = CreatePool(database.ConnectionString);
        await using var dedicated = BifrostNpgsqlDataSourceDefaults.CreateDedicated(database.ConnectionString);
        using var detection = new PoolDetection();
        await using var outer = await WorkflowConnectionScope.OpenAsync(first, token);
        await CheckoutAsync(second);
        await RetainedCheckoutAsync(second);
        await using var unpooled = await WorkflowConnectionScope.OpenAsync(dedicated, token);
        await CheckoutAsync(dedicated);
        await using var direct = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.ConnectionString, token);
        await CheckoutAsync(database.ConnectionString);
        await Assert.That(() => CheckoutAsync(first)).Throws<PoolReentrancyException>();
    }

    [Test]
    [NotInParallel]
    public async Task ConnectionStringPoolTracksEquivalentCheckoutsIndependentlyFromSources(CancellationToken token)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var settings = PoolSettings(database.ConnectionString);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings);
        using var detection = new PoolDetection();
        string pooled = settings.ConnectionString;
        try
        {
            await using var outer = await WorkflowConnectionScope.OpenFromConnectionStringAsync(pooled, token);
            await CheckoutAsync(source);
            await Assert.That(() => CheckoutAsync(pooled + ";")).Throws<PoolReentrancyException>();
            await Assert.That(() => CheckoutAsync(pooled + ";Target Session Attributes=any")).Throws<PoolReentrancyException>()
                .Because("Npgsql leaves the target session attributes out of its pool key");
            await Assert.That(() => RetainedCheckoutAsync(pooled)).Throws<PoolReentrancyException>();
        }
        finally
        {
            WorkflowConnectionScope.ClearPool(pooled);
        }
    }

    [Test]
    [NotInParallel]
    public async Task MultiHostPoolSharesItsTargetViewsInEitherCheckoutOrder(CancellationToken token)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var settings = PoolSettings(database.ConnectionString);
        settings.Host = $"{settings.Host},{settings.Host}";
        await using var root = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings);
        await using var independent = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings);
        var multi = (NpgsqlMultiHostDataSource)root;
        using var detection = new PoolDetection();
        await using (var outer = await WorkflowConnectionScope.OpenAsync(multi, token))
        {
            await CheckoutAsync(independent);
            await Assert.That(() => CheckoutAsync(multi.WithTargetSession(TargetSessionAttributes.Primary)))
                .Throws<PoolReentrancyException>();
        }

        await using var view = await WorkflowConnectionScope.OpenAsync(multi.WithTargetSession(TargetSessionAttributes.Any), token);
        await Assert.That(() => CheckoutAsync(multi)).Throws<PoolReentrancyException>();
    }

    [Test]
    public async Task DedicatedSessionsRejectPoolBypassesAndNeverMultiplex()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var pooled = CreatePool(database.ConnectionString);
        await Assert.That(() => DedicatedCheckoutAsync(pooled)).Throws<ArgumentException>();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreateDedicated(
            database.ConnectionString, static builder => builder.ConnectionStringBuilder.Multiplexing = true);
        var settings = new NpgsqlConnectionStringBuilder(source.ConnectionString);
        await Assert.That(settings.Pooling).IsFalse();
        await Assert.That(settings.Multiplexing).IsFalse();
        await Assert.That(settings.NoResetOnClose).IsFalse();
        await Assert.That(settings.MaxAutoPrepare).IsZero();
        await DedicatedCheckoutAsync(source);
    }

    [Test]
    public async Task AutocommitRequiresPositiveRollbackEvidenceAfterDispatch()
    {
        var retry = PostgresTransientRetry.Start();
        var saturated = new PostgresException("busy", "FATAL", "FATAL", PostgresErrorCodes.TooManyConnections);
        var deadlock = new PostgresException("deadlock", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected);
        var conflict = new PostgresException("conflict", "ERROR", "ERROR", PostgresErrorCodes.SerializationFailure);
        var transport = new NpgsqlException("The connection was lost.", new IOException());
        await Assert.That(retry.ShouldRetry(saturated)).IsTrue();
        await Assert.That(retry.ShouldRetry(transport)).IsTrue();
        await Assert.That(retry.ShouldRetry(saturated, autocommit: true)).IsFalse();
        await Assert.That(retry.ShouldRetry(transport, autocommit: true)).IsFalse();
        await Assert.That(retry.ShouldRetry(deadlock, autocommit: true)).IsTrue();
        await Assert.That(retry.ShouldRetry(conflict, autocommit: true)).IsTrue();
    }

    [Test]
    public async Task DeferredSerializationFailureRetriesOnlyTheRolledBackWrite()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var setup = source.CreateCommand("""
            CREATE TABLE attempts (attempt integer);
            CREATE FUNCTION fail_first() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.attempt = 1 THEN RAISE SQLSTATE '40001'; END IF;
                RETURN NEW;
            END $$;
            CREATE CONSTRAINT TRIGGER defer_failure AFTER INSERT ON attempts
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_first();
            """);
        await setup.ExecuteNonQueryAsync();
        int attempts = 0;
        int result = await PostgresTransientRetry.RunTransactionalAsync<string, int>(
            source, "INSERT INTO attempts VALUES ($1)", async (scope, tx, sql, token) =>
            {
                await using var insert = new NpgsqlCommand(sql, scope.Connection, tx.Transaction);
                PgParamBuilder.For(insert.Parameters).Int(++attempts);
                await insert.ExecuteNonQueryAsync(token);
                return attempts;
            },
            maxAttempts: 2);
        await using var read = source.CreateCommand("SELECT array_agg(attempt) FROM attempts");
        var written = (int[])(await read.ExecuteScalarAsync() ?? throw new InvalidOperationException("Missing attempts."));
        await Assert.That(result).IsEqualTo(2);
        StrictSequenceAssert.Equal([2], written);
    }

    [Test]
    public async Task UncertainCommitCannotBeReplayedFromACopy()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(source);
        await using var tx = await scope.BeginRepeatableAttemptAsync();
        var copy = tx;
        var retry = PostgresTransientRetry.Start(2);
        var error = new PostgresException("serialization", "ERROR", "ERROR", PostgresErrorCodes.SerializationFailure);
        await Assert.That(retry.ShouldRetry(error, copy)).IsTrue();
        using var sending = new ScopedPgTransaction.Completion(tx, commit: true);
        await Assert.That(copy.IsCommitUncertain).IsTrue();
        await Assert.That(retry.ShouldRetry(error, copy)).IsFalse();
        await Assert.That(() => copy.Transaction).Throws<ObjectDisposedException>();
        await Assert.That(() => FencedCommit.CommitAsync(copy).AsTask()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task OnlyOneCopyCanAuthorizeACommitAndOldRentalsCannotTouchTheNextAttempt()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(source);
        await using var first = await scope.BeginRepeatableAttemptAsync();
        var copy = first;
        var ready = new DeterministicLatch();
        var attempts = new Task<bool>[16];
        for (int index = 0; index < attempts.Length; index++)
        {
            attempts[index] = TryCommitAsync(copy, ready);
        }

        ready.Release();
        var outcomes = await Task.WhenAll(attempts);
        await Assert.That(outcomes.Count(static sent => sent)).IsEqualTo(1);
        await Assert.That(first.CommitAttempted).IsTrue();
        await Assert.That(first.IsCommitUncertain).IsFalse();
        await Assert.That(() => copy.Transaction).Throws<ObjectDisposedException>();
        await first.DisposeAsync();

        for (int cycle = 0; cycle < 3; cycle++)
        {
            await using var next = await scope.BeginRepeatableAttemptAsync();
            await Assert.That(() => FencedCommit.CommitAsync(copy).AsTask()).Throws<ObjectDisposedException>();
            await copy.DisposeAsync();
            await Assert.That(next.CommitAttempted).IsFalse();
            await FencedCommit.CommitAsync(next);
            copy = next;
        }

        static async Task<bool> TryCommitAsync(ScopedPgTransaction transaction, DeterministicLatch ready)
        {
            await ready.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                await FencedCommit.CommitAsync(transaction);
                return true;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }
    }

    [Test]
    public async Task DisposalWaitsForTheCommitDecisionBeforeRecyclingTheTransaction()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(source);
        await using var transaction = await scope.BeginRepeatableAttemptAsync();
        using var sending = new ScopedPgTransaction.Completion(transaction, commit: true);
        var disposal = transaction.DisposeAsync().AsTask();
        await Assert.That(disposal.IsCompleted).IsFalse();
        sending.Dispose();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));

        await using var next = await scope.BeginRepeatableAttemptAsync();
        sending.Dispose();
        await Assert.That(next.CommitAttempted).IsFalse();
        await next.RollbackAsync();
        await Assert.That(() => next.Transaction).Throws<ObjectDisposedException>();
        await Assert.That(() => FencedCommit.CommitAsync(next).AsTask()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task ScalarTypesRemainPinnedAcrossNullsAndNonUtcOffsets()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var command = source.CreateCommand("""
            SELECT pg_typeof($1)::text, pg_typeof($2)::text, pg_typeof($3)::text, pg_typeof($4)::text,
                   pg_typeof($5)::text, pg_typeof($6)::text, pg_typeof($7)::text,
                   $1, $2, $3, $4, $5, $6, $7
            """);
        var instant = new DateTimeOffset(2024, 2, 29, 12, 34, 56, TimeSpan.FromHours(5.5));
        PgParamBuilder.For(command.Parameters)
            .Text(null)
            .Int(null)
            .TimestampTz(instant)
            .TimestampTz((DateTimeOffset?)null)
            .Interval(null)
            .Bytea((byte[]?)null)
            .TextArray(null);

        await using var reader = await command.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        var row = PgRowReader.Over(reader);
        var types = (row.String(0), row.String(1), row.String(2), row.String(3), row.String(4), row.String(5), row.String(6));
        var utc = row.DateTimeUtc(9);
        var offset = row.DateTimeOffset(9).Offset;
        bool nulls = row.StringOrNull(7) is null && row.Int32OrNull(8) is null && row.DateTimeOffsetOrNull(10) is null
            && row.TimeSpanOrNull(11) is null && row.BytesOrNull(12) is null && row.ClassOrNull<string[]>(13) is null;

        await Assert.That(types).IsEqualTo(("text", "integer", "timestamp with time zone", "timestamp with time zone",
            "interval", "bytea", "text[]"));
        await Assert.That(utc).IsEqualTo(instant.UtcDateTime);
        await Assert.That(offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(nulls).IsTrue();
    }

    [Test]
    public async Task TypedArraysTransmitOnlyTheActiveSlotsIncludingSqlNulls()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        using var values = PooledUnnestColumn<int?>.Rent(3);
        values[0] = 7;
        values[1] = null;
        values[2] = 9;
        await using var command = source.CreateCommand("""
            SELECT cardinality($1), ($1)[1], ($1)[2], ($1)[3], pg_typeof($2)::text, $2 IS NULL
            """);
        PgParamBuilder.For(command.Parameters).Array(NpgsqlDbType.Integer, values).Uuid((Guid?)null);
        await using var reader = await command.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        var row = PgRowReader.Over(reader);
        var observed = (row.Int32(0), row.Int32(1), row.IsNull(2), row.Int32(3), row.String(4), row.Boolean(5));
        await Assert.That(observed).IsEqualTo((3, 7, true, 9, "uuid", true));
    }

    [Test]
    public async Task PreparedArraySlotsDetachTheirRentalAndAcceptShorterExecutions()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var session = await WorkflowConnectionScope.OpenAsync(source);
        await using var command = new NpgsqlCommand("SELECT cardinality($1) * $2 + ($1)[1]", session.Connection);
        var argument = PgParamBuilder.For(command.Parameters).AddReusableColumn<int>(NpgsqlDbType.Integer);
        var multiplier = PgParamBuilder.For(command.Parameters).AddReusable(NpgsqlDbType.Integer, 10);
        await command.PrepareAsync();
        using (var initial = PgParamBuilder.For(command.Parameters).BindColumn<int>(0, 3))
        {
            initial[0] = 1;
            initial[1] = 2;
            initial[2] = 3;
            await Assert.That(await command.ExecuteScalarAsync()).IsEqualTo(31);
        }

        await Assert.That(argument.TypedValue.Count).IsZero();
        multiplier.TypedValue = 20;
        using (var shorter = PgParamBuilder.For(command.Parameters).BindColumn<int>(0, 1))
        {
            shorter[0] = 7;
            await Assert.That(await command.ExecuteScalarAsync()).IsEqualTo(27);
        }

        await Assert.That(argument.TypedValue.Count).IsZero();
    }

    [Test]
    public async Task BatchParametersKeepSeparateColumnsAfterTheBorrowedViewsEnd()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(source);
        using var columns = PooledUnnestBatch.Open();
        await using var batch = new NpgsqlBatch(scope.Connection);
        for (int value = 1; value <= 3; value++)
        {
            var command = new NpgsqlBatchCommand("SELECT ($1)[1], cardinality($1)");
            PgParamBuilder.For(command.Parameters).Single(NpgsqlDbType.Integer, columns, value);
            batch.BatchCommands.Add(command);
        }

        await using var reader = await batch.ExecuteReaderAsync();
        int expected = 1;
        do
        {
            await Assert.That(await reader.ReadAsync()).IsTrue();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(expected++);
            await Assert.That(reader.GetInt32(1)).IsEqualTo(1);
        }
        while (await reader.NextResultAsync());

        await Assert.That(expected).IsEqualTo(4);
    }

    [Test]
    public async Task StalledUnlistenRetiresThePhysicalSessionBeforeItsCallbackReturns(CancellationToken token)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = CreatePool(database.ConnectionString);
        var clock = new FakeTimeProvider();
        using var stalled = new StalledUnlisten();
        var timeout = TimeSpan.FromSeconds(2);
        await using var session = await PostgresNotificationSession.ConnectAsync(
            source, ListenAsync, static _ => { }, stalled.ExecuteAsync,
            unlistenTimeout: timeout, timeProvider: clock, cancellationToken: token);
        int previousBackend = session.Connection.ProcessID;
        var closing = session.DisposeAsync().AsTask();
        var deadline = await stalled.Started.WaitAsync(TimeSpan.FromSeconds(10), token);
        await Assert.That(closing.IsCompleted).IsFalse();
        clock.Advance(timeout);
        await closing.WaitAsync(TimeSpan.FromSeconds(10), token);

        await Assert.That(deadline.IsCancellationRequested).IsTrue();
        await Assert.That(stalled.IsPending).IsTrue();
        await using var fresh = await WorkflowConnectionScope.OpenAsync(source, token);
        await Assert.That(fresh.Connection.ProcessID).IsNotEqualTo(previousBackend);
        await using var check = new NpgsqlCommand("SELECT count(*) FROM pg_listening_channels()", fresh.Connection);
        await Assert.That(await check.ExecuteScalarAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task InfiniteUnlistenTimeoutIsRejectedBeforeOpeningTheSession()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        await Assert.That(() => SubscribeAsync(source)).Throws<ArgumentOutOfRangeException>();

        static async Task SubscribeAsync(NpgsqlDataSource source)
        {
            await using var session = await PostgresNotificationSession.ConnectAsync(
                source, ListenAsync, static _ => { }, unlistenTimeout: Timeout.InfiniteTimeSpan);
        }
    }

    [Test]
    public async Task MultiplexedNotificationFallbackIsRejectedBeforeOpeningTheSession()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(
            "Host=localhost;Database=unused;Multiplexing=true;Max Auto Prepare=0");
        await Assert.That(() => SubscribeAsync(source)).Throws<ArgumentException>();

        static async Task SubscribeAsync(NpgsqlDataSource source)
        {
            await using var session = await PostgresNotificationSession.ConnectAsync(source, ListenAsync, static _ => { });
        }
    }

    [Test]
    public async Task FailedUnlistenRetiresTheSubscribedPooledSession()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await using (var session = await PostgresNotificationSession.ConnectAsync(
            source, ListenAsync, static _ => { }, static (_, _) => throw new TimeoutException("UNLISTEN timed out.")))
        {
            await using var subscribed = new NpgsqlCommand("SELECT count(*) FROM pg_listening_channels()", session.Connection);
            await Assert.That(await subscribed.ExecuteScalarAsync()).IsEqualTo(1L);
        }

        await using var check = source.CreateCommand("SELECT count(*) FROM pg_listening_channels()");
        await Assert.That(await check.ExecuteScalarAsync()).IsEqualTo(0L);
    }

    [Test]
    public async Task UnexpectedUnlistenFailureRetiresTheSessionAndPreservesTheError()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = CreatePool(database.ConnectionString);
        await Assert.That(() => SubscribeAndFailAsync(source)).Throws<ArgumentException>();
        await using var check = source.CreateCommand("SELECT count(*) FROM pg_listening_channels()");
        await Assert.That(await check.ExecuteScalarAsync()).IsEqualTo(0L);
    }

    private static async Task SubscribeAndFailAsync(NpgsqlDataSource source)
    {
        await using var session = await PostgresNotificationSession.ConnectAsync(
            source, ListenAsync, static _ => { }, static (_, _) => throw new ArgumentException("Invalid callback state."));
    }

    private static NpgsqlDataSource CreatePool(string connectionString) =>
        BifrostNpgsqlDataSourceDefaults.CreatePooled(PoolSettings(connectionString));

    private static NpgsqlConnectionStringBuilder PoolSettings(string connectionString) =>
        new(connectionString)
        {
            Pooling = true,
            MaxPoolSize = 1,
            NoResetOnClose = true,
        };

    private static async Task CheckoutAsync(string connectionString)
    {
        await using var checkout = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
    }

    private static async Task RetainedCheckoutAsync(string connectionString)
    {
        await using var checkout = await WorkflowConnectionScope.OpenRetainedAsync(connectionString);
    }

    private static async Task CheckoutAsync(NpgsqlDataSource source)
    {
        await using var checkout = await WorkflowConnectionScope.OpenAsync(source);
    }

    private static async Task RetainedCheckoutAsync(NpgsqlDataSource source)
    {
        await using var checkout = await WorkflowConnectionScope.OpenRetainedScopeAsync(source);
    }

    private static async Task DedicatedCheckoutAsync(NpgsqlDataSource source)
    {
        await using var checkout = await WorkflowConnectionScope.OpenDedicatedAsync(source);
    }

    private static async ValueTask ListenAsync(NpgsqlConnection connection, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("LISTEN primitive_test", connection);
        await command.ExecuteNonQueryAsync(token);
    }

    private sealed class StalledUnlisten : IDisposable
    {
        private readonly TaskCompletionSource<CancellationToken> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task<CancellationToken> Started => this.started.Task;

        internal bool IsPending => !this.released.Task.IsCompleted;

        internal ValueTask ExecuteAsync(NpgsqlConnection connection, CancellationToken token)
        {
            this.started.TrySetResult(token);
            return new ValueTask(this.released.Task);
        }

        public void Dispose() => this.released.TrySetResult();
    }

    /// <summary>Enables the process-wide pool re-entrancy detection for one scope. A test that uses it must not run in parallel.</summary>
    internal readonly struct PoolDetection : IDisposable
    {
        private readonly bool previous;

        public PoolDetection()
        {
            this.previous = PoolReentrancyDetector.Enabled;
            PoolReentrancyDetector.Enabled = true;
        }

        public void Dispose() => PoolReentrancyDetector.Enabled = this.previous;
    }
}
