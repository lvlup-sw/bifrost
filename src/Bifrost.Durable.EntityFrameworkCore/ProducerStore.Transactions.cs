using System.Transactions;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>Maps a PostgreSQL saga version without a user-managed counter column.</summary>
public static class SagaMapping
{
    /// <summary>Uses PostgreSQL xmin as an automatically refreshed optimistic concurrency token.</summary>
    public static PropertyBuilder<uint> UseSagaVersion(PropertyBuilder<uint> property)
    {
        ArgumentNullException.ThrowIfNull(property);
        return property.HasColumnName("xmin").HasColumnType("xid").IsRowVersion();
    }
}

public sealed partial class ProducerStore
{
    private static readonly AsyncLocal<bool> InsideScopedWrite = new();

    /// <summary>Acquires all declared business and outbox keys in one order before application writes.</summary>
    public Task<bool> ExecuteOrderedAsync(string authenticatedTenant, Guid commandId, IReadOnlyCollection<string> keys,
        int maxAttempts, Func<ProducerSession, Task> write, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentNullException.ThrowIfNull(keys);
        var names = keys.ToArray();
        if (names.Length is < 1 or > 1024 || names.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("Declare between one and 1024 nonempty resource keys.", nameof(keys));
        }

        return this.ExecuteWithRetryAsync(authenticatedTenant, commandId, maxAttempts, async session =>
        {
            await using var command = session.Connection.CreateCommand();
            command.CommandText = """
                SELECT pg_advisory_xact_lock(k) FROM (
                    SELECT DISTINCT hashtextextended($1 || '/' || name, 581002) AS k
                    FROM unnest($2::text[]) AS names(name) ORDER BY k
                ) ordered
                """;
            using var keyNames = PooledUnnestColumn<string>.WrapBorrowed(names);
            PgParamBuilder.For(command.Parameters)
                .Text(this.tenant)
                .Array(NpgsqlDbType.Text, keyNames);
            await command.ExecuteNonQueryAsync(cancellationToken);
            await write(session);
        }, cancellationToken);
    }

    /// <summary>Enlists an explicit producer transaction as the sole resource in an outer read-committed scope.</summary>
    /// <remarks>The callback runs with ambient auto-enlistment suppressed. Use only the session connection.
    /// Commit is decided by the outer scope. Synchronous <see cref="ProducerSession.OnCommitted"/> callbacks run on commit;
    /// await <c>Commit.AfterCommitAsync()</c> after disposing the committed scope to flush staged workflow notices.
    /// Distributed promotion is refused.</remarks>
    public async Task<(bool Inserted, CallerTransactionCommit Commit)> ExecuteInScopeAsync(
        string authenticatedTenant,
        Guid commandId,
        Func<ProducerSession, Task> write,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfEqual(commandId, Guid.Empty);
        if (authenticatedTenant != this.tenant) throw new UnauthorizedAccessException();
        if (InsideScopedWrite.Value || Transaction.Current is not { IsolationLevel: IsolationLevel.ReadCommitted } ambient)
        {
            throw new InvalidOperationException("A read-committed TransactionScope is required.");
        }

        using var vote = new TransactionScope(TransactionScopeOption.Required, TransactionScopeAsyncFlowOption.Enabled);
        bool inserted;
        AmbientConfirmation confirmation;
        ProducerSession session;
        using (var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
        {
            session = await this.EnlistParticipantAsync(ambient, commandId, cancellationToken);
            using (var current = new ScopedWrite())
            {
                inserted = await session.StageAsync(write, cancellationToken);
            }

            confirmation = new AmbientConfirmation(session);
            ambient.TransactionCompleted += confirmation.ConfirmIfCommitted;
            suppressed.Complete();
        }

        var postCommit = inserted && session.HasCommits
            ? CallerTransactionCommit.Create(confirmation, static current => current.DeliverAsync())
            : CallerTransactionCommit.None;
        vote.Complete();
        return (inserted, postCommit);
    }

    /// <summary>Shares the ambient transaction decision with the caller's post-commit delivery.</summary>
    private sealed class AmbientConfirmation(ProducerSession session)
    {
        private int committed;

        internal async Task DeliverAsync()
        {
            if (Transaction.Current is not null)
            {
                throw new InvalidOperationException("Dispose the outer TransactionScope before calling AfterCommitAsync.");
            }

            if (Volatile.Read(ref this.committed) == 0)
            {
                return;
            }

            await session.ConfirmCommitsAsync();
        }

        internal void ConfirmIfCommitted(object? sender, TransactionEventArgs args)
        {
            if (args.Transaction?.TransactionInformation.Status != TransactionStatus.Committed)
            {
                return;
            }

            Volatile.Write(ref this.committed, 1);
            using var cleanup = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            session.ConfirmEvents();
            cleanup.Complete();
        }
    }

    private async Task<ProducerSession> EnlistParticipantAsync(Transaction ambient, Guid commandId, CancellationToken cancellationToken)
    {
        await using var connection = ResourceAcquisition.OwnAsync(
            await WorkflowConnectionScope.OpenRetainedAsync(this.source, cancellationToken));
        await using var transaction = ResourceAcquisition.OwnAsync(
            await connection.Value.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken));
        var session = new ProducerSession(this.tenant, commandId, this.owner, connection.Value, transaction.Value);
        var participant = new Participant(connection.Value, transaction.Value);
        if (!ambient.EnlistPromotableSinglePhase(participant))
        {
            throw new InvalidOperationException("Only one producer transaction may enlist.");
        }

        connection.TransferTo(transaction.TransferTo(participant));
        return session;
    }

    [ResourcePrimitive]
    private readonly struct ScopedWrite : IDisposable
    {
        private readonly bool previous;

        public ScopedWrite()
        {
            this.previous = InsideScopedWrite.Value;
            InsideScopedWrite.Value = true;
        }

        public void Dispose() => InsideScopedWrite.Value = this.previous;
    }

    private sealed class Participant(NpgsqlConnection connection, NpgsqlTransaction transaction) : IPromotableSinglePhaseNotification
    {
        public void Initialize() { }

        public byte[] Promote() => throw new NotSupportedException("The producer requires a single PostgreSQL resource.");

        public void SinglePhaseCommit(SinglePhaseEnlistment singlePhaseEnlistment)
        {
            using (connection)
            {
                try
                {
                    FencedCommit.CommitOnce(transaction);
                }
                catch (Exception error)
                {
                    singlePhaseEnlistment.InDoubt(error);
                    return;
                }
            }

            singlePhaseEnlistment.Committed();
        }

        public void Rollback(SinglePhaseEnlistment singlePhaseEnlistment)
        {
            connection.Dispose();
            singlePhaseEnlistment.Aborted();
        }
    }
}
