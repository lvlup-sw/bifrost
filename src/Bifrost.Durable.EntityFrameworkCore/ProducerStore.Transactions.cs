using System.Transactions;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Npgsql;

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
            PgParamBuilder.For(command.Parameters)
                .Text(this.tenant)
                .TextArray(names);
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
        int committed = 0;
        ProducerSession session;
        using (var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
        {
            var connection = await WorkflowConnectionScope.OpenRetainedAsync(this.source, cancellationToken);
            try
            {
                var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
                session = new ProducerSession(this.tenant, commandId, this.owner, connection, transaction);
                if (!ambient.EnlistPromotableSinglePhase(new Participant(connection, transaction)))
                {
                    throw new InvalidOperationException("Only one producer transaction may enlist.");
                }
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }

            InsideScopedWrite.Value = true;
            try
            {
                inserted = await session.StageAsync(write, cancellationToken);
            }
            finally
            {
                InsideScopedWrite.Value = false;
            }

            ambient.TransactionCompleted += (_, args) =>
            {
                if (args.Transaction?.TransactionInformation.Status == TransactionStatus.Committed)
                {
                    Volatile.Write(ref committed, 1);
                    using var cleanup = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
                    session.ConfirmEvents();
                    cleanup.Complete();
                }
            };
            suppressed.Complete();
        }

        var postCommit = inserted && session.HasCommits
            ? new CallerTransactionCommit(async () =>
            {
                if (Transaction.Current is not null)
                {
                    throw new InvalidOperationException("Dispose the outer TransactionScope before calling AfterCommitAsync.");
                }

                if (Volatile.Read(ref committed) == 0)
                {
                    return;
                }

                await session.ConfirmCommitsAsync();
            })
            : CallerTransactionCommit.None;
        vote.Complete();
        return (inserted, postCommit);
    }

    private sealed class Participant(NpgsqlConnection connection, NpgsqlTransaction transaction) : IPromotableSinglePhaseNotification
    {
        public void Initialize() { }

        public byte[] Promote() => throw new NotSupportedException("The producer requires a single PostgreSQL resource.");

        public void SinglePhaseCommit(SinglePhaseEnlistment singlePhaseEnlistment)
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
            finally
            {
                connection.Dispose();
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
