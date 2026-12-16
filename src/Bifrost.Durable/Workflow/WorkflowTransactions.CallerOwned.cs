using System.Data;
using System.Globalization;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Marten;
using Marten.Services;
using Npgsql;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Workflow;

/// <summary>Post-commit delivery for work staged in a PostgreSQL transaction that the caller owns.</summary>
/// <remarks>
/// Call <see cref="AfterCommitAsync"/> once the caller's commit succeeds. Durable messages are already in the outbox, so a
/// skipped call or a rollback only delays delivery: Wolverine recovers committed envelopes, and a rollback removes them.
/// </remarks>
public sealed class CallerTransactionCommit
{
    private readonly Func<Task>? complete;
    private int completed;

    internal CallerTransactionCommit(Func<Task>? complete) => this.complete = complete;

    internal static CallerTransactionCommit None { get; } = new(null);

    internal CallerTransactionCommit Then(Action committed) => new(async () =>
    {
        await this.AfterCommitAsync();
        committed();
    });

    /// <summary>Flushes durable messages and wakes waiting dispatchers after the caller's commit. Later calls do nothing.</summary>
    /// <returns>A task that completes when local delivery has been attempted.</returns>
    public Task AfterCommitAsync() =>
        this.complete is null || Interlocked.Exchange(ref this.completed, 1) == 1 ? Task.CompletedTask : this.complete();
}

public sealed partial class WorkflowTransactions
{
    // Recovery-protected hosts record workload receipts after their own commit, so they keep owning the transaction.
    internal async Task<(T Result, CallerTransactionCommit Commit)> ExecuteInCallerTransactionAsync<T>(
        ExecutionTransaction step,
        Guid invocationId,
        NpgsqlTransaction transaction,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(invocationId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(work);
        if (this.recovery is not null)
        {
            throw new InvalidOperationException(
                "A host protected by an independent recovery session cannot write workflow state in a caller-owned transaction.");
        }

        if (this.runtime.Storage is not MessageDatabase<NpgsqlConnection> database)
        {
            throw new InvalidOperationException("The workflow boundary requires a single PostgreSQL message store.");
        }

        ValidateCallerTransaction(transaction);
        using var transactionActivity = new DurableTracing.QuietScope(DurableTracing.StartTransaction(step, invocationId, incoming: null));
        if (this.observer is not null)
        {
            await this.observer.ReachAsync(new TransactionCheckpoint(
                step, TransactionMoment.BeforeBegin, invocationId.ToString("N")), cancellationToken);
        }

        T result;
        MessageContext outbox = new(this.runtime);
        List<AdmissionResult>? stagedAdmissions;
        HashSet<string>? stagedPoolWakes;
        List<OutcomeNotification>? stagedOutcomeResumes;
        List<(string Pool, ClaimedStepVisit Claim)>? stagedDirectStepClaims;
        List<(NpgsqlDataSource DataSource, string Schema, string ActivationId)>? stagedActivations;
        await using (var session = this.documents.LightweightSession(
            SessionOptions.ForTransaction(transaction, shouldAutoCommit: false)))
        {
            await outbox.EnlistInOutboxAsync(new DatabaseEnvelopeTransaction(database, transaction));
            await using var context = new WorkflowTransactionContext(
                transaction, session, outbox, step, invocationId, this.observer, null, this.recordHistory)
            {
                BatchDispatch = this.BatchDispatchAvailable,
            };

            await transaction.SaveAsync(CallerSavepoint, cancellationToken);
            try
            {
                result = await work(context, cancellationToken);
                await context.WriteHistoryAsync(cancellationToken);
                if (this.FastPathEnabled)
                {
                    await MartenBatchDocumentWriter.FlushAsync(this.documents, session, transaction, context.TakeStagedRunCursors(), cancellationToken);
                }

                await session.SaveChangesAsync(cancellationToken);
                await context.ObserveWriteAsync("documents", cancellationToken);
                await context.ObserveAsync(TransactionMoment.BeforeCommit, cancellationToken);
                await transaction.ReleaseAsync(CallerSavepoint, CancellationToken.None);
            }
            catch (Exception) when (transaction.Connection is not null)
            {
                await UndoCallerWritesAsync(transaction);
                throw;
            }

            stagedAdmissions = context.TakeStagedAdmissions();
            stagedPoolWakes = context.TakeStagedPoolWakes();
            stagedOutcomeResumes = context.TakeStagedOutcomeResumes();
            stagedDirectStepClaims = context.TakeStagedDirectStepClaims();
            stagedActivations = context.TakeStagedActivations();
        }

        return (result, new CallerTransactionCommit(
            () => this.CompleteCommittedAsync(step, invocationId, outbox, stagedAdmissions, stagedPoolWakes, stagedOutcomeResumes, stagedDirectStepClaims, stagedActivations)));
    }

    private const string CallerSavepoint = "bifrost_caller_owned";

    // Defense in depth: the contract is that a throw requires the caller to roll back. Returning to the savepoint keeps a
    // caller that commits anyway from committing half-staged state when the failure was client-side. If the undo itself
    // fails, the original exception still propagates and the caller must roll back.
    private static async Task UndoCallerWritesAsync(NpgsqlTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CallerSavepoint, CancellationToken.None);
        }
        catch (Exception exception) when (exception is NpgsqlException or InvalidOperationException)
        {
        }
    }

    internal void ValidateCallerTransaction(NpgsqlTransaction transaction) => ValidateStoreTransaction(this.dataSource, transaction);

    internal static void ValidateStoreTransaction(NpgsqlDataSource store, NpgsqlTransaction transaction)
    {
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("The caller's transaction has already completed.");
        if (transaction.IsolationLevel is not (IsolationLevel.ReadCommitted or IsolationLevel.Unspecified))
        {
            throw new InvalidOperationException("A caller-owned transaction must be read-committed.");
        }

        var owned = new NpgsqlConnectionStringBuilder(store.ConnectionString);
        if (!string.Equals(owned.Database ?? owned.Username, connection.Database, StringComparison.Ordinal) ||
            !NamesConnectedHost(owned, connection.Host, connection.Port))
        {
            throw new InvalidOperationException("The caller's transaction must use the same PostgreSQL database as the durable store.");
        }
    }

    private static bool NamesConnectedHost(NpgsqlConnectionStringBuilder owned, string? host, int port)
    {
        foreach (var entry in (owned.Host ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var (name, entryPort) = SplitHostEntry(entry, owned.Port);
            if (string.Equals(name, host?.Trim('[', ']'), StringComparison.OrdinalIgnoreCase) && entryPort == port)
            {
                return true;
            }
        }

        return false;
    }

    private static (string Name, int Port) SplitHostEntry(string entry, int defaultPort)
    {
        var separator = entry.LastIndexOf(':');
        var hasPort = entry.StartsWith('[') ? separator > 0 && entry[separator - 1] == ']' : separator > 0 && entry.IndexOf(':') == separator;
        if (hasPort && int.TryParse(entry.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
        {
            return (entry[..separator].Trim('[', ']'), parsed);
        }

        return (entry.Trim('[', ']'), defaultPort);
    }
}
