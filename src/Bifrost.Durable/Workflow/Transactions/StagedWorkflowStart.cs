using System.Data;

using Bifrost.Contracts;
using Bifrost.Execution;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>The decision made inside a caller-owned transaction. Only the caller can confirm the commit.</summary>
/// <typeparam name="TState">The declared workflow state.</typeparam>
public abstract class StagedWorkflowStart<TState>
{
    private StagedWorkflowStart()
    {
    }

    /// <summary>A provisional admission or authorized replay. The application owns commit and rollback.</summary>
    public sealed class Accepted : StagedWorkflowStart<TState>
    {
        private readonly NpgsqlTransaction transaction;
        private readonly CallerTransactionCommit notification;
        private int confirmed;

        internal Accepted(WorkflowRunId id, WorkflowStartResult.Accepted admission, NpgsqlTransaction transaction,
            CallerTransactionCommit notification)
        {
            this.Id = id;
            this.Receipt = admission.Receipt;
            this.Replayed = admission.Replayed;
            this.transaction = transaction;
            this.notification = notification;
        }

        /// <summary>Gets the provisional locator. Reconnect with the original handle after commit to obtain an authorized run.</summary>
        public WorkflowRunId Id { get; }

        /// <summary>Gets the original lineage receipt. A rollback discards a new admission.</summary>
        public WorkflowStartReceipt Receipt { get; }

        /// <summary>Gets a value indicating whether this delivery key resolved to an earlier admission.</summary>
        public bool Replayed { get; }

        /// <summary>Confirms the caller's successful commit and attempts local delivery once.</summary>
        /// <remarks>
        /// Call only after CommitAsync succeeds, before disposing the transaction. The provider reports that a
        /// transaction ended but cannot distinguish rollback from commit here. Never call after rollback or an
        /// uncertain commit. The durable outbox recovers committed work even if this notification is lost.
        /// </remarks>
        /// <returns>A task representing the delivery attempt. Repeated calls do nothing.</returns>
        /// <exception cref="InvalidOperationException">The transaction is still active or its connection is unavailable.</exception>
        public Task AfterCommitAsync()
        {
            if (Volatile.Read(ref this.confirmed) != 0)
            {
                return Task.CompletedTask;
            }

            if (this.transaction.Connection?.State != ConnectionState.Open)
            {
                throw new InvalidOperationException("Confirm commit on the open caller connection before disposal.");
            }

            try
            {
                _ = this.transaction.IsolationLevel;
            }
            catch (InvalidOperationException exception) when (exception is not ObjectDisposedException)
            {
                Volatile.Write(ref this.confirmed, 1);
                return this.notification.AfterCommitAsync();
            }

            throw new InvalidOperationException("Commit the caller-owned transaction before notifying Bifrost.");
        }
    }

    /// <summary>A refused admission. There is no workflow notification to send.</summary>
    public sealed class Rejected : StagedWorkflowStart<TState>
    {
        internal Rejected(JobStartFailure reason) => this.Reason = reason;

        /// <summary>Gets the reason for refusal.</summary>
        public JobStartFailure Reason { get; }
    }
}
