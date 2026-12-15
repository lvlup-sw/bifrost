using Bifrost.Contracts;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Stages workflow admission together with application writes in PostgreSQL.</summary>
public static class WorkflowStartTransactions
{
    /// <summary>Authorizes and stages a start or replay in the caller's read-committed transaction.</summary>
    /// <remarks>
    /// The caller owns the open transaction on the durable database, including rollback on failure and disposal.
    /// After a successful commit call <see cref="StagedWorkflowStart{TState}.Accepted.AfterCommitAsync"/>.
    /// If the commit reply is lost, check the business record and retry the authorized operation with the same
    /// handle, input and delivery key. A new key could start another run. Use the ordinary start operation when
    /// Bifrost should own the transaction and delivery.
    /// <para>
    /// EF Core interoperability would require sharing the underlying Npgsql transaction, saving business
    /// changes before commit and retrying the entire unit with the same delivery key. An EF execution strategy
    /// must confirm the outcome of the unit before retrying business writes or sending a notification.
    /// This API supplies no DbContext integration or automatic retries.
    /// </para>
    /// </remarks>
    /// <typeparam name="TState">The declared workflow state.</typeparam>
    /// <param name="client">The authenticated durable client.</param>
    /// <param name="workflow">The generated workflow handle.</param>
    /// <param name="initialState">The initial state.</param>
    /// <param name="deliveryKey">The stable application delivery key.</param>
    /// <param name="transaction">The caller's open read-committed transaction.</param>
    /// <param name="cancellationToken">Cancels staging before the caller takes over commit.</param>
    /// <returns>The staged decision, without a live run.</returns>
    public static async ValueTask<StagedWorkflowStart<TState>> StageStartAsync<TState>(
        this DurableWorkflowClient client, WorkflowHandle<TState> workflow, TState initialState, string deliveryKey,
        NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var (result, notification) = await client.StartWorkflowAsync(workflow, initialState, deliveryKey, transaction, cancellationToken);
        if (result is WorkflowStartResult.Rejected rejected)
        {
            return new StagedWorkflowStart<TState>.Rejected(rejected.Reason);
        }

        var admission = (WorkflowStartResult.Accepted)result;
        var receipt = admission.Receipt;
        var run = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation,
            new Services.VersionedKey(receipt.Workflow, receipt.Version), receipt.GraphDigest) { ActivationId = receipt.ActivationId };
        var id = notification.KernelReplay
            ? DurableWorkflowRuns.KernelIdentifier(run, workflow, deliveryKey)
            : DurableWorkflowRuns.Identifier(run, workflow, deliveryKey);
        return new StagedWorkflowStart<TState>.Accepted(id, admission, transaction, notification);
    }
}
