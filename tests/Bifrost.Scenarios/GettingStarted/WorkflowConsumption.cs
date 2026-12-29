using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Npgsql;

namespace Bifrost.Scenarios.GettingStarted.Collections;

#region payments-declare
public sealed record Invoice(string Id, string? PaidBy = null);

public sealed record Payment(string Reference);

[Service("payments")]
[IncludesWorkflow<CollectPayment>]
public static partial class Payments
{
    public static MessageContract<Payment> Contract { get; } = new("payment.v1", 1);
    public static WorkflowSignal<Payment> Received { get; } = new("payment-received", Contract);
}

[Workflow("collect", 1, "invoice.v1")]
public sealed class CollectPayment : Workflow<Invoice>
{
    public override WorkflowPlan<Invoice> Flow =>
    [
        AwaitSignal("wait", Payments.Received, static (s, payment) => s with { PaidBy = payment.Reference }),
        Finish("paid"),
    ];
}
#endregion

internal static class WorkflowConsumption
{
    #region payments-start
    internal static async Task<WorkflowRunId> StartAsync(
        IWorkflowRunClient workflows, Invoice invoice, CancellationToken ct)
    {
        var start = await workflows.StartAsync(Payments.Workflows.CollectV1, invoice, deliveryKey: invoice.Id, cancellationToken: ct);
        return start switch
        {
            WorkflowStartResult<Invoice>.Accepted accepted => accepted.Run.Id,
            WorkflowStartResult<Invoice>.Rejected rejected => throw new InvalidOperationException(rejected.Reason.ToString()),
            _ => throw new InvalidOperationException(),
        };
    }
    #endregion

    #region payments-resume
    internal static async Task<WorkflowSnapshot<Invoice>> RecordPaymentAsync(
        IWorkflowRunClient workflows, WorkflowRunId id, Payment payment, Action<WorkflowUpdate> report, CancellationToken ct)
    {
        var run = await workflows.GetRunAsync(Payments.Workflows.CollectV1, id, ct)
            ?? throw new InvalidOperationException("Invoice unavailable.");
        var delivery = await run.SignalAsync(Payments.Received, payment, deliveryKey: payment.Reference, cancellationToken: ct);
        if (delivery is WorkflowSignalDisposition.Conflict or WorkflowSignalDisposition.Ignored)
        {
            throw new InvalidOperationException(delivery.ToString());
        }

        await foreach (var update in run.WatchAsync(cancellationToken: ct))
        {
            report(update);
        }

        return await run.GetSnapshotAsync(ct);
    }
    #endregion

    #region payments-stage
    internal static async Task<StagedWorkflowStart<Invoice>.Accepted> StageInvoiceAsync(
        DurableWorkflowClient client, NpgsqlTransaction transaction, Invoice invoice, CancellationToken ct)
    {
        var start = await client.StageStartAsync(Payments.Workflows.CollectV1, invoice, invoice.Id, transaction, ct);
        if (start is not StagedWorkflowStart<Invoice>.Accepted accepted)
        {
            throw new InvalidOperationException("Invoice admission failed.");
        }

        await using var insert = new NpgsqlCommand(
            "INSERT INTO invoices (id, run_id) VALUES ($1, $2)", transaction.Connection, transaction);
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = invoice.Id });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = accepted.Id.Value });
        await insert.ExecuteNonQueryAsync(ct);
        return accepted;
    }
    #endregion

    internal static async Task<WorkflowRunId> SaveAndStartAsync(
        DurableWorkflowClient client, NpgsqlConnection connection, Invoice invoice, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var accepted = await StageInvoiceAsync(client, transaction, invoice, ct);
        await FencedCommit.CommitOnceAsync(transaction, ct);
        await accepted.AfterCommitAsync();
        return accepted.Id;
    }
}
