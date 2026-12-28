---
title: Record an invoice payment after a restart
---

A customer may pay days after you issue an invoice. Declare one typed signal for both the workflow and the code that records payment.

<!-- snippet: payments-declare -->
```csharp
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
```

## Start and save the run ID

Configure a [PostgreSQL host](/bifrost/guide/workflow-consumption/) with an authenticated principal, admission and run access policies, and `AddWorkflowHistory()`. Resolve `IWorkflowRunClient` in the caller's scope. Bifrost commits the start and handles delivery. Keep the invoice ID stable on retries and save the accepted run ID.

<!-- snippet: payments-start -->
```csharp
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
```

## Reconnect and deliver the payment

After a restart, pass the saved ID to a fresh client. Each operation checks authorization. Use the same payment reference when retrying a signal. The watch reads committed updates through completion. Cancelling the watch stops the observer and leaves the workflow running.

<!-- snippet: payments-resume -->
```csharp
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
```

## Commit a new invoice and its workflow together

If you own the transaction, resolve `DurableWorkflowClient` and use an open connection to the same PostgreSQL database. This example assumes a new invoice with a unique ID. The run ID stays provisional until commit. Disposing an uncommitted transaction rolls it back.

<!-- snippet: payments-stage -->
```csharp
internal static async Task<WorkflowRunId> SaveAndStartAsync(
    DurableWorkflowClient client, NpgsqlConnection connection, Invoice invoice, CancellationToken ct)
{
    await using var transaction = await connection.BeginTransactionAsync(ct);
    var start = await client.StageStartAsync(Payments.Workflows.CollectV1, invoice, invoice.Id, transaction, ct);
    if (start is not StagedWorkflowStart<Invoice>.Accepted accepted)
    {
        throw new InvalidOperationException("Invoice admission failed.");
    }

    await InsertAndCommitAsync(connection, transaction, invoice.Id, accepted.Id.Value, ct);
    await accepted.AfterCommitAsync();
    return accepted.Id;
}
```csharp
internal static async Task<WorkflowRunId> SaveAndStartAsync(
    DurableWorkflowClient client, NpgsqlConnection connection, Invoice invoice, CancellationToken ct)
{
    await using var transaction = await connection.BeginTransactionAsync(ct);
    var start = await client.StageStartAsync(Payments.Workflows.CollectV1, invoice, invoice.Id, transaction, ct);
    if (start is not StagedWorkflowStart<Invoice>.Accepted accepted)
    {
        throw new InvalidOperationException("Invoice admission failed.");
    }

    await using var insert = new NpgsqlCommand(
        "INSERT INTO invoices (id, run_id) VALUES ($1, $2)", connection, transaction);
    insert.Parameters.AddWithValue(invoice.Id);
    insert.Parameters.AddWithValue(accepted.Id.Value);
    await insert.ExecuteNonQueryAsync(ct);
    await transaction.CommitAsync(ct);
    await accepted.AfterCommitAsync();
    return accepted.Id;
}
```

The application helper `InsertAndCommitAsync` runs `INSERT INTO invoices (id, run_id) VALUES ($1, $2)` in the supplied transaction. It binds both IDs as PostgreSQL `text` and then awaits `transaction.CommitAsync(ct)`.

Call `AfterCommitAsync()` only after confirmed commit. If the connection drops during commit, check the invoice row before retrying. Reuse the original input and delivery key to recover an authorized start.

The [compiled scenario](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Scenarios/GettingStarted/WorkflowConsumption.cs) and [PostgreSQL test](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Scenarios/WorkflowConsumptionTests.cs) exercise both paths and verify the paid invoice in a fresh host.
