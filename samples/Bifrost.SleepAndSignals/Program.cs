using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.SleepAndSignals;
using Bifrost.Testing;

var start = new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
var mailer = new Mailer();
var ledger = new Ledger();
var send = ReminderCatalog.SendReminder.ToTypedJob();
var passed = true;

await using (var run = Create("INV-1001", "acme", 250m))
{
    var pending = await run.AdvanceAsync(TimeSpan.FromDays(InvoiceReminderWorkflow.GraceDays), maxSteps: 2);
    Check("waiting for payment", !pending.BudgetExhausted &&
        pending.NextTimer == start.AddDays(InvoiceReminderWorkflow.GraceDays + InvoiceReminderWorkflow.PaymentWindowDays));
    await run.RestartAsync();
    var payment = new PaymentReceived(250m, "payment-7781");
    var delivery = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
    Check("payment consumed", delivery == WorkflowSignalDisposition.Consumed);
    var result = await FinishAsync(run);
    Check("paid after reminder", result.Outcome == EdgeKind.Success && result.State is { Status: "paid", AmountPaid: 250m });
    Check("one e-mail across retry and restart", run.Invocations(send).Length == 2 &&
        mailer.SentTo("acme") == 1 && ledger.WritesFor("INV-1001") == 2);
    Console.WriteLine($"INV-1001: {result.State.Status} after the reminder, 1 e-mail, {ledger.WritesFor("INV-1001")} ledger attempts");
}

await using (var run = Create("INV-1002", "globex", 90m))
{
    var payment = new PaymentReceived(90m, "payment-7782");
    var early = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
    var duplicate = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
    Check("early payment buffered, redelivery ignored",
        early == WorkflowSignalDisposition.Buffered && duplicate == WorkflowSignalDisposition.Duplicate);
    var result = await FinishAsync(run);
    Check("buffered payment consumed once", result.State is { Status: "paid", AmountPaid: 90m });
    Console.WriteLine($"INV-1002: {result.State.Status}, signal {early} then {duplicate}");
}

await using (var run = Create("INV-1003", "initech", 1_500m))
{
    var overdue = await FinishAsync(run);
    var waited = run.Clock.GetUtcNow() - start;
    var expected = TimeSpan.FromDays(InvoiceReminderWorkflow.GraceDays + InvoiceReminderWorkflow.PaymentWindowDays + 1);
    Check("unpaid invoice sent to collections after the cooldown", overdue.State.Status == "overdue" && waited == expected);
    Console.WriteLine($"INV-1003: {overdue.State.Status} ({overdue.Outcome}) after {waited.TotalDays:F1} simulated days");
}

Console.WriteLine(passed ? "PASS" : "FAIL");
return passed ? 0 : 1;

WorkflowHarness<InvoiceState> Create(string id, string customer, decimal amount)
{
    var json = ReminderJson.Default.Options;
    var run = new WorkflowHarness<InvoiceState>(
        ReminderCatalog.CompiledService, new ReminderCatalogContinuationBindings(json), json,
        ReminderCatalog.Workflows.InvoiceReminderV1, new InvoiceState(id, customer, amount, start.AddDays(30)), start,
        new LocalWorkflowScope { Tenant = "contoso", Scope = id });
    return run.Fake(send, new SendReminder(mailer, ledger, run.Clock).HandleAsync);
}

static async Task<LocalWorkflowRunResult<InvoiceState>> FinishAsync(WorkflowHarness<InvoiceState> run)
{
    var progress = await run.RunUntilIdleAsync(maxSteps: 4);
    return progress.Result ?? throw new InvalidOperationException($"Invoice unfinished. Budget exhausted = {progress.BudgetExhausted}");
}

void Check(string name, bool condition)
{
    passed &= condition;
    if (!condition)
    {
        Console.WriteLine($"FAILED: {name}");
    }
}
