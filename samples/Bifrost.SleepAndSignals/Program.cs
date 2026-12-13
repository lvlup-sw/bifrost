using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.SleepAndSignals;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero));
var mailer = new Mailer();
var ledger = new Ledger();
const string Tenant = "contoso";

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddSingleton<TimeProvider>(clock);
builder.Services.AddSingleton(mailer);
builder.Services.AddSingleton(ledger);
builder.Services.AddSingleton<IJobStartPolicy, WorkflowStartsOnly>();
builder.Services.AddScoped<SendReminder>();
builder.Services.AddBifrost(ReminderCatalog.CompiledService, ReminderJson.Default.Options)
    .UseLocalExecution(options => options.ConfigurePool(ReminderCatalog.Billing,
        limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 4, TerminalHistoryCapacity = 64 }))
    .For(ReminderCatalog.Jobs.SendReminderV1).Use<SendReminder>();

var host = builder.Build();
await using var owner = (IAsyncDisposable)host;
await host.StartAsync();
var runner = new LocalWorkflowRunner(
    ReminderCatalog.CompiledService,
    new ReminderCatalogContinuationBindings(ReminderJson.Default.Options),
    host.Services.GetRequiredService<LocalDispatcher>(),
    new LocalWorkflowJobs().Bind(ReminderCatalog.SendReminder.ToTypedJob(), ReminderJson.Default.ReminderRequest, ReminderJson.Default.ReminderReceipt),
    clock);
var workflow = ReminderCatalog.CompiledService.Transitions.Single().Key;
var passed = true;

try
{
    var result = await RunUntilDoneAsync(new InvoiceState("INV-1001", "acme", 250m, Deadline()), afterReminder: async () =>
        await PayAsync("INV-1001", "payment-7781", 250m));
    Check("paid after reminder", result.Outcome == EdgeKind.Success && result.State.Status == "paid" && result.State.AmountPaid == 250m);
    Check("reminder e-mailed once across the ledger retry", mailer.SentTo("acme") == 1 && ledger.WritesFor("INV-1001") == 2);
    Console.WriteLine($"INV-1001: {result.State.Status} after the reminder, 1 e-mail, {ledger.WritesFor("INV-1001")} ledger attempts");

    var early = await PayAsync("INV-1002", "payment-7782", 90m);
    var redelivered = await PayAsync("INV-1002", "payment-7782", 90m);
    Check("early payment buffered, redelivery ignored",
        early.Disposition == LocalSignalDeliveryDisposition.Buffered && redelivered.Disposition == LocalSignalDeliveryDisposition.Duplicate);
    var bufferedResult = await RunUntilDoneAsync(new InvoiceState("INV-1002", "globex", 90m, Deadline()));
    Check("buffered payment consumed once", bufferedResult.State is { Status: "paid", AmountPaid: 90m });
    Console.WriteLine($"INV-1002: {bufferedResult.State.Status}, signal {early.Disposition} then {redelivered.Disposition}");

    var started = clock.GetUtcNow();
    var overdue = await RunUntilDoneAsync(new InvoiceState("INV-1003", "initech", 1_500m, Deadline()));
    var waited = clock.GetUtcNow() - started;
    var expected = TimeSpan.FromDays(InvoiceReminderWorkflow.GraceDays + InvoiceReminderWorkflow.PaymentWindowDays + 1);
    Check("unpaid invoice sent to collections after the cooldown",
        overdue.State.Status == "overdue" && waited >= expected && waited < expected + TimeSpan.FromHours(2));
    Console.WriteLine($"INV-1003: {overdue.State.Status} ({overdue.Outcome}) after {waited.TotalDays:F1} simulated days");
}
finally
{
    await host.StopAsync();
}

Console.WriteLine(passed ? "PASS" : "FAIL");
return passed ? 0 : 1;

DateTimeOffset Deadline() => clock.GetUtcNow().AddDays(30);

ValueTask<LocalSignalDeliveryResult> PayAsync(string invoice, string deliveryId, decimal amount) =>
    runner.DeliverSignalAsync(
        new LocalWorkflowScope { Tenant = Tenant, Scope = invoice },
        new WorkflowSignal { Name = ReminderCatalog.PaymentSignal, DeliveryKey = deliveryId, PayloadSchema = ReminderCatalog.PaymentSchemaId },
        new PaymentReceived(amount, deliveryId),
        ReminderJson.Default.PaymentReceived);

async Task AdvanceUntilAsync(Func<bool> done)
{
    for (int hour = 0; hour < 24 * 30 && !done(); hour++)
    {
        await Task.Delay(5);
        clock.Advance(TimeSpan.FromHours(1));
    }

    for (int wait = 0; wait < 200 && !done(); wait++)
    {
        await Task.Delay(10);
    }

    if (!done())
    {
        throw new TimeoutException("The workflow did not reach the expected checkpoint.");
    }
}

async Task<LocalWorkflowRunResult<InvoiceState>> RunUntilDoneAsync(InvoiceState invoice, Func<Task>? afterReminder = null)
{
    var run = runner.RunAsync(workflow, new LocalWorkflowScope { Tenant = Tenant, Scope = invoice.InvoiceId }, invoice, ReminderJson.Default.InvoiceState);
    if (afterReminder is not null)
    {
        await AdvanceUntilAsync(() => mailer.SentTo(invoice.Customer) == 1);
        await afterReminder();
    }

    await AdvanceUntilAsync(() => run.IsCompleted);
    return await run;
}

void Check(string name, bool condition)
{
    passed &= condition;
    if (!condition)
    {
        Console.WriteLine($"FAILED: {name}");
    }
}

/// <summary>Jobs here start only from the workflow, so the host conceals every remote start.</summary>
internal sealed class WorkflowStartsOnly : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) => ValueTask.FromResult(JobStartAccess.Concealed);
}
