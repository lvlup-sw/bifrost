# Sleep, typed payments and step memoization

Run three invoices against the in-process workflow runner. The sample uses the virtual clock in `Bifrost.Testing` and needs no database.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

[The catalog](InvoiceReminderWorkflow.cs) declares `ReminderCatalog.PaymentReceived` once with the external name `billing.payment-received`, payload type `PaymentReceived` and version 1 of the `billing.payment-received.v1` schema. The flow passes this value to `AwaitSignal`. [The driver](Program.cs) sends the same value with a payment and a stable delivery key. The generated bindings supply the payload reader.

```csharp
var payment = new PaymentReceived(250m, "payment-7781");
var delivery = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
```

The program prints `PASS` when these checks succeed.

1. **Paid after a restart.** Advance three days to dispatch a reminder. Check that the next timer is seven days away. Restart at that wait, deliver the payment and verify it was consumed once.
2. **Paid early.** Deliver the same payment twice before driving the workflow. The first delivery returns `Buffered` and the second returns `Duplicate`. Only one payment reaches the reducer.
3. **Unpaid.** Drive the workflow to completion in four steps. The first step starts it. The next three fire the grace period, payment timeout and cooldown timers. An invoice for 1,500 qualifies for a one-day cooldown and reaches collections after exactly eleven simulated days.

The harness binds [the real reminder handler](SendReminder.cs) through `Fake`. Its test ledger fails the first write. The handler uses `JobAttemptContext.RunAsync` to reuse the recorded e-mail receipt on retry. The program checks two attempts, two ledger writes and one e-mail. A harness restart replays recorded handler outcomes in memory, so it cannot prove recovery after a process crash.

For a production host, use the [workflow consumption guide](../../docs/src/content/docs/guide/workflow-consumption.md). With PostgreSQL, the durable coordinator records wake-ups and early signals in transactional storage. `AddBifrostPostgresStepMemoization` stores sub-step receipts in the versioned `effects` store.

## Setup changes

These counts cover the driver in `Program.cs`. Switching from an application host to an isolated test harness removes host configuration from the sample. Applications still configure authorization and capacity.

| Driver code | Previous | Current |
| --- | ---: | ---: |
| Registration calls, including profile, dependencies, local execution and job bindings | 11 | 1 (`Fake`) |
| Signal name, schema and JSON reader supplied again at delivery | 3 | 0 |
| Explicit JSON type arguments for state, request, receipt and payment | 4 | 0 |
| Polling loops with wall-clock delays | 2 | 0 |
