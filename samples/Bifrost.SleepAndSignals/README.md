# Durable sleep, typed signals and step memoization

This sample runs an invoice reminder as a canonical `Workflow<TState>` on the in-process `LocalWorkflowRunner`. A `FakeTimeProvider` stands in for eleven days of waiting, so the whole run takes a few seconds and needs no database.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

The workflow waits out a three-day grace period with `Delay`, dispatches one reminder job, and then parks on `AwaitSignal<PaymentReceived>` for up to seven days. If no payment arrives, the timed-out branch runs a second `Delay` whose length the state selects, and the run finishes as `sent-to-collections`. No step holds a worker thread while it waits. [Workflow, bindings and catalog](InvoiceReminderWorkflow.cs)

The console checks three runs and prints `PASS`:

1. **Signal after the reminder.** The payment webhook wakes the parked workflow and the run finishes as `paid`.
2. **Signal before the wait.** A payment delivered during the grace period is buffered in the run's mailbox and consumed when the workflow reaches the wait. A second delivery with the same delivery ID returns `Duplicate` and is not applied twice.
3. **No signal.** The wait times out after seven days, a one-day cooldown follows because the balance is at least 1,000, and the run ends after eleven simulated days.

The reminder job is idempotent and the dispatch retries up to three times. Its typed handler runs each external call through `JobAttemptContext.RunAsync`, so each call is a memoized sub-step keyed by the tenant and the attempt's effect ID. In the sample, the ledger fails the first write. The retried attempt replays the recorded e-mail receipt and writes the ledger again, so the customer receives exactly one e-mail. [Typed handler](SendReminder.cs)

The host binds the generated job handle with `AddBifrost(...).UseLocalExecution().For(...).Use<SendReminder>()`. The runner reads the workflow's named bindings through an `IContinuationBindings` adapter that exchanges state as JSON, the same contract the durable coordinator uses. [Host](Program.cs)

On PostgreSQL, `DurableCoordinator` runs the same compiled workflow. Sleeps and signal timeouts become durable wake-ups, early signals wait in a per-signal mailbox document, and `AddBifrostPostgresStepMemoization` stores the memoized sub-steps in the versioned `effects` store.
