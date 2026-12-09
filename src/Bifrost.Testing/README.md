# Bifrost Testing

Use `ExecutionHarness.Clock` as the host's `TimeProvider` in a test. Advance it only after the worker reaches the test barrier. `ControlledDelivery<T>` lets the test choose delivery order and replay the same message ID and body.

Pass the harness as an `ITransactionObserver` when configuring a host that observes transaction checkpoints. To block a particular invocation, configure `StopAt` with its transaction, moment, invocation ID, and, for `AfterWrite`, write name. Wait for `Reached`, then continue the operation or interrupt it. Each barrier stops one arrival.

An interruption before commit lets the host roll back. An interruption at `AfterCommit` exercises a lost response after state has committed. Keep persisted state across host replacement and redeliver the original message to exercise restart recovery.

For compiled local schedules, register a shared `FakeTimeProvider` as the host's
`TimeProvider` and construct `LocalSchedulerHarness` with the host's
`LocalScheduleDelivery`. `AdvanceAsync` advances that clock and runs due work.
`FireDueJobsAsync` keeps the current instant. Both wait for the deployed local
pools to settle. `WaitForIdleAsync` also accepts a real-time timeout, so an
unreleased handler can fail the test while the simulated clock is stationary.

<!-- snippet: scheduler-harness -->
```csharp
var scheduler = new LocalSchedulerHarness(services.GetRequiredService<LocalScheduleDelivery>());
await scheduler.AdvanceAsync(TimeSpan.FromHours(1), cancellationToken);
await scheduler.WaitForIdleAsync(TimeSpan.FromSeconds(10), cancellationToken);
```

To observe local calendar changes, register a `LocalScheduleEventLog` with a
bounded capacity in the execution host. Read or follow one exact schedule
scope using `Read` or `Observe`. Resume from the returned cursor and handle
`LostHistory` when the process has evicted older entries. Calendar notices
include committed lifecycle changes, manual triggers, counted misses and
delivery results. `ObserveFaults` reports delivery faults for a trusted host
operator. Use the journal's occurrence history for retained work IDs and
PostgreSQL history across process restarts. Application authorization still
owns access to schedule operations.
