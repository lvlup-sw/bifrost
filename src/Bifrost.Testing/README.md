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

## Test a compiled workflow

Use one `WorkflowHarness<TState>` per run. Pass the compiled service,
continuation bindings, serializer options, generated workflow handle,
initial state and UTC start instant. The harness uses the real
`LocalWorkflowRunner` and dispatcher. It snapshots the initial state
and inputs with the application's JSON metadata.

Register each job with `Fake(job, request => result)` or supply a test
handler using `Fake(job, handler.HandleAsync)` for retries and attempt
memoization. Handlers can read `Clock.GetUtcNow()`. Each handler must
finish independently of the driver. Inspect `Invocations(job)` for
the typed requests in attempt order, including retries.

- `AdvanceAsync(duration, maxSteps)` stops at the target instant, firing
  deadlines in order. Use this to stop immediately before a timeout.
- `RunUntilIdleAsync(maxSteps)` follows timers until completion or an
  external wait. Starting the workflow costs one step. Each subsequent
  workflow deadline costs one more. A zero budget inspects the current
  run. Check `BudgetExhausted` before relying on the result. It is true
  only when more steps are required for the requested drive.
- Read `NextTimer` for the next virtual deadline. A null deadline can mean
  the run has finished or is waiting for an external input. Use
  `DecideAsync` to approve, reject or time out the pending `Approval`. A timeout follows the rejected edge.
- Deliver a typed signal via `SignalAsync(signal, payload, deliveryKey)`.
  Generated bindings provide the reader. For a manually bound signal,
  call `AddSignal(signal)` before driving the run. Delivery before start
  uses the same mailbox as delivery during a wait.

Each compiled dependency has one permit shared across its pools. Call
`WithDependencyLimit(name, limit)` before driving to set a positive limit.

Drive operations run one at a time. Cancelling a drive stops observation.
If a handler is still running after cancellation, restart refuses until
the handler settles. Resume the drive to observe its outcome. Dispose the
harness with `await using` to cancel and drain handlers.

`RestartAsync` creates a fresh local runner, restores virtual time and
replays retained inputs and job outcomes. It checks the order of jobs,
requests and results. A retry after restart uses the original effect and
its completed steps, even if a later step failed. These records live in
memory for the test. Use a PostgreSQL integration test to verify actual
process recovery and transaction safety.
