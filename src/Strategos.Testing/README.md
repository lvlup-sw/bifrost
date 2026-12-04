# Strategos Testing

Use `ExecutionHarness.Clock` as the host's `TimeProvider` in a test. Advance it only after the worker reaches the test barrier. `ControlledDelivery<T>` lets the test choose delivery order and replay the same message ID and body.

Pass the harness as an `ITransactionObserver` when configuring a host that observes transaction checkpoints. To block a particular invocation, configure `StopAt` with its transaction, moment, invocation ID, and, for `AfterWrite`, write name. Wait for `Reached`, then continue the operation or interrupt it. Each barrier stops one arrival.

An interruption before commit lets the host roll back. An interruption at `AfterCommit` exercises a lost response after state has committed. Keep persisted state across host replacement and redeliver the original message to exercise restart recovery.

For compiled local schedules, register a shared `FakeTimeProvider` as the host's
`TimeProvider` and construct `LocalSchedulerHarness` with the host's
`LocalScheduleDelivery`. `AdvanceAsync` advances that clock and runs due work.
`FireDueJobsAsync` keeps the current instant. Both wait for the deployed local
pools to settle. `WaitForIdleAsync` also accepts a real-time timeout, so an
unreleased handler can fail the test while the simulated clock is stationary.
