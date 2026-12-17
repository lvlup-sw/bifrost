# Recovery on stack 587

All additions are opt-in. Deploy the binaries with the old workers still serving. Keep the same workload database and recovery authority. Test on a disposable copy before production.

## Worker prerequisites

Call `AddBifrostWorkerDrain` and then `AddBifrostWorkerDependency` once for each required application store. Supply a short expected identity and an initializer that returns null while waiting and the identity read from the initialized store on success. The host remains live during initialization. Use durable health for readiness and the supervisor watchdog for liveness. An unexpected identity drains the worker. Register separate workers when two routes need independent readiness.

## Partitions

Use `RecoveryPartition` for a trusted control batch. Run `InstallAsync` with schema permissions before admitting work. Grant the runtime access to the two tables in `bifrost_partition`. Use a distinct tenant and partition for independent decisions. Use the same immutable revision and attempt ceiling on every replica.

Call `AcquireAsync` before running code that could hang or terminate the process. A null result means the partition is busy, the revision exhausted its attempts, or a replica supplied a different ceiling. Check `IsQuarantinedAsync` and the revision table for diagnosis. An abandoned attempt consumes one slot. A fresh revision has an independent budget. Keep the last valid definition serving until a replacement has committed.

Call `SettleAsync` with the original lease. Inside the transaction, claim only pending decisions and mark them settled with their effects. The lease serializes one batch. Further batches require a new lease and must skip processed decisions. Configure short transaction timeouts. A stale settlement returns false and rolls back. After a lost response, read committed business receipts before trying again. Never commit the supplied transaction yourself or call an external service inside the callback.

## Transport and transitions

See the [RabbitMQ subscription instructions](../../src/Bifrost.Durable.RabbitMQ/README.md#recover-a-silent-subscription). For an external long poll or sender startup, own one `RouteInitializer` per route. Classify only transient connection or receive errors for retry. Pass a cancellation token with the host lifetime and startup budget. Process received messages outside the callback. Account for invisible messages when a network cut loses a receive response.

Use `CompleteWithRecoveryAsync` to retry an identical outcome under the same work ID, lease and immutable result. The caller must choose `ReviewRequired` for unknown external effects and invalid data. Retain those holds until an operator has authoritative evidence.

## Rollback

Stop admissions and drain the new workers. Keep the receiver ledger and all application receipts. Wait for abandoned leases to expire and inspect all quarantined revisions before restarting an older worker. Older workers do not enforce the partition budget or startup prerequisites. Keep affected routes disabled until the host supplies equivalent checks. The additive partition tables can remain in place.
