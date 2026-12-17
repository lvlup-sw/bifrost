# Worker diagnostics on stack 587

Install the new worker, server and client together before enabling capture. Keep the prior short failure reason for older readers. The optional version 1 record includes the launch ID, a bounded application code, cause types and stack symbols. It excludes messages, file paths, argument values and exception data. Use a reviewed vocabulary of non-sensitive uppercase codes. Trusted worker adapters can attach a record with `WorkerFailure.Capture` to a failed observation. Report cleanup exceptions separately. A retry of the same work receives `PreviousFailure`. Do not put credentials in codes or symbol names.

Register a singleton `WorkerLogPolicy` to use sanitized in-process lifecycle logs. The default constructor drops identity. The second constructor takes a host authorization callback and an independent protected sink. Only this sink receives an authorized tenant and ingress actor. Without this registration the existing in-process logger still receives the original exception. Filter access to that logger.

For post-commit notification, create one `ExecutionDiagnostics` with a trusted data source, up to 32 service labels and a failure callback. Run `InstallAsync` once with migration permissions. Register it as a singleton for supervised failures. Local hosts can call `ReportFailureAsync` after commit. For metrics call `RecordStart` on admission and `ReportDurationAsync` with the persisted start and end timestamps. These are explicit host hooks. Receipts suppress duplicate failure and duration notifications. An observer failure or process exit after the receipt can lose a notification. Read the durable record for reconciliation.

## Logs and export

Run `TaskLogJournal.InstallAsync` with migration permissions. Use the same deployment name as the document schema and bind each writer to a trusted tenant. A host must supply a redactor. Only allow approved log fields into it. Pass complete logical messages to the redactor before splitting large messages across segments. Append UTF-8 segments of at most 8 KiB with a zero-based sequence and a stable run, task, branch, step, worker, attempt and launch identity. Confirm the last segment with `final`. The default retained byte cap is 8 MiB per run. An interrupted tail, sequence gap or exhausted budget keeps the stream incomplete. Remove old log data under the deployment's retention policy.

Expose operations behind host authentication. Both `bifrost.operations=read` and `bifrost.operations=diagnostics` are required for each request. Grant the server read access to the diagnostics tables only after installation. Keep the shared cursor key stable across restarts. A page holds at most 16 segments and the cursor expires after five minutes.

Use the packaged `bifrost-recovery` tool with a trusted HTTPS endpoint and a short-lived `BIFROST_OPERATOR_TOKEN`. The loopback exception is for development. Use a private destination directory. Supply the failed launch IDs for one run in attempt order.

```sh
bifrost-recovery task-log "$endpoint" "$launch" > task.log
bifrost-recovery failure-bundle "$endpoint" incident "$first_launch" "$second_launch"
bifrost-recovery verify-bundle incident
```

Exit 0 indicates a complete read of the requested launches. Exit 3 indicates denied access, 4 an incomplete log, 5 a transport, format or checksum failure and 130 cancellation. A partial bundle is still useful for diagnosis. Keep the manifest digest separately on trusted storage if the bundle crosses a trust boundary. Checksums alone cannot authenticate a replacement manifest.

To roll back, stop log writers, disable the protected endpoints and withdraw diagnostics grants before downgrading. Retain the receipt and segment tables. Older workers do not propagate previous failures or implement the protected sink.
