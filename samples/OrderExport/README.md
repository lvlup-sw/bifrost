# Order Export

## Follow an export

The warehouse can start `OrderExportDefinition.Workflows.PrepareExportV2` with a pinned source snapshot and a preview preference. The catalog declares the exports pool and its two typed jobs. The preparation and grouping workflows share one file. [Catalog](OrderExportDefinition.cs) · [Workflow definitions](ExportWorkflows.cs)

1. `PrepareExport` forks the window and column reads. The join merges their row count and quantity total.
2. The parent calls `GroupOrders`. The child counts distinct order IDs, returns its result through Wolverine, and the parent checks the rows in up to five pages.
3. With a preview request, the preview worker writes a private JSON report containing the row count and up to three source rows. The coordinator parks at `preview-approval`. A reviewer with `orders.export.approve` can approve or reject it.
4. Approval issues the CSV job. Rejection closes the export. A request that skips preview proceeds directly to the CSV job.
5. The writer renders the complete CSV. The launcher fences candidate acceptance, and the publisher verifies the successful outcome before creating the immutable destination file.

The worker host binds the generated job handles to `PreviewOrdersHandler` and `WriteCsvHandler` with `AddBifrostDurableWorker`. The coordinator invokes the named steps, guards, and reducers against persisted state. [Worker registrations and handlers](ExportWorkers.cs) · [Preparation bindings](ExportPreparation.cs)

## Run the sample

```sh
dotnet run --project samples/OrderExport -- --check-definition
dotnet run --project samples/OrderExport -- --print-definition
```

Set `STRATEGOS_SAMPLE_POSTGRES` to a disposable PostgreSQL database, then run the end-to-end checks.

```sh
dotnet run --project samples/OrderExport -- --verify
```

The preparation checks start the workflows through the scoped client, inspect the persisted child result and approval receipt, and read the actual preview and CSV bytes. [End-to-end checks](ExportVerification.Preparation.cs)

| Path | Preview launches | CSV launches | Published files |
| --- | ---: | ---: | ---: |
| Preview approved | 1 | 1 | 1 |
| Preview rejected | 1 | 0 | 0 |
| Direct write | 0 | 1 | 1 |

## Direct export and recovery

The trusted warehouse ingress starts `OrderExportDefinition.Workflows.ExportBatchV2` through the scoped `IWorkflowClient`. The warehouse scope and generation form the delivery key. The application keeps its ordered snapshot digest and destination fence. An authorized redelivery recovers the original receipt. Advancing the generation fences the previous launch before candidate publication.

The C# and JSON declarations define the same service. The Strategos generator emits the coordinator role from the C# declaration. The sample checks that role and compares all three role artifacts with the JSON declaration.

The verification creates a temporary artifact directory and uses a controlled runner. It verifies versioned source capture before ingress. Each generation retains the source version, raw length and SHA-256, and a digest of the canonical JSON rows in their original order. It rejects a changed source or relabelled generation and recovers a lost launch response from the original rows. It also checks generation replacement under saturation, pause and advisory modes, exact file replay, and an immutable destination conflict.

The runner receives the private candidate directory. The publisher receives the destination and independently checks the active generation and candidate digest before writing. The temporary runner and filesystem only exercise the source path. The deployed runner and object store are qualified through Bifrost #218.

The controlled publisher records an authorization against the exact successful workflow outcome before creating the immutable file. A lost create response leaves an unresolved journal case. The publisher rechecks the original destination bytes before committing an applied receipt. Absent or mismatched bytes do not authorize another send, and an unresolved older generation blocks newer publication to the configured destination.
