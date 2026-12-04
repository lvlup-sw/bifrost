# Order Export

The trusted warehouse ingress starts `OrderExportDefinition.Workflows.ExportBatchV2` through the scoped `IWorkflowClient`. The warehouse scope and generation form the delivery key. The application keeps its ordered snapshot digest and destination fence. An authorized redelivery recovers the original receipt. Advancing the generation fences the previous launch before candidate publication.

The C# and JSON declarations define the same service. The Strategos generator emits the coordinator role from the C# declaration. The sample checks that role and compares all three role artifacts with the JSON declaration.

Run `dotnet run --project samples/OrderExport -- --check-definition` to compare the definitions. Set `STRATEGOS_SAMPLE_POSTGRES` to a disposable PostgreSQL database and run the same command with `--verify` to run the durable service. The verification creates a temporary artifact directory and uses a controlled runner. It verifies versioned source capture before ingress. Each generation retains the source version, raw length and SHA-256, and a digest of the canonical JSON rows in their original order. It rejects a changed source or relabelled generation and recovers a lost launch response from the original rows. It also checks generation replacement under saturation, pause and advisory modes, exact file replay, and an immutable destination conflict.

The runner receives the private candidate directory. The publisher receives the destination and independently checks the active generation and candidate digest before writing. The temporary runner and filesystem only exercise the source path. The deployed runner and object store are qualified through Bifrost #218.

The controlled publisher records an authorization against the exact successful workflow outcome before creating the immutable file. A lost create response leaves an unresolved journal case. The publisher rechecks the original destination bytes before committing an applied receipt. Absent or mismatched bytes do not authorize another send, and an unresolved older generation blocks newer publication to the configured destination.
