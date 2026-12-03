# Order Export

The C# and JSON declarations define the same service. The Strategos generator emits the coordinator role from the C# declaration. The sample checks that role and compares all three role artifacts with the JSON declaration.

Run `dotnet run --project samples/OrderExport -- --check-definition` to compare the definitions. Set `STRATEGOS_SAMPLE_POSTGRES` to a disposable PostgreSQL database and run the same command with `--verify` to run the durable service. The verification creates a temporary artifact directory and uses a controlled runner. It checks generation replacement under saturation, stable ingress, a lost launch response, pause and advisory modes, exact file replay, and an immutable destination conflict.

The runner receives the private candidate directory. The publisher receives the destination and independently checks the active generation and candidate digest before writing. The temporary runner and filesystem only exercise the source path. The deployed runner and object store are qualified through Bifrost #218.
