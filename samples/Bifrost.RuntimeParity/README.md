# Run the same typed schedule in memory and PostgreSQL

Run these commands from the repository root.

```sh
dotnet run --project samples/Bifrost.RuntimeParity -- memory
dotnet run --project samples/Bifrost.RuntimeParity -- memory full
```

Set `STRATEGOS_PARITY_POSTGRES` to a disposable PostgreSQL connection and replace `memory` with `postgres` to use the durable journal and its hosted delivery adapter. The sample initializes the schedule and allocation schemas. Set `STRATEGOS_PARITY_REQUEST_ID` to a stable portable key when comparing PostgreSQL results across runs.

The sample registers and reads a tenant-scoped one-shot schedule due one hour after installation. It triggers the schedule early using a caller request ID, replays that trigger, and reads the committed occurrence and work ID. Both providers also check that a direct request past its admission deadline never gets a work ID. With `full`, an uncompleted allocation fills the pool and the scheduled occurrence reaches rejected state without a work ID.

The catalog expresses the offset as `OnceAfterInstall = TimeSpan.FromHours(1)`. On first use, the host supplies a canonical UTC anchor. On restart, the PostgreSQL host reads the stored anchor before compiling. This reproduces the same absolute cadence, graph digest and role contracts for that installation.

The memory worker runs through the local dispatcher. The PostgreSQL example invokes the same pure typed job under an allocator lease and reads the committed outcome. The sample owns that trusted worker call and runs without external effects. Durable provider orchestration and HTTP work-status access for standalone scheduled allocations are separate integrations.

`bash samples/Bifrost.RuntimeParity/verify.sh memory` or `bash samples/Bifrost.RuntimeParity/verify.sh postgres` runs success, new-process replay, and full-pool rejection. PostgreSQL keeps the occurrence and work IDs across processes. Memory assigns fresh work IDs. Both modes use tenant rotation with relaxed priority and print the effective stripe count. PostgreSQL uses one selector as its stable sizing input. Memory uses the local processor count.
