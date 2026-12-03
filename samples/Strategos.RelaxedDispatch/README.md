# Relaxed priority dispatch

Run locally to see automatic sizing or set an explicit stripe count.

```bash
dotnet run --project samples/Strategos.RelaxedDispatch
dotnet run --project samples/Strategos.RelaxedDispatch -- 16
```

The normal typed dispatcher displays the active algorithm version, processor count and stripe count. Under a tenant's turn, it compares two sampled stripe heads. If both stripes are empty, it selects the first nonempty stripe in a cyclic search. Tenant and pool capacity still determine which work can run. The sample fills one tenant's pending limit and verifies that an independent tenant still completes.

The sample runs with the in-process executor. PostgreSQL routes reject this ordering until they can execute the same policy on persisted eligible heads.
