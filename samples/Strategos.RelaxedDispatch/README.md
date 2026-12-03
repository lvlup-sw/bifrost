# Relaxed priority dispatch

Run locally to see automatic sizing or set an explicit stripe count.

```bash
dotnet run --project samples/Strategos.RelaxedDispatch
dotnet run --project samples/Strategos.RelaxedDispatch -- 16
```

The normal typed dispatcher displays the active algorithm version, processor count and stripe count. Under a tenant's turn, it compares two sampled stripe heads. If both stripes are empty, it selects the first nonempty stripe in a cyclic search. Tenant and pool capacity still determine which work can run. The sample fills one tenant's pending limit and verifies that an independent tenant still completes.

The same local host dispatches a typed probe through four ordinary pool configurations and prints their configured limits.

| Binding | Configured behavior |
| --- | --- |
| `fifo-baseline` | Tenant rotation with admission order inside each tenant and no interactive boost |
| `exact-priority` | Tenant rotation with exact priority inside each tenant |
| `keyed` | Tenant rotation with a typed fairness key and admission order inside each key |
| `keyed-priority` | The same keyed binding with exact priority inside each key |

The Bifrost FIFO and exact priority options used a pool-wide ordering. Strategos rotates eligible tenants first. The keyed pools apply their limits and priority within the tenant selected by that rotation.

The sample runs with the in-process executor. The PostgreSQL workflow and schedule routes bind relaxed priority with an explicit deployment-wide topology and a recorded workflow reservation.
