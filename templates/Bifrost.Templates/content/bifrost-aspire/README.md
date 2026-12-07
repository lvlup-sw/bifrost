# BifrostStarter (.NET Aspire + Bifrost Inspector)

Starter solution demonstrating Bifrost's compiled `[Service]` declarations, `KeyedRelaxed` tenant/key fairness dispatch, approval gates, and the Fluent v5 **Bifrost Inspector** inside `.NET Aspire` 13.6.5.

## Projects

- `BifrostStarter.AppHost`: Aspire AppHost wiring `BifrostStarter.Api` (`.WithBifrostInspector()`, `.WithBifrostTelemetry()`, `.WithBifrostOperatorCommands()`) and `BifrostStarter.Worker`.
- `BifrostStarter.Catalog`: `[Service("order-fulfillment")]` catalog declaring the `KeyedRelaxed` pool, `ValidateAndPrice` job, and `FulfillOrder` workflow with the `ApproveHighValue` gate.
- `BifrostStarter.Worker`: Scoped `IJobHandler<OrderRequest, PricedOrder>` worker implementation and standalone worker host.
- `BifrostStarter.Api`: Minimal API hosting `LocalExecution`, `MapBifrostInspector("/bifrost")`, and `POST /demo/simulate-burst`.

## Quickstart

```bash
dotnet run --project BifrostStarter.AppHost
```

Click the **Workflows & Pools** pill on `order-api` in the Aspire Dashboard (or trigger **Trigger Bifrost burst probe** from the resource actions menu, or `POST /demo/simulate-burst`) to watch interactive `tenant-b` turns leapfrog `tenant-a`'s 25-job batch and inspect the parked high-value order at `approve-high-value`. To enable approval decisions, configure host authentication and issue an `orders.approve-high-value` grant to the operator.
