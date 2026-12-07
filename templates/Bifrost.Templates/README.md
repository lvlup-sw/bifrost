# LevelUp.Bifrost.Templates

Starter templates for Bifrost services and `.NET Aspire` distributed applications.

## Templates

- `bifrost-aspire` (`LevelUp.Bifrost.Templates.Aspire`): Scaffolds an Aspire 13.6.5 AppHost, `[Service("order-fulfillment")]` catalog with a `KeyedRelaxed` pool and `ApproveHighValue` workflow gate, scoped `IJobHandler` worker, and Minimal API hosting `LevelUp.Bifrost.Inspector` + `/demo/simulate-burst`.

## Local Installation

```bash
dotnet new install ./content/bifrost-aspire
dotnet new bifrost-aspire -n AcmeOrders
```
