# LevelUp.Bifrost.Templates

Starter templates for Bifrost services and `.NET Aspire` distributed applications.

## Templates

- `bifrost-aspire` (`LevelUp.Bifrost.Templates.Aspire`): Scaffolds an Aspire 13.6.5 AppHost, `[Service("order-fulfillment")]` catalog with a `KeyedRelaxed` pool and `ApproveHighValue` workflow gate, scoped `IJobHandler` worker, and Minimal API hosting `LevelUp.Bifrost.Inspector` + `/demo/simulate-burst`.
- `bifrost-aspire-server` (`LevelUp.Bifrost.Templates.AspireServer`): Scaffolds an Aspire 13.6.5 AppHost using `AddBifrostServer` over PostgreSQL, a stateless `LevelUp.Bifrost.Server` host with `LevelUp.Bifrost.Inspector`, and an out-of-process HTTP/2 `LevelUp.Bifrost.Server.Sdk` handler worker wired via `WithBifrostServer`.

## Local Installation

```bash
dotnet new install ./content/bifrost-aspire
dotnet new bifrost-aspire -n AcmeOrders

dotnet new install ./content/bifrost-aspire-server
dotnet new bifrost-aspire-server -n AcmeServerOrders
```
