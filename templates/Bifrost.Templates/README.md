# LevelUp.Bifrost.Templates

Starter templates for Bifrost services and `.NET Aspire` distributed applications.

## Templates

- `bifrost-aspire` (`LevelUp.Bifrost.Templates.Aspire`): Scaffolds an Aspire 17.0.1 AppHost, `[Service("order-fulfillment")]` catalog with a `KeyedRelaxed` pool and `ApproveHighValue` workflow gate, scoped `IJobHandler` worker, and Minimal API hosting `LevelUp.Bifrost.Inspector` + `/demo/simulate-burst`.
- `bifrost-pr-delivery` (`LevelUp.Bifrost.Templates.PrDelivery`): Scaffolds a pull request workflow. Intake keys each run by repository, pull request and head. A worker in a Docker container returns a patch. A publisher writes the patch only to the head it was built on. `AddBifrostInstallation` composes the coordinator, the trusted worker runner and their PostgreSQL databases.
- `bifrost-aspire-server` (`LevelUp.Bifrost.Templates.AspireServer`): Scaffolds an Aspire 17.0.1 AppHost using `AddBifrostServer` over PostgreSQL, a stateless `LevelUp.Bifrost.Server` host with `LevelUp.Bifrost.Inspector`, and an out-of-process HTTP/2 `LevelUp.Bifrost.Server.Sdk` handler worker wired via `WithBifrostServer`.

Each template's `BifrostVersion` parameter defaults to the version of this package.

## Installation

```bash
dotnet new install LevelUp.Bifrost.Templates
dotnet new bifrost-aspire -n AcmeOrders
dotnet new bifrost-pr-delivery -n AcmeDelivery
dotnet new bifrost-aspire-server -n AcmeServerOrders
```

From a clone, install one template folder: `dotnet new install ./content/bifrost-pr-delivery`.
