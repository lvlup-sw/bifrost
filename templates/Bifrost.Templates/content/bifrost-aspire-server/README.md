# Bifrost .NET Aspire Server Starter

Starter solution for running stateless `LevelUp.Bifrost.Server` over PostgreSQL alongside an out-of-process `LevelUp.Bifrost.Server.Sdk` HTTP/2 handler worker under `.NET Aspire`.

## Projects

- `BifrostServerStarter.AppHost`: Aspire AppHost wiring PostgreSQL, `AddBifrostServer`, and `WithBifrostServer`.
- `BifrostServerStarter.Catalog`: Portable service catalog and immutable workflow state contracts.
- `BifrostServerStarter.Server`: Stateless `Bifrost.Server` host with `Bifrost.Inspector`.
- `BifrostServerStarter.Handler`: Out-of-process HTTP/2 handler worker using `Bifrost.Server.Sdk`.
