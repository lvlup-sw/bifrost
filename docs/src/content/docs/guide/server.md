---
title: "Connect HTTP/2 handlers to Bifrost.Server"
---

Use this topology when one service owns PostgreSQL and application teams deploy handlers separately. The server records progress and issues leases. The handler receives a request and returns an outcome over HTTP/2.

## Wire the two processes

1. In the [server application](https://github.com/lvlup-sw/bifrost/tree/main/src/Bifrost.Server), register `AddBifrostServer` with the PostgreSQL connection and set `DefaultHandlerBaseUri` to the worker endpoint. Configure the lease signing key consistently across replicas. Map `MapBifrostServer()` after building the application.
2. In the [worker](https://github.com/lvlup-sw/bifrost/tree/main/src/Bifrost.Server.Sdk), use `AddBifrostHandlerSdk`. Set `ServerBaseUri` to the server, register each job key and version with `AddJobHandler` and map `MapBifrostHandlerSdk()`.
3. With Aspire, add the server resource with `AddBifrostServer` and connect the project with `WithBifrostServer`. Check `BIFROST_SERVER_URL` and `BIFROST_HANDLER_ADVERTISE_URL` from the receiving process. A container’s loopback address points back to itself.

## Check connectivity before traffic

Verify that the server can reach `/bifrost/v1/discovery` on the worker. Match the advertised handlers to the deployed keys and versions. Exercise a job through `/bifrost/v1/steps:execute` and a binding through `/bifrost/v1/bindings:evaluate`. Check that the proxy preserves HTTP/2 and streamed responses.

## Recover a lost response

Keep a stable name for each memoized sub-step in `ctx.RunAsync`. A recorded receipt can save another call on retry. If the destination applied an effect before the receipt committed, reconcile with the destination before repeating it. Use the permit protocol for non-idempotent effects.

Server ingress supports start, attach, signal, signal-with-start and query. Query reads committed state. For the separate in-process client and its access checks, see [typed runs](../workflow-consumption/).
