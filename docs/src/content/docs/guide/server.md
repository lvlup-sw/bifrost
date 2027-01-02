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

## Start the server outside development

A server that runs outside the Development environment checks its transport at startup, and it does not start when a rule fails.

- Fill `AllowedHandlerAddresses` with the origin of each worker, for example `https://worker:8443`. The server sends no request to another address, and it does not follow redirects.
- Use mutual TLS, or set `SingleTenant`. For mutual TLS, set `HandlerClientCertificate` and `RequireHandlerClientCertificate`. Add the private roots of your workers to `HandlerTrustedRootCertificates`, so step sessions keep working. With `SingleTenant`, every other tenant gets 403.
- Authenticate worker callbacks with mutual TLS or with an HMAC key in `HandlerTransportSigningKey`. Give the HMAC key an id from the start in `HandlerTransportSigningKeyId` on the server and `TransportSigningKeyId` on the worker, so a later rotation can tell the old key from the new one. A server that has neither mutual TLS nor an HMAC key does not start, because a lease token alone does not authenticate a callback.
- `UseInsecureDevelopmentDefaults` is for local work only. A host that has no `IHostEnvironment` counts as outside Development.
- The `bifrost-aspire-server` template reads `BIFROST_SINGLE_TENANT`, `BIFROST_HANDLER_TRANSPORT_KEY` (base64, at least 32 bytes) and `BIFROST_ALLOWED_HANDLER_ADDRESSES` outside Development. The addresses are a list, so use the keys `BIFROST_ALLOWED_HANDLER_ADDRESSES__0`, `__1` and so on.
- To rotate an HMAC key, first make sure both the server and each worker already assign an id to the old key (`HandlerTransportSigningKeyId` and `TransportSigningKeyId`), which they send in `X-Bifrost-Key-Id`. Next stage both the old key and the new key under their key ids in `HandlerTransportVerificationKeys` and `TransportVerificationKeys`. Then switch the active signing key and key id on each side, and remove the old verification key after every peer signs with the new one.

## Publish and run a portable workflow

A portable workflow is a format 4 program that the server plans itself. The worker only runs jobs.

1. Author the program in C# (a `[Service]` catalog with `Portable = true`) or in TypeScript (`defineService` of `@lvlup-sw/bifrost`). Both give the same bytes and the same digest.
2. Publish it with `POST /bifrost/v1/programs:publish`, then make it live with `programs:activate`. Pass `expectedActivationId` to replace one activation only. A run keeps the program that it started with. New starts use the new version. `programs:retire` removes a digest that no live run needs. The server does not send the message of an end with `emit`. `programs:publish` and `programs:activate` refuse a program that has one, with status 400 and the name of the node. Each arm of a fork and each child of a subworkflow is a run of its own, and a parent that waits for them holds no pool place. You cannot pause or restart a parent while it waits: act on the arm or on the child. When a step fails with no handler, the server runs the compensation of each applied step, newest first, and then the run ends `Failed`. This is also true when the run leaves a sleep, a signal, an approval or a join for a step whose deadline passed. You cannot pause or restart a run that has a rollback, and `workflows:abandon` runs no compensation.
3. Start a worker that states the job contracts of the program. A worker that states its contracts needs no service document. Register it with `POST /bifrost/v1/deployments`.
4. Start runs with `workflows:start`. The server sends each step to a deployment that serves the job with the pinned contract. When no deployment can serve a step, the run goes to `ReviewRequired`. The server never sends a step to the default address.

A deployment that does not compile at startup is put in quarantine. It serves no start and no step, and the server starts. The log shows the event 5401.

## Authorize the routes

Publication, approval and operator routes each have a policy. Set the policy name on `BifrostServerOptions`.

| Option | Routes |
|---|---|
| `ProgramAuthorizationPolicy` | `programs:publish`, `programs:activate`, `programs:retire` |
| `ApprovalAuthorizationPolicy` | `approvals/{id}/decisions`. Without it the route uses `AuthorizationPolicy`. It always needs an authenticated actor. |
| `OperatorAuthorizationPolicy` | `workflows:pause`, `resume`, `restart`, `migrate` and `abandon`. Without it the routes use `AuthorizationPolicy`. |

The program routes fail closed. When `ProgramAuthorizationPolicy` is not set, every publish, activate and retire call gets 403. The approval route checks the grant of the approval node against the `grant` claims of the caller. An approval of another tenant gives 404.

## Serve more than one pool

Call `AddPool("payments", 8)` on `BifrostServerOptions` for each pool beyond the default pool. Each pool has its own capacity and its own queue. A job that names a pool that the host does not serve runs in the default pool. The recovery sweep of the server covers every served pool.

The capacity of a served pool comes from `DefaultPoolCapacity` or `AddPool`, not from the program. The server also does not apply the `perTenantConcurrency` of a published pool: one tenant can use each place of the pool. Publish and activate accept such a program, and the server logs the warning `TenantLimitNotApplied` for each pool in which one tenant can run more steps than the program states.

A step of a published program follows the `retry` policy of its dispatch: the attempt limit and the delay. During the delay the run has the status `Waiting` and holds no lease, no pool place and no handler place. This is also true for a step that ran an external effect. The next attempt does not run a confirmed effect again. A step without a policy gets 4 attempts, 25 ms apart.

There is one exception. A pool with a fairness key, a relaxed priority, an admission window or a capacity rule admits work only through the allocator. In such a pool, a delayed retry gives its lease back and keeps its pool place, and the run stays `Running`.

The server enforces the two time limits of a dispatch:

- `deadline` is the last time at which the step can begin. A step that gets its pool place at the deadline or later does not begin. The worker gets no call, and the step fails with the reason `DeadlineElapsed`. A later attempt does not look at the deadline. In a pool with an admission window, the allocator does not admit a step after its deadline. A compensation that states no `deadline` can begin at any time. A compensation that states one looks at it at each attempt.
- `timeout` is the longest time of one attempt. The server stops an attempt that runs longer, cancels the call, and counts a failed attempt. The next attempt gets the whole timeout again. When an effect permit is open at that time, the effect can have happened, so the run goes to `ReviewRequired`. After the server ends the attempt, its handler cannot open a new permit. Look at the cancellation token of the call, because the server cannot stop other work of a handler.

## Pause, resume and restart a run

A resume and a restart dispatch the step again. The attempts of that dispatch count from one, and the step gets all the attempts of its policy. A step that is resumed after its deadline does not begin, and fails with the reason `DeadlineElapsed`.

A restart from an earlier step does not undo the steps that ran before it. When `clearMemos` is `false`, which is the default, the step at the restart point keeps its effects, so a confirmed effect does not run again. When `clearMemos` is `true`, that step starts with no effects, so a confirmed effect can run again. Each later step runs again with an effect of its own, and its first effect stays applied. A rollback after that undoes each applied effect one time, newest first. So the undo of a later step runs two times: one time for each effect. Make the undo of a step act on the result of that step, not on the current state.

A fork arm that ended cannot be restarted, and the verb gives 409. The join already has its outcome. Restart the parent from a step before the fork, or start a new run when the parent rolled back.

## Resolve a run in review

A run in `ReviewRequired` ends in one of two ways.

- `POST /bifrost/v1/workflows:migrate` moves the run to a step of a fixed program. The target program declares a run migration that maps the old state to the new state. The call fails and changes nothing when the migration fails.
- `POST /bifrost/v1/workflows:abandon` ends the run as cancelled. An open effect permit stops the call with 409.

Both calls need the operator policy, take the operator from the principal, and return the first receipt when the same command is sent again. `POST /bifrost/v1/adapters:publish` stores a schema adapter that signal admission uses. The TypeScript client has `migrateRun`, `abandonRun` and `publishAdapter`.

## Optional distributed cache

When a server host registers `AddBifrostFusionCache` (or another `HybridCache`) in DI, `Bifrost.Server` binds to it automatically with no feature toggle. Published Format-4 program and schema-adapter bytes (`imm:prog:`, `imm:adpt:`) share across replicas through L2, activation and deployment updates (`ptr:`) invalidate peer L1 caches post-commit over the backplane, and external `:query` polls (`qry:`) coalesce in L1 with post-commit eviction on every run mutation while internal runtime reads still hit PostgreSQL directly.

## Watch the server

The rules in [portable-alerts.json](https://github.com/lvlup-sw/bifrost/blob/main/docs/operations/portable-alerts.json) cover seven faults. Five are SQL queries for the workflow database: the age of the oldest ready queue row, an overdue timer or approval timeout, a live run whose program is missing, a run in review, and a terminal message that the relay has not sent. Two read counters of the meter `Bifrost.Dispatch.PostgreSql`: `bifrost.workflow.stale_results` and `bifrost.workflow.program_cache.evictions`. Each rule has a threshold, a window, a meaning and a first step. No rule has a label with a tenant, a lease or a payload.

