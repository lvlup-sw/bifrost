# @lvlup-sw/bifrost

The TypeScript SDK provides workflow authoring, canonical bytes, a client and a worker. The source workspace stays private. Each product build packs and verifies it offline at the product version, with an exact dependency on `@lvlup-sw/bifrost-contracts`. See [SDK packaging](../../docs/operations/service-release.md#typescript-sdk-packaging) for release requirements.

- `defineService` and `defineWorkflow` write a format 4 service document. The step functions (`step`, `dispatch`, `branch`, `fork`, `join`, `loop`, `approval`, `subworkflow`, `end`, `sleep`, `signal`) use the domain words of the C# catalog.
- The expression functions (`state`, `read`, `equal`, `update`, and others) write portable expressions. The position of an expression sets its inputs and its result type.
- `canonicalProgram` gives the RFC 8785 bytes and the SHA-256 digest of a program. It refuses a repeated member name, a number that is not an integer within plus or minus 2^53 - 1, U+0000 and an unpaired surrogate.
- `BifrostClient` talks HTTP/2 to `Bifrost.Server`. It publishes, activates and retires programs, starts and signals runs, decides approvals, reads runs and registers deployments. It also resolves runs in review (`migrateRun` moves a run to a step of a fixed program, `abandonRun` ends it) and publishes schema adapters (`publishAdapter`). It checks each body and each answer with the contract schema. A repeat with the same delivery key (`operationKey`, `deduplicationId`, `decisionId`, or the same program bytes) returns the first result.
- `createWorker` serves jobs over the `bifrost.handler.v1` protocol on `node:http2`: discovery, `steps:execute` and reusable `steps:session` streams. Each job states its job contract, so the worker registers with no service document (`portable-jobs.v1`). A handler gets an `AttemptContext`: `memo` writes a sub-step value under the lease and replays it on a retry, `effect` runs an external effect only with a permit, and `signal` aborts when the server resets the stream (`AttemptCancelledError`) or when the deadline of the attempt passes (`DeadlineExceededError`). With HMAC keys (`transport`), each request is signed, keys rotate by key id, and the worker serves no session. The worker does not serve binding evaluation or metered execution.

- Three helpers read results without a loose check. `isSettled(snapshot)` says whether a run is over. `matchRunStatus(snapshot, handlers)` and `matchDisposition(disposition, handlers)` need one handler for each run status or commit disposition, so a new status in the contracts fails the build of your code until you handle it.

The wire types and validators come from `@lvlup-sw/bifrost-contracts`. Node 22 and 24 are supported.

The worker and the C# worker of `Bifrost.Server.Sdk` pass the same handler-protocol cases (`test/fixtures/worker-protocol/cases.json`). `tests/Bifrost.Server.Tests` runs both against the cases, and runs the worker and the client against a real server through `test/fixtures/host.mjs`. Those tests need Node and the built SDK, and fail without them.

```bash
npm ci && npm test            # in contracts/sdk, after the contracts package is built
npm run golden:write          # after a change to the authoring output; review the diff
python3 test/fixtures/canonical/oracle.py   # rewrites the canonical-byte fixtures
```

## Typed Fetch handlers

Import `defineJob` and `createFetchHandler` from `@lvlup-sw/bifrost/fetch`. A definition supplies a pinned `contract`, an `input` parser, a `result` parser and a `run(input, context)` function. The parsers determine the input and output types. Pass the jobs, tenant, deployment name, transport key and a durable `reserveAttempt(key, expiresAt)` function to the factory. Forward a standard `Request` to `handler.fetch`. Keep its private origin and callback target in configuration.

The signed request carries the deployment fingerprint. The host refuses incompatible discovery, incomplete streams and a second terminal frame. Keep the replay store shared across instances and key rotations. A reservation stops a repeated attempt. Use Bifrost Server and a private signed callback binding for memo and effect operations. Treat a permit as opaque and preserve it exactly when observing its result. A reopened send has a new permit. Embedded Fetch supports direct, idempotent jobs without callbacks. Cancellation cannot retract a submitted operation.

## Controller and Cloudflare

`@lvlup-sw/bifrost/controller` exposes `createHostController` over transactional storage. `@lvlup-sw/bifrost/cloudflare` supplies `createCloudflareHost` and `reserveFetchAttempt`. Keep the host and handler replay records in separate Durable Objects. Send verified input to `accept`, and call `probe` on acceptance, on the alarm and from an independent scheduled Worker. The probe executes only the fixed PostgreSQL wrapper. Its clock schedules checks. Claims and permissions stay with the kernel.

For an uncertain stop reply, keep admission closed and retry the original host generation, ticket and delay. A committed stop preserves earlier alarms and newly accepted input across retries and controller restarts. Report a definitive rejection only for a still-current running generation. Treat an unavailable controller or a different generation as an unknown result. Confirm physical exit before restarting.

Run `npm test` for the portable cases and `node test/workerd.mjs` for private binding and Durable Object conformance with `workerd` and `esbuild` on PATH. The latter uses loopback and a temporary SQLite directory. Three successive workerd processes verify pending delivery, deduplication across a forced exit, a persisted stop alarm and an actual alarm firing after repair. The primary and container port are simulated for that check. No Cloudflare account is required.
