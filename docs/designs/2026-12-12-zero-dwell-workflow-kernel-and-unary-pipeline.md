# Zero-Dwell Workflow Kernel and Unary HTTP/2 Execution Pipeline

## Design & Rationale

### Problem Statement

On the T-02c combined integration baseline (`8469a795` / `c3cb6099` on `claude/workflow-group-commit-fusion-a7c947`), `Bifrost.Server` three-step durable workflow throughput regressed below the pre-sync T-02b baseline (`713e688c`): from `2,172.6` to `1,788.0 runs/s` (`-17.7%`) at `2,048` workflows with `64` warm-ups and from `2,562.4` to `2,214.0 runs/s` (`-13.6%`) at `20,000` extended-warm workflows. Under the roofline model in [issue #528](https://github.com/lvlup-sw/bifrost/issues/528), two mechanisms account for the gap:

1. At `2,048` runs with `16` closed-loop HTTP/2 producers (`DOTNET_TieredPGO=0`), `ServerWorkflowRuntime.ResolveWorkflowBindingAsync` inserts an unconditional `Task.Delay(1)` window (`~1.8 ms` Linux timer quantum) plus an uncoalesced endpoint-rebuild pass in series before `bindings:evaluate` and `advance_leases_v1`, stretching start cycle latency and fragmenting SQL lane batch occupancy (`+38%` slot flushes, `+44%` handoff flushes), while reflection-backed `JsonSerializer` options inflate short-warm-up CPU.
2. At `20,000` warm runs, throughput is pinned at `99%` of the 2-vCPU `.NET` ceiling (`2,000 cpu-ms/s / c_worker`), inflated by redundant per-transition `StateEnvelopeV1` `SHA-256` recomputation and `JsonElement` cloning, unused kernel carrier-stub serialization, UTF-16 `StreamReader` transcoding and reflection JSON on unary `POST /bifrost/v1/steps:execute`, per-attempt `SemaphoreSlim` and `RemoteAttemptStepMemoizer` allocations in `Bifrost.Server.Sdk`, and `CheckedLeases` running `bifrost_effects.review_case` B-tree probes on kernel-leased rows where no `bifrost_allocation.intent` parent row exists.

### Chosen Approach

Retain standard unary HTTP/2 (`POST /bifrost/v1/steps:execute`) with independent HTTP/2 streams, native per-stream `RST_STREAM` cancellation, and strict per-attempt failure isolation—adopting no new wire contract (`LevelUp.Bifrost.Contracts` unchanged)—while removing every artificial dwell timer, scoping SQL permit probes to carrier-leased transitions, and converting server and SDK serialization, digest verification, and lease-token minting to single-pass UTF-8 and internal source-generated `JsonSerializerContext` pipelines (`U-1`, `U-6`, `U-7`, `U-9`).

### DR-1: Zero-dwell work-conserving deployment freshness

Source: [issue #528](https://github.com/lvlup-sw/bifrost/issues/528) Analysis 1; `docs/plans/2026-12-12-lane-b-unary-and-isolated-batching.md` §1; `docs/plans/2026-12-11-issue-528-gate-campaign.md` (`attribution` batch); `src/Bifrost.Server/ServerDeploymentRegistry.cs`, `src/Bifrost.Server/ServerWorkflowRuntime.cs`.

Remove `Task.Delay(1)` and `pendingBindings` windowing from `ServerWorkflowRuntime.ResolveWorkflowBindingAsync` and coalesce concurrent database refreshes work-conservingly inside `ServerDeploymentRegistry.SyncTenantFromDatabaseAsync`:

- When no refresh is active for `tenant`, execute the `bifrost_server.deployment` query immediately (`0 ms` artificial timer delay).
- Any caller arriving after an in-flight refresh has already opened its database snapshot joins a single queued next-generation refresh that starts immediately when the active refresh completes, guaranteeing strict post-arrival linearizability for cross-replica registrations and `:drain` transitions before `bindings:evaluate` or job admission executes.
- Track whether the refresh discovered missing deployments or transitioned any cached deployment to `Draining = true`, and invoke `RebuildTenantActiveJobEndpoints(tenant)` only when state changed.
- Propagate caller cancellation independently without cancelling a shared refresh awaited by healthy concurrent callers, and surface database faults without poisoning subsequent refresh calls.

**Acceptance criteria:**
- Given two `Bifrost.Server` replicas sharing PostgreSQL when replica 1 registers a deployment or marks `orders-v1` draining, when replica 2 starts workflows immediately afterward, then replica 2 observes the registration or drain before invoking `bindings:evaluate` (`0` stale worker hits after drain) with `0 ms` timer delay.
- Given concurrent same-tenant callers arriving while a refresh query is already in flight, when they await `SyncTenantFromDatabaseAsync`, then they share one immediate follow-up snapshot opened after their arrival, while a cancelled waiter aborts only its own wait and unchanged steady-state refreshes skip `RebuildTenantActiveJobEndpoints`.

### DR-2: Carrier-scoped permit fencing and lean kernel lane flushes

Source: `docs/designs/2026-12-11-embedded-workflows-on-the-shared-kernel.md` DR-5 & DR-10; `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Functions.cs`, `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Slots.cs`, `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Handoffs.cs`.

Keep `CheckedLeases(...)` (`bifrost_effects.review_case` unconfirmed-permit probe) on carrier-leased SQL statements (`HandOffCallSql` and `FinishCarriersCallSql`) and pass `$9` directly on kernel-leased SQL statements (`HandOffLeaseCallSql` and `AdvanceLeasesCallSql`). Because `bifrost_effects.review_case` enforces the `review_case_tenant_invocation_id_fkey` foreign key to `bifrost_allocation.intent` and `materialize_carrier_v1` atomically locks `workflow_run` (`FOR NO KEY UPDATE OF wr`), inserts `intent`, and clears `wr.lease_id = NULL`, a kernel-leased run (`wr.lease_id IS NOT NULL`) cannot have any row in `review_case`. When `AuthorizeEffectAsync` races with step completion, `materialize_carrier_v1`'s tuple lock and `wr.lease_id = NULL` update cause the kernel `UPDATE ... WHERE wr.lease_id = inp.prev_lease_id` predicate to reject the row under `EvalPlanQual` and fall back to carrier SQL on only the unapplied rows, where `CheckedLeases` quarantines the run into `ReviewRequired` (`I-4`). In `WorkflowKernel.Slots.cs` and `WorkflowKernel.Handoffs.cs`, omit `SerializeCarrierStubPayload` when `!isCarrier[i]` and dispatch committed direct grants contiguously after response release while keeping `Bifrost.Durable` free of any `Bifrost.Platform.Contracts` dependency.

**Acceptance criteria:**
- Given `PermitCommittingDuringSuccessQuarantinesInsteadOfAdvancing` across all four `(terminal, carrier)` combinations, when `AuthorizeEffectAsync` races with step completion, then both kernel-leased and carrier-leased runs quarantine into `ReviewRequired` (`I-4`) without advancing to the next step.
- Given a 3-step kernel-leased workflow with no external callbacks, when `advance_leases_v1` and `hand_off_lease_v1` execute, then neither SQL call probes `bifrost_effects.review_case`, zero carrier fallback SQL runs when zero rows fail kernel application, and kernel starts skip unused carrier stub JSON serialization.

### DR-3: Single-pass server serialization, digest reuse, and unary frame reading

Source: [issue #528](https://github.com/lvlup-sw/bifrost/issues/528) Analysis 3; `docs/architecture/invariants/U-9-idiomatic-dotnet-public-api.md`; `src/Bifrost.Server/ServerWorkflowRuntime.cs`, `src/Bifrost.Server/HttpStepExecutor.cs`, `src/Bifrost.Server/BifrostServerOptions.cs`, `src/Bifrost.Server/BifrostServerRegistration.cs`.

Eliminate multi-pass JSON/UTF-16/SHA-256 work across `Bifrost.Server` while keeping generated metadata `internal` (`U-9`) and preserving independent HTTP/2 stream semantics:

- Expand internal source-generated `System.Text.Json` metadata in `Bifrost.Server` (`ServerExecuteJsonContext` combined ahead of `ContractsJson.Options`) to cover `ServerWorkflowStartRequest`, `ServerWorkflowSnapshot`, `ServerJobStartRequest`, `ServerJobStatusReceipt`, `BindingEvaluateBatchRequestV1`, `BindingEvaluateBatchResponseV1`, `StepExecuteRequestV1`, `StepStreamFrameV1`, `ScopedLeaseTokenClaims`, `CompactStoredStateEnvelope`, `CompactStoredStagedDispatch`, and `JsonElement`.
- Reuse validated `StateEnvelopeV1.PayloadSha256` and `JsonElement` in `SerializeStoredStateEnvelope` without recomputing `SHA-256` or re-cloning `Payload`, and skip `stepOutcome.Result?.Value.GetRawText()` on non-terminal fused workflow steps where `resultText` is discarded.
- In `HttpStepExecutor`, cache `/bifrost/v1/steps:execute` `Uri` instances per base endpoint and static `MediaTypeHeaderValue` headers, and read complete single-line UTF-8 NDJSON frames directly from `PipeReader` spans (falling back cleanly to `StreamReader` for fragmented, BOM-prefixed, `\r\n`, or multi-frame streams) while preserving per-stream `RST_STREAM` cancellation, heartbeats, memos, yields, and retry isolation.
- In `ServerLeaseTokenCodec.Mint`, serialize `ScopedLeaseTokenClaims`, compute `HMACSHA256.TryHashData`, and Base64Url-encode into a single string allocation with round-trip parity under `TryValidate`.

**Acceptance criteria:**
- Given multiplexed HTTP/2 workflow steps where one sibling stream suffers `RST_STREAM`, malformed NDJSON, handler failure, slow execution, or disconnect, when executed concurrently, then healthy sibling attempts complete and advance unaffected (`BifrostServerTests.Streams`).
- Given valid and tampered `ScopedLeaseTokenClaims` and `StateEnvelopeV1` payloads, when minted/validated and stored, then `TryValidate` and stored `CompactStoredStateEnvelope` digests match canonical output byte-for-byte with zero public API baseline changes (`U-9`).

### DR-4: Lean unary `/steps:execute` and `/bindings:evaluate` on `Bifrost.Server.Sdk`

Source: [issue #528](https://github.com/lvlup-sw/bifrost/issues/528) Analysis 3; `docs/plans/2026-12-12-lane-b-unary-and-isolated-batching.md` §1; `src/Bifrost.Server.Sdk/BifrostHandlerSdkRegistration.cs`, `src/Bifrost.Server.Sdk/HandlerAttemptContext.cs`, `src/Bifrost.Server.Sdk/IWorkflowStateUpcaster.cs`.

Reduce per-attempt CPU and heap allocations in `Bifrost.Server.Sdk` without altering public SDK contracts (`U-9`):

- Add an internal source-generated `JsonSerializerContext` in `Bifrost.Server.Sdk` covering `StepExecuteRequestV1`, `StepStreamFrameV1` (`StepCompletedFrameV1`, `StepHeartbeatFrameV1`, `StepMemoFrameV1`, `StepYieldFrameV1`), `BindingEvaluateBatchRequestV1`, `BindingEvaluateBatchResponseV1`, `EffectAuthorizeRequestV1`, `EffectAuthorizeResponseV1`, `EffectObserveRequestV1`, and `JsonElement`.
- Deserialize single-segment `StepExecuteRequestV1` bodies directly from `http.Request.BodyReader` UTF-8 spans (falling back to async stream deserialization when fragmented or BOM-prefixed), and write NDJSON frames directly into `http.Response.BodyWriter` without intermediate `byte[]` concatenation copies.
- Defer `RemoteAttemptStepMemoizer` construction (`HandlerAttemptContext.StepMemoizer`) and `DeadlineUtc` parsing until first property access on internal SDK invocations, skip `SemaphoreSlim` allocation when `AllowUnacknowledgedStreamMemos` is `false` and `handlerVt.IsCompleted` completes synchronously before any heartbeat pump starts, avoid redundant `JsonElement` cloning on typed `AddJobHandler` input dispatch, and reuse a cached empty `WorkflowStateUpcasterChain` on `/bindings:evaluate` when no upcasters are registered.

**Acceptance criteria:**
- Given synchronous and asynchronous job handlers using sub-step memos, heartbeats, yields, external effect permits, upcasters, fragmented request bodies, and `B1` speculative continuations, when invoked over `/bifrost/v1/steps:execute` and `/bifrost/v1/bindings:evaluate`, then all SDK unit and remediation tests pass with identical wire payloads and zero `PublicAPI` changes (`U-9`).

### Technical Design

Applicable architectural invariants from `.exarchos/invariants.md`:
- **U-1 (`workflow-durability`):** `Bifrost.Durable` remains independent of `Bifrost.Platform.Contracts`; all durable state transitions remain inside `WorkflowKernel`'s PostgreSQL transactional storage.
- **U-6 (`sealed-by-default`):** All internal helper and context types are `sealed`.
- **U-7 (`immutable-state`):** `StateEnvelopeV1` payloads remain immutable; digest reuse applies only after envelope validation succeeds.
- **U-9 (`idiomatic-public-api`):** Source-generated `JsonSerializerContext` types in `Bifrost.Server` and `Bifrost.Server.Sdk` remain `internal`; `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` remain untouched.

Settled precedents preserved from live Remit units:
- `issue-528-restate-parity#D-1@1`: Carrier-leased runs continue rotating one `bifrost_allocation.intent` row via HOT `UPDATE`.
- `issue-528-restate-parity#D-2@1`: PostgreSQL 16 `wal_compression = lz4` remains symmetrical across benchmark and server runs.
- `issue-528-restate-parity#D-3@1`: Prepared 4-lane batch claim boundaries (`0 -> 0`, `1..128 -> direct`, `129+ -> workflow_pending`) remain unchanged.
- `issue-528-restate-parity#D-4@1`: Compact `DispatchedGrantPayload` wire hydration rules remain unchanged.

### Integration Points

- `T-01` (`src/Bifrost.Durable/Workflow/Kernel/*`), `T-02` (`src/Bifrost.Server.Sdk/*`), and `T-03` (`src/Bifrost.Server/*`) touch strictly disjoint production file sets on `perf/528-zero-dwell-unary-kernel` (branched from `c3cb6099`) and execute in isolated per-task worktrees before landing on `perf/528-zero-dwell-unary-kernel`.

### Alternatives Considered

- **Custom binary multiplexed `POST /bifrost/v1/steps:duplex-v1` (`codex/528-duplex-prototype`):** Rejected because sharing one HTTP/2 stream, frame parser, and bounded channel across 16 attempts introduces shared failure/backpressure fate and relied on a `1 ms` batch wait that missed the `2,048` `64`-warm-up gate (`-6.44%`).
- **Single-response JSON batch `POST /bifrost/v1/steps:execute-batch`:** Rejected because arbitrary user step handlers (unlike pure `bindings:evaluate` expressions) can block for seconds on external I/O, causing head-of-line blocking across fast sibling attempts in the same batch.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    {
      "id": "DR-1",
      "supersedes": [
        "bifrost-525-completed-workflow-throughput#DR-2@1"
      ]
    },
    "DR-2",
    "DR-3",
    "DR-4"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Scope CheckedLeases to carrier SQL and trim unused kernel slot/handoff work",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Functions.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Slots.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Handoffs.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "HandOffLeaseCallSql and AdvanceLeasesCallSql pass $9 directly without CheckedLeases review_case probes, while HandOffCallSql and FinishCarriersCallSql retain CheckedLeases.",
        "FlushWorkflowPoolSlotBatchAsync skips SerializeCarrierStubPayload on non-carrier kernel starts and dispatches committed direct grants contiguously after response completion.",
        "PermitCommittingDuringSuccessQuarantinesInsteadOfAdvancing passes across all four (terminal, carrier) combinations and Bifrost.Durable remains independent of Bifrost.Platform.Contracts."
      ],
      "instructions": "Keep CheckedLeases on HandOffCallSql and FinishCarriersCallSql and pass $9 directly on HandOffLeaseCallSql and AdvanceLeasesCallSql in WorkflowKernel.Functions.cs. Avoid allocating carrierStubJson when !isCarrier[i] in WorkflowKernel.Slots.cs. Verify both kernel-leased and carrier-leased permit race quarantine in ServerRecoveryAndSoakTests.cs.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Optimize Bifrost.Server.Sdk unary steps:execute and bindings:evaluate hot path",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Server.Sdk/BifrostHandlerSdkRegistration.cs",
        "src/Bifrost.Server.Sdk/HandlerAttemptContext.cs",
        "src/Bifrost.Server.Sdk/IWorkflowStateUpcaster.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Sdk.Tests/BifrostHandlerSdkTests.cs",
        "tests/Bifrost.Server.Sdk.Tests/BifrostHandlerSdkRemediationTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Internal source-generated JsonSerializerContext in Bifrost.Server.Sdk handles StepExecuteRequestV1, StepStreamFrameV1 variants, BindingEvaluateBatchRequestV1/ResponseV1, and JsonElement with zero PublicAPI changes.",
        "Single-segment StepExecuteRequestV1 bodies deserialize from Request.BodyReader spans with stream fallback for multi-segment or BOM payloads, and terminal NDJSON frames write directly to Response.BodyWriter without intermediate byte[] concatenation.",
        "Internal SDK step execution defers RemoteAttemptStepMemoizer creation and DeadlineUtc parsing until accessed, skips SemaphoreSlim allocation on synchronous completion when stream memos are disabled, and caches an empty WorkflowStateUpcasterChain when no upcasters exist."
      ],
      "instructions": "Preserve all public constructors and signatures in Bifrost.Server.Sdk (U-9). Add internal SdkWireJsonContext, span ReadStepAsync with multi-segment/BOM fallback, direct BodyWriter framing, lazy memoizer/deadline on internal HandlerAttemptContext construction, and cached empty upcaster chain. Add regression tests in BifrostHandlerSdkTests.cs covering fragmented/BOM requests, synchronous vs heartbeat/memo streaming steps, and upcaster chains.",
      "parallelizable": true
    },
    {
      "id": "T-03",
      "title": "Implement zero-dwell deployment singleflight, single-pass state/JSON pipeline, span FrameReader, and fast token minting in Bifrost.Server",
      "implements": [
        "DR-1",
        "DR-3"
      ],
      "supersedes": [
        "bifrost-525-completed-workflow-throughput#T-02@1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Server/ServerDeploymentRegistry.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Kernel.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs",
        "src/Bifrost.Server/HttpRemoteContinuationBindings.cs",
        "src/Bifrost.Server/BifrostServerOptions.cs",
        "src/Bifrost.Server/BifrostServerRegistration.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.cs",
        "tests/Bifrost.Server.Tests/ServerRemediationClustersTests.cs",
        "tests/Bifrost.Server.Tests/BifrostServerTests.Streams.cs",
        "tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "ResolveWorkflowBindingAsync and SyncTenantFromDatabaseAsync execute with zero Task.Delay, coalescing concurrent callers work-conservingly into a post-arrival snapshot and rebuilding active job endpoints only when deployment state changes.",
        "Internal source-generated JSON metadata covers hot Bifrost.Server wire and compact storage types, SerializeStoredStateEnvelope reuses validated PayloadSha256 without recomputing SHA-256, and non-terminal fused workflow steps skip unused resultText GetRawText allocation.",
        "HttpStepExecutor caches per-endpoint execute URIs and static media headers, decodes single-line UTF-8 NDJSON frames from PipeReader spans with StreamReader fallback while preserving independent per-stream cancellation and retry isolation, and ServerLeaseTokenCodec.Mint encodes valid tokens in one string allocation."
      ],
      "instructions": "Replace ReadBindingBatchAsync Task.Delay(1) with zero-dwell two-generation singleflight in ServerDeploymentRegistry.SyncTenantFromDatabaseAsync (caller arriving during an active DB read awaits the immediate follow-up generation; caller cancellation detaches only that caller; RebuildTenantActiveJobEndpoints runs only when missingIds or draining flags changed). Expand internal JSON context, reuse validated StateEnvelopeV1 digest, add span FrameReader with StreamReader fallback in HttpStepExecutor, and optimize ServerLeaseTokenCodec.Mint. Cover concurrent singleflight drain visibility, cancelled waiter isolation, token round-trip, and fragmented/multi-frame NDJSON streams.",
      "parallelizable": true
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Integration base and schema scope: base perf/528-zero-dwell-unary-kernel on claude/workflow-group-commit-fusion-a7c947 tip c3cb6099 (superseding issue-528-restate-parity#D-6@1) while keeping all EF/SQL migrations and PublicAPI baselines read-only?",
      "default": "Base perf/528-zero-dwell-unary-kernel on c3cb6099 and keep all schema migrations and PublicAPI.*.txt baselines strictly read-only.",
      "status": "approved",
      "tier": "recommended",
      "supersedes": [
        "issue-528-restate-parity#D-6@1"
      ],
      "contrast": {
        "input": {
          "baseCommit": "c3cb6099",
          "schemaAndPublicApiFiles": "read-only"
        },
        "optionA": "Branch from c3cb6099 with zero schema migrations and zero PublicAPI.*.txt edits.",
        "optionB": "Rebase onto an older pre-kernel base or add a new workflow store migration during T-02c.",
        "frame": "Existing WorkflowKernel 0040 digest and U-9 public surface stay unchanged."
      },
      "appliesTo": [
        "T-01",
        "T-02",
        "T-03"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Deployment refresh coalescing (DR-1): when caller B arrives while caller A's SyncTenantFromDatabaseAsync query is already in flight, must caller B reuse A's in-flight snapshot or await one coalesced immediate follow-up snapshot opened after B's arrival?",
      "default": "Await one coalesced immediate follow-up snapshot (0 ms timer delay) opened after B's arrival so any registration or drain committed before B arrived is visible before bindings:evaluate.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "activeQueryOpenedAtMs": 0.0,
          "drainCommittedOnReplica1AtMs": 0.05,
          "callerBArrivedOnReplica2AtMs": 0.08
        },
        "optionA": "Caller B joins the next generation, which starts immediately (0 ms timer wait) when A finishes and observes the drain before bindings:evaluate.",
        "optionB": "Caller B shares A's pre-drain snapshot and may dispatch one stale bindings:evaluate call to the drained worker.",
        "frame": "Idle refreshes always execute immediately with 0 ms delay."
      },
      "appliesTo": [
        "DR-1",
        "T-03"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Kernel carrier fallback boundary (DR-2): when advance_leases_v1 or hand_off_lease_v1 applies every kernel-leased row in the batch (0 unapplied rows), must the carrier fallback SQL run or be skipped?",
      "default": "Skip the carrier fallback SQL completely (0 extra SQL statements) when 0 rows require carrier handling, invoking CheckedLeases carrier SQL only on unapplied or carrier-leased rows.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "kernelBatchSize": 16,
          "unappliedKernelRows": 0
        },
        "optionA": "Execute 0 carrier fallback SQL statements when unappliedKernelRows == 0; run CheckedLeases carrier SQL only when >= 1 row requires carrier fallback.",
        "optionB": "Invoke carrier SQL unconditionally with empty arrays on every flush.",
        "frame": "Any row whose kernel lease was cleared by materialize_carrier_v1 enters carrier fallback and quarantines under CheckedLeases."
      },
      "appliesTo": [
        "DR-2",
        "T-01"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Span wire parser fallback (DR-3, DR-4): when an HTTP/2 request body or NDJSON response frame spans multiple PipeReader segments, carries a UTF-8 BOM, or uses CRLF delimiters, must the span fast path reject the payload or fall back to streaming deserialization?",
      "default": "Advance PipeReader to buffer.Start without consuming bytes and fall back transparently to async JsonSerializer / StreamReader decoding.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "segments": 2,
          "hasUtf8Bom": true,
          "lineEnding": "\\r\\n"
        },
        "optionA": "Leave unread bytes intact and fall back to async stream / StreamReader decoding with identical semantics.",
        "optionB": "Reject multi-segment or BOM-prefixed frames with 400 / InvalidOperationException.",
        "frame": "Complete single-segment UTF-8 JSON objects decode directly from ReadOnlySpan<byte> with zero string allocation."
      },
      "appliesTo": [
        "DR-3",
        "DR-4",
        "T-02",
        "T-03"
      ],
      "round": 1
    }
  ]
}
```
