# Changelog — LevelUp.Bifrost.Contracts

All notable changes to the **cross-product schema substrate** package. This
package is **versioned independently** of the Bifrost 2.x core line: the
contracts substrate is a new artifact and its first published
release is **0.2.0** — there is intentionally **no 0.1.0**.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html):
the wire contracts (JSON Schema + emitted C# records) are the public surface. A
breaking schema change advances the minor while this package is pre-1.0 and will
require a major bump after 1.0; additive-only minors are enforced by the T30
structural diff in CI. The version increment alone does not accept a narrowing:
every breaking change must also be named in
[`schemas/breaking-changes.allowlist.json`](schemas/breaking-changes.allowlist.json)
and carry a line here.

## [0.33.0]

### Changed

- `ServiceDefinitionV4.json` (`WorkflowSleepStepV4`): `duration` is now optional so `Sleep` steps with `until` omit dummy `duration` expressions.

### Removed

- `ActionPropertyReferenceV2.json`: removed the unreferenced second property-reference schema so `ActionPropertyReferenceV1` is the single property-reference contract (`U-23`).
- `StepRuntime.json` and the `runtime` property on `ApprovalStep`, `DelegateStep`, `GateStep`, `HandlerStep`, and `SkillStep` (and their `workflow-definition-v1.schema.json` definitions): removed the unimplemented forward-compatibility slot (`U-23`).
- Wire contracts `LegacyWorkState`, `LegacyWorkStatusV2`, `LegacyWorkStopState`, `LegacyWorkStopAction`, `LegacyWorkStopReceipt`, `LegacyWorkStopAudit`, `LegacyWorkRerunAction`, `LegacyWorkRerunReceipt`, `LegacyWorkRerunAudit`, `JobAttemptEventKindV1`, `JobAttemptEventV1`, and `JobAttemptHistoryV1`: removed orphaned legacy and superseded V1 wire contracts (`U-23`).

## [0.32.1]

### Changed

- Schema descriptions and the invariant fixture use the product name Remit. The shape of every schema is unchanged.

## [0.32.0]

This release defines the format 4 contract of portable workflows (DR-1 to DR-3, DR-11, DR-13). Every schema change is additive: each new type is in a new schema file, and the one changed field becomes looser.

### Added

- `ServiceDefinitionV4.json`: format 4 of the executable service contract, one family of 62 types. It has pools with routing selectors and the pinned schema of their input (`ServicePoolRoutingV4`), jobs, schedules, workflows with one step arm for each step kind, first-child selection, schema adapters (`ServiceSchemaAdapterV4`) and run migrations (`WorkflowMigrationV4`). Each function position holds a portable expression. A terminal emission pins the schema of its message (`WorkflowEmissionV4.messageSchema`).
- `ServiceDefinitionV4.features`: an optional set of unique, non-empty feature names. A host from v4.2.0 reads `formatVersion` and `features` first and reports `BF102` with the first version or feature that it does not support. v4.2.0 defines no feature, and the SDK never writes the member.
- `PortableExpressionV1.json`: the portable expression language, one family of 46 types with a recursive `anyOf` union and the closed `kind` and `op` values.
  - `PortableMemberV1` (`kind` `member`) reads a non-empty member path of the value that its `operand` gives, for example `arms[i].state` of a join merge. `field` reads only a named input. Each read has one form: the operand of a `member` is never a `field` or a `member`, and the type checker refuses that form with `BF105`. A missing optional member reads as null, as for `field`.
  - The result of an `if` of two objects has the members of both branches. A member is required only when both branches require it.
  - Each named input has one wire shape: `PortableInputShapesV1` has one member for each `PortableInputV1` value. The system inputs are the closed models `PortableFailureV1`, `PortableCancellationV1`, `PortableSupersessionV1`, `PortableReviewV1`, `PortableJoinedArmV1`, `PortableCompensationV1`, `PortableReceiptV1`, `PortableOccurrenceV1` and `PortableChildCompletionV1`. A first-child selection gives `PortableChildSelectionV1`.
  - An instant is a real date of the years 0001 to 9999, a duration has at most 11 digits of whole seconds, and a decimal has at most 18 integer digits and 10 fraction digits, so each runtime reads one value.
- `ServerBodiesV1.json`: the request and response bodies of `Bifrost.Server`, one family of 23 types without a root type. A reader selects a body with `ServerBodiesV1.json#/$defs/<Body>`.
  - `WorkflowStartRequestV1`, `WorkflowSignalRequestV1`, `WorkflowSignalWithStartRequestV1`, `WorkflowSnapshotV1`, `MemoWriteRequestV1`, `DeploymentRegisterRequestV1` and `DeploymentStatusV1` are the JSON of the present `Bifrost.Server` records, proved by `fixtures/server-bodies-v1/`.
  - The approval, program, adapter, migrate and abandon bodies are new. A digest in them is 64 lowercase hex characters, as in format 4. Each generation and count is an integer up to 2^53 - 1, and its C# member is a `long`. `SchemaAdapterPublishRequestV1` has the shape of `ServiceSchemaAdapterV4` and its `expression` is a `PortableExpressionV1`. `RunMigrateRequestV1` names the target program only: the run migration that the program declares gives the step and the state expression, and `RunMigrateReceiptV1.targetStep` reports the step.
  - The closed enums `WorkflowRunStatusV1`, `ApprovalOutcomeV1` and `ServerCommitDispositionV1`.
- `HandlerJobContractV1` and the optional `jobContracts` field of `HandlerDiscoveryManifestV1`: a worker repeats the job key, version, and the request and result schema ids with digests. A digest is the same value as `ServiceSchemaV4.digest`: 64 lowercase hex characters without a prefix. The capability token is `portable-jobs.v1`.
- `AGWF054` (a binding uses C# that has no portable form) and `AGWF055` (portable arithmetic is not a checked expression), both errors.
- `fixtures/service-definition-v4/cases.json`: one JSON array with a valid and a wrong-type document for each slot of each DR-3 position, cases for the `features` header, and cases that pin the limits of the instant, duration and decimal forms. A wrong-type document is valid by schema and fails only the type checker, with the `error` id and path that its entry states. Each entry states `name`, `valid`, `schemaValid`, `document`, `canonical` (the RFC 8785 text) and `digest` (its SHA-256), and the position metadata. Each digest inside a document is true. Each valid document is also graph-valid: the job `charge` has an operation dependency that differs from its launch dependency, and the batch policy is on the job `settle`, which no step, compensation or schedule dispatches. The cases `join-merge-member`, `member-one-form` and `if-object-unify` pin the `member` read, its one form and the object result of an `if`. The NuGet package ships it under `contentFiles/any/any/service-definition-v4-fixtures/`, and the npm package exports it as `@lvlup-sw/bifrost-contracts/fixtures/service-definition-v4/cases.json`.

### Changed

- `HandlerDiscoveryManifestV1.serviceDefinitionsJson` no longer has a minimum of one item, so a worker with `portable-jobs.v1` can register without a service document. This loosens the schema. The server enforces the rule for workers without the token.
- `RemoteJobInput.Accepts`, `WorkflowUnionConverter<TUnion>.Write` and four validation methods throw `ArgumentNullException` for a null argument, not `NullReferenceException`. The root `CHANGELOG.md` names each one.
- The bundled `Bifrost.Platform.Contracts.dll` has the version of the package. It was `0.20.0`.
- A namespace marked `@family` gives one schema, one C# file and one Zod module. `@family("<Name>", #{ root: false })` declares a family without a root type. The C# and Zod emitters lower `uniqueItems` for lists of strings.

### Removed

- **Breaking:** the `Bifrost.Concurrency` types, such as `ConcurrentPriorityQueue<TElement, TPriority>`, ship in `LevelUp.Bifrost` 4.2.0 and not in this package. `LevelUp.Bifrost` 4.1.0 does not run with this version. See the [consumer notice](../../docs/handoffs/2026-12-27-package-contents-consumer-upgrade.md).

## [0.31.0]

### Added

- Operators can search workflow runs, read traces and task logs, and inspect failures through the new V1 schemas.
- Queue commands and results describe operator actions. Observation schemas report the state of operations, runs and targets.

## [0.30.0]

### Added

- `StepSessionContinueV1` carries the next step over an open HTTP/2 session after the server commits the handoff.
- `HandlerDiscoveryManifestV1` can advertise capabilities and workflow starts through `HandlerWorkflowStartDescriptorV1`.
- `HandlerMemoEntryV1.metered` identifies operation reservations independently of the user schema.
- `StepExecuteRequestV1` supports metered operations through optional policy and activation fields, `OperationCallbackRequestV1` and `OperationCallbackResponseV1`.

## [0.29.0]

This release adds the Bifrost Server v1 handler protocol (`bifrost.handler.v1`, #479) and the `AGWF053` duplicate `stepKey` diagnostic. Every change is additive.

### Added

- `HandlerProtocolSupportWindowV1` stating the `bifrost.handler.v1` (`1.0`) cross-release support window (`N-2` minor release overlap across major boundaries).
- `StateEnvelopeV1` inline immutable state snapshot (`schemaId`, `schemaVersion`, `digest`, `encoding: "inline"`, `maxInlineBytes` capped at 262,144 bytes, and `payload`).
- `StepExecuteRequestV1` and the `StepStreamFrameV1` NDJSON response stream union (`StepHeartbeatFrameV1`, `StepMemoFrameV1`, `StepYieldFrameV1`, and `StepCompletedFrameV1` carrying optional `WorkflowInferenceEvidenceV1` and `SpeculativeContinuationV1`), with server cancellation via HTTP/2 stream reset.
- Unary external-effect journal contracts `EffectAuthorizeRequestV1` / `EffectAuthorizeResponseV1` and `EffectObserveRequestV1` / `EffectObserveResponseV1`.
- Batched pure binding evaluation contracts `BindingEvaluateBatchRequestV1`, `BindingEvaluateItemV1`, `BindingEvaluateKindV1`, `BindingEvaluateBatchResponseV1`, and `BindingEvaluateResultV1`, plus `HandlerDiscoveryManifestV1`, `HandlerBindingDescriptorV1` (optional RFC 6901 `jsonPointer`), and `HandlerUpcasterDescriptorV1`.
- `AGWF053` (`DuplicateAttemptStepKey`, severity `error`) for duplicate literal `JobAttemptContext.RunAsync` `stepKey` calls within a handler.

## [0.28.0]

This release changes the .NET surface of the job client and the remote admission contracts. The JSON wire format and the schemas do not change (#449).

### Changed

- **Breaking:** `RemoteJobPrincipal` has required `TenantId` and `ActorId` init properties. The positional constructor is removed.
- **Breaking:** `IJobClient.StartJobAsync` and `RecoverAsync` return `JobStartResult<TResult>`. Its `Accepted` case carries the typed `JobTicket<TResult>`, the receipt and `Replayed`. The `Rejected` case carries the failure and the optional retry delay.
- **Breaking:** `EffectReviewTarget` has required `Job`, `WorkId`, `CaseId` and `DecisionId` init properties. `IRemoteJobExternalRerun.IssueExternalRerunAsync` takes the principal, the `EffectReviewTarget`, the case revision and the request.
- **Breaking:** `IRemoteJobEffectFreeRerun.IssueEffectFreeRerunAsync` takes the principal, a new `EffectFreeRerunTarget` (`Job`, `WorkId`, `DecisionId`) and the request.

## [0.26.0]

This release adds a service-wide calendar listing to schedule discovery. Every change is additive. The minor follows 0.24.0 and 0.25.0, which other changes in flight take.

### Added

- `ScheduleDiscoveryQueryV1.allTenants` lists the service's calendars in every tenant, in (tenant, name) order. It needs a service-wide listing grant and no `name`.
- `ScheduleDescriptorV1.tenant` names the owning tenant. Only an all-tenants page sets it.

## [0.25.0]

This release adds the reads that a host needs to change a deployed workflow. Every change is additive.

### Added

- `PoolTenantCountsV1` counts the authorized tenant's backlog and retained work in one physical pool, across every job of the service.
- `WorkflowRunCensusV1` and `WorkflowRunCensusEntryV1` list a service's unfinished runs by activation and workflow version, for a drain before a graph change.
- `WorkflowActivationStandingV1` says whether the reading host can resume runs of an activation.
- `JobScopeSearchV1.allVersions` and `JobPoolSearchV1.allVersions` find work of every version of the job name. Each item carries its own version.

## [0.24.0]

This release adds the operator resolution of reviewed work that has no effect case. Every change is additive.

### Added

- `RemoteJobWorkReviewResolution`, `RemoteJobReviewOutcome`, `RemoteJobWorkReviewResolutionStatus` and `IRemoteJobWorkReviewResolution` let an operator fail or cancel retained work that waits in review.

## [0.23.0]

This release adds schedule occurrence history to the schedule operator wire format. Every change is additive.

### Added

- `ScheduleOperatorActionV1.occurrences` pages one schedule's occurrences, newest first. The request takes an optional `status` filter and an opaque `cursor`, and `limit` may be 1 to 100.
- `ScheduleOccurrenceV1` (`occurrenceId`, `generation`, `nominalAt`, `status`, and the optional `workId` and `reason`) and `ScheduleOccurrenceStatusV1` (`pending`, `delivered`, `needsReview`, `superseded`, `rejected`, `throttled`).
- `ScheduleOperatorReceiptV1` gains `occurrences` (at most 100) and `nextCursor`. A cursor is bound to the status filter that produced it.

## [0.22.0]

This release changes the .NET job client surface; the JSON wire format and schemas match 0.21.3 (#441).

### Breaking changes

- `IJobClient` reads take a `JobTicket<TResult>`, which names the job, the work ID and the result schema. `JobHandle.Ticket(ReceiptV1)` checks that the receipt belongs to the handle's job and parses its work ID once; `JobHandle.Ticket(Guid)` names work the client did not start, such as a scheduled occurrence. `GetStatusAsync(ticket)` and `GetResultAsync(ticket)` replace the handle, `Guid` and receipt overloads, and the unused `TRequest` type argument is gone.
- `IJobResultTransport` is merged into `IJobStartTransport` (`GetResultAsync(JobKeyV1, Guid, CancellationToken)`), so `GetResultAsync` no longer throws `NotSupportedException` on a transport that starts work.
- `IStandaloneJobResults` is merged into `IStandaloneJobStore`. A store that starts standalone work also returns its results.

## [0.21.3]

This release replaces 0.21.0 through 0.21.2, which were not published. The wire format matches 0.21.0. Consumers on 0.19.1 upgrade directly to 0.21.3.

## [0.21.2]

This release replaces 0.21.0 and 0.21.1, which were not published. The wire format matches 0.21.0. Consumers on 0.19.1 upgrade directly to 0.21.2.

## [0.21.1]

This release replaces 0.21.0, which was not published. The wire format matches 0.21.0.
Consumers on 0.19.1 upgrade directly to 0.21.1. The 0.21.0 changes below apply to that upgrade.

## [0.21.0]

### Changed

- Use `bifrost` in the step runtime field. Replace `strategos` before validating existing workflows against 0.21.0.
- Resolve the 0.21.0 workflow bundle at the `bifrost` schema URI. Use the prior URI when validating workflows against earlier releases.

## [0.19.1]

The publisher now gives npm the full path to the certified tarball. The wire format matches 0.19.0.

## [0.19.0]

### Added

- Select `ActionPropertyReferenceV2` in .NET or `ActionPropertyReferenceV2Schema` in npm for the same enum-name validation in both readers. Supply a nonblank `enumTypeName` for enum properties. Remove that field from boolean and other non-enum properties before migrating. Existing predicate v1 documents continue to use their original reader.

- **Design units (DR-3 of "Design units in Remit"):** four versioned roots that Remit
  writes at prepare and settle, with field names from the ontology descriptors (kind,
  property, link, lifecycle state and trigger event).
  - `DesignUnitV1`: a requirement, task, section or decision, with its reference
    (`<feature>#<id>@<design version>`), title, text and digest. A task lists the paths
    it `touches`. A requirement, a task and a decision can have `supersedes`. A decision
    has `question`, `default`, `status` (`approved`, `answered`, `delegated`), `answer`
    for `answered`, `appliesTo`, `round` and an optional `check`:
    `DesignDecisionCheckV1`, a `testgen` table with an open `domain`, or a `test` path.
  - `DesignUnitLinkV1`: `implements`, `appliesTo`, `supersedes` and `touches` links. The
    target of a `touches` link is a repository path. Other targets are unit references.
  - `DesignUnitStateV1`: the lifecycle state (`approved`, `settled`, `unresolved`,
    `revised`, `superseded`), the ledger row that set it (`streamId`, `sequence`,
    `eventType`), and its time.
  - `DesignUnitResultV1`: a task result (claim status, evidence, verification, choices,
    and the integration tip when settle observed one), a requirement result, and a
    decision result at the `chosen`, `settled-under` or `verified` level. A `verified`
    result has both commits and both outcomes. A `settled-under` result can note that
    its check cannot fail. Each decision level can hold the choices of the agent.
    `DesignChoiceV1` names a decision unit by reference, or a delegated decision of the
    capsule by its id.
- Each unit kind, decision status, link kind and decision level is a closed arm of one
  `oneOf`. JSON Schema, the C# structural converters and the emitted Zod reject a field
  on a kind that does not own it. The reference grammar, the commit and digest patterns
  and the numeric bounds bind in JSON Schema and Zod only. The C# emitter does not lower
  them. C# also reads a non-object testgen `domain`, and reads an explicit `null` for an
  optional member as absent. The corpus records each of these documents.
- The C# emitter maps a required member with an empty schema (TypeSpec `unknown`) to a
  nullable `object` that is always written. A `null` testgen value now reads and writes
  the same on every arm.
- **Design unit lifecycle table:** `DesignUnitLifecycleV1` holds the lifecycle as data,
  with the names of the ontology lifecycle descriptors. `states` lists each
  `DesignUnitLifecycleStateV1` value with `initial` and `terminal`. `facts` lists each
  fact of a unit at one ledger row that a guard reads (`DesignUnitLifecycleFactV1`:
  `name` and `scalarKind`, an `ActionPredicateScalarKindV1`). `transitions` lists each
  transition with `from` (absent into the initial state), `to`, `trigger.eventType` and
  `guard`, one transition per trigger event type. The guard is an `ActionPredicateV1`
  over the facts, by the design rule "The lifecycle table picks each state"
  (2026-12-04): a transition occurs when the unit is in `from`, a row of the trigger event
  type commits and the guard holds over the facts of the unit at that row. The table
  declares the seven facts of the design (`unit.pinned`, `unit.textChanged`,
  `unit.namedInSupersedes`, `batch.reachedTasks`, `tasks.count`, `tasks.unresolved`,
  `tasks.notSettled`) and the guard of each transition, using only `all` and
  `property-comparison` of one fact with a boolean or an integer literal. A guard with
  one comparison is the bare comparison. The README states each fact and each guard, and
  `DesignUnitLifecycleGuardTests` checks the guards against the design table and proves
  that for one state, one trigger and one combination of the facts at most one guard
  holds. `scripts/design-unit-lifecycle.mjs` states the guard rules that the schema does
  not, among them that a guard holds only its declared members (no `expression` text) and
  that each fact is read by a guard, and `npm run check:design-units` applies them. The
  table itself ships in the npm package as the `DESIGN_UNIT_LIFECYCLE` constant (from the
  package root and from `@lvlup-sw/bifrost-contracts/DesignUnitLifecycle`) and as
  `@lvlup-sw/bifrost-contracts/design-units/lifecycle.json`. Its one source is
  `Design/design-unit-lifecycle.json`. The constant is frozen and its type is read-only.
  The README lists the transitions and the readings of the design that the table holds,
  and `DesignUnitLifecycleTests` checks that list against the source.
- `emit-zod.mjs` emits each published data document of `scripts/published-data.mjs` as a
  module with one constant typed by its root model, and stops when the source file does
  not satisfy the JSON Schema of that model. The codegen guard diffs the module like
  every other emitted file.
- `fixtures/design-units/` holds one example per arm and the derived cases that
  `DesignUnitCorpusTests` and `npm run check:design-units` read. The npm package now ships
  the corpus under `@lvlup-sw/bifrost-contracts/design-units/`: the examples, the
  lifecycle table, each case as a whole document, and `index.json`, which lists each
  example with the root model it satisfies and each case with its verdict. A case can
  derive from the lifecycle table: the corpus rejects a transition without a guard, a
  guard of an unknown kind, a table without facts and a malformed fact. The package
  build generates the published copy and the index from the repository corpus.
  `npm run check:design-units:package` reads them from an installed tarball, and
  `DesignUnitCorpusTests` runs it. The NuGet package ships the schemas and not the corpus.

### Fixed

- The C# emitter lowers the non-blank pattern and `minLength` on the items of a string
  list, as it does on a single string member. A blank `touches` path, an empty reference
  in `appliesTo` or `supersedes`, and a blank segment in
  `ActionRelationHoldsPredicateV1.linkPath` are now rejected by the C# records too.
  JSON Schema and Zod already rejected them.

The open fields of the process layer of `OntologicalRecordData` can take these models
later. They are unchanged in this release. All schema additions are new documents, so no
0.18.0 schema changes and no allowlist entry is needed. The `linkPath` fix changes only
the C# record, which now agrees with its 0.18.0 schema.

- **Diagnostics family — `AGWF051` (`InvalidStepIdentifier`, severity `error`):**
  the workflow generator rejects a step instance name or loop name that is not
  a C# identifier, from a C# definition or an imported `*.workflow.json`, and
  generates no saga for that workflow. Previously the name reached a throwing
  model factory and faulted the whole generator, dropping every workflow's
  generated source for the compilation. Upgrade strict diagnostic readers to
  Contracts 0.19.0 before they consume `AGWF051` from newer producers.

- **Diagnostics family — `AGWF052` (`RetryMaxAttemptsAboveLimit`, severity `error`):**
  the workflow generator rejects a retry `maxAttempts` above 32, from C#
  `WithRetry` and from an imported `.workflow.json`, before any source is
  emitted for the workflow. Upgrade strict diagnostic readers to Contracts
  0.19.0 before they consume `AGWF052` from newer producers.

## [0.18.0]

### Changed

- The local agent runtime is now `remit` in workflow step placement, event source,
  cross-tier dependency resolution and escalation targets. Move producers and
  consumers to this version together. Keep recorded event bytes intact when
  importing historical workflows.

## [0.17.0]

### Added

- **Diagnostics family — `AGWF050` (`ForkFrameConflict`, severity `error`):**
  the workflow generator rejects write/write and write/read conflicts between
  the declared action footprints of concurrent fork paths (#211).
  Upgrade strict diagnostic readers to Contracts 0.17.0 before they consume
  `AGWF050` from newer producers.

## [0.16.0]

### Added

- Two invariant conformance fixtures for nested check nodes.

### Fixed

- Non-blank strings use a linear-time pattern across TypeSpec, JSON Schema, and Zod.
  The accepted values stay the same. The structural schema diff records all 29
  pattern changes in the 0.16.0 allowlist. The Zod emitter also rejects unanchored
  patterns with unbounded quantifiers. The CLR guard uses the same ECMAScript
  whitespace rules.
- The Zod emitter dispatches tagged unions by their discriminators. Recursive unions
  with shared recursive fields require a discriminator to prevent repeated validation.

## [0.15.0] — 2026-09-12

### Changed

- **Invariant catalogs (#231):** `citations` is optional and `axiom_overlap` is removed,
  including the generated C# `AxiomOverlap` property. Existing catalog entries never
  wrote that field. An entry remains open to unknown metadata; removal does not add
  a special rejection for that old key.
- `InvariantEntry.id` now requires at least one character. `axis`, `cost-of-load`,
  `integrity-class`, and phase/workflow affinity items use the closed consumer vocabularies.
  `severity` is `InvariantSeverity { default, by-workflow?, by-phase? }` over exact
  `blocking | advisory` tokens. Overrides are typed string-keyed dictionaries.
- **Check encoding:** `CheckNode` changes from `anyOf` to exclusive `oneOf`.
  `AllOfNode`/`AnyOfNode` remove `kind` and `children` and require `all-of`/`any-of`;
  `NotNode` removes `kind` and `child` and requires `not`; `ScopeNode` removes `kind`,
  `file-glob`, and `child` and requires `scope` plus `node`. `CheckScope` carries
  optional `file-glob` and `phase`. All three leaves require `pattern`, permit
  optional `file-glob` and `threshold`; in particular `HeuristicLeaf.pattern` is
  newly required and its threshold is no longer required.
- Leaf, combinator, scope, enforcement and severity objects reject unknown keys through
  `additionalProperties: false`. Old `fileGlob` input must migrate to `file-glob`.
  Each of the 34 reported breaking changes is recorded with its exact schema-diff
  tuple in the 0.15.0 allowlist. The workflow kernel schema is unchanged.
- C# emission supports structural union converters, strict objects, enum-valued maps,
  and declared minimum string lengths. Zod emission preserves recursive types and
  rejects unsupported overlapping `oneOf` arms instead of weakening exclusivity.

### Added

- Complete pinned Bifrost and Remit catalog fixtures, packaged separately under
  `contentFiles/any/any/invariant-fixtures/`. Regression tests validate both snapshots
  and the live Bifrost catalog, then prove C# round-trips and JSON Schema/Zod agreement
  on positive and negative cases.
- Remit adoption follow-up: https://github.com/lvlup-sw/remit/issues/1902.

## [Unreleased]

### Added

The **#193 workflow-definition kernel**, frozen as additive slots on the shapes that already
exist rather than as a parallel vocabulary. Every field the kernel names either already
existed under another name, or is a slot the authority lattice (#165) and the typed predicate
fragment (#168) already typed. Nothing below narrows the wire, so a 0.12.0 document parses
against 0.13.0 unchanged.

- **`WorkflowDefinitionV1.contentHash`** — optional SHA-256 over the definition's structural
  fields, lowercase hex, prose excluded on the `OntologyGraphHasher` rules. The kernel's
  `identity.contentHash`. #204 reads it for tamper and skew detection across an assembly
  boundary.
- **`WorkflowDefinitionV1.authority`** — the kernel's authority frame as `WorkflowAuthorityV1`:
  optional `invariants`, `goals`, `assumptions`, `delegatedDecisions` and
  `escalationBoundaries`, each a list of `WorkflowAuthorityStatementV1 { id?, statement }`.
  **Carried, not proved.** Bifrost serializes this block and checks none of it in 3.0.
  Statements are a model rather than a bare string so the fields a proved statement will need
  can be added additively later.
- **Step slots on the shared step common**, so every step kind carries them: `completion`
  (an `ActionGuaranteeV1`, the kernel's `tasks[].completion: Predicate`, in the #168 predicate
  vocabulary rather than a second one), `authority` (an `AuthorityRequirementV1`, the kernel's
  `tasks[].capabilities[]` as a coordinate rather than a name list), and `inputs` / `outputs`
  (a `TypedContractRefV1`, which references a schema by its `$id` and never inlines a CLR type).
- **The wire projection of the #165 authority lattice**, which was CLR-only: `AuthorityAxisV1`,
  `AuthorityCoordinateV1`, `AuthorityDescriptorV1`, `AuthorityLatticeV1`,
  `AuthorityRequirementV1` and the named `DomainAuthorityLatticeV1`. Before this, only the
  `x-bifrost-authority` name string crossed the wire, so a consumer could not tell whether one
  authority dominated another. A coordinate is an ARRAY of `{ axis, level }` pairs ordered by
  `axis`, not a map: a JSON object has no canonical member order, so a map would let two
  producers emit two different `contentHash` values for one definition.
- **The action contract as a document**: `ActionSubjectV1` and `ActionContractV1`
  (`subject`, `name`, `requires`, `ensures`, `touches`, `authority`, `inverse`, `idempotent`),
  gathered by `ActionCatalogV1`. The wire previously carried only references to actions and
  the decorators on operations authored in this package.
- **`ProofCatalogV1`** — the portable proof manifest #204 emits from one assembly and reads
  from a referencing one. Frozen here, with the types it composes, so #204 is emission,
  consumption and proof with no further Contracts change.

Reserved composition-combinator kinds (sequence, parallel, choice, compensation,
host-continuation) are recorded **structurally** in `docs/architecture/kernel-v1.md` and add
no enum tokens. An enum token with no implementation is a consumer-breaking payload under the
strict converter.

Part of #193 (stage a, #209). Refs #204, #165, #168, #153.

The **Zod/TypeScript projection**, emitted here rather than derived downstream. Bifrost
owns every projection of the types it authors: one source, one emitter, one direction, one
version. Remit consumes and pins; it does not derive, and it does not own the drift gate.
This is the second acceptance bullet of #193, closed inside this repository.

- **`Generated/zod/*.ts`** — one Zod module per emitted JSON Schema document, a barrel
  `index.ts`, and the shared `_references.ts` runtime. Emitted by
  `scripts/emit-zod.mjs` on the `scripts/contracts-codegen.sh` path, committed, and diffed by
  the codegen guard exactly like the C# records. Distribution for GA is the existing
  `contracts-v*` git-tag channel Remit already reads the schemas from; an npm package is a
  follow-up, not GA.
- **`@references(collection, idField)`** — a TypeSpec authoring decorator for the referential
  rules core JSON Schema cannot express. It rejects bad authoring at `tsp compile` time with
  its own library diagnostics (`contract-references-collection`,
  `contract-references-id-field`, `contract-references-target-type`), emits
  `x-bifrost-references-v1` onto the property, and the emitter lowers it into a root-level
  check. Three rules ship: `GateStep.gateId` into `gates[].id` (the AGWF032 rule), and both
  `TransitionDefinition` endpoints into `steps[].stepId`.
- **The emitter is total.** An unlowered JSON Schema keyword stops the emit. A corpus of valid
  fixtures cannot detect a silently dropped constraint, so the emitter refuses to drop one.
  `format` and `default` are read and deliberately not lowered — draft 2020-12 asserts neither
  by default, so lowering them would make the TypeScript arm stricter, or lossier, than the
  contract.
- **Conformance.** `scripts/verify-zod-conformance.mjs` compiles the emitted modules with
  `tsc` and runs them against the whole #53 builder corpus, and against the same two
  hand-authored wire documents the generator's AGWF032 test runs — so the declared rule and
  the hand-coded check in `Import/WireToModelBridge.cs` are pinned to the same verdict at the
  same position (`$.steps[1].gateId`, naming `gX`).

No wire shape changed: `x-bifrost-references-v1` is an annotation a generic validator
ignores, and the structural schema diff reports zero changes.

Part of #193 (acceptance 2, #219). Refs #209, #204, #153, remit#1901.

### Fixed

- **Four hand-authored wire fixtures declared a gate class the contract forbids.**
  `gates[].class` is the closed `GateClass` enum, whose wire values are the eight snake_case
  tokens; the fixtures carried `AntipatternDetection`, a pre-0.4.0 name. They are now `rules`.
  The import front-end reads `class` as an opaque string and accepted them, which is the gap
  this exposed — filed separately; nothing here changes generator behavior.

## [0.12.0] - 2026-09-09

The first Contracts release since 0.4.0. The 0.5.0 through 0.12.0 minors were pinned in
the tree between 2026-08-07 and 2026-09-08 and never tagged separately; every entry below
carries the minor it landed in. Ships alongside Bifrost 3.0.0-rc.1, whose core package
depends on this version. Consumers upgrade first: the emitted converters throw on an
unknown member.

### Fixed

- **The schema-diff gate can fail again (tooling, no wire impact):** while the
  candidate `ContractsVersion` carried a pre-1.0 minor bump over the published
  baseline, `scripts/contracts-schema-diff.mjs` reported every BREAKING change as
  "allowed by the pre-1.0 minor version increment" and exited 0 — the failing exit
  was unreachable for a product reason, and the last CI run waved through eight
  narrowings without review. The version increment is now a necessary but not
  sufficient condition: each BREAKING change must also match an entry in
  `schemas/breaking-changes.allowlist.json` (exact `file` / `path` / `kind`, with a
  `version` inside the compared window), or the gate exits 1 and names the entry to
  add. An entry outside the window is reported as a stale allowlist entry.
  `contracts-schema-diff.yml` gained a second arm that diffs the pull request's
  merge-base schema tree against the head tree, so a narrowing introduced by the PR
  is compared against the versions the PR actually moves between rather than
  against a baseline several minors old.
- **Conditional keywords are classified rather than fenced off (tooling):** `if`,
  `then`, `else`, `dependentSchemas`, and `dependentRequired` were unhandled, so a
  change to one was reported as "safety cannot be proven". Both classifiers now
  carry the rule: adding or changing a conditional is BREAKING (it can only reject
  documents the previous schema accepted); removing one is NON-BREAKING.
- **Schema-diff classifier recurses `definitions` / `$defs` (tooling, no wire
  impact):** both the Node release gate (`scripts/contracts-schema-diff.mjs`)
  and the C# classifier (`JsonSchemaDiff`) treated the draft-07 `definitions`
  container as an unsupported keyword and reported the bundled
  `workflow-definition-v1.schema.json` as BREAKING ("safety cannot be proven")
  whenever any definition changed, including purely additive ones. The
  container is now diffed per entry: an added definition is non-breaking, a
  removed definition is breaking, and a changed definition is classified by
  what changed inside it. A test reads the Node keyword lists and requires them
  to equal the C# classifier's, so the two gates cannot drift again.

### Added

- **Compensation defaults and the inverse rule are on the wire (`0.12.0`):**
  `CompensationConfiguration.requiredOnFailure` now carries `"default": true` in
  the emitted schema, so a consumer reading the contract sees the value Bifrost
  applies when the property is omitted rather than having to read the C# builder.
  The rule that a typed `inverseAction` requires `requiredOnFailure = true` — until
  now enforced only by the C# analyzer as `AGWF044` — is stated as a JSON Schema
  conditional (`if: { required: ["inverseAction"] }`,
  `then: { properties: { requiredOnFailure: { const: true } } }`) that any
  validator enforces. `timeout` documents the 300-second inverse deadline the
  generated runtime applies when the property is omitted. The conditional is a
  narrowing and is listed in `schemas/breaking-changes.allowlist.json` (#169).
- **`schemaVersion` narrowing policy is stated on the contract (`0.12.0`):**
  `WorkflowDefinitionV1.schemaVersion` is a pinned literal `1.0`. While the
  Contracts package is pre-1.0 a minor may narrow this document in place and every
  narrowing must be listed in `schemas/breaking-changes.allowlist.json`; after 1.0
  a breaking change requires a V2 root. The previous wording ("additive minors,
  breaking ⇒ V2") promised consumers something the pre-1.0 releases were not
  delivering (#169).
- **Typed workflow compensation (`0.12.0`):** the optional
  `CompensationConfiguration.inverseAction` field carries the ontology identity
  implemented by an authored compensation step. The field uses the existing
  `ActionReferenceV1` wire shape and remains omitted for legacy, runtime-only
  compensation. `AGWF044` reports an authored inverse that is missing,
  unresolved, or semantically different from the inverse contract derived from
  the forward action; `AGWF045` reports a rollback-safety claim whose executable
  nonempty-frame leaves are not all compensable. When `inverseAction` is present,
  `requiredOnFailure` must not be `false`: derived completed-prefix rollback is
  mandatory rather than a per-leaf opt-out (#169).
- **Compensation step identity is non-blank (`0.12.0`, narrowing):**
  `CompensationConfiguration.compensationStepType` gains `minLength: 1` and the
  `.*\S.*` pattern, and the generated record rejects empty or whitespace-only
  values. The two blank forms were **not** treated alike before this release. A
  whitespace-only moniker reached step-symbol resolution and failed the build. An
  **empty string** did not: `WireToModelBridge` guarded the compensation block
  with `!string.IsNullOrEmpty(compensationStepType)`, so an empty moniker made the
  importer **silently drop the entire compensation block** — the document
  validated, the build succeeded, and the generated saga carried no compensation
  at all. Importing that document is now a build error instead of a silent drop.
  The structural diff classifies the narrowing as breaking; it ships under the
  pre-1.0 minor-bump policy and is listed in
  `schemas/breaking-changes.allowlist.json` (#169).
- **Workflow step action identity (`0.11.0`):** `ActionReferenceV1` carries the
  ontology domain, object type, and action names on an optional `action` field
  shared by every workflow step kind. The field is occurrence-scoped and
  additive; legacy workflow JSON omits it byte-for-byte (#167).
- **Workflow name is non-blank (`0.11.0`, narrowing):** `WorkflowDefinitionV1.name`
  gains the `.*\S.*` pattern that every runtime and import lookup already
  required, and the generated record rejects a whitespace-only name on read and
  write. The structural diff classifies a new `pattern` as breaking; the change
  ships under the pre-1.0 minor-bump policy. A document with a blank workflow
  name was never loadable by Bifrost, so no known producer is affected (#167).
- **Workflow binding diagnostics (`0.11.0`):** the closed `AgwfCode` vocabulary
  adds `AGWF039`–`AGWF043` for workflow lookup, occurrence action identity,
  refuted behavioral refinement, unprovable workflow contracts, and generated
  identity collisions. The schema
  change is additive, but generated enum converters reject unknown members, so
  Remit and Basileus must adopt 0.11.0 before Bifrost emits these codes
  (#167).
- **Typed action contracts (`0.10.0`):** versioned, recursive
  `ActionPredicateV1` and `ActionLiteralV1` tagged unions; typed hard/soft
  `@requires` metadata; and explicit `@ensures` post-state guarantees. Integer
  and exact decimal literals are canonical base-10 strings, not JSON numbers.
  The closed discriminators reject unknown kinds rather than interpreting them
  as `custom` or `true` (#168).
- **Ontology action contracts:** TypeSpec `extern dec` decorators for object
  ownership, authority, relation paths, clients, confirmation, read-only, and
  idempotent semantics. The decorators emit language-neutral
  `x-bifrost-*` JSON Schema metadata; the C# extension emits immutable
  `HandAuthoredContract` ontology descriptors. Additive, so the package moves
  0.8.0 → 0.9.0 (#170).
- **Diagnostics family — `AGWF038` (`DuplicateCompensationSeed`, severity `error`):** a new
  AGWF code for two diagnostic-fork edges whose compensation seeds sanitize to the same
  `DiagnosticForkCount_{seed}` key. Sharing a counter would let one edge's `maxForks`
  bound starve the other; the generator rejects the pair on C# extract and on JSON
  import. Additive (a new enum member + a new catalog entry), so it is a minor,
  non-breaking change; the package moves 0.7.0 → 0.8.0. **Consumers upgrade first:**
  the emitted `AgwfCode` converter throws on a member it does not know, so a consumer
  pinned to 0.7.0 cannot deserialize a payload carrying `AGWF038` (#156.3).
- **Diagnostics family — `AGWF037` (`DuplicatePermittedForkTrigger`, severity `error`):** a new
  AGWF code for two `PermitTrigger` declarations on one diagnostic-fork edge that name the
  same closed trigger. First-wins dedup would silently drop one evidence schema; the generator
  rejects the edge on C# extract and on JSON import. Additive (a new enum member + a new
  catalog entry), so it is a minor, non-breaking change; the package moves 0.6.0 → 0.7.0.
  **Consumers upgrade first:** the emitted `AgwfCode` converter throws on a member it does not
  know, so a consumer pinned to 0.6.0 cannot deserialize a payload carrying `AGWF037` (#156.2).
- **Diagnostics family — `AGWF036` (`PathEndTypeCollision`, severity `error`):** a new
  AGWF code for exclusive paths (fork path-ends, or branch cases) that share a step
  **type** under distinct instance names. Routing maps key by step type, so instance
  names do not disambiguate and the emitter would otherwise produce duplicate
  `Handle({Type}Completed)` overloads (CS0111). Additive (a new enum member + a new
  catalog entry), so it is a minor, non-breaking change; the package moves 0.5.0 →
  0.6.0. **Consumers upgrade first:** the emitted `AgwfCode` converter throws on a
  member it does not know, so a consumer pinned to 0.5.0 cannot deserialize a payload
  carrying `AGWF036` (#189, #190, #191).
- **Diagnostics family — `AGWF035` (`UnreachableTermination`, severity `error`):** a new
  AGWF code for a workflow whose main flow chains into a step that is reached only
  through its own construct — a fork path, a branch case, a failure or approval handler,
  or a low-confidence handler chain — so the saga runs past its declared termination
  instead of completing. Additive (a new enum member + a new catalog entry), so it is a
  minor, non-breaking change; the package moves 0.4.0 → 0.5.0. **Consumers upgrade
  first:** the emitted `AgwfCode` converter throws on a member it does not know, so a
  consumer pinned to 0.4.0 cannot deserialize a payload carrying `AGWF035` (#155).
- **Diagnostics family — `AGWF022` (`DeclaredButInert`, severity `warning`):** a new
  AGWF code for step configuration that is parsed into the IR but not lowered for the
  step's kind, so it is silently inert (first guarded case: confidence gating on a
  `Fork` path, deferred to v2.10.0 / DR-17, #134). Additive (a new enum member + a new
  catalog entry), so it is a minor, non-breaking change (#143, G-6).

### Changed

- **Approved breaking-version exception:** the Bifrost v2.13 action-contract
  migration intentionally removes legacy string-parsed preconditions without a
  compatibility initializer. This source break was approved for the v2.13
  minor release; the independently versioned pre-1.0 contracts package moves
  from `0.9.0` to `0.10.0`.
- **Relation metadata:** `@relation` is now pure authoring sugar for a hard
  `relation-holds` predicate in `x-bifrost-requires-v1`. The legacy
  `x-bifrost-relation` / `x-bifrost-link-path` pair is no longer emitted.
  Contract consumers must adopt `0.10.0` before receiving newly authored action
  schemas.
- **Closed wire contracts:** generated enum converters now accept and emit only
  the exact string wire tokens declared by TypeSpec. Quoted numeric values,
  CLR member spellings, case variants, numeric JSON tokens, and undefined
  outbound enum values are rejected. Generated record properties marked
  required by schema carry `JsonRequired`, so omitted fields fail
  deserialization instead of becoming CLR defaults.
- **AGWF003 remediation const:** the catalog string now names `EffectiveName` (the
  instance name, or the step type when none is given) so it matches
  `docs/diagnostics/agwf.md`. Downstream consumers that validate the previous
  literal see a changed value, not an addition.

## [0.2.0] - 2026-05-24

First published release of the cross-product schema substrate. **Must not
publish until both the events and workflow-IR families have landed** — they
have, in this milestone; that is why this is 0.2.0 and not an earlier preview.

### Added

- **Events family** — `SdlcEventEnvelope` + lifecycle/fabric/ontological event
  data, emitted as JSON Schema (NuGet content) and C# records (this DLL).
- **Workflow-IR family** — `WorkflowDefinitionV1` (the wire IR; `schemaVersion`
  pinned to `1.0`) + the 5-kind discriminated `StepDefinition` and structural
  sub-definitions, plus the bundled `workflow-definition-v1.schema.json`.
- **Diagnostics family** — `InvariantEntry` (v3) invariant catalog.
- **Embedded content (T32):** all three families' JSON Schemas under
  `contentFiles/any/any/schemas/` and the ≥100 `#53` builder fixtures under
  `contentFiles/any/any/fixtures/`, so Remit can extract both from the
  package.
- **Breaking-change schema diff (T30):** `JsonSchemaDiff` + CI workflow flag a
  removed / narrowed / newly-required property as breaking and an added optional
  property as non-breaking, compared against the complete schemas in the latest
  package actually published to NuGet.
- **Cross-product round-trip harness (T31):** offline harness deriving Zod from
  our own JSON Schema and parsing every fixture against it. The external
  Remit pinned-Zod-snapshot step (remit#1247) is out of scope and marked
  at the harness `--zod-source` seam.

## Cross-product breaking changes

Schema (wire-contract) changes that would break Remit or Basileus consumers
are tracked here and gate a minor version increment before 1.0 or a major
version increment after 1.0 (per the T30 structural diff).

- **0.2.0:** None this release (initial published contract).
- **0.10.0:** Ontology action metadata uses typed versioned predicate arrays;
  legacy relation-only extensions are removed by the coordinated #168 contract
  migration.
- **0.11.0:** None. Workflow-step action identity and `AGWF039`–`AGWF043` are
  additive. Older generated closed-enum consumers must still upgrade before
  receiving the new diagnostic codes.
- **0.12.0:** `CompensationConfiguration.compensationStepType` is narrowed to a
  non-empty, non-whitespace string, matching the importer and runtime identity
  rules. Typed inverse-action identity and `AGWF044`–`AGWF045` are additive.
  Older generated closed-enum consumers must still upgrade before receiving the
  new diagnostic codes.
