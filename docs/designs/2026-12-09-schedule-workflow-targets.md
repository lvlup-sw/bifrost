# Schedules that start workflows, occurrence history and generated bindings

Date: 2026-12-09. Status: proposed. Source: register gaps S1, S6 and S7 from the 4.1.0-rc.5 consumer host, carried over from `2026-12-09-rc5-consumer-gaps` (DR-11, DR-12's occurrence half, DR-13), which Reed split out to ship after the rest of that design. Precedent: D-8, D-11 and D-12 of that design were delegated with the defaults restated below.

## Problem

A consumer host on 4.1.0-rc.5 hit three schedule gaps that the rc.5 gaps PR leaves open:

- **S1.** A catalog schedule can only name a job (`IScheduledJob<TRequest>`). A host that wants a nightly *workflow* declares a throwaway job whose handler starts the workflow, which loses the occurrence's identity, its admission outcome and its exactly-once start.
- **S6.** The operator route can read one occurrence by id and the change log, but not page the occurrences of a schedule. `IWorkflowScheduleHistory.ReadHistoryAsync` already does this in process; nothing serves it on the wire.
- **S7.** A local host must hand-write `LocalScheduleBinding`s for every schedule. With none, `LocalDispatcher` throws `NotSupportedException` at start, even though the catalog already declares each schedule's target and `Input` projection.

## Invariants that apply

- **U-1.** The target kind is part of the compiled `ScheduleDefinition`, lowered by the generator; no runtime-only routing. Durable delivery stays inside `Bifrost.Durable`.
- **U-4.** Authoring words are domain words: a schedule has a *target*, which is a job or a workflow.
- **U-5.** The new compile-time refusal gets a stable id in the existing `BF*` family at the builder/emitter tier.
- **U-6, U-7.** New types are sealed; the generated bindings are internal and stateless.
- **U-9.** `IScheduledJob<TRequest>` becomes `IScheduleTarget<TRequest>` as a clean break (no `[Obsolete]` shim), tracked in the PublicAPI baselines. The wire change is additive and bumps the contracts version.

## Requirements

### DR-1: A schedule can start a workflow (S1)

`IScheduledJob<TRequest>` becomes `IScheduleTarget<TRequest>`, implemented by `Job<TRequest, TResult>` and by the catalog's workflow declarations with `TRequest` = `TState`. `CatalogSchedule<TRequest>.Job` becomes `Target`. `ScheduleDefinition` gains an optional `Workflow` target, written only when the target is a workflow, so the graph digest of every existing catalog is unchanged. Each occurrence of a workflow schedule starts one run with the projected state through the normal start path, including the rc.5 admission rule: when the run's first visit can't be admitted the start is `Full`, which defers the occurrence, or rejects it when the schedule rejects on full. The run identity is tenant = the schedule's tenant, scope `schedule-{key}-{occurrence id}`, generation 1 (D-8), so each occurrence is its own run and a replayed delivery is a duplicate start. The local runtime and the durable runtime both deliver it. The validator refuses a workflow target whose state schema does not match the `Input` projection's output with a new stable diagnostic id.

**Acceptance criteria:**
- Given a schedule that targets a workflow, when an occurrence is due, then exactly one run starts with the projected state, locally and durably, and a redelivered occurrence starts no second run.
- Given a catalog compiled before this change, when it compiles now, then its graph digest is unchanged.
- Given a workflow target whose state schema differs from the projection's output, when the catalog compiles, then it fails with the new diagnostic id.

### DR-2: Operators can page a schedule's occurrences (S6)

The operator route gains an `occurrences` action that pages `IWorkflowScheduleHistory.ReadHistoryAsync` for the authorized scope, with an optional status filter, a `limit` of 1 to 100 (default 50) and an opaque continuation cursor. The receipt carries the page newest first (nominal time, then occurrence id, both descending, matching the journal cursor; D-11) with each occurrence's id, generation, nominal time, disposition and work id, plus the next cursor. An empty or exhausted history returns outcome `Found` with an empty page and no cursor (D-12). A cursor that does not decode for this scope and filter is a 400. The TypeSpec change is additive; the generated C#, schemas and TypeScript are regenerated, and the wire contracts version is bumped.

**Acceptance criteria:**
- Given delivered occurrences, when an operator posts `occurrences`, then the receipt pages them newest first with their dispositions and work ids, and following the cursor returns the rest exactly once.

### DR-3: Local schedule bindings are generated (S7)

The generator emits an internal `{Catalog}ScheduleBindings` with `CreateLocal(...)` from each schedule's declared target and `Input` projection, and registers it for the catalog's service key. No `CreatePostgres(...)` is generated: `PostgresScheduleBindings` needs each job's deployment route (physical pool and limits), which the catalog does not declare, so durable hosts keep building it. A workflow schedule needs no route there. Local registration uses the generated bindings when the host passes none. The fail-closed throw stays for a hand-built manifest with schedules and no bindings.

**Acceptance criteria:**
- Given a catalog with schedules and no hand-written bindings, when a local host starts, then schedule delivery runs.
- Given a hand-built manifest with schedules and no bindings, when the dispatcher starts, then it still refuses.

## Technical design

- **Graph.** `ScheduleDefinition` gets `[JsonIgnore(WhenWritingNull)] VersionedKey? Workflow`. When set, `Job` is unused and the target is the workflow; the validator checks the workflow is declared, its state schema equals `Input.OutputSchema`, and the input schema is the occurrence schema. A job-target schedule serializes exactly as before.
- **Durable.** The scheduler's claim transaction stages the start with the coordinator's existing caller-transaction start (`StartProducerInCallerTransactionAsync`), so the occurrence settles and the run is written in one commit. The start's admission result maps to `Delivered`, `Deferred` or `Rejected` like a job admission.
- **Local.** A workflow occurrence starts the run on the host's `LocalWorkflowRunner` with the same run identity; admission refusal maps to `Deferred` or `Rejected` as for a job.
- **Wire (S6).** `contracts/main.tsp`: `occurrences` joins `ScheduleOperatorActionV1`; the request gains `status?` and `cursor?`; the receipt gains `occurrences?: ScheduleOccurrenceV1[]` (max 100) and `nextCursor?`. The cursor is a base64url encoding of the journal cursor, bound to the scope and filter.

## Integration points

`Bifrost` core (schedule targets and definitions, validator, local delivery and registration), `Bifrost.Generators` (target kind, generated bindings, new diagnostic), `Bifrost.Durable` (scheduled start, Postgres bindings), `Bifrost.AspNetCore` (operator action), `contracts/` (wire), `docs/handoffs/` and `CHANGELOG.md`.
