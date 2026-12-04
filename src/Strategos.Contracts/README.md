# LevelUp.Strategos.Contracts

Cross-product schema substrate. **TypeSpec is the single canonical source.** The
build emits three artifacts from it:

- **JSON Schema** (`schemas/json-schema/*.json`) — language-neutral, embedded as
  NuGet content (`contentFiles/any/any/schemas/`).
- **C# records** (`Generated/*.g.cs`) — compiled into this DLL. Basileus
  references the DLL.
- **Zod modules** (`Generated/zod/*.ts`) — the TypeScript projection Remit
  pins (#219). Strategos owns every projection of the types it authors: one
  source, one emitter, one direction, one version.

```
main.tsp  (canonical)
   │ tsp compile  (@typespec/json-schema)
   ▼
schemas/json-schema/*.json
   ├─ Strategos.Contracts.Codegen  (raw JSON + INV-6/7 template)
   │  ▼
   │ Generated/*.g.cs   →   compiled into LevelUp.Strategos.Contracts.dll
   ├─ scripts/emit-zod.mjs  (+ x-strategos-references-v1)
   │  ▼
   │ Generated/zod/*.ts  →   consumed by Remit from the contracts-v* tag
   └─ x-strategos-* metadata → ContractOntologyCatalog (Ontology adapter)
```

Regenerate with `scripts/contracts-codegen.sh`. The emitted `schemas/` and
`Generated/` are **emitter-owned**: CI's codegen-guard (`.github/workflows/
contracts-codegen-guard.yml`) regenerates and fails on any hand-edit (DIM-6).

## C# emitter decision (T3 — INV-6 / INV-7 gate)

The generated records are consumer-facing contracts and must satisfy:

- **INV-6** — `sealed record`
- **INV-7** — every property `{ get; init; }`; collections as `IReadOnlyList<T>`

**Chosen path: NJsonSchema-backed custom template (the documented fallback), not
the native TypeSpec C# emitter.**

### Why not the native TypeSpec C# emitter

The only first-party TypeSpec C# emitter is `@typespec/http-client-csharp` (and
the Azure `@azure-tools/typespec-csharp`). Both are **HTTP service-client
generators**:

- They have hard peer dependencies on `@typespec/http` and
  `@azure-tools/typespec-client-generator-core` and expect operation/route
  definitions — they do not target plain `@jsonSchema` data models.
- Their model output is **mutable classes** (`public partial class` with
  `{ get; set; }`) plus client plumbing (pipelines, serialization helpers). They
  do not emit `sealed record` + `{ get; init; }` + `IReadOnlyList<T>`, and there
  is no configuration switch that produces that shape.

Shipping their default output would silently violate INV-6/INV-7 — exactly the
failure the decision gate exists to prevent.

### Why NJsonSchema + a custom template

NJsonSchema's own `CSharpClassStyle.Record` was also evaluated and rejected: in
11.6.1 it emits a `partial class` (not the `record` keyword), uses get-only
constructor-assigned properties (not `init` accessors), and adds a **mutable**
`AdditionalProperties` dictionary with a public setter — which violates the
init-only requirement.

So NJsonSchema is used **only as the parser / `$ref` resolver** (its robust
`JsonSchema` model), and `Strategos.Contracts.Codegen/RecordEmitter.cs` owns the
emitted shape with a template tuned to exactly `sealed record` + `{ get; init; }`
+ `IReadOnlyList<T>`. The shape is pinned by
`EmitterShapeTests.GeneratedRecord_IsSealed_InitOnly_ReadOnlyCollections`
(reflection over a generated record); if a future change regresses the shape,
that test goes red before anything ships.

**Implication for family tasks (T6+):** records are emitted by the in-repo
`Strategos.Contracts.Codegen` tool from JSON Schema, not by a TypeSpec emitter
plugin. New `.tsp` models flow through `scripts/contracts-codegen.sh`
automatically; no per-family emitter wiring is needed, but any new wire-name
encoding (e.g. `@encodedName` kebab-case for #98) must round-trip through the
`JsonPropertyName` the template emits.

### Emitter capabilities (extended in Family 1 / #36, Family 2 / #50, Family 3 / #98)

The emitter reads the raw JSON Schema directly (NJsonSchema is no longer on the
emit path) and classifies each document as enum / record / open-object:

- **String enums → C# `enum`.** Each member carries
  `[JsonStringEnumMemberName("<wire>")]` when the C# name diverges from the wire
  value (kebab/snake/camel/reserved-word), and the enum type carries
  `[JsonConverter(typeof(JsonStringEnumConverter<T>))]` so it serializes to its
  **string** wire value — never a numeric ordinal — for Basileus and Zod. This
  is the `@encodedName` round-trip path #98 (kebab-case wire names) inherits.
- **`$ref` resolution.** A property `$ref`-ing another document resolves to the
  generated enum/record type (was `object`/`string`); enum refs are value types,
  record refs are reference types (so required record refs get the `= default!`
  INV-7 null-forgiving default).
- **Open objects** (`Record<unknown>`) are not emitted as standalone records;
  they surface as `object`-typed payload properties on their referrers.
- **Discriminated unions** (a top-level `anyOf` of `$ref` arms, the TypeSpec
  `union` form) → an `abstract record` base carrying
  `[JsonPolymorphic(TypeDiscriminatorPropertyName = "<discriminator>")]` and one
  `[JsonDerivedType]` per arm; each arm is a `sealed record` deriving from the
  base. The discriminator property is resolved **generically** — the const-pinned
  member shared by all arms, preferring `kind` — so the workflow-IR `kind` unions
  (#50) and the invariant `Enforcement` `mode` union (#98) both round-trip
  without hard-coding a single discriminator name.
- **Recursive types** (Family 3 / #98 `CheckNode`). A self-referential model (an
  arm whose payload `$ref`s the union it belongs to) needs no special
  handling: `$ref` resolution is **by document name**, not by recursive descent,
  so a cycle resolves to the generated type name (`IReadOnlyList<CheckNode>` /
  `CheckNode`) without infinite recursion. The combinator tree is declarative-only
  (LB-1 / INV-4) — no arm admits an executable member — a guarantee asserted
  structurally by `SandboxGuaranteeTests`.

`scripts/contracts-codegen.sh` now prunes stale `schemas/json-schema/*.json`
before `tsp compile`, so a removed/renamed TypeSpec model does not linger as an
orphan schema/record (the json-schema emitter does not prune its own output) —
keeping the codegen-guard diff honest across P2/P3 renames.

## Invariant catalogs (0.15.0)

`InvariantEntry` describes parsed catalog frontmatter entries. The entry stays open to
consumer metadata; the enforcement DSL and severity objects are closed. `citations`
is optional. The obsolete `axiom_overlap` contract field and C# property are removed.

The exact vocabularies are `InvariantAxis` (`substrate`, `authoring`), `InvariantLoadCost`
(`always-load`, `reference-only`, `archivable`), `InvariantIntegrityClass` (`substrate`,
`sdlc`, `authoring`, `user`), `InvariantPhase` (`plan`, `delegate`, `review`, `synthesize`),
and `InvariantWorkflow` (`feature`, `debug`, `refactor`, `discovery`, `oneshot`). Severity
uses `InvariantSeverityLevel` (`blocking`, `advisory`); context override keys remain open.

Migration from 0.14.0:

```json
{
  "severity": { "default": "blocking", "by-workflow": { "oneshot": "advisory" } },
  "enforcement": {
    "mode": "check",
    "check": {
      "scope": { "file-glob": "src/**", "phase": "review" },
      "node": { "not": { "kind": "grep", "pattern": "forbidden" } }
    }
  }
}
```

Replace combinator `kind`/`children`/`child` fields with `all-of`, `any-of`, `not`, or
`scope`/`node`. Leaf kinds remain `grep`, `structural`, `heuristic`; every leaf requires
`pattern` and allows optional `threshold` and `file-glob`. Empty arrays and scope
objects are valid. No evaluator is shipped. Remit must rename `fileGlob` to
`file-glob`, including nested scopes; it is not accepted as an alias.

Structural unions emit abstract C# bases with generated converters and sealed arms.
Closed schemas emit `JsonUnmappedMemberHandling.Disallow` and Zod `strictObject`.
The structural converter recognizes required keys and literals without inventing a
wire discriminator. Zod lowers `oneOf` only when its closed arms are provably disjoint.
Severity maps retain `IReadOnlyDictionary<string, InvariantSeverityLevel>` in C#.

`npm run check:invariants` validates the pinned corpus and live catalog against JSON
Schema and the built Zod package. `CatalogRoundTripTests` reads the same normalized
JSON and proves C# round-trip preservation. Frontmatter uses the locked YAML parser;
missing, malformed, empty, or incomplete fixtures fail the gate. The NuGet corpus is
separate from the workflow builder fixtures. Source revisions and the three-key Remit
migration are recorded in `fixtures/invariants/manifest.json`. Remit implementation
is tracked in consumer issue #1902.

## Design units (0.19.0)

Remit writes these four roots at prepare and settle (DR-3 of "Design units in Remit"). The
field names follow the ontology descriptors: a unit has a `kind`, its references to other
units are links, and its state is a lifecycle state set by a trigger event.

| Root | Arms |
|---|---|
| `DesignUnitV1` | requirement, task, section, and a decision that is `approved`, `answered` or `delegated` |
| `DesignUnitLinkV1` | `implements`, `appliesTo`, `supersedes`, `touches` |
| `DesignUnitStateV1` | one record: reference, lifecycle state, trigger row, timestamp |
| `DesignUnitResultV1` | task, requirement, and a decision at the `chosen`, `settled-under` or `verified` level |

Each arm is closed, and the arms are disjoint on their `kind`, `status` and `level`
constants. So only a task has `touches`, only an `answered` decision has an `answer` and
must have one, and a `verified` result must hold both commits and both outcomes. JSON
Schema, the C# structural converters and the Zod unions all enforce this. A state's
trigger names its ledger row by `streamId` and `sequence`, because the ledger numbers rows
per stream. A choice names a decision unit by reference in `decision`, or keeps the
capsule id of a delegated decision in `delegatedDecision`.

The C# arm accepts some documents that JSON Schema and Zod reject. Each one is a
`csharp: "accepts"` case in the corpus:

- The C# emitter lowers the non-blank pattern and `minLength` on a string member and on
  the items of a string list. It lowers no other pattern, so the reference grammar
  (`<feature>#<id>@<design version>`) and the commit and digest patterns are not checked
  on C#. A reference list item only has to be non-empty there.
- The C# emitter lowers no numeric bound (`designVersion`, `round`, `sequence`).
- A testgen `domain` is a C# `object`, so C# also reads an array, a string or a number
  there.
- C# reads an explicit `null` for an optional member as an absent member and does not
  write it back. The corpus lists such members in `csharpDrops`.

`fixtures/design-units/` holds one example per arm and `cases.json`, which derives
accepted and rejected variants from them, and from the lifecycle table (base
`lifecycle.json`). `npm run check:design-units` and
`DesignUnitCorpusTests` read the same normalized corpus. The test requires the C#
re-serialization of each accepted case to equal the Zod output.

### The lifecycle table

`DesignUnitLifecycleV1` holds the lifecycle of a unit as data. The names follow the
ontology lifecycle descriptors: `states` lists each state with `initial` and `terminal`,
`facts` lists each fact of a unit that a guard reads, and `transitions` lists each
transition with `from`, `to`, `trigger.eventType` and `guard`. A transition names one
trigger event type, so two event types that cause the same change would be two
transitions with the same `from` and `to`. The transition into the first state has no
`from`.

The table picks each state, by the rule "The lifecycle table picks each state" of the
design (2026-12-04). A transition occurs when the unit is in `from` (has no state, for a
transition with no `from`), a ledger row of the trigger event type commits, and the guard
holds over the facts of the unit at that row. A fact that is absent admits no transition.
For one state, one trigger and one set of facts, at most one guard holds. When no
transition occurs, the state does not change, and a transition that the table does not
hold does not occur. Remit's fold derives the facts and asks the table for the next
state, and its evaluator of the stage guarantees runs the guards.

Each fact is a `boolean` or an `integer`, of the `ActionPredicateScalarKindV1` vocabulary.
The doc comment of `facts`, and so the JSON Schema description, gives the same meanings:

| Fact | Scalar kind | Meaning |
|---|---|---|
| `unit.pinned` | `boolean` | The prepared row is the first row that pins this unit. |
| `unit.textChanged` | `boolean` | The prepared row pins a later design version of the same workflow with other text for this unit. |
| `unit.namedInSupersedes` | `boolean` | A unit of the prepared row names this unit in `supersedes`. |
| `batch.reachedTasks` | `integer` | The tasks of the unit that the batch accepts or leaves unresolved. For a decision, an accepted task that states a choice for it also counts. |
| `tasks.count` | `integer` | The tasks of the unit. |
| `tasks.unresolved` | `integer` | The tasks of the unit that are unresolved after the row. |
| `tasks.notSettled` | `integer` | The tasks of the unit that are not settled after the row. |

The tasks of a task are the task itself. The tasks of a requirement are the tasks that
implement it. The tasks of a decision are the tasks that it applies to, directly or
through a requirement.

| From | To | Trigger event type | Guard |
|---|---|---|---|
| (none) | `approved` | `workflow.prepared` | `unit.pinned` is true |
| `approved`, `settled`, `unresolved` | `revised` | `workflow.prepared` | `unit.textChanged` is true and `unit.namedInSupersedes` is false |
| `approved`, `settled`, `unresolved` | `superseded` | `workflow.prepared` | `unit.namedInSupersedes` is true |
| `approved`, `unresolved` | `settled` | `execution.settled` | `batch.reachedTasks` is 1 or more, `tasks.count` is 1 or more, `tasks.notSettled` is 0 and `tasks.unresolved` is 0 |
| `approved`, `settled` | `unresolved` | `execution.settled` | `batch.reachedTasks` is 1 or more and `tasks.unresolved` is 1 or more |

`approved` is the initial state. `revised` and `superseded` are terminal. The row that
sets `superseded` is in the stream of the later workflow. `design.revised`,
`capsule.recompiled` and `deviation.decided` set no state. When one prepared row changes
the text of a unit and also names it in `supersedes`, the unit is `superseded`, because
the author named it.

A guard is an `ActionPredicateV1`, the predicate language that `StepDefinition.completion`
carries, as the bare predicate with no `expression` text. It uses only `all` and
`property-comparison`. Each comparison compares one fact with a boolean literal or an
integer literal, and its `property` names the fact with its declared `scalarKind`,
`isNullable` false and no `enumTypeName`. An integer literal is a canonical base-10
string: "is 1 or more" is `greater-than-or-equal` with `"1"`, and "is 0" is `equal` with
`"0"`. A guard with one comparison is that `property-comparison` itself, the form to
which the runtime model normalizes a conjunction of one operand. A guard with more
comparisons is one `all` of them, in the order of the design table. Each predicate and
literal object has `kind` as its first member, because the C# records read the
polymorphic unions only with the discriminator first. Each `all`, comparison, property
and literal holds only its declared members, and each fact is read by some guard.

Where the design allows two readings, the table holds one, and the doc comment of
`DesignUnitLifecycleV1` gives the design sentence for each:

- Prepare sets `approved` when a unit first enters the ledger. A later capsule that holds
  a `settled` or `unresolved` unit again, such as a repair capsule, does not set it back
  to `approved`: "The state says what Remit verified at settle."
- A state that prepare sets has the `workflow.prepared` row of the commit that pins the
  capsule as its trigger, also when that commit holds `capsule.recompiled` (DR-4: "In
  the commit that pins a capsule, prepare writes each unit of the design with its
  intent, its relations and the state `approved`."). The fold reads the other three
  event types, and none of them sets a state.
- A `revised` or `superseded` unit is no longer live, so it has no outgoing transition.
  A `superseded` unit whose text a later design version of its own workflow changes
  stays `superseded`.

The one source of the table is `Design/design-unit-lifecycle.json`. `emit-zod.mjs`
emits it as the `DESIGN_UNIT_LIFECYCLE` constant, a frozen value with a read-only
`DesignUnitLifecycleV1` type, and stops if the file does not satisfy the schema. The
codegen guard keeps the constant equal to the file. The package build copies the file to
`design-units/lifecycle.json`. The schema accepts any predicate as a guard and any scalar
kind for a fact, so `scripts/design-unit-lifecycle.mjs` states the rules above, and
`npm run check:design-units` applies them to the file and to the constant. The predicate
models of the schema are open and the C# records drop a member that they do not know, so
only these rules reject an extra member in a guard, such as an `expression` text.

`DesignUnitLifecycleTests` reads the table with the C# record and checks it: each state
once, one initial state, no transition out of a terminal state, each state example of the
corpus allowed by some transition, and the same values, guards included, on the C# and
Zod arms. It also requires the fact table, the transition table and the initial and
terminal states above to restate the source, each meaning to equal the doc of `facts`,
and each event type that this section says sets no state to trigger no transition.

`DesignUnitLifecycleGuardTests` checks the facts and the guards against the design, and
evaluates the guards: at most one transition holds for each state before, each trigger
and each combination of the facts (each boolean true and false, each integer 0, 1, 2 and
each literal of a guard with its two neighbours, which covers every integer), and each
transition holds for some combination. It reads the raw JSON for extra members in a
guard, and runs `scripts/design-unit-lifecycle.mjs` on a break of each of its rules.

```ts
import { DESIGN_UNIT_LIFECYCLE, DesignUnitLifecycleV1Schema } from "@lvlup-sw/strategos-contracts";
// or: import { DESIGN_UNIT_LIFECYCLE } from "@lvlup-sw/strategos-contracts/DesignUnitLifecycle";
```

### The corpus in the npm package

The npm package ships the corpus at the stable path `design-units/`, resolvable by
package specifier through the `exports` entry `./design-units/*.json`:

| Specifier | Content |
|---|---|
| `@lvlup-sw/strategos-contracts/design-units/index.json` | the index |
| `@lvlup-sw/strategos-contracts/design-units/<root>/<file>.json` | an example, as in `fixtures/design-units/` |
| `@lvlup-sw/strategos-contracts/design-units/lifecycle.json` | the lifecycle table |
| `@lvlup-sw/strategos-contracts/design-units/cases/<name>.json` | a case of `cases.json`, as a whole document |

`index.json` has two lists. Each entry of `examples` has a `path` relative to the index
and a `schema`: the root model name, which is also the JSON Schema file name and the Zod
export name without the `Schema` suffix. Each example satisfies its schema. Each entry
of `cases` has a `name`, a `path`, a `schema`, a `rule` and `valid`, the verdict of JSON
Schema and the emitted Zod for that document. A reject case has `valid: false`, so the
index never lists it as a document that satisfies its schema. The C# verdicts of the
`csharp: "accepts"` cases are not in the index.

```ts
const index = JSON.parse(await readFile(new URL(
  import.meta.resolve("@lvlup-sw/strategos-contracts/design-units/index.json")), "utf8"));
```

The package build (`npm run build:package`, also run by `npm pack`) writes the published
copy and the index from the repository corpus, so neither is written by hand.
`npm run check:design-units:package` installs the packed tarball outside the repository
and reads each listed document by package specifier with the Zod schema it names.
`DesignUnitCorpusTests` runs it. The NuGet package ships the schemas and not the corpus.

## Cross-product round-trip (T31, remit#1247)

`scripts/cross-product-roundtrip.mjs` is the offline equivalence harness
(design §Resilience item 2). It generates Zod from **our own** bundled JSON
Schema (`schemas/workflow-definition-v1.schema.json`) via the proven zod-smoke
pipeline and asserts every exported `#53` workflow-IR fixture parses against it;
the C# side (`CrossProductRoundTripTests`) additionally validates a
representative IR against our NJsonSchema schema.

**The external-coordination seam is closed by #219.** This harness was designed
when Remit owned the Zod derivation, so its production arm was "run our
fixtures against Remit's published, pinned Zod snapshot" — a gate that fires
in a different repository, at a different time, and protects the consumer rather
than the contract. Strategos now emits the Zod itself, so there is one artifact
and nothing to reconcile: `scripts/verify-zod-conformance.mjs` runs the corpus
against `Generated/zod`, the artifact Remit pins. The `--zod-source` flag
remains for pointing the harness at an arbitrary Zod barrel.

```
--zod-source self      # (default) derive Zod from our own JSON Schema — offline
--zod-source <dir>     # any external Zod barrel
```

## Zod / TypeScript projection (#219)

`scripts/emit-zod.mjs` reads the emitted JSON Schema and writes one Zod module
per document into `Generated/zod/`, plus a barrel `index.ts` and the shared
`_references.ts` runtime. It also writes one module per published data document
of `scripts/published-data.mjs`: a constant typed by its root model, emitted from
a JSON file that must satisfy that model's schema (today `DESIGN_UNIT_LIFECYCLE`).
The constant is frozen and its type is read-only. The output is committed and diffed by
the same codegen guard as `Generated/*.g.cs`, so a hand-edit or a stale artifact fails
CI. The modules ship as the npm package `@lvlup-sw/strategos-contracts`, which
`npm run build:package` builds into `dist/`. The `contracts-v*` git tag also carries the
schemas.

**The emitter is total.** Every JSON Schema keyword it meets is either lowered
or an error. This matters more than it looks: every fixture in the conformance
corpus is a VALID document, so a silently dropped constraint produces a Zod
schema that accepts documents the contract rejects and the corpus still passes.
`Emitter_FailsClosed_OnAJsonSchemaKeywordItDoesNotLower` pins the behavior.

Two keywords are read and deliberately NOT lowered, because JSON Schema draft
2020-12 asserts neither by default: `format` (lowering it would make the
TypeScript arm stricter than the contract) and `default` (lowering it would make
the parsed value differ from the input). Descriptions are not emitted either —
the prose lives in the schema and in the TypeSpec, and copying it would triple
the artifact.

**Unions dispatch on their discriminator.** When each arm requires the same
property with a distinct constant value, the emitter uses `z.discriminatedUnion`.
Recursive unions with shared recursive fields require a discriminator. The emitter
rejects a schema that cannot meet this requirement.

Services that validate untrusted documents should cap request size and JSON nesting
depth before validation. The .NET import front end limits JSON nesting to 128.

**Referential rules.** `@references(collection, idField)` on a TypeSpec property
declares that its value must name an entry of a collection on the root document.
The decorator rejects bad authoring at `tsp compile` time — a collection that is
not a root-anchored JSON Pointer, a blank id field, or a target that is not a
string (a reference is a moniker, never a typed handle; INV-8) — and emits
`x-strategos-references-v1`. The emitter resolves the one root document that both
declares the collection and reaches the annotated shape, and lowers every rule
for that root into a single `superRefine`. Three rules ship today:

| Declaration | Rule |
|---|---|
| `GateStep.gateId` | must name a `gates[].id` on the workflow root (DR-3; the AGWF032 rule) |
| `TransitionDefinition.fromStepId` | must name a `steps[].stepId` |
| `TransitionDefinition.toStepId` | must name a `steps[].stepId` |

The check walks the instance structurally rather than following a fixed list of
paths, because the positions a gate step can occupy — a fork path, a loop body, a
low-confidence handler chain — are mutually recursive, so no finite path list
covers them.

**Conformance.** `scripts/verify-zod-conformance.mjs` compiles the emitted
modules with `tsc` and runs them: the whole `#53` builder corpus must parse, and
both reference rules must reject. The `gateId` arm runs the same two
hand-authored wire documents the generator's AGWF032 test runs
(`tests/Strategos.Generators.Tests/Import/ImportFixtures/`), so the declared rule
and the hand-coded check in `Import/WireToModelBridge.cs` are pinned to the same
verdict at the same position. Deriving the C# import front-end from the same
declaration is a follow-up; for now the two are pinned, not unified.

## Breaking-change schema diff (T30)

`scripts/contracts-schema-diff.mjs` + `.github/workflows/contracts-schema-diff.yml`
classify a removed / narrowed / newly-required property, and an added or changed
conditional (`if` / `then` / `else` / `dependentSchemas` / `dependentRequired`),
as **BREAKING**; an added optional property and a removed conditional are
**NON-BREAKING**. A breaking change advances the minor before 1.0 and the major
after 1.0. The classification rules are unit-tested in C# by `SchemaDiffTests` /
`JsonSchemaDiff` — the authoritative spec — and mirrored by the Node CI driver
over the packaged schema file set.

The workflow runs **two arms**, and both must pass:

1. **Published baseline** — the schema tree inside the latest package actually
   published to NuGet.
2. **Merge base** — the schema tree at the pull request's base commit, compared
   using the base and head `ContractsVersion` values. When the two versions are
   equal, any BREAKING change fails: the narrowing needs a version bump.

**The version increment alone does not accept a narrowing.** A pre-1.0 minor bump
permits *every* breaking change, so on its own it makes the gate unfailable. Each
BREAKING change must therefore also be named by an entry in
[`schemas/breaking-changes.allowlist.json`](schemas/breaking-changes.allowlist.json),
passed to the script as `--allowlist`:

```json
{
    "file": "json-schema/CompensationConfiguration.json",
    "path": "$.properties[\"compensationStepType\"]",
    "kind": "'minLength' increased from 0 to 1",
    "version": "0.12.0",
    "reason": "compensationStepType is a CLR simple-name moniker; an empty string names no type."
}
```

`file`, `path`, and `kind` are compared with **exact string equality** against
what the classifier reports, so a near-miss accepts nothing. `version` is the
Contracts version that introduced the narrowing; an entry whose version falls
outside the compared `(previous, candidate]` window is reported as a **stale
allowlist entry** and accepts nothing. An unmatched BREAKING change exits 1 and
prints the entry to add. Every entry also needs a line in
[`CHANGELOG.md`](CHANGELOG.md).

### Conditional keywords and validator support

`CompensationConfiguration` states the typed-inverse rule as a JSON Schema
conditional (`if` / `then`): when `inverseAction` is present, `requiredOnFailure`
must be `true`. **A Draft 2020-12 validator enforces this; NJsonSchema 11.6.1 —
the validator behind the in-repo equivalence gate — does not implement the
conditional applicators and accepts a violating document.** In-repo the rule is
therefore enforced by the analyzer (`AGWF044`); consumers validating against the
published schema with a conforming validator get it for free.
`ImportedWorkflowBindingProofTests.ImportedTypedCompensation_WireConditionalStatesTheAgwf044Rule`
pins that limitation and goes red if NJsonSchema gains the support.

### `WorkflowDefinitionV1.schemaVersion` identity

`schemaVersion` is a pinned literal `1.0`. While the Contracts package is pre-1.0
a minor may narrow this document in place and every narrowing must be listed in
`schemas/breaking-changes.allowlist.json`; after 1.0 a breaking change requires a
V2 root.

## Gate wire slots & the dangling-`gateId` rule (DR-3, #150 → #100)

The workflow wire IR carries gate declarations from birth so the same gate
vocabulary flows through the shared IR to both runtimes:

- `WorkflowDefinitionV1.gates?: GateDeclaration[]` — the workflow's declared
  gates (the DR-2 `GateDeclaration` / `GateClass` / `GateReliability` family).
- `GateStep.gateId?: string` — a gate step's optional back-reference to a
  declaration's `id`.

Both slots are **optional and additive** (a `JsonSchemaDiff` NON-BREAKING
change; a gate-less workflow omits them). Gate declarations are **consumer-plane
data** — the generated saga does not consume them; they exist so cross-product
consumers (Remit Zod, Basileus) and the visualization/diff tooling see the
gate model directly on the wire.

**Dangling `gateId`.** A `GateStep.gateId` that references an `id` **absent from
the workflow's `gates` list** is a *semantic* (referential-integrity) rule that
**JSON Schema cannot express** — JSON Schema validates each object's shape, not
cross-object id references within the document. This contract therefore does
**not** reject a dangling `gateId`; the slots validate structurally in
isolation. Enforcement lives with the *consumers of the schema*, not the schema:

- **Zod consumers** (Remit) refine it themselves — a `.superRefine` (or
  equivalent) that asserts every `gateId` resolves to a declared `gates[].id`.
- **The build-time import front-end** rejects a dangling `gateId` at import
  (forward-reference to DR-13 / task 018 / DR-15) — that is where a gate-bearing
  import is accepted and a dangling reference is turned into a build error. No
  rejection logic lives in this schema package.
- **The `@references` declaration** (#219) states the rule once, in TypeSpec.
  It emits as `x-strategos-references-v1` on the property, and the Zod emitter
  lowers it into a root-level check — so the TypeScript arm rejects the same
  document, at the same position, without a hand-written `superRefine`. The
  key is inert to a generic JSON Schema validator, which still accepts a
  dangling reference; the rule binds where a reader reads it.

## Versioning & publishing (T32)

The current version is pinned in `Strategos.Contracts.csproj`. Per the repo convention, MinVer derives versions from the `v*` release tag; to pin the
contracts version explicitly — independent of the product line — we set
`<MinVerSkip>true</MinVerSkip>` + `<Version>` + `<PackageVersion>` (MinVer
silently overwrites a bare `<Version>` otherwise), driven by the single
`<ContractsVersion>` property and the `contracts-v*` publish tag.

The publish workflow verifies that the tag, NuGet project, and TypeScript
manifest agree on one version. It publishes the public npm package with
provenance before pushing the NuGet package. The `contracts-v0.17.0` transition
tag publishes the same npm tarball to GitHub Packages for existing consumers.
Subsequent tags publish it only to npm.

Before the first public release, an npm organization maintainer must confirm
ownership of `@lvlup-sw`, establish the package listing, and configure a
[GitHub Actions trusted publisher](https://docs.npmjs.com/trusted-publishers/)
for owner `lvlup-sw`, repository `strategos`, workflow
`publish-contracts.yml`, and environment `nuget-publish` with `npm publish`
enabled. npm's [staging API](https://api-docs.npmjs.com/) can create a package
listing with a placeholder and leave the candidate awaiting review. Verify
that the listing supports the trusted publisher and clear any staged
candidate that conflicts with the CI publish before pushing the release tag.

After the release, check the npm version and its provenance against the
tag, verify that NuGet serves the same version, and test a fresh Remit
install after removing the GitHub Packages scope and token configuration.

**Version history:** 0.2.0 debuted events + workflow IR (no 0.1.0); 0.3.0 added
the semantic-merge-queue surface (`MergeGateDecision` / `JourneyResult` /
`WorkflowRef` / `WorkflowCatalog`, the `_meta.degraded` response envelope) and
the AGWF catalog; 0.4.0 added the strategy-compiler contract layer (the
`GateClass` gate taxonomy, the fork/compensation edge, and the licensed-abstention
union); 0.5.0–0.8.0 add workflow diagnostics; 0.9.0 adds contract-authored
ontology action metadata and the generated descriptor adapter; 0.10.0 adds the
versioned `ActionPredicateV1`/`ActionLiteralV1` wire vocabulary and replaces
legacy relation-only action metadata with typed `@requires`/`@ensures`
metadata. Integer and decimal predicate values use canonical strings so every
consumer preserves exact values. Unknown predicate discriminators are invalid,
never an implicit custom predicate. Closed enums accept only their exact
TypeSpec wire tokens, and schema-required fields fail deserialization when
omitted; 0.11.0 adds the optional, occurrence-scoped `ActionReferenceV1` on
workflow steps and `AGWF039`–`AGWF043` to the closed diagnostic vocabulary;
0.12.0 adds an optional `inverseAction: ActionReferenceV1` to compensation and
`AGWF044`–`AGWF045`. A closed authored inverse is required for static rollback
proof because Strategos cannot reconstruct prior authoritative state from a
property frame alone. The legacy compensation shape remains valid for
runtime-only workflows, but it cannot establish rollback safety. Typed inverse
metadata requires `requiredOnFailure` to be true because derived prefix rollback
is mandatory; 0.13.0 freezes the #193 workflow-definition kernel as additive
slots: the structural `contentHash`, the carried-not-proved `WorkflowAuthorityV1`
frame, the `TypedContractRefV1` slot that references a schema by `$id` instead of
inlining a CLR type, per-step `completion` and `authority`, the wire projection of
the authority lattice that was CLR-only, and the `ActionContractV1` /
`ActionCatalogV1` / `ProofCatalogV1` manifest, and adds the emitted Zod/TypeScript
projection (`Generated/zod/`) with the `@references` referential declarations it
lowers. Every 0.13.0 addition is optional,
so a 0.12.0 document parses unchanged and no allowlist entry is needed. Consumers must
upgrade before receiving one of the new diagnostic tokens. The package embeds all schema
families under
`contentFiles/any/any/schemas/` and the builder-fixture corpus under
`contentFiles/any/any/fixtures/` so Remit can extract both. See `CHANGELOG.md`
→ "Cross-product breaking changes".
