import "@typespec/json-schema";
import "./DesignUnit.tsp";
import "../Ontology/ActionPredicates.tsp";

using JsonSchema;

namespace LevelUp.Strategos.Contracts;

/**
 * The lifecycle states of a design unit. A live unit is `approved`, `settled`
 * or `unresolved`.
 */
@jsonSchema
enum DesignUnitLifecycleStateV1 {
  /** A pinned capsule holds the unit. Set by prepare. */
  approved,

  /** Settle accepted each task of the unit. Set by settle. */
  settled,

  /** Settle ended with a finding on a task of the unit. Set by settle. */
  unresolved,

  /** A later design version of the same workflow changed the text of the unit. Set by prepare. */
  revised,

  /** A unit of a later workflow names this unit in `supersedes`. Set by prepare. */
  superseded,
}

/**
 * One state of the design unit lifecycle table, as in an ontology lifecycle
 * state descriptor.
 */
@extension("additionalProperties", false)
model DesignUnitLifecycleStateEntryV1 {
  /** The name of the state. */
  state: DesignUnitLifecycleStateV1;

  /** True for the state that a unit has first. The table has one initial state. */
  initial: boolean;

  /** True for a state that a unit never leaves. A terminal state has no outgoing transition. */
  terminal: boolean;
}

/** The ledger row type that triggers a transition of the lifecycle table. */
@extension("additionalProperties", false)
model DesignUnitLifecycleTriggerV1 {
  /**
   * The event type of the row, the value that `trigger.eventType` of a
   * `DesignUnitStateV1` holds when this transition sets the state. An open
   * string: the ledger owns its event vocabulary.
   */
  @minLength(1)
  @pattern("\\S")
  eventType: string;
}

/**
 * One fact of a design unit at one ledger row, as a guard of the lifecycle
 * table reads it. The guards compare facts by `name`, and `scalarKind` is the
 * kind that each comparison of the fact declares.
 */
@extension("additionalProperties", false)
model DesignUnitLifecycleFactV1 {
  /** The name of the fact, for example `unit.pinned` or `tasks.count`. */
  @minLength(1)
  @pattern("\\S")
  name: string;

  /**
   * The scalar kind of the fact. The table uses only `boolean` and `integer`:
   * a guard compares a fact with a boolean or an integer literal.
   */
  scalarKind: ActionPredicateScalarKindV1;
}

/**
 * One transition of the design unit lifecycle table, as in an ontology
 * lifecycle transition descriptor. Each transition names one trigger event
 * type, so two event types that cause the same change are two transitions
 * with the same `from` and `to`.
 */
@extension("additionalProperties", false)
model DesignUnitLifecycleTransitionV1 {
  /** The state before the transition. Absent for the transition into the initial state. */
  from?: DesignUnitLifecycleStateV1;

  /** The state after the transition. */
  to: DesignUnitLifecycleStateV1;

  /** The type of the ledger row that triggers the transition. */
  trigger: DesignUnitLifecycleTriggerV1;

  /**
   * The condition over the facts of the unit at the trigger row that the
   * transition needs, in the closed action-predicate language. The bare
   * predicate, with no `expression` text. A guard uses only `all` and
   * `property-comparison`. Each comparison compares one fact of `facts` with
   * a boolean or an integer literal, and its `property` names the fact with
   * the declared `scalarKind`, `isNullable` false and no `enumTypeName`. A
   * guard with one comparison is that `property-comparison` itself, not an
   * `all` of one, as the runtime model normalizes a conjunction of one
   * operand. A guard with more comparisons is one `all` of them.
   */
  guard: ActionPredicateV1;
}

/**
 * The lifecycle of a design unit as a table: each state, the facts of a unit
 * that the guards read, and each transition with the state before, the state
 * after, the event type of the ledger row that triggers it and its guard. The
 * names follow the ontology lifecycle descriptors. The package publishes the
 * table itself as the `DESIGN_UNIT_LIFECYCLE` constant and as
 * `design-units/lifecycle.json`.
 *
 * The table picks each state. A transition occurs when the unit is in `from`
 * (has no state, for a transition with no `from`), a ledger row of the trigger
 * event type commits, and the guard holds over the facts of the unit at that
 * row. `facts` defines each fact. A fact that is absent admits no transition:
 * a comparison of an absent fact does not hold, and so neither does a guard
 * that reads it. For one state, one trigger and one set of facts, at most one
 * guard holds. When no transition occurs, the state of the unit does not
 * change. A transition that the table does not hold does not occur. When one
 * prepared row changes the text of a unit and also names it in `supersedes`,
 * the unit is `superseded`, because the author named it: the guard of
 * `revised` requires `unit.namedInSupersedes` to be false.
 *
 * Where the design ("Design units in Remit") allows two readings, the table
 * holds one:
 *
 * - Prepare sets `approved` when a unit first enters the ledger. A later
 *   capsule that holds a `settled` or `unresolved` unit again, such as a repair
 *   capsule, does not set it back to `approved`, because "The state says what
 *   Remit verified at settle."
 * - A state that prepare sets has the `workflow.prepared` row of the commit
 *   that pins the capsule as its trigger, also when that commit holds
 *   `capsule.recompiled`: "In the commit that pins a capsule, prepare writes
 *   each unit of the design with its intent, its relations and the state
 *   `approved`." (DR-4), and the state table names prepare, not a recompile, as
 *   the step that sets `approved`, `revised` and `superseded`. The fold also
 *   reads `capsule.recompiled`, `design.revised` and `deviation.decided`, and
 *   none of them sets a state.
 * - `revised` and `superseded` have no outgoing transition, because "A live
 *   unit is `approved`, `settled` or `unresolved`." A `superseded` unit whose
 *   text a later design version of its own workflow changes stays `superseded`.
 */
@jsonSchema
@extension("additionalProperties", false)
model DesignUnitLifecycleV1 {
  /** Each state of the lifecycle, one entry per state. */
  @minItems(1)
  states: DesignUnitLifecycleStateEntryV1[];

  /**
   * Each fact of a unit at one ledger row that a guard reads, one entry per
   * fact. The consumer derives the facts from the ledger and the units:
   *
   * - `unit.pinned`: The prepared row is the first row that pins this unit.
   * - `unit.textChanged`: The prepared row pins a later design version of the same workflow with other text for this unit.
   * - `unit.namedInSupersedes`: A unit of the prepared row names this unit in `supersedes`.
   * - `batch.reachedTasks`: The tasks of the unit that the batch accepts or leaves unresolved. For a decision, an accepted task that states a choice for it also counts.
   * - `tasks.count`: The tasks of the unit.
   * - `tasks.unresolved`: The tasks of the unit that are unresolved after the row.
   * - `tasks.notSettled`: The tasks of the unit that are not settled after the row.
   *
   * The tasks of a task are the task itself. The tasks of a requirement are
   * the tasks that implement it. The tasks of a decision are the tasks that it
   * applies to, directly or through a requirement.
   */
  @minItems(1)
  facts: DesignUnitLifecycleFactV1[];

  /** Each transition of the lifecycle, one entry per trigger event type. */
  @minItems(1)
  transitions: DesignUnitLifecycleTransitionV1[];
}

/**
 * The ledger row that triggered a lifecycle transition, as in the trigger
 * event of an ontology lifecycle transition. The ledger numbers rows per
 * stream, so `streamId` and `sequence` together identify the row.
 */
@extension("additionalProperties", false)
model DesignUnitTriggerV1 {
  /**
   * The ledger stream that holds the row. For most states it is the stream of
   * the unit's feature. The row that sets `superseded` is in the stream of the
   * later workflow that names the unit.
   */
  @minLength(1)
  @pattern("\\S")
  streamId: string;

  /** The position of the row in its stream. */
  @minValue(0)
  sequence: int32;

  /**
   * The event type of the row, for example `workflow.prepared` or
   * `execution.settled`. `DesignUnitLifecycleV1` lists the event type of each
   * transition. An open string: the ledger owns its event vocabulary.
   */
  @minLength(1)
  @pattern("\\S")
  eventType: string;
}

/**
 * The lifecycle state of one design unit (DR-3), and the ledger row that set
 * it. Only a ledger row changes the state. The state says what Remit verified
 * at settle and makes no claim about later commits.
 */
@jsonSchema
@extension("additionalProperties", false)
model DesignUnitStateV1 {
  /** The reference of the unit, `<feature>#<id>@<design version>`. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  reference: string;

  /** The lifecycle state. */
  state: DesignUnitLifecycleStateV1;

  /** The ledger row that set the state. */
  trigger: DesignUnitTriggerV1;

  /** When the ledger row was written (UTC). */
  timestamp: utcDateTime;
}
