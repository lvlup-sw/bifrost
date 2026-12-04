import "@typespec/json-schema";
import "./DesignUnit.tsp";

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
}

/**
 * The lifecycle of a design unit as a table: each state, and each transition
 * with the state before, the state after and the event type of the ledger row
 * that triggers it. The names follow the ontology lifecycle descriptors. The
 * package publishes the table itself as the `DESIGN_UNIT_LIFECYCLE` constant
 * and as `design-units/lifecycle.json`. A transition that the table does not
 * hold does not occur.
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
