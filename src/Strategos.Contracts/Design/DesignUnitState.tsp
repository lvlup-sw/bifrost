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
   * The event type of the row, for example `workflow.prepared`,
   * `design.revised` or `execution.settled`. An open string: the ledger owns
   * its event vocabulary.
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
