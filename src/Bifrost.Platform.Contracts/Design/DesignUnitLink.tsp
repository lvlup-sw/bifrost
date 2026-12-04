import "@typespec/json-schema";
import "./DesignUnit.tsp";

using JsonSchema;

namespace LevelUp.Strategos.Contracts;

/**
 * Fields of a link whose target is another unit. Spread into each arm of
 * `DesignUnitLinkV1` except `touches`.
 */
alias DesignUnitToUnitLink = {
  /** The reference of the unit that holds the link. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  from: string;

  /** The reference of the unit that the link points to. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  to: string;
};

/** A task implements a requirement: `from` is the task, `to` is the requirement. */
@extension("additionalProperties", false)
model DesignImplementsLinkV1 {
  /** The name of the link. */
  kind: "implements";
  ...DesignUnitToUnitLink;
}

/** A decision applies to a requirement or a task: `from` is the decision. */
@extension("additionalProperties", false)
model DesignAppliesToLinkV1 {
  /** The name of the link. */
  kind: "appliesTo";
  ...DesignUnitToUnitLink;
}

/** A unit replaces a unit of an earlier workflow: `from` is the newer unit. */
@extension("additionalProperties", false)
model DesignSupersedesLinkV1 {
  /** The name of the link. */
  kind: "supersedes";
  ...DesignUnitToUnitLink;
}

/** A task touches a file: `from` is the task, `to` is a repository path. */
@extension("additionalProperties", false)
model DesignTouchesLinkV1 {
  /** The name of the link. */
  kind: "touches";

  /** The reference of the task that touches the file. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  from: string;

  /** The repository path, relative to the repository root. */
  @minLength(1)
  @pattern("\\S")
  to: string;
}

/**
 * One link between design units (DR-3), the relation of the design. Its `kind`
 * is the name of the link, as in an ontology link descriptor.
 *
 * `to` is a unit reference for `implements`, `appliesTo` and `supersedes`, and
 * a repository path for `touches`. Each kind is a closed arm, so the reference
 * grammar binds `to` only on the three unit-to-unit kinds.
 */
@jsonSchema
@oneOf
union DesignUnitLinkV1 {
  implements: DesignImplementsLinkV1,
  appliesTo: DesignAppliesToLinkV1,
  supersedes: DesignSupersedesLinkV1,
  touches: DesignTouchesLinkV1,
}
