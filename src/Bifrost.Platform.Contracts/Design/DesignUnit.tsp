import "@typespec/json-schema";

using JsonSchema;

namespace LevelUp.Strategos.Contracts;

// ─── Design units (DR-3 of "Design units in Remit") ─────────────────────────
//
// A design unit is one requirement, task, decision or section of an approved
// design. Remit writes units at prepare and folds their state and result at
// settle. The field names follow the ontology descriptors: a unit has a
// `kind`, its scalar fields are properties, its references to other units are
// links named like the link kinds of `DesignUnitLinkV1`, and its state is a
// lifecycle state (`DesignUnitStateV1`).
//
// Each kind of unit, and each status of a decision, is a separate closed arm of
// one `oneOf`. The arms are disjoint by their `kind` and `status` constants, so
// JSON Schema, the C# structural converter and the emitted Zod all reject a
// field on a kind that does not own it, and an `answered` decision with no
// `answer`.

/** The grammar of a unit reference: `<feature>#<id>@<design version>`. */
const designUnitReferencePattern = "^[^\\s#@]+#[^\\s#@]+@[1-9][0-9]*$";

/**
 * A unit reference, `<feature>#<id>@<design version>`, as a list item. A single
 * reference field states the same constraints inline, so that the C# record
 * also rejects an empty value.
 */
@minLength(1)
@pattern(designUnitReferencePattern)
@jsonSchema
scalar DesignUnitReferenceV1 extends string;

/** A repository path relative to the repository root, as a list item. */
@minLength(1)
@pattern("\\S")
@jsonSchema
scalar DesignRepositoryPathV1 extends string;

/**
 * Fields that every kind of unit carries. Spread into each arm of
 * `DesignUnitV1`, so the shared shape has one source.
 */
alias DesignUnitCommon = {
  /**
   * The identity of the unit: `<feature>#<id>@<design version>`, for example
   * `ask-step#DR-3@2`. Always carries the version. A reference with no version
   * ("the newest one") is a query form of Remit and never a stored value.
   *
   * It must agree with `feature`, `id` and `designVersion`. The schema does
   * not check that agreement.
   */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  reference: string;

  /** The feature (workflow) the design belongs to, for example `ask-step`. */
  @minLength(1)
  @pattern("\\S")
  feature: string;

  /** The id of the unit inside its design, for example `DR-3` or `T-04`. */
  @minLength(1)
  @pattern("\\S")
  id: string;

  /** The design version that holds this text: the revision counter of the feature, from 1. */
  @minValue(1)
  designVersion: int32;

  /**
   * The heading of a requirement or a section, the title of a task, the
   * question of a decision. Nobody writes a summary.
   */
  @minLength(1)
  @pattern("\\S")
  title: string;

  /** The text of the unit that the person approved. Can be empty, for a section with only a heading. */
  text: string;

  /** Digest of the unit as Remit stores it: `sha256:` and 64 lowercase hex digits. */
  @minLength(1)
  @pattern("^sha256:[0-9a-f]{64}$")
  digest: string;
};

/**
 * The `supersedes` link that DR-2 gives a requirement, a task and a decision.
 * Spread into each of those arms, so the field has one shape on every kind
 * that has it. A section has no `supersedes`.
 */
alias DesignUnitSupersedes = {
  /**
   * The units of an earlier workflow that this unit replaces, as unit
   * references. Omitted when it replaces none. The same links are also
   * `supersedes` links in `DesignUnitLinkV1`.
   */
  supersedes?: DesignUnitReferenceV1[];
};

/**
 * Fields that every decision carries, whatever its status (DR-2). Spread into
 * the three decision arms of `DesignUnitV1`.
 */
alias DesignDecisionCommon = {
  /** The question of the decision. The `title` of a decision holds the same text. */
  @minLength(1)
  @pattern("\\S")
  question: string;

  /** The option that applies when the person gives no other answer. */
  @minLength(1)
  @pattern("\\S")
  `default`: string;

  /**
   * The requirements or tasks that the decision applies to, as unit
   * references. The same links are also `appliesTo` links in
   * `DesignUnitLinkV1`.
   */
  appliesTo: DesignUnitReferenceV1[];

  /** 1 when the person decided before the build, 2 for a correction after it (DR-9). */
  @minValue(1)
  @maxValue(2)
  round: int32;

  ...DesignUnitSupersedes;

  /** The check that can make the decision `verified` (DR-10). Omitted when the decision has none. */
  check?: DesignDecisionCheckV1;
};

/** A requirement of the design. */
@extension("additionalProperties", false)
model DesignRequirementUnitV1 {
  /** The unit is a requirement. */
  kind: "requirement";
  ...DesignUnitCommon;
  ...DesignUnitSupersedes;
}

/** A task of the design. Only a task touches files. */
@extension("additionalProperties", false)
model DesignTaskUnitV1 {
  /** The unit is a task. */
  kind: "task";
  ...DesignUnitCommon;
  ...DesignUnitSupersedes;

  /**
   * The repository paths that the task touches, relative to the repository
   * root. The same paths are also `touches` links in `DesignUnitLinkV1`.
   */
  touches: DesignRepositoryPathV1[];
}

/** A section of the design, such as the problem statement. */
@extension("additionalProperties", false)
model DesignSectionUnitV1 {
  /** The unit is a section. */
  kind: "section";
  ...DesignUnitCommon;
}

/** A decision that takes its default: the person approved it with no other answer. */
@extension("additionalProperties", false)
model DesignApprovedDecisionUnitV1 {
  /** The unit is a decision. */
  kind: "decision";
  ...DesignUnitCommon;

  /** The decision takes its default. */
  status: "approved";

  ...DesignDecisionCommon;
}

/** A decision that the person answered with a value other than the default. */
@extension("additionalProperties", false)
model DesignAnsweredDecisionUnitV1 {
  /** The unit is a decision. */
  kind: "decision";
  ...DesignUnitCommon;

  /** The person gave an answer. */
  status: "answered";

  ...DesignDecisionCommon;

  /** The answer of the person. Only an `answered` decision has one. */
  @minLength(1)
  @pattern("\\S")
  answer: string;
}

/** A decision that the person left to the agent. Its result records what the agent chose. */
@extension("additionalProperties", false)
model DesignDelegatedDecisionUnitV1 {
  /** The unit is a decision. */
  kind: "decision";
  ...DesignUnitCommon;

  /** The agent chooses. */
  status: "delegated";

  ...DesignDecisionCommon;
}

/**
 * One design unit (DR-3): a requirement, a task, a section, or a decision in
 * one of its three statuses.
 *
 * The arms are closed and disjoint on `kind` and, for a decision, `status`.
 * So only a task has `touches`, only a decision has the decision fields, and
 * only an `answered` decision has `answer`, which it must have.
 */
@jsonSchema
@oneOf
union DesignUnitV1 {
  requirement: DesignRequirementUnitV1,
  task: DesignTaskUnitV1,
  section: DesignSectionUnitV1,
  approvedDecision: DesignApprovedDecisionUnitV1,
  answeredDecision: DesignAnsweredDecisionUnitV1,
  delegatedDecision: DesignDelegatedDecisionUnitV1,
}

/** One approved case of a `testgen` check: an input and its expected value. */
@extension("additionalProperties", false)
model DesignTestgenCaseV1 {
  /** The input, as a JSON value of the domain. */
  input: unknown;

  /** The value that the person approved for the input, as a JSON value. */
  expected: unknown;
}

/**
 * A check that Remit's testgen emits from a typed domain and a table of
 * approved cases. The `propertyRef` of the testgen request is the reference of
 * the decision.
 */
@extension("additionalProperties", false)
model DesignTestgenCheckV1 {
  /** The check is a testgen table. */
  kind: "testgen";

  /**
   * The typed domain of the inputs, as an open JSON object. Remit's testgen
   * owns the schema of a domain, so this contract does not restate it.
   */
  domain: Record<unknown>;

  /** The approved table of cases. The digest of the design covers it. */
  cases: DesignTestgenCaseV1[];
}

/** A check that is a test file of the repository. */
@extension("additionalProperties", false)
model DesignTestCheckV1 {
  /** The check is a test file. */
  kind: "test";

  /** The repository path of the test file, relative to the repository root. */
  @minLength(1)
  @pattern("\\S")
  path: string;
}

/** The check of a decision (DR-10): a `testgen` table or a `test` file. */
@jsonSchema
@oneOf
union DesignDecisionCheckV1 {
  testgen: DesignTestgenCheckV1,
  test: DesignTestCheckV1,
}
