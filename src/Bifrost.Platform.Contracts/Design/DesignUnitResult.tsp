import "@typespec/json-schema";
import "./DesignUnit.tsp";

using JsonSchema;

namespace LevelUp.Strategos.Contracts;

// ─── The result of a design unit (DR-5, DR-11) ───────────────────────────────
//
// Settle folds a batch into results. A task result holds what settle holds for
// the claim today; a requirement result is the fold of its tasks; a decision
// result has a level. Each kind, and each level of a decision, is a closed arm
// of one `oneOf`, disjoint on `kind` and `level`.

/** The status of the claim of a task, as settle receives it. */
@jsonSchema
enum DesignTaskClaimStatusV1 {
  /** The task is done and has a result to verify. */
  completed,

  /** The task was attempted and has no result to verify. */
  failed,

  /** The task waits for a change outside the task. */
  blocked,

  /** The task was not attempted in this run. */
  skipped,
}

/** One evidence entry of a claim, as settle receives it: a kind and a reference. */
@extension("additionalProperties", false)
model DesignEvidenceV1 {
  /** The kind of the evidence, for example `test` or `commit`. An open string: settle owns the vocabulary. */
  @minLength(1)
  @pattern("\\S")
  kind: string;

  /** The reference of the evidence, such as a path or a commit. */
  @minLength(1)
  @pattern("\\S")
  ref: string;
}

/** The outcome of the verification of one task, as the settlement trace records it. */
@jsonSchema
enum DesignVerificationOutcomeV1 {
  /** The verification segment of the task passed. */
  verified,

  /** The stream already showed the task complete, so no segment ran. */
  `already-complete`,

  /** The verification segment of the task failed. */
  failed,
}

/**
 * One verification result of a task: the outcome of its settlement trace and,
 * for a failure, the leaf that failed. The smallest shape that names what
 * settle verified.
 */
@extension("additionalProperties", false)
model DesignVerificationV1 {
  /** The outcome of the verification. */
  outcome: DesignVerificationOutcomeV1;

  /** The leaf of the verification segment that failed. Omitted when nothing failed. */
  @minLength(1)
  @pattern("\\S")
  failedLeaf?: string;
}

/** A choice that the agent stated under a decision unit of the plan (DR-5). */
@extension("additionalProperties", false)
model DesignDecisionChoiceV1 {
  /** The reference of the decision unit, `<feature>#<id>@<design version>`. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  decision: string;

  /** What the agent chose, in its words. */
  @minLength(1)
  @pattern("\\S")
  statement: string;
}

/**
 * A choice that the agent stated under a delegated decision of the capsule
 * that is not a unit of the plan.
 */
@extension("additionalProperties", false)
model DesignDelegatedChoiceV1 {
  /**
   * The id of the delegated decision in the capsule of the batch. It names no
   * design unit, and it is unique only inside that capsule.
   */
  @minLength(1)
  @pattern("\\S")
  delegatedDecision: string;

  /** What the agent chose, in its words. */
  @minLength(1)
  @pattern("\\S")
  statement: string;
}

/**
 * One choice that the agent stated in a `rationale` entry of a claim. A choice
 * under a decision of the plan names the decision unit by reference in
 * `decision`. A choice under a delegated decision of the capsule only keeps
 * the capsule's id in `delegatedDecision`. The key tells the two apart.
 */
@jsonSchema
@oneOf
union DesignChoiceV1 {
  decision: DesignDecisionChoiceV1,
  delegated: DesignDelegatedChoiceV1,
}

/** Fields that every result carries. Spread into each arm of `DesignUnitResultV1`. */
alias DesignUnitResultCommon = {
  /** The reference of the unit, `<feature>#<id>@<design version>`. */
  @minLength(1)
  @pattern(designUnitReferencePattern)
  reference: string;

  /** The id of the settle batch that produced the result. */
  @minLength(1)
  @pattern("\\S")
  batchId: string;
};

/** A full git object name: 40 or 64 lowercase hex digits. */
const designCommitPattern = "^[0-9a-f]{40}(?:[0-9a-f]{24})?$";

/** The result of a task: what settle holds for its claim. */
@extension("additionalProperties", false)
model DesignTaskResultV1 {
  /** The result is of a task. */
  kind: "task";
  ...DesignUnitResultCommon;

  /** The status of the claim of the task. */
  status: DesignTaskClaimStatusV1;

  /** The evidence of the claim. Empty when the claim has none. */
  evidence: DesignEvidenceV1[];

  /** The verification results of the task. Empty when no verification ran. */
  verification: DesignVerificationV1[];

  /**
   * The integration tip that the settlement observed. Omitted when the
   * settlement observed none, for example when the compiler or the settlement
   * contract of the capsule has no integration, or when the batch accepted no
   * task.
   */
  @minLength(1)
  @pattern(designCommitPattern)
  integrationTip?: string;

  /** Each choice that the agent stated in the claim. Empty when it stated none. */
  choices: DesignChoiceV1[];
}

/**
 * The result of a requirement: the fold of the results of its tasks. It holds
 * the evidence and, when the settlement observed one, the integration tip of
 * the batch.
 */
@extension("additionalProperties", false)
model DesignRequirementResultV1 {
  /** The result is of a requirement. */
  kind: "requirement";
  ...DesignUnitResultCommon;

  /** The evidence of the tasks of the requirement. */
  evidence: DesignEvidenceV1[];

  /**
   * The integration tip that the settlement observed. Omitted when the
   * settlement observed none, as on a task result.
   */
  @minLength(1)
  @pattern(designCommitPattern)
  integrationTip?: string;
}

/** The result of a delegated decision: what the agent chose. */
@extension("additionalProperties", false)
model DesignChosenDecisionResultV1 {
  /** The result is of a decision. */
  kind: "decision";
  ...DesignUnitResultCommon;

  /** The point was delegated, and the result holds what the agent chose. */
  level: "chosen";

  /** The choices that the agent stated under the decision. */
  choices: DesignChoiceV1[];
}

/** A note on the check of a decision whose result is `settled-under` (DR-11). */
@jsonSchema
enum DesignCheckNoteV1 {
  /** The check passed on the base commit and on the final tree, so it cannot fail. */
  `cannot-fail`,
}

/**
 * The result of a decision whose tasks settled while the decision was bound.
 * A decision with a check is `settled-under` only when the check passed on
 * both trees (DR-11), and then the result carries that note.
 */
@extension("additionalProperties", false)
model DesignSettledUnderDecisionResultV1 {
  /** The result is of a decision. */
  kind: "decision";
  ...DesignUnitResultCommon;

  /** The tasks of the decision settled while the decision was bound. */
  level: "settled-under";

  /**
   * The note on the check of the decision. Omitted when the decision has no
   * check. The result does not hold the decision, so the schema does not
   * check that rule.
   */
  checkNote?: DesignCheckNoteV1;

  /**
   * The choices that the agent stated under a delegated decision. Omitted
   * when the agent stated none or the decision was not delegated.
   */
  choices?: DesignChoiceV1[];
}

/**
 * The result of a decision whose check failed on the base commit and passed on
 * the final tree (DR-11). Both outcomes are pinned, so a result with any other
 * pair of outcomes is not `verified`.
 */
@extension("additionalProperties", false)
model DesignVerifiedDecisionResultV1 {
  /** The result is of a decision. */
  kind: "decision";
  ...DesignUnitResultCommon;

  /** The check of the decision failed on the base commit and passed on the final tree. */
  level: "verified";

  /** The base commit that the capsule pinned. */
  @minLength(1)
  @pattern(designCommitPattern)
  baseCommit: string;

  /** The outcome of the check on the base commit. A test that does not load there counts as failed. */
  baseOutcome: "failed";

  /** The commit of the final tree: the integration tip of the settlement. */
  @minLength(1)
  @pattern(designCommitPattern)
  finalCommit: string;

  /** The outcome of the check on the final tree. */
  finalOutcome: "passed";

  /**
   * The choices that the agent stated under a delegated decision. Omitted
   * when the agent stated none or the decision was not delegated.
   */
  choices?: DesignChoiceV1[];
}

/**
 * The result of one design unit (DR-3, DR-5, DR-11): of a task, of a
 * requirement, or of a decision at one of its three levels.
 *
 * The arms are closed and disjoint on `kind` and, for a decision, `level`. So
 * only a task result has a claim `status`, and a `verified` decision result
 * has both commits and both outcomes.
 */
@jsonSchema
@oneOf
union DesignUnitResultV1 {
  task: DesignTaskResultV1,
  requirement: DesignRequirementResultV1,
  chosenDecision: DesignChosenDecisionResultV1,
  settledUnderDecision: DesignSettledUnderDecisionResultV1,
  verifiedDecision: DesignVerifiedDecisionResultV1,
}
