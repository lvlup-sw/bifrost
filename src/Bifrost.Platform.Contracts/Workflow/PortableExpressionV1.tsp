import "@typespec/json-schema";
import "../family.tsp";

using JsonSchema;

namespace LevelUp.Bifrost.Contracts;

/**
 * Version 1 of the portable expression language (DR-3).
 *
 * A format 4 service puts an expression in each function position. The host
 * evaluates it without the author's process. The type checker knows the named
 * inputs and the result type of each position, so a document does not repeat
 * them.
 *
 * The `kind` of an expression and the `op` of an operator arm are closed sets.
 * The language has no multiplication, division, aggregate or iteration. The
 * build reports each of them with its own diagnostic.
 */
@family("PortableExpressionV1")
namespace PortableExpressions {
  /**
   * A duration with millisecond precision, in its one string form: `PT`, the
   * whole number of seconds, an optional fraction of one to three digits
   * without a trailing zero, and `S`. Zero is `PT0S`, one day is `PT86400S`,
   * and 1.5 seconds is `PT1.5S`. A finer value is refused, not rounded.
   *
   * The whole number of seconds has at most 11 digits, so the largest
   * duration is `PT99999999999.999S`, about 3,170 years. Every runtime holds
   * that value exactly: .NET `TimeSpan` holds about 9.2e11 seconds, and a
   * JavaScript number holds it in milliseconds without rounding. A longer
   * form is refused.
   */
  @pattern("^PT(0|[1-9][0-9]{0,10})(\\.[0-9]{0,2}[1-9])?S$")
  scalar PortableDurationV1 extends string;

  /**
   * A UTC instant in its one string form: an RFC 3339 date and time with
   * exactly three fraction digits and `Z`. This is the form of
   * `Date.prototype.toISOString`. A finer value is refused, not rounded.
   *
   * The date is a real date of the proleptic Gregorian calendar in the years
   * 0001 to 9999, the range of .NET `DateTimeOffset`. The pattern checks the
   * days of each month and the leap years, so `2026-02-31` and `2100-02-29`
   * are refused, and `2028-02-29` and `2000-02-29` are accepted. The time has
   * no leap second. Each runtime therefore reads one value, and no runtime
   * moves a date that does not exist to another day.
   */
  @pattern("^(([0-9]{3}[1-9]|[0-9]{2}[1-9]0|[0-9][1-9]00|[1-9]000)-((0[13578]|1[02])-(0[1-9]|[12][0-9]|3[01])|(0[469]|11)-(0[1-9]|[12][0-9]|30)|02-(0[1-9]|1[0-9]|2[0-8]))|([0-9]{2}(0[48]|[2468][048]|[13579][26])|(0[48]|[2468][048]|[13579][26])00)-02-29)T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\\.[0-9]{3}Z$")
  scalar PortableInstantV1 extends string;

  /**
   * An integer in its canonical base-10 string form. It is the form of
   * `ActionIntegerLiteralV1`. A program uses it for an integer outside
   * plus or minus 2^53 - 1, and for a field that the pinned schema stores as
   * an integer string.
   */
  @pattern("^(0|-?[1-9][0-9]*)$")
  scalar PortableIntegerStringV1 extends string;

  /**
   * An exact decimal in its canonical base-10 string form, without exponent
   * and without trailing fraction zeros. It is the form of
   * `ActionDecimalLiteralV1`. Scale has no meaning, so `1.50` is invalid.
   *
   * The integer part has at most 18 digits and the fraction has at most 10
   * digits, so a value has at most 28 significant digits. .NET `decimal`
   * holds each such value exactly, and so does the base-10 arithmetic of the
   * TypeScript SDK. A sum or a difference whose integer part needs more than
   * 18 digits is an overflow, which is a decision failure (DR-5). The scale
   * of a sum is the larger scale of its operands, so it never passes 10.
   */
  @pattern("^(0|-?[1-9][0-9]{0,17}|-?(0|[1-9][0-9]{0,17})\\.[0-9]{0,9}[1-9])$")
  scalar PortableDecimalV1 extends string;

  /** One member name in a `field` or `member` path. An array element is read with the `index` operator. */
  @minLength(1)
  scalar PortablePathSegmentV1 extends string;

  /**
   * The named inputs of the function positions. Each position allows only its
   * own inputs (DR-3). The type checker refuses any other input.
   *
   * Each input has one wire shape, which `PortableInputShapesV1` declares
   * member by member. An input that carries application data (`state`,
   * `result`, `payload` and `input`) has the pinned schema that its slot
   * names. Every other input is a closed model of this family.
   */
  enum PortableInputV1 {
    /** The workflow state, in the `stateSchema` of the workflow. */
    State: "state",

    /** The result of a successful job, in the `resultSchema` of the job. */
    Result: "result",

    /** The details of a failed job: `PortableFailureV1`. */
    Failure: "failure",

    /** The details of a cancelled job: `PortableCancellationV1`. */
    Cancellation: "cancellation",

    /** The details of a superseded job: `PortableSupersessionV1`. */
    Supersession: "supersession",

    /** The details of a job that needs review: `PortableReviewV1`. */
    Review: "review",

    /**
     * The payload of a signal, in the `payloadSchema` of the signal, or the
     * payload that a schema adapter reads, in its `source` schema.
     */
    Payload: "payload",

    /** The committed outcome of a child workflow: `PortableChildCompletionV1`. */
    Child: "child",

    /** The ordered terminal arms at an all-terminal join: an array of `PortableJoinedArmV1`. */
    Arms: "arms",

    /** The details of one compensation: `PortableCompensationV1`. */
    Compensation: "compensation",

    /** The receipt of a terminal emission: `PortableReceiptV1`. */
    Receipt: "receipt",

    /** The input of a pool tenant or fairness selector, in the `inputSchema` of the pool routing. */
    Input: "input",

    /** The context of one schedule occurrence: `PortableOccurrenceV1`. */
    Occurrence: "occurrence",

    /** The recorded database clock instant (`DatabaseNow`) for deterministic deadline evaluation (U-16): `PortableInstantV1`. */
    Now: "now",
  }

  /** The `failure` input of a `Failure` reducer. It is the wire form of the C# `DispatchFailure`. */
  @extension("additionalProperties", false)
  model PortableFailureV1 {
    /** The stable failure code that the job reported. */
    @minLength(1)
    code: string;

    detail?: string;
  }

  /** The `cancellation` input of a `Cancelled` reducer. It is the wire form of the C# `DispatchCancellation`. */
  @extension("additionalProperties", false)
  model PortableCancellationV1 {
    reason?: string;
  }

  /** The `supersession` input of a `Superseded` reducer. It is the wire form of the C# `DispatchSupersession`. */
  @extension("additionalProperties", false)
  model PortableSupersessionV1 {
    /** The generation that replaced the job. */
    @minValue(0)
    @maxValue(9007199254740991)
    generation: safeint;
  }

  /** The `review` input of a `ReviewRequired` reducer. It is the wire form of the C# `DispatchReviewRequired`. */
  @extension("additionalProperties", false)
  model PortableReviewV1 {
    /** The stable code of the reason for review. */
    @minLength(1)
    code: string;

    detail?: string;
  }

  /**
   * One element of the `arms` input of a join merge. It is the wire form of
   * the C# `JoinedWorkflowArm`. The arms are in the order of the
   * `joinSources` of the join.
   */
  @extension("additionalProperties", false)
  model PortableJoinedArmV1 {
    /** The step key of the arm. */
    @minLength(1)
    arm: string;

    /** The name of the route kind that ended the arm, for example `Success`. */
    @minLength(1)
    outcome: string;

    /** The independent state of the arm, in the `stateSchema` of the workflow. */
    state: unknown;
  }

  /** The `compensation` input of a compensation position. It is the wire form of the C# `CompensationContext`. */
  @extension("additionalProperties", false)
  model PortableCompensationV1 {
    /** The invocation of the original visit. */
    @minLength(1)
    invocationId: string;

    /** The effect identity of the original visit. */
    @minLength(1)
    effectId: string;

    /** The rollback that runs this compensation. */
    @format("uuid")
    rollbackId: string;

    /** The position of this compensation in its rollback, from zero. */
    @minValue(0)
    @maxValue(9007199254740991)
    sequence: safeint;

    /** The step key of the original visit. */
    node?: string;
  }

  /** A workflow name and its explicit version. */
  @extension("additionalProperties", false)
  model PortableWorkflowKeyV1 {
    @minLength(1)
    name: string;

    @minValue(1)
    version: int32;
  }

  /** The approval or approval timeout that a terminal receipt records. It is the wire form of the C# `TerminalApproval`. */
  @extension("additionalProperties", false)
  model PortableReceiptApprovalV1 {
    @format("uuid")
    cursorId: string;

    /** The step key of the approval. */
    @minLength(1)
    node: string;

    /** The grant of the approval. */
    @minLength(1)
    grant: string;

    @format("uuid")
    decisionId: string;

    /** `Approved` or `Rejected`. */
    @minLength(1)
    outcome: string;

    actor?: string;
    decidedAt: PortableInstantV1;
  }

  /** The `receipt` input of a terminal emission. It is the wire form of the C# `CompletionReceipt`. */
  @extension("additionalProperties", false)
  model PortableReceiptV1 {
    @format("uuid")
    emissionId: string;

    @format("uuid")
    runId: string;

    @minLength(1)
    tenant: string;

    @minLength(1)
    scope: string;

    @minValue(0)
    @maxValue(9007199254740991)
    generation: safeint;

    workflow: PortableWorkflowKeyV1;

    /** The digest of the program. */
    @minLength(1)
    graphDigest: string;

    @minLength(1)
    activationId: string;

    /** The key of the `End` step. */
    @minLength(1)
    end: string;

    @minValue(0)
    @maxValue(9007199254740991)
    revision: safeint;

    approval?: PortableReceiptApprovalV1;

    @format("uuid")
    invocationId?: string;

    @format("uuid")
    workId?: string;

    @minValue(0)
    @maxValue(9007199254740991)
    outcomeRevision?: safeint;

    @format("uuid")
    childCallId?: string;
  }

  /** The `occurrence` input of a schedule input. It is the wire form of the C# `ScheduleOccurrence`. */
  @extension("additionalProperties", false)
  model PortableOccurrenceV1 {
    /** The key of the schedule. */
    @minLength(1)
    schedule: string;

    @minValue(0)
    @maxValue(9007199254740991)
    generation: safeint;

    /** The due instant of the occurrence. */
    occursAt: PortableInstantV1;
  }

  /**
   * The `child` input of a subworkflow completion: the committed outcome of
   * one child. It is the wire form of the C# `ChildCompletion`.
   */
  @extension("additionalProperties", false)
  model PortableChildCompletionV1 {
    /** The logical key of the child. It is present only for a first-child call, and absent for a single call. */
    key?: string;

    @format("uuid")
    callId: string;

    /** The name of the route kind of the child outcome, for example `Success`. */
    @minLength(1)
    outcome: string;

    /** The final state of the child, in the `stateSchema` of the child workflow. */
    state: unknown;
  }

  /** One new child of a first-child selection. It is the wire form of the C# `ChildStart`. */
  @extension("additionalProperties", false)
  model PortableChildStartV1 {
    /** The logical key of the child. It is unique in the call. */
    @minLength(1)
    key: string;

    /** The initial state of the child, in the `stateSchema` of the child workflow. */
    input: unknown;
  }

  /**
   * The result of a first-child selection. It is the wire form of the C#
   * `ChildSelection`: the new starts, the outstanding keys that are eligible
   * for this wait, and an explicit completion flag for a parent that has no
   * child left to wait for.
   */
  @extension("additionalProperties", false)
  model PortableChildSelectionV1 {
    starts: PortableChildStartV1[];
    eligible: string[];
    complete: boolean;
  }

  /** The `now` input of a sleep target-instant expression: the authoritative recorded database clock (U-16). */
  @extension("additionalProperties", false)
  model PortableDatabaseClockV1 {
    /** The authoritative PostgreSQL timestamp captured at transition planning. */
    now: PortableInstantV1;
  }

  /**
   * The wire shape of each named input, by input name. It has exactly one
   * member for each value of `PortableInputV1`. A member of type `unknown`
   * has the pinned schema that the slot of its position names:
   *
   * - `state`: the `stateSchema` of the workflow. A run migration reads the
   *   state schema of its source workflow.
   * - `result`: the `resultSchema` of the dispatched job.
   * - `payload`: the `payloadSchema` of the signal, or the `source` schema of
   *   a schema adapter.
   * - `input`: the `inputSchema` of the pool routing.
   */
  @extension("additionalProperties", false)
  model PortableInputShapesV1 {
    state: unknown;
    result: unknown;
    failure: PortableFailureV1;
    cancellation: PortableCancellationV1;
    supersession: PortableSupersessionV1;
    review: PortableReviewV1;
    payload: unknown;
    child: PortableChildCompletionV1;
    arms: PortableJoinedArmV1[];
    compensation: PortableCompensationV1;
    receipt: PortableReceiptV1;
    input: unknown;
    occurrence: PortableOccurrenceV1;
    now?: PortableDatabaseClockV1;
  }

  /** The operators of a `unary` expression. */
  enum PortableUnaryOperatorV1 {
    /** Boolean negation. */
    Not: "not",

    /** The number of elements of an array. */
    Length: "length",

    /** The canonical base-10 string of an integer. */
    IntegerToString: "integer-to-string",
  }

  /**
   * The operators of a `binary` expression. Strings support only equality.
   * Addition and subtraction work on integers, decimals, durations and
   * instants. Decimal addition aligns scale and fails only on overflow.
   */
  enum PortableBinaryOperatorV1 {
    Equal: "equal",
    NotEqual: "not-equal",
    LessThan: "less-than",
    LessThanOrEqual: "less-than-or-equal",
    GreaterThan: "greater-than",
    GreaterThanOrEqual: "greater-than-or-equal",
    Add: "add",
    Subtract: "subtract",

    /** The element of the left array at the right integer position, from zero. */
    Index: "index",
  }

  /** The literal null. */
  @extension("additionalProperties", false)
  model PortableNullValueV1 {
    type: "null";
  }

  /** A Boolean literal. */
  @extension("additionalProperties", false)
  model PortableBooleanValueV1 {
    type: "boolean";
    value: boolean;
  }

  /** An integer literal that is a JSON number, within plus or minus 2^53 - 1. */
  @extension("additionalProperties", false)
  model PortableIntegerValueV1 {
    type: "integer";

    @minValue(-9007199254740991)
    @maxValue(9007199254740991)
    value: safeint;
  }

  /** An integer literal in its string form. */
  @extension("additionalProperties", false)
  model PortableIntegerStringValueV1 {
    type: "integer-string";
    value: PortableIntegerStringV1;
  }

  /** An exact decimal literal in its string form. */
  @extension("additionalProperties", false)
  model PortableDecimalValueV1 {
    type: "decimal";
    value: PortableDecimalV1;
  }

  /** A string literal. */
  @extension("additionalProperties", false)
  model PortableStringValueV1 {
    type: "string";
    value: string;
  }

  /** A duration literal. */
  @extension("additionalProperties", false)
  model PortableDurationValueV1 {
    type: "duration";
    value: PortableDurationV1;
  }

  /** An instant literal. */
  @extension("additionalProperties", false)
  model PortableInstantValueV1 {
    type: "instant";
    value: PortableInstantV1;
  }

  /**
   * The closed set of literal values. Each value has one form, so equal
   * values give equal canonical bytes. Floating-point values are not part of
   * this set.
   */
  union PortableValueV1 {
    null: PortableNullValueV1,
    boolean: PortableBooleanValueV1,
    integer: PortableIntegerValueV1,
    integerString: PortableIntegerStringValueV1,
    decimal: PortableDecimalValueV1,
    string: PortableStringValueV1,
    duration: PortableDurationValueV1,
    instant: PortableInstantValueV1,
  }

  /** A constant value. */
  @extension("additionalProperties", false)
  model PortableLiteralV1 {
    kind: "literal";
    value: PortableValueV1;
  }

  /**
   * Reads a value from a named input. An empty path reads the whole input. A
   * nullable member that is absent reads as null. A required member that is
   * absent is a decision failure (DR-5). A `member` expression reads a member
   * of a value that another expression gives.
   */
  @extension("additionalProperties", false)
  model PortableFieldV1 {
    kind: "field";
    input: PortableInputV1;
    path: PortablePathSegmentV1[];
  }

  /**
   * Reads a value from the value that the operand gives: a member path of
   * an object, for example the `state` of an element of the `arms` input,
   * or a member of a constructed object. The path is not empty.
   *
   * The operand is an object, or a nullable object, whose schema declares
   * each member of the path. The read follows the rules of `field`: an
   * optional member that is absent, and any read through a null object,
   * give null, so the result is nullable. A required member that is absent
   * is a decision failure (DR-5).
   *
   * Each read has one form. The operand is never a `field` or a `member`
   * expression, because that read is one `field` or one `member` with the
   * longer path. The type checker refuses the longer form with `BF105`.
   */
  @extension("additionalProperties", false)
  model PortableMemberV1 {
    kind: "member";
    operand: PortableExpressionV1;

    @minItems(1)
    path: PortablePathSegmentV1[];
  }

  /** Applies one operator to one operand. */
  @extension("additionalProperties", false)
  model PortableUnaryV1 {
    kind: "unary";
    `op`: PortableUnaryOperatorV1;
    operand: PortableExpressionV1;
  }

  /** Applies one operator to two operands. */
  @extension("additionalProperties", false)
  model PortableBinaryV1 {
    kind: "binary";
    `op`: PortableBinaryOperatorV1;
    left: PortableExpressionV1;
    right: PortableExpressionV1;
  }

  /** True when every operand is true. Evaluation stops at the first false operand. */
  @extension("additionalProperties", false)
  model PortableAllV1 {
    kind: "all";

    @minItems(1)
    operands: PortableExpressionV1[];
  }

  /** True when one operand is true. Evaluation stops at the first true operand. */
  @extension("additionalProperties", false)
  model PortableAnyV1 {
    kind: "any";

    @minItems(1)
    operands: PortableExpressionV1[];
  }

  /** Evaluates `then` when the condition is true, and `else` when it is false. */
  @extension("additionalProperties", false)
  model PortableIfV1 {
    kind: "if";
    condition: PortableExpressionV1;
    then: PortableExpressionV1;
    `else`: PortableExpressionV1;
  }

  /** The members of a constructed object, by member name. */
  model PortableObjectMembersV1 is Record<PortableExpressionV1>;

  /** Constructs an object. A JSON object cannot repeat a member name. */
  @extension("additionalProperties", false)
  model PortableObjectV1 {
    kind: "object";
    members: PortableObjectMembersV1;
  }

  /** Constructs an array from its elements, in order. */
  @extension("additionalProperties", false)
  model PortableArrayV1 {
    kind: "array";
    items: PortableExpressionV1[];
  }

  /** Concatenates strings, in order. */
  @extension("additionalProperties", false)
  model PortableTextV1 {
    kind: "text";

    @minItems(1)
    parts: PortableExpressionV1[];
  }

  /** Sets one member of the value that an `update` expression copies. */
  @extension("additionalProperties", false)
  model PortableAssignmentV1 {
    /** The member to set. The path is not empty. */
    @minItems(1)
    path: PortablePathSegmentV1[];

    value: PortableExpressionV1;
  }

  /**
   * Copies `target` and sets each assigned member, in order. The members that
   * no assignment names keep their bytes.
   */
  @extension("additionalProperties", false)
  model PortableUpdateV1 {
    kind: "update";
    target: PortableExpressionV1;

    @minItems(1)
    set: PortableAssignmentV1[];
  }

  /**
   * A portable expression. The `kind` is a closed set: `literal`, `field`,
   * `member`, `unary`, `binary`, `all`, `any`, `if`, `object`, `array`,
   * `text` and `update`.
   */
  union PortableExpressionV1 {
    literal: PortableLiteralV1,
    field: PortableFieldV1,
    member: PortableMemberV1,
    unary: PortableUnaryV1,
    binary: PortableBinaryV1,
    all: PortableAllV1,
    any: PortableAnyV1,
    `if`: PortableIfV1,
    object: PortableObjectV1,
    array: PortableArrayV1,
    text: PortableTextV1,
    update: PortableUpdateV1,
  }
}
