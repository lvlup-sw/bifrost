import {
  PortableDecimalV1Schema,
  PortableDurationV1Schema,
  PortableInstantV1Schema,
  PortableIntegerStringV1Schema,
  type PortableAssignmentV1,
  type PortableBinaryOperatorV1,
  type PortableDurationV1,
  type PortableExpressionV1,
  type PortableInputV1,
  type PortableInstantV1,
  type PortableUnaryOperatorV1,
  type PortableValueV1,
} from "@lvlup-sw/bifrost-contracts/platform";

/** Refuses an authoring input that has no portable form. */
export class AuthoringError extends Error {
  /** Creates the error with its reason. */
  constructor(message: string) {
    super(message);
    this.name = "AuthoringError";
  }
}

/**
 * A value that an expression position accepts. A string, a Boolean, a safe integer
 * or null becomes a literal of that type. Any other number is refused.
 */
export type Operand = PortableExpressionV1 | string | boolean | number | null;

/** The largest magnitude of an integer that is a JSON number in a program. */
const largestInteger = 9007199254740991n;

/** Gives the literal of one value. */
function literalOf(value: PortableValueV1): PortableExpressionV1 {
  return { kind: "literal", value };
}

/** Gives the literal of an integer. A safe integer is a JSON number, and a larger one is its string form. */
export function integerValue(value: number | bigint): PortableExpressionV1 {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || Object.is(value, -0)) {
      throw new AuthoringError(`${value} is not an integer within plus or minus 2^53 - 1`);
    }
    return literalOf({ type: "integer", value });
  }
  const magnitude = value < 0n ? -value : value;
  if (magnitude <= largestInteger) {
    return literalOf({ type: "integer", value: Number(value) });
  }
  return literalOf({
    type: "integer-string",
    value: PortableIntegerStringV1Schema.parse(value.toString()),
  });
}

/** Gives the literal of an exact decimal in its one string form, for example `"1.5"`. `"1.50"` is refused. */
export function decimalValue(text: string): PortableExpressionV1 {
  const parsed = PortableDecimalV1Schema.safeParse(text);
  if (!parsed.success) {
    throw new AuthoringError(`${JSON.stringify(text)} is not a canonical decimal`);
  }
  return literalOf({ type: "decimal", value: parsed.data });
}

/** Gives the literal of a duration. Make the duration with `milliseconds` or `seconds`. */
export function durationValue(duration: PortableDurationV1): PortableExpressionV1 {
  return literalOf({ type: "duration", value: PortableDurationV1Schema.parse(duration) });
}

/** Gives the literal of an instant. Make the instant with `instant`. */
export function instantValue(at: PortableInstantV1): PortableExpressionV1 {
  return literalOf({ type: "instant", value: PortableInstantV1Schema.parse(at) });
}

/** Gives the literal of a string, a Boolean, a safe integer or null. */
export function constant(value: string | boolean | number | null): PortableExpressionV1 {
  if (value === null) {
    return literalOf({ type: "null" });
  }
  if (typeof value === "string") {
    return literalOf({ type: "string", value });
  }
  if (typeof value === "boolean") {
    return literalOf({ type: "boolean", value });
  }
  return integerValue(value);
}

/** Gives the expression of an operand. */
export function toExpression(operand: Operand): PortableExpressionV1 {
  return operand !== null && typeof operand === "object" ? operand : constant(operand);
}

/**
 * Gives a duration of a whole number of milliseconds in its one string form. The
 * form is `PT`, the seconds, an optional fraction without a trailing zero, and `S`.
 */
export function milliseconds(count: number): PortableDurationV1 {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new AuthoringError(`${count} is not a whole number of milliseconds of zero or more`);
  }
  const whole = Math.floor(count / 1000);
  const fraction = (count % 1000).toString().padStart(3, "0").replace(/0+$/, "");
  return PortableDurationV1Schema.parse(
    fraction === "" ? `PT${whole}S` : `PT${whole}.${fraction}S`,
  );
}

/** Gives a duration of a whole number of seconds. */
export function seconds(count: number): PortableDurationV1 {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new AuthoringError(`${count} is not a whole number of seconds of zero or more`);
  }
  return PortableDurationV1Schema.parse(`PT${count}S`);
}

/** Gives an instant in its one string form, the form of `Date.prototype.toISOString`. */
export function instant(at: Date | string): PortableInstantV1 {
  const parsed = PortableInstantV1Schema.safeParse(typeof at === "string" ? at : at.toISOString());
  if (!parsed.success) {
    throw new AuthoringError(`${String(at)} is not a UTC instant with three fraction digits`);
  }
  return parsed.data;
}

/** Reads a member path of a named input. No path reads the whole input. */
export function read(input: PortableInputV1, ...path: string[]): PortableExpressionV1 {
  if (path.some((segment) => segment === "")) {
    throw new AuthoringError("a path segment is not empty");
  }
  return { kind: "field", input, path };
}

/**
 * Reads a member path of the value that another expression gives, for example the
 * `state` of an element of the `arms` input. The path has at least one name. Each
 * read has one form, so a read of a `field` or a `member` expression gives that
 * expression with the longer path.
 */
export function memberOf(value: Operand, ...path: string[]): PortableExpressionV1 {
  if (path.length === 0 || path.some((segment) => segment === "")) {
    throw new AuthoringError("a member read has at least one segment, and no segment is empty");
  }
  const operand = toExpression(value);
  if (operand.kind === "field") {
    return { kind: "field", input: operand.input, path: [...operand.path, ...path] };
  }
  if (operand.kind === "member") {
    return { kind: "member", operand: operand.operand, path: [...operand.path, ...path] };
  }
  return { kind: "member", operand, path };
}

/** Reads a member path of the workflow state. */
export function state(...path: string[]): PortableExpressionV1 {
  return read("state", ...path);
}

/** Gives a unary expression. */
function unary(op: PortableUnaryOperatorV1, operand: Operand): PortableExpressionV1 {
  return { kind: "unary", op, operand: toExpression(operand) };
}

/** Gives a binary expression. */
function binary(op: PortableBinaryOperatorV1, left: Operand, right: Operand): PortableExpressionV1 {
  return { kind: "binary", op, left: toExpression(left), right: toExpression(right) };
}

/** Negates a Boolean. */
export function not(operand: Operand): PortableExpressionV1 {
  return unary("not", operand);
}

/** Gives the number of elements of an array. */
export function lengthOf(operand: Operand): PortableExpressionV1 {
  return unary("length", operand);
}

/** Gives the canonical base-10 string of an integer. */
export function integerToString(operand: Operand): PortableExpressionV1 {
  return unary("integer-to-string", operand);
}

/** True when the two values are equal. */
export function equal(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("equal", left, right);
}

/** True when the two values are not equal. */
export function notEqual(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("not-equal", left, right);
}

/** True when the left value is less than the right value. */
export function lessThan(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("less-than", left, right);
}

/** True when the left value is less than or equal to the right value. */
export function lessThanOrEqual(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("less-than-or-equal", left, right);
}

/** True when the left value is greater than the right value. */
export function greaterThan(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("greater-than", left, right);
}

/** True when the left value is greater than or equal to the right value. */
export function greaterThanOrEqual(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("greater-than-or-equal", left, right);
}

/** Adds two integers, decimals, durations, or an instant and a duration. */
export function add(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("add", left, right);
}

/** Subtracts the right value from the left value. */
export function subtract(left: Operand, right: Operand): PortableExpressionV1 {
  return binary("subtract", left, right);
}

/** Gives the element of an array at an integer position, from zero. */
export function elementAt(items: Operand, position: Operand): PortableExpressionV1 {
  return binary("index", items, position);
}

/** Refuses an empty list where the contract needs at least one item. */
function nonEmpty(items: readonly Operand[], what: string): PortableExpressionV1[] {
  if (items.length === 0) {
    throw new AuthoringError(`${what} needs at least one operand`);
  }
  return items.map(toExpression);
}

/** True when every operand is true. */
export function all(...operands: Operand[]): PortableExpressionV1 {
  return { kind: "all", operands: nonEmpty(operands, "all") };
}

/** True when one operand is true. */
export function any(...operands: Operand[]): PortableExpressionV1 {
  return { kind: "any", operands: nonEmpty(operands, "any") };
}

/** Gives `then` when the condition is true, and `otherwise` when it is false. */
export function choose(
  condition: Operand,
  then: Operand,
  otherwise: Operand,
): PortableExpressionV1 {
  return {
    kind: "if",
    condition: toExpression(condition),
    then: toExpression(then),
    else: toExpression(otherwise),
  };
}

/** Constructs an object from its members. */
export function object(members: Readonly<Record<string, Operand>>): PortableExpressionV1 {
  return {
    kind: "object",
    members: Object.fromEntries(
      Object.entries(members).map(([name, value]) => [name, toExpression(value)]),
    ),
  };
}

/** Constructs an array from its elements, in order. */
export function array(...items: Operand[]): PortableExpressionV1 {
  return { kind: "array", items: items.map(toExpression) };
}

/** Concatenates strings, in order. */
export function text(...parts: Operand[]): PortableExpressionV1 {
  return { kind: "text", parts: nonEmpty(parts, "text") };
}

/** Sets one member of the value that `update` copies. The path is one name or a list of names. */
export function assign(path: string | readonly string[], value: Operand): PortableAssignmentV1 {
  const segments = typeof path === "string" ? [path] : [...path];
  if (segments.length === 0 || segments.some((segment) => segment === "")) {
    throw new AuthoringError(
      "an assignment path has at least one segment, and no segment is empty",
    );
  }
  return { path: segments, value: toExpression(value) };
}

/** Copies the target and sets each assigned member, in order. */
export function update(
  target: Operand,
  ...assignments: PortableAssignmentV1[]
): PortableExpressionV1 {
  if (assignments.length === 0) {
    throw new AuthoringError("update needs at least one assignment");
  }
  return { kind: "update", target: toExpression(target), set: assignments };
}
