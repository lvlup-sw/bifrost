// The rules of the design unit lifecycle table that its schema does not state
// ("The lifecycle table picks each state", "Design units in Remit"). The schema
// accepts any action predicate as a guard and any scalar kind for a fact; the
// table uses only these:
//
// - each fact is a boolean or an integer, is listed once, and is read by some
//   guard;
// - each guard is one `property-comparison`, or one `all` of two or more;
// - each comparison names a declared fact with its declared scalar kind,
//   `isNullable` false and no `enumTypeName`, and compares it with a literal of
//   the same kind: a boolean with `equal` or `not-equal`, an integer as a
//   canonical base-10 string;
// - each predicate and literal object has `kind` as its first member, because
//   the C# arm reads the polymorphic unions only with the discriminator first;
// - each `all`, comparison, property and literal holds only its declared
//   members (MEMBERS): a guard is the bare predicate, with no `expression` text.
//   The predicate models of the schema are open, and the C# records drop a
//   member they do not know, so only these rules reject one.
//
// verify-published-data.mjs runs it on the source file and on the exported
// constant. `node scripts/design-unit-lifecycle.mjs <file>` runs it on one file
// and exits 1 when the file breaks a rule. DesignUnitLifecycleGuardTests checks
// the same rules on the C# arm and on the raw JSON, with the design table and
// the determinism of the guards, and runs this file on a break of each rule.
import { readFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const SCALAR_KINDS = new Set(["boolean", "integer"]);
const BOOLEAN_OPERATORS = new Set(["equal", "not-equal"]);
const INTEGER_OPERATORS = new Set([
  "equal", "not-equal", "less-than", "less-than-or-equal", "greater-than", "greater-than-or-equal",
]);
const CANONICAL_INTEGER = /^(0|-?[1-9][0-9]*)$/;

// The members that each object of a guard may hold, in the order of the schema.
const MEMBERS = {
  all: ["kind", "predicates"],
  comparison: ["kind", "property", "operator", "value"],
  property: ["name", "scalarKind", "isNullable"],
  literal: ["kind", "value"],
};

/** Each rule of the table that `table` breaks, as one message per break. Empty when it keeps them all. */
export function lifecycleProblems(table) {
  const problems = [];
  const declared = new Map();
  for (const fact of table.facts) {
    if (!SCALAR_KINDS.has(fact.scalarKind)) problems.push(`fact ${fact.name} is ${fact.scalarKind}, not boolean or integer`);
    if (declared.has(fact.name)) problems.push(`fact ${fact.name} is listed twice`);
    declared.set(fact.name, fact.scalarKind);
  }

  const kindFirst = (value, where) => {
    if (Object.keys(value)[0] !== "kind") problems.push(`${where}: \`kind\` is not the first member`);
  };
  const onlyMembers = (value, members, where) => {
    const extra = Object.keys(value).filter(key => !members.includes(key));
    if (extra.length > 0) problems.push(`${where}: has members beyond ${members.join(", ")}: ${extra.join(", ")}`);
  };
  const read = new Set();

  function guardComparisons(guard, name) {
    kindFirst(guard, name);
    if (guard.kind === "property-comparison") return [guard];
    if (guard.kind !== "all") {
      problems.push(`${name}: the guard is \`${guard.kind}\`, not a property-comparison or an all`);
      return [];
    }
    onlyMembers(guard, MEMBERS.all, `${name}: the all`);
    const comparisons = guard.predicates;
    if (comparisons.length < 2) problems.push(`${name}: a guard with one comparison is the bare comparison, not an all of one`);
    return comparisons;
  }

  function checkComparison(comparison, name) {
    kindFirst(comparison, name);
    if (comparison.kind !== "property-comparison") {
      problems.push(`${name}: an operand of the all is \`${comparison.kind}\``);
      return;
    }
    const { property, operator, value } = comparison;
    const where = `${name}: ${property.name}`;
    kindFirst(value, where);
    onlyMembers(comparison, MEMBERS.comparison, `${where}: the comparison`);
    onlyMembers(property, MEMBERS.property, `${where}: the property`);
    onlyMembers(value, MEMBERS.literal, `${where}: the literal`);
    read.add(property.name);
    if (!declared.has(property.name)) problems.push(`${where} is not a declared fact`);
    else if (property.scalarKind !== declared.get(property.name)) {
      problems.push(`${where} is compared as ${property.scalarKind} but declared ${declared.get(property.name)}`);
    }
    if (property.isNullable !== false) problems.push(`${where}: isNullable is not false`);
    if ("enumTypeName" in property) problems.push(`${where}: has an enumTypeName`);
    if (value.kind !== property.scalarKind) problems.push(`${where}: a ${property.scalarKind} is compared with a ${value.kind} literal`);
    if (value.kind === "boolean" && !BOOLEAN_OPERATORS.has(operator)) problems.push(`${where}: a boolean is compared with ${operator}`);
    if (value.kind === "boolean" && typeof value.value !== "boolean") problems.push(`${where}: the boolean literal is ${JSON.stringify(value.value)}`);
    if (value.kind !== "integer") return;
    if (!INTEGER_OPERATORS.has(operator)) problems.push(`${where}: unknown operator ${operator}`);
    if (!CANONICAL_INTEGER.test(value.value)) problems.push(`${where}: ${JSON.stringify(value.value)} is not a canonical integer`);
  }

  for (const transition of table.transitions) {
    const name = `${transition.from ?? "(none)"} -> ${transition.to} on ${transition.trigger.eventType}`;
    for (const comparison of guardComparisons(transition.guard, name)) {
      checkComparison(comparison, name);
    }
  }
  for (const name of declared.keys()) {
    if (!read.has(name)) problems.push(`fact ${name} is read by no guard`);
  }
  return problems;
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  const file = process.argv[2];
  if (file === undefined) {
    console.error("Usage: node scripts/design-unit-lifecycle.mjs <lifecycle table file>");
    process.exit(2);
  }
  const problems = lifecycleProblems(JSON.parse(readFileSync(file, "utf8")));
  for (const problem of problems) console.error(problem);
  if (problems.length > 0) process.exit(1);
  console.log(`${file}: the lifecycle table keeps its rules`);
}
