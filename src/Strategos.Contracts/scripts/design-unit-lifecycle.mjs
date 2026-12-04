// The rules of the design unit lifecycle table that its schema does not state
// ("The lifecycle table picks each state", "Design units in Remit"). The schema
// accepts any action predicate as a guard and any scalar kind for a fact; the
// table uses only these:
//
// - each fact is a boolean or an integer, and is listed once;
// - each guard is one `property-comparison`, or one `all` of two or more;
// - each comparison names a declared fact with its declared scalar kind,
//   `isNullable` false and no `enumTypeName`, and compares it with a literal of
//   the same kind: a boolean with `equal` or `not-equal`, an integer as a
//   canonical base-10 string;
// - each predicate and literal object has `kind` as its first member, because
//   the C# arm reads the polymorphic unions only with the discriminator first.
//
// verify-published-data.mjs runs it on the source file and on the exported
// constant. DesignUnitLifecycleGuardTests checks the same rules on the C# arm,
// with the design table and the determinism of the guards.

const SCALAR_KINDS = new Set(["boolean", "integer"]);
const BOOLEAN_OPERATORS = new Set(["equal", "not-equal"]);
const INTEGER_OPERATORS = new Set([
  "equal", "not-equal", "less-than", "less-than-or-equal", "greater-than", "greater-than-or-equal",
]);
const CANONICAL_INTEGER = /^(0|-?[1-9][0-9]*)$/;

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

  for (const transition of table.transitions) {
    const name = `${transition.from ?? "(none)"} -> ${transition.to} on ${transition.trigger.eventType}`;
    const guard = transition.guard;
    kindFirst(guard, name);
    let comparisons;
    if (guard.kind === "property-comparison") {
      comparisons = [guard];
    } else if (guard.kind === "all") {
      comparisons = guard.predicates;
      if (comparisons.length < 2) problems.push(`${name}: a guard with one comparison is the bare comparison, not an all of one`);
    } else {
      problems.push(`${name}: the guard is \`${guard.kind}\`, not a property-comparison or an all`);
      continue;
    }

    for (const comparison of comparisons) {
      kindFirst(comparison, name);
      if (comparison.kind !== "property-comparison") {
        problems.push(`${name}: an operand of the all is \`${comparison.kind}\``);
        continue;
      }
      const { property, operator, value } = comparison;
      const where = `${name}: ${property.name}`;
      kindFirst(value, where);
      if (!declared.has(property.name)) problems.push(`${where} is not a declared fact`);
      else if (property.scalarKind !== declared.get(property.name)) {
        problems.push(`${where} is compared as ${property.scalarKind} but declared ${declared.get(property.name)}`);
      }
      if (property.isNullable !== false) problems.push(`${where}: isNullable is not false`);
      if ("enumTypeName" in property) problems.push(`${where}: has an enumTypeName`);
      if (value.kind !== property.scalarKind) problems.push(`${where}: a ${property.scalarKind} is compared with a ${value.kind} literal`);
      if (value.kind === "boolean" && !BOOLEAN_OPERATORS.has(operator)) problems.push(`${where}: a boolean is compared with ${operator}`);
      if (value.kind === "integer") {
        if (!INTEGER_OPERATORS.has(operator)) problems.push(`${where}: unknown operator ${operator}`);
        if (!CANONICAL_INTEGER.test(value.value)) problems.push(`${where}: ${JSON.stringify(value.value)} is not a canonical integer`);
      }
    }
  }
  return problems;
}
