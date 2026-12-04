// Published data: JSON documents authored once in this project and published
// as data. Each one is the one source of its data. emit-zod.mjs validates it
// against the schema of its root model and emits it as a TypeScript constant
// typed by that model; the codegen guard diffs the module, so the constant
// cannot drift from the file. pack-design-units.mjs copies the same file into
// dist/ for the npm package.
export const DATA_MODULES = [
  {
    // The module under Generated/zod/ and the subpath of the npm package.
    module: "DesignUnitLifecycle",
    // The exported constant.
    exportName: "DESIGN_UNIT_LIFECYCLE",
    // The root model that types the constant and validates the file.
    model: "DesignUnitLifecycleV1",
    // The source file, relative to the project.
    source: "Design/design-unit-lifecycle.json",
    // Where the package build copies the source, relative to dist/.
    published: "design-units/lifecycle.json",
    // The doc comment of the constant.
    summary:
      "The lifecycle of a design unit as a table: its states, the facts of a unit that the guards read, " +
      "and each transition with the event type of the ledger row that triggers it and its guard.",
  },
];
