// Reads the design unit corpus and the lifecycle table from an installed
// tarball, by package specifier, as a consumer does. `npm pack` runs the
// package build (prepack); the tarball is installed into a temp directory
// outside the repository.
//
// The probe resolves the index with import.meta.resolve and with a JSON import,
// parses each example with the Zod schema that the index names, checks the
// verdict of each case, requires each published document to equal its
// repository source, and imports DESIGN_UNIT_LIFECYCLE from the package root
// and from its own module and requires that no importer can change it.
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { corpusRoot, loadCorpus, loadExamples, projectRoot } from "./design-unit-corpus.mjs";
import { DATA_MODULES } from "./published-data.mjs";

function run(command, args, cwd) {
  const result = spawnSync(command, args, { cwd, encoding: "utf8" });
  if (result.status !== 0) throw new Error(`${command} failed: ${result.stdout}\n${result.stderr}`);
  return result.stdout;
}

// What the repository holds, for the probe to compare with the installed copy.
const lifecycle = DATA_MODULES.find(data => data.module === "DesignUnitLifecycle");
const examples = await loadExamples();
const expected = {
  examples: Object.fromEntries(await Promise.all([...examples.keys()].map(async key =>
    [key, JSON.parse(await readFile(path.join(corpusRoot, key), "utf8"))]))),
  cases: (await loadCorpus()).filter(test => !examples.has(test.name)),
  lifecycle: JSON.parse(await readFile(path.join(projectRoot, lifecycle.source), "utf8")),
};

const root = await mkdtemp(path.join(tmpdir(), "design-unit-npm-consumer-"));
try {
  const packed = JSON.parse(run("npm", ["pack", "--json", "--pack-destination", root], path.resolve(projectRoot, "../../contracts")));
  if (packed.length !== 1) throw new Error("Expected exactly one package");
  await writeFile(path.join(root, "package.json"), JSON.stringify({ private: true, type: "module" }));
  run("npm", ["install", "--ignore-scripts", "--no-audit", "--no-fund", path.join(root, packed[0].filename)], root);
  await writeFile(path.join(root, "expected.json"), JSON.stringify(expected));
  await writeFile(path.join(root, "probe.mjs"), `
    import assert from "node:assert/strict";
    import { readFile } from "node:fs/promises";
    import * as contracts from "@lvlup-sw/bifrost-contracts/platform";
    import { DESIGN_UNIT_LIFECYCLE } from "@lvlup-sw/bifrost-contracts/platform/DesignUnitLifecycle";
    import { DesignUnitLifecycleV1Schema } from "@lvlup-sw/bifrost-contracts/platform/DesignUnitLifecycleV1";
    import imported from "@lvlup-sw/bifrost-contracts/design-units/index.json" with { type: "json" };

    const PACKAGE = "@lvlup-sw/bifrost-contracts/design-units/";
    const read = async specifier => JSON.parse(await readFile(new URL(import.meta.resolve(specifier)), "utf8"));
    const expected = JSON.parse(await readFile(new URL("./expected.json", import.meta.url), "utf8"));

    const index = await read(PACKAGE + "index.json");
    assert.deepEqual(index, imported, "the JSON import and the resolved file differ");

    // Each example parses with the schema it names and equals its source.
    const listed = new Set();
    for (const example of index.examples) {
      const schema = contracts[example.schema + "Schema"];
      assert.ok(schema, example.path + ": no Zod export " + example.schema + "Schema");
      const document = await read(PACKAGE + example.path);
      const result = schema.safeParse(document);
      assert.ok(result.success, example.path + ": " + result.error?.message);
      assert.deepEqual(result.data, document, example.path + ": Zod changed a value");
      listed.add(example.path);
      if (example.path === "lifecycle.json") {
        assert.equal(example.schema, "DesignUnitLifecycleV1");
        assert.deepEqual(document, expected.lifecycle, "lifecycle.json differs from its source");
      } else {
        assert.equal(example.schema, example.path.split("/")[0], example.path);
        assert.deepEqual(document, expected.examples[example.path], example.path + " differs from its source");
      }
    }
    assert.deepEqual([...listed].sort(), [...Object.keys(expected.examples), "lifecycle.json"].sort(),
      "the index does not list exactly the examples of the repository");

    // Each case has the verdict that the index states.
    assert.deepEqual(index.cases.map(test => test.name), expected.cases.map(test => test.name));
    for (const [i, test] of index.cases.entries()) {
      const source = expected.cases[i];
      assert.equal(test.schema, source.model, test.name);
      assert.equal(test.valid, source.valid, test.name);
      const document = await read(PACKAGE + test.path);
      assert.deepEqual(document, source.document, test.name + " differs from its source");
      const result = contracts[test.schema + "Schema"].safeParse(document);
      assert.equal(result.success, test.valid, test.name + ": " + (result.error?.message ?? "accepted"));
    }
    assert.ok(index.cases.some(test => !test.valid), "no reject case shipped");

    // The lifecycle table: one constant from the root and from its own module,
    // equal to the shipped JSON and accepted by its schema.
    assert.equal(contracts.DESIGN_UNIT_LIFECYCLE, DESIGN_UNIT_LIFECYCLE);
    assert.deepEqual(DesignUnitLifecycleV1Schema.parse(DESIGN_UNIT_LIFECYCLE), DESIGN_UNIT_LIFECYCLE);
    assert.deepEqual(await read(PACKAGE + "lifecycle.json"), DESIGN_UNIT_LIFECYCLE);
    assert.throws(() => DESIGN_UNIT_LIFECYCLE.transitions.push({ to: "settled", trigger: { eventType: "x" } }),
      TypeError, "an importer can add a transition to DESIGN_UNIT_LIFECYCLE");
    assert.throws(() => { DESIGN_UNIT_LIFECYCLE.states[0].initial = false; },
      TypeError, "an importer can change a state of DESIGN_UNIT_LIFECYCLE");
    assert.equal(contracts.DESIGN_UNIT_LIFECYCLE.transitions.length, expected.lifecycle.transitions.length);

    console.log("design-unit-package: " + index.examples.length + " examples and " + index.cases.length +
      " cases read from the installed package; the lifecycle table matches");
  `);
  console.log(run("node", ["probe.mjs"], root).trim());
} finally {
  await rm(root, { recursive: true, force: true });
}
