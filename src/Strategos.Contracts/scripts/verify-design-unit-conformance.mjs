// Judges the design unit corpus with the shipped JSON Schema and the built Zod
// modules (dist/), and checks that Zod keeps every value of an accepted case.
//
// Usage:  node scripts/verify-design-unit-conformance.mjs [--json-out <file>]
//
// With --json-out it also writes the Zod verdict and parsed value of each case,
// so the .NET test can compare the C# re-serialization with the Zod output.
import assert from "node:assert/strict";
import { readFile, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";
import Ajv2020 from "ajv/dist/2020.js";
import { ROOTS, loadCorpus, projectRoot } from "./design-unit-corpus.mjs";

const jsonOutIndex = process.argv.indexOf("--json-out");
const jsonOut = jsonOutIndex > 0 ? path.resolve(process.argv[jsonOutIndex + 1]) : undefined;

const ajv = new Ajv2020({ strict: false, allErrors: true, validateFormats: false });
const schemaRoot = path.join(projectRoot, "schemas/json-schema");
for (const name of await readdir(schemaRoot)) {
  if (name.endsWith(".json")) ajv.addSchema(JSON.parse(await readFile(path.join(schemaRoot, name), "utf8")));
}

const cases = await loadCorpus();
// The four roots, and the model of each published document that a case takes as its base.
const modules = new Map();
for (const model of new Set([...ROOTS, ...cases.map(test => test.model)])) {
  modules.set(model, await import(pathToFileURL(path.join(projectRoot, "dist", `${model}.js`))));
}
const results = [];
let rejected = 0;
for (const test of cases) {
  const validate = ajv.getSchema(`${test.model}.json`);
  assert.ok(validate, `Missing JSON Schema for ${test.model}`);
  assert.equal(validate(test.document), test.valid, `${test.name}: JSON Schema ${JSON.stringify(validate.errors)}`);

  const result = modules.get(test.model)[`${test.model}Schema`].safeParse(test.document);
  assert.equal(result.success, test.valid, `${test.name}: Zod ${result.error?.message}`);
  if (result.success) assert.deepEqual(result.data, test.document, `${test.name}: Zod changed a value`);
  else rejected++;
  results.push({ name: test.name, success: result.success, data: result.success ? result.data : null });
}

if (jsonOut !== undefined) await writeFile(jsonOut, JSON.stringify(results));
console.log(
  `design-unit-conformance: ${cases.length} cases, ${rejected} rejected; JSON Schema and emitted Zod agree`);
