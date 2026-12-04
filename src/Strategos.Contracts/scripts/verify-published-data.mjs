// Judges each published data document of scripts/published-data.mjs with the
// shipped JSON Schema and the built Zod modules (dist/). The schema of its root
// model must accept the source file, Zod must keep each value, and the constant
// that the package exports, from its own module and from the package root, must
// hold the same data as the file. The constant must be frozen to its leaves, so
// no importer can change what the other importers read. A document with rules
// that its schema does not state (RULES) must keep them, in the file and in the
// constant.
//
// Usage:  node scripts/verify-published-data.mjs [--json-out <file>]
//
// With --json-out it also writes the Zod output of each document, keyed by its
// module, so the .NET test can compare the C# re-serialization with it.
import assert from "node:assert/strict";
import { readFile, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import Ajv2020 from "ajv/dist/2020.js";
import { lifecycleProblems } from "./design-unit-lifecycle.mjs";
import { DATA_MODULES } from "./published-data.mjs";

// The rules of each published document beyond its schema, by module.
const RULES = { DesignUnitLifecycle: lifecycleProblems };
for (const module of Object.keys(RULES)) {
  assert.ok(DATA_MODULES.some(data => data.module === module), `RULES names ${module}, which is not published`);
}

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const jsonOutIndex = process.argv.indexOf("--json-out");
const jsonOut = jsonOutIndex > 0 ? path.resolve(process.argv[jsonOutIndex + 1]) : undefined;

const ajv = new Ajv2020({ strict: false, allErrors: true, validateFormats: false });
const schemaRoot = path.join(projectRoot, "schemas/json-schema");
for (const name of await readdir(schemaRoot)) {
  if (name.endsWith(".json")) ajv.addSchema(JSON.parse(await readFile(path.join(schemaRoot, name), "utf8")));
}

/** The path of the first object or array in `value` that is not frozen, or undefined. */
function unfrozen(value, where) {
  if (typeof value !== "object" || value === null) return undefined;
  if (!Object.isFrozen(value)) return where;
  for (const [key, member] of Object.entries(value)) {
    const found = unfrozen(member, `${where}.${key}`);
    if (found !== undefined) return found;
  }
  return undefined;
}

const dist = file => import(pathToFileURL(path.join(projectRoot, "dist", file)).href);
const root = await dist("index.js");
const output = {};
for (const data of DATA_MODULES) {
  const source = JSON.parse(await readFile(path.join(projectRoot, data.source), "utf8"));

  const validate = ajv.getSchema(`${data.model}.json`);
  assert.ok(validate, `Missing JSON Schema for ${data.model}`);
  assert.ok(validate(source), `${data.source}: JSON Schema ${JSON.stringify(validate.errors)}`);

  const schema = (await dist(`${data.model}.js`))[`${data.model}Schema`];
  const parsed = schema.safeParse(source);
  assert.ok(parsed.success, `${data.source}: Zod ${parsed.error?.message}`);
  assert.deepEqual(parsed.data, source, `${data.source}: Zod changed a value`);
  const rules = RULES[data.module];
  if (rules !== undefined) assert.deepEqual(rules(source), [], `${data.source} breaks the rules of its table`);

  const constant = (await dist(`${data.module}.js`))[data.exportName];
  assert.deepEqual(constant, source, `${data.exportName} differs from ${data.source}; run scripts/contracts-codegen.sh`);
  assert.equal(root[data.exportName], constant, `the package root does not export ${data.exportName}`);
  assert.ok(schema.safeParse(constant).success, `${data.exportName} does not parse with ${data.model}Schema`);
  const open = unfrozen(constant, data.exportName);
  assert.equal(open, undefined, `${open} is not frozen; an importer can change it`);
  if (rules !== undefined) assert.deepEqual(rules(constant), [], `${data.exportName} breaks the rules of its table`);

  output[data.module] = parsed.data;
}

if (jsonOut !== undefined) await writeFile(jsonOut, JSON.stringify(output));
console.log(
  `published-data: ${DATA_MODULES.length} document(s); JSON Schema, emitted Zod and the exported constants agree; ` +
  `each constant is frozen; ${Object.keys(RULES).length} document(s) keep their table rules`);
