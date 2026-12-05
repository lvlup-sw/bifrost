// Writes the design unit corpus into dist/design-units/ for the npm package.
// `npm run build:package` runs it after tsc. The repository copy under
// fixtures/design-units/ and the data files of scripts/published-data.mjs stay
// the one source; this output is rebuilt from them on each build.
//
//   dist/design-units/index.json         the index: each example and each case
//   dist/design-units/<root>/<file>.json the examples, copied byte for byte
//   dist/design-units/lifecycle.json     the lifecycle table (DesignUnitLifecycleV1)
//   dist/design-units/cases/<name>.json  each case of cases.json, as a whole document
//
// An example satisfies the schema it names, on JSON Schema, Zod and C#. A case
// states its own verdict in `valid`: the verdict of JSON Schema and the emitted
// Zod. The index names each schema by its root model name, which is also the
// JSON Schema file name and the Zod export name without the `Schema` suffix.
import { copyFile, mkdir, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { corpusRoot, loadCorpus, loadExamples, projectRoot } from "./design-unit-corpus.mjs";
import { DATA_MODULES } from "./published-data.mjs";

const PREFIX = "design-units/";
const outRoot = path.join(projectRoot, "dist", "design-units");

await rm(outRoot, { recursive: true, force: true });

const examples = await loadExamples();
const index = { examples: [], cases: [] };
for (const key of examples.keys()) {
  await mkdir(path.dirname(path.join(outRoot, key)), { recursive: true });
  await copyFile(path.join(corpusRoot, key), path.join(outRoot, key));
  index.examples.push({ path: key, schema: key.split("/")[0] });
}

for (const data of DATA_MODULES.filter(entry => entry.published?.startsWith(PREFIX))) {
  const published = data.published.slice(PREFIX.length);
  await mkdir(path.dirname(path.join(outRoot, published)), { recursive: true });
  await copyFile(path.join(projectRoot, data.source), path.join(outRoot, published));
  index.examples.push({ path: published, schema: data.model });
}

await mkdir(path.join(outRoot, "cases"));
for (const test of await loadCorpus()) {
  if (examples.has(test.name)) continue;
  if (!/^[a-z0-9]+(-[a-z0-9]+)*$/.test(test.name)) {
    throw new Error(`case '${test.name}' is not a lower-case kebab name, so it cannot name a file`);
  }
  const file = `cases/${test.name}.json`;
  await writeFile(path.join(outRoot, file), `${JSON.stringify(test.document, null, 2)}\n`);
  index.cases.push({ name: test.name, path: file, schema: test.model, valid: test.valid, rule: test.rule });
}

await writeFile(path.join(outRoot, "index.json"), `${JSON.stringify(index, null, 2)}\n`);
// stderr: `npm pack --json` runs this as prepack, and its stdout must stay JSON.
console.error(
  `pack-design-units: ${index.examples.length} examples and ${index.cases.length} cases -> ` +
  path.relative(projectRoot, outRoot));
