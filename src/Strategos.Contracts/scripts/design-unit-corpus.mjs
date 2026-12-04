// The design unit corpus: one example per arm of the four DR-3 roots, and the
// variants that cases.json derives from them or from a published data document
// under design-units/ (the lifecycle table, as `lifecycle.json`). The .NET test
// and the Node verifier both read this output, so the two arms judge the same
// documents.
import { readFile, readdir } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import { DATA_MODULES } from "./published-data.mjs";

export const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const corpusRoot = path.join(projectRoot, "fixtures", "design-units");

/** The four roots. Each directory under the corpus is named for one. */
export const ROOTS = ["DesignUnitV1", "DesignUnitLinkV1", "DesignUnitStateV1", "DesignUnitResultV1"];

/** Examples that must exist: the divergent shapes of the unit and of the result. */
const REQUIRED_EXAMPLES = [
  "DesignUnitV1/task.json",
  "DesignUnitV1/decision-answered-testgen.json",
  "DesignUnitV1/decision-delegated-test.json",
  "DesignUnitResultV1/task.json",
  "DesignUnitResultV1/decision-verified.json",
];

function decodePointer(pointer) {
  if (!pointer.startsWith("/")) throw new Error(`'${pointer}' is not a JSON Pointer`);
  return pointer.slice(1).split("/").map(token => token.replaceAll("~1", "/").replaceAll("~0", "~"));
}

/** The container of the last token of a pointer, which must already exist. */
function parentOf(document, pointer, name) {
  const tokens = decodePointer(pointer);
  let cursor = document;
  for (const token of tokens.slice(0, -1)) {
    if (cursor === null || typeof cursor !== "object" || !(token in cursor)) {
      throw new Error(`${name}: ${pointer} does not resolve in its base document`);
    }
    cursor = cursor[token];
  }
  return { container: cursor, key: tokens.at(-1) };
}

function applyCase(base, test) {
  const document = structuredClone(base);
  for (const [pointer, value] of Object.entries(test.set ?? {})) {
    const { container, key } = parentOf(document, pointer, test.name);
    container[key] = value;
  }
  for (const pointer of test.unset ?? []) {
    const { container, key } = parentOf(document, pointer, test.name);
    if (!(key in container)) throw new Error(`${test.name}: ${pointer} is absent, so unset changes nothing`);
    if (Array.isArray(container)) container.splice(Number(key), 1);
    else delete container[key];
  }
  if (isDeepStrictEqual(document, base)) throw new Error(`${test.name}: the case does not change its base`);
  return document;
}

/** The examples of the corpus, keyed `<root>/<file>`, in a stable order. */
export async function loadExamples() {
  const examples = new Map();
  for (const root of ROOTS) {
    const files = (await readdir(path.join(corpusRoot, root))).filter(file => file.endsWith(".json")).sort();
    if (files.length === 0) throw new Error(`${root}: no example`);
    for (const file of files) {
      const key = `${root}/${file}`;
      examples.set(key, JSON.parse(await readFile(path.join(corpusRoot, key), "utf8")));
    }
  }
  for (const key of REQUIRED_EXAMPLES) {
    if (!examples.has(key)) throw new Error(`missing required example ${key}`);
  }
  return examples;
}

/**
 * The published data documents under design-units/ that a case can take as its
 * base, keyed by their path under design-units/, with their root model.
 */
export async function loadPublishedBases() {
  const bases = new Map();
  for (const data of DATA_MODULES.filter(entry => entry.published?.startsWith("design-units/"))) {
    bases.set(data.published.slice("design-units/".length), {
      model: data.model,
      document: JSON.parse(await readFile(path.join(projectRoot, data.source), "utf8")),
    });
  }
  return bases;
}

export async function loadCorpus() {
  const examples = await loadExamples();
  const published = await loadPublishedBases();

  // Every example is valid on every arm, and is its own case.
  const cases = [...examples].map(([key, document]) => ({
    name: key,
    model: key.split("/")[0],
    valid: true,
    csharpValid: true,
    document,
    csharpDocument: document,
  }));

  const variants = JSON.parse(await readFile(path.join(corpusRoot, "cases.json"), "utf8"));
  for (const test of variants) {
    if (typeof test.name !== "string" || typeof test.valid !== "boolean" || typeof test.rule !== "string") {
      throw new Error(`malformed case ${JSON.stringify(test)}`);
    }
    if (test.csharp !== undefined && (test.csharp !== "accepts" || test.valid)) {
      throw new Error(`${test.name}: csharp may only record that C# accepts a document the schema rejects`);
    }
    if (test.csharpDrops !== undefined && (test.csharp !== "accepts" || !Array.isArray(test.csharpDrops))) {
      throw new Error(`${test.name}: csharpDrops lists the members that C# accepts and then omits on write`);
    }
    const base = examples.get(test.base) ?? published.get(test.base)?.document;
    if (base === undefined) throw new Error(`${test.name}: unknown base ${test.base}`);
    const document = applyCase(base, test);
    cases.push({
      name: test.name,
      model: examples.has(test.base) ? test.base.split("/")[0] : published.get(test.base).model,
      valid: test.valid,
      csharpValid: test.valid || test.csharp === "accepts",
      rule: test.rule,
      document,
      // What the C# arm writes back: the document without the members it drops.
      csharpDocument: test.csharpDrops === undefined
        ? document
        : applyCase(document, { name: test.name, unset: test.csharpDrops }),
    });
  }

  if (!cases.some(test => test.valid) || !cases.some(test => !test.valid)) {
    throw new Error("the corpus needs accepted and rejected cases");
  }
  if (new Set(cases.map(test => test.name)).size !== cases.length) throw new Error("duplicate case names");
  return cases;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  console.log(JSON.stringify(await loadCorpus()));
}
