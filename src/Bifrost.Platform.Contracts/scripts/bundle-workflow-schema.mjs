// =============================================================================
// bundle-workflow-schema.mjs — T17 / T23 workflow IR schema bundler (#50/#53).
//
// The json-schema emitter writes one document per model. For the equivalence
// gate (T23) a fixture must validate against the *whole* workflow IR as a
// single self-contained document. This script walks the per-model schemas
// reachable from WorkflowDefinitionV1, inlines them under $defs, rewrites every
// cross-file `$ref` (`Foo.json` → `#/$defs/Foo`), and writes one bundled
// document with a stable `$id`:
//
//   schemas/workflow-definition-v1.schema.json
//
// Run by scripts/contracts-codegen.sh after `tsp compile`, so the bundle is
// emitter-owned and covered by the codegen-guard diff.
//
// The script fails closed. It stops when a reachable document is a contract
// family (scripts/bundle-families.mjs), when a reference points into a family
// (`<Family>.json#/$defs/<Member>`) or into a fragment of any document, and
// when a referenced document does not exist. It does not inline a family, so
// without these checks the bundle would keep a reference that resolves to
// nothing and a fixture would validate against less than the whole IR.
//
// Usage:  node scripts/bundle-workflow-schema.mjs [schema-dir] [out-path]
//         (defaults: ../schemas/json-schema and
//          ../schemas/workflow-definition-v1.schema.json)
// =============================================================================

import { readFile, writeFile, readdir } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";

const ROOT = "WorkflowDefinitionV1";
const STABLE_ID =
  "https://schemas.levelup.software/bifrost/workflow-definition-v1.schema.json";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const schemaDir = process.argv[2]
  ? path.resolve(process.argv[2])
  : path.join(projectRoot, "schemas", "json-schema");
const outPath = process.argv[3]
  ? path.resolve(process.argv[3])
  : path.join(projectRoot, "schemas", "workflow-definition-v1.schema.json");
const FAMILY_KEY = "x-bifrost-family-v1";
const PLAIN_REF = /^[A-Za-z_][A-Za-z0-9_]*\.json$/;

class BundleError extends Error {}

// Use `definitions` (not `$defs`) as the local store: it is the keyword the
// broadest set of validators — including NJsonSchema, the in-repo C# validator
// behind the equivalence gate (T23) — resolve `#/definitions/*` against
// reliably, including sibling references inside a discriminated-union arm.
const DEFS_KEY = "definitions";

/** Rewrite every `<Name>.json` $ref to a local `#/definitions/<Name>` pointer. */
function rewriteRefs(node) {
  if (Array.isArray(node)) {
    return node.map(rewriteRefs);
  }
  if (node && typeof node === "object") {
    const out = {};
    for (const [k, v] of Object.entries(node)) {
      if (k === "$ref" && typeof v === "string" && v.endsWith(".json")) {
        out.$ref = `#/${DEFS_KEY}/${path.basename(v, ".json")}`;
      } else {
        out[k] = rewriteRefs(v);
      }
    }
    return out;
  }
  return node;
}

/**
 * Collect the set of document names reachable via $ref from a starting doc.
 * A reference that is not a plain `<Name>.json` stops the script, because the
 * bundle cannot inline it.
 */
function collectRefs(node, acc, owner) {
  if (Array.isArray(node)) {
    node.forEach((n) => collectRefs(n, acc, owner));
  } else if (node && typeof node === "object") {
    for (const [k, v] of Object.entries(node)) {
      if (k !== "$ref") {
        collectRefs(v, acc, owner);
      } else if (typeof v !== "string" || !PLAIN_REF.test(v)) {
        throw new BundleError(
          `${owner}.json refers to ${JSON.stringify(v)}. The workflow bundle inlines only whole documents, ` +
            "and a contract family or a fragment is not one.");
      } else {
        acc.add(path.basename(v, ".json"));
      }
    }
  }
}

/** Reads one document. A missing document or a contract family stops the script. */
async function loadSchema(name, available) {
  if (!available.has(name)) {
    throw new BundleError(`${name}.json is reachable from ${ROOT} but does not exist in ${schemaDir}`);
  }
  const document = JSON.parse(await readFile(path.join(schemaDir, `${name}.json`), "utf8"));
  if (FAMILY_KEY in document) {
    throw new BundleError(
      `${name}.json is the contract family ${JSON.stringify(document[FAMILY_KEY])} and is reachable from ${ROOT}. ` +
        "The workflow bundle does not inline a family.");
  }
  return document;
}

// Transitive closure of everything reachable from the root.
//
// Build definitions (drop per-doc $schema/$id; rewrite refs to local pointers).
//
// Inline the root schema's body at the top level (rather than a bare `$ref`
// root) so validators resolve `#/definitions/*` against this document without
// a separate registration step. The root's own definition is also retained
// under definitions for completeness.
async function main() {
  const available = new Set(
    (await readdir(schemaDir))
      .filter((f) => f.endsWith(".json"))
      .map((f) => path.basename(f, ".json")),
  );
  if (!available.has(ROOT)) {
    console.error(`bundle: root ${ROOT}.json not found in ${schemaDir} (did tsp compile run?)`);
    process.exit(1);
  }

  const reachable = new Set([ROOT]);
  const queue = [ROOT];
  while (queue.length > 0) {
    const name = queue.shift();
    const doc = await loadSchema(name, available);
    const refs = new Set();
    collectRefs(doc, refs, name);
    for (const ref of refs) {
      if (!reachable.has(ref)) {
        reachable.add(ref);
        queue.push(ref);
      }
    }
  }

  const defs = {};
  for (const name of [...reachable].sort()) {
    const doc = rewriteRefs(await loadSchema(name, available));
    delete doc.$schema;
    delete doc.$id;
    defs[name] = doc;
  }

  const rootBody = defs[ROOT];

  const bundle = {
    $schema: "https://json-schema.org/draft/2020-12/schema",
    $id: STABLE_ID,
    ...rootBody,
    [DEFS_KEY]: defs,
  };

  await writeFile(outPath, JSON.stringify(bundle, null, 4) + "\n", "utf8");
  console.log(`bundle: wrote ${outPath} (${reachable.size} definitions)`);
}

main().catch((err) => {
  console.error(err instanceof BundleError ? `bundle: ${err.message}` : err);
  process.exit(1);
});
