// =============================================================================
// bundle-families.mjs — one JSON Schema document for each contract family.
//
// The json-schema emitter writes one document for each type. A namespace that
// carries `@family("<Name>")` (family.tsp) marks each type that it declares
// with the `x-bifrost-family-v1` extension. This script replaces the member
// documents of each family with one document, `<Name>.json`:
//
//   {
//     "$schema": "https://json-schema.org/draft/2020-12/schema",
//     "$id": "<Name>.json",
//     "$ref": "#/$defs/<Name>",
//     "x-bifrost-family-v1": "<Name>",
//     "$defs": { "<Member>": { ... }, ... }
//   }
//
// A family without a root type (`@family("<Name>", #{ root: false })`) has no
// `$ref`, and no member has the name of the family. The decorator checks that
// a family with a root type declares it, so a member with the family name is
// the root, and no member with that name means a family without a root.
//
// The members are sorted by name. A member loses its own `$schema`, `$id` and
// family extension. A reference between two members of the same family
// becomes `#/$defs/<Member>`. A reference into a family from any other
// document becomes `<Name>.json#/$defs/<Member>`. A document that refers to no
// family member is not written again, so its bytes do not change.
//
// The C# emitter (RecordEmitter.cs) and the Zod emitter (emit-zod.mjs) read
// the family document and write one C# file and one Zod module for it.
//
// Run by scripts/contracts-codegen.sh directly after `tsp compile`.
//
// Usage:  node scripts/bundle-families.mjs [schema-dir]
//         (default: ../schemas/json-schema)
// =============================================================================

import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const schemaDir = process.argv[2]
  ? path.resolve(process.argv[2])
  : path.join(projectRoot, "schemas", "json-schema");

const FAMILY_KEY = "x-bifrost-family-v1";
const FAMILY_NAME = /^[A-Z][A-Za-z0-9]*$/;
const PLAIN_REF = /^([A-Za-z_][A-Za-z0-9_]*)\.json$/;

class BundleError extends Error {}

function fail(message) {
  throw new BundleError(message);
}

/** True for a document that this script wrote: it has the family key and `$defs`. */
function isBundle(document) {
  return typeof document[FAMILY_KEY] === "string" && document.$defs !== undefined;
}

/**
 * Returns a copy of `node` in which each plain reference to a family member is
 * rewritten. `own` is the family of the document that holds `node`, or null.
 */
function rewriteRefs(node, familyOf, own) {
  if (Array.isArray(node)) {
    return node.map((item) => rewriteRefs(item, familyOf, own));
  }
  if (node === null || typeof node !== "object") {
    return node;
  }

  const out = {};
  for (const [key, value] of Object.entries(node)) {
    const match = key === "$ref" && typeof value === "string" ? PLAIN_REF.exec(value) : null;
    const family = match === null ? undefined : familyOf.get(match[1]);
    if (family === undefined) {
      out[key] = rewriteRefs(value, familyOf, own);
    } else if (family === own) {
      out[key] = `#/$defs/${match[1]}`;
    } else {
      out[key] = `${family}.json#/$defs/${match[1]}`;
    }
  }
  return out;
}

/** The JSON text the json-schema emitter writes: four spaces, no final newline. */
function serialize(document) {
  return JSON.stringify(document, null, 4);
}

async function main() {
  const files = (await readdir(schemaDir)).filter((file) => file.endsWith(".json")).sort();
  const documents = new Map();
  for (const file of files) {
    const text = await readFile(path.join(schemaDir, file), "utf8");
    documents.set(path.basename(file, ".json"), JSON.parse(text));
  }

  const familyOf = new Map();
  const families = new Map();
  for (const [name, document] of documents) {
    if (!(FAMILY_KEY in document) || isBundle(document)) {
      continue;
    }
    const family = document[FAMILY_KEY];
    if (typeof family !== "string" || !FAMILY_NAME.test(family)) {
      fail(`${name}.json: ${FAMILY_KEY} must be a PascalCase family name, got ${JSON.stringify(family)}`);
    }
    familyOf.set(name, family);
    if (!families.has(family)) {
      families.set(family, []);
    }
    families.get(family).push(name);
  }

  for (const [name, document] of documents) {
    if (familyOf.has(name)) {
      continue;
    }
    const rewritten = serialize(rewriteRefs(document, familyOf, null));
    if (rewritten !== serialize(document)) {
      await writeFile(path.join(schemaDir, `${name}.json`), rewritten, "utf8");
    }
  }

  const ordered = [...families.keys()].sort();
  for (const family of ordered) {
    const members = families.get(family);
    const defs = {};
    for (const member of [...members].sort()) {
      const { $schema, $id, [FAMILY_KEY]: marker, ...body } = documents.get(member);
      defs[member] = rewriteRefs(body, familyOf, family);
    }

    const bundle = {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      $id: `${family}.json`,
      ...(members.includes(family) ? { $ref: `#/$defs/${family}` } : {}),
      [FAMILY_KEY]: family,
      $defs: defs,
    };

    for (const member of members) {
      if (member !== family) {
        await rm(path.join(schemaDir, `${member}.json`));
      }
    }
    await writeFile(path.join(schemaDir, `${family}.json`), serialize(bundle), "utf8");
  }

  const summary = ordered.map((family) => `${family} (${families.get(family).length})`).join(", ");
  console.log(`bundle-families: ${ordered.length} family document(s)${ordered.length > 0 ? `: ${summary}` : ""}`);
}

main().catch((error) => {
  if (error instanceof BundleError) {
    console.error(`bundle-families: ${error.message}`);
    process.exit(1);
  }
  console.error(error);
  process.exit(1);
});
