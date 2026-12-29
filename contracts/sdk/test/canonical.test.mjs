import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { CanonicalFormError, canonicalDepthLimit, canonicalJson, canonicalProgram, programDigest, readProgram } from "../dist/index.js";

const fixture = async name => JSON.parse(await readFile(new URL(`./fixtures/canonical/${name}`, import.meta.url), "utf8"));
const sourceOf = entry => (entry.sourceHex === undefined ? entry.source : Uint8Array.from(Buffer.from(entry.sourceHex, "hex")));
const sha256 = text => createHash("sha256").update(text, "utf8").digest("hex");

/** Asserts that the action throws a canonical form error with the refusal. */
const refuses = (action, refusal, message) =>
  assert.throws(action, error => error instanceof CanonicalFormError && error.refusal === refusal, message);

const { cases } = await fixture("cases.json");
const shared = JSON.parse(
  await readFile(new URL(import.meta.resolve("@lvlup-sw/bifrost-contracts/fixtures/service-definition-v4/cases.json")), "utf8"),
);

/** Each pinned schema of a document, by id, after a check that its digest is the digest of its shape. */
const pinnedSchemas = document => {
  const pinned = new Map();
  for (const schema of document.schemas ?? []) {
    assert.equal(schema.digest, sha256(canonicalJson(schema.shape)), `${schema.id} states the digest of its shape`);
    pinned.set(schema.id, schema.digest);
  }
  return pinned;
};

function checkCanonicalCase(entry) {
  if (entry.refusal !== undefined) {
    refuses(() => canonicalProgram(sourceOf(entry)), entry.refusal, entry.id);
    return;
  }
  assert.equal(entry.digest, sha256(entry.canonical), `${entry.id} states a digest of its own bytes`);
  const program = canonicalProgram(sourceOf(entry));
  assert.equal(program.text, entry.canonical, entry.id);
  assert.equal(program.digest, entry.digest, entry.id);
  assert.deepEqual(program.bytes, new TextEncoder().encode(entry.canonical), entry.id);
  assert.equal(programDigest(program.bytes), entry.digest, entry.id);
  assert.equal(canonicalProgram(program.bytes).text, program.text, `${entry.id} is a fixed point`);
}

test("each canonical case gives the bytes and the digest that it states, or its refusal", () => {
  assert.ok(cases.length >= 30);
  for (const entry of cases) checkCanonicalCase(entry);
});

test("each shared format 4 fixture gives the bytes and the digest that it states", () => {
  assert.ok(shared.length >= 58, "the shared file holds a case for each document");
  assert.equal(new Set(shared.map(entry => entry.name)).size, shared.length, "each name is unique");
  for (const entry of shared) {
    assert.equal(typeof entry.valid, "boolean", entry.name);
    assert.match(entry.digest, /^[0-9a-f]{64}$/, entry.name);
    assert.equal(entry.digest, sha256(entry.canonical), `${entry.name} states a digest of its own bytes`);
    const fromValue = canonicalProgram(entry.document);
    assert.equal(fromValue.text, entry.canonical, `${entry.name} from a value`);
    assert.equal(fromValue.digest, entry.digest, `${entry.name} from a value`);
    const fromText = canonicalProgram(JSON.stringify(entry.document, null, 2));
    assert.equal(fromText.text, entry.canonical, `${entry.name} from a text`);
    assert.equal(fromText.digest, entry.digest, `${entry.name} from a text`);
  }
});

function checkReferences(entry, pinned, programs) {
  if (entry.root === "ServiceSchemaAdapterV4") {
    for (const side of ["source", "target"]) {
      assert.equal(entry.document[side].digest, pinned.get(entry.document[side].id), `${entry.name}: the ${side} schema is pinned`);
    }
  }
  for (const migration of (entry.document.workflows ?? []).flatMap(workflow => workflow.migrations ?? [])) {
    const source = programs.find(program => program.digest === migration.source.graphDigest);
    assert.ok(source, `${entry.name}: the run migration names a fixture program`);
    assert.ok(
      source.document.workflows.some(workflow => JSON.stringify(workflow.key) === JSON.stringify(migration.source.workflow)),
      `${entry.name}: the source program declares the source workflow`,
    );
  }
}

test("each digest inside a shared fixture is true", () => {
  const pinned = new Map();
  for (const entry of shared) {
    for (const [id, digest] of pinnedSchemas(entry.document)) {
      assert.equal(pinned.get(id) ?? digest, digest, `${entry.name}: ${id} has one digest`);
      pinned.set(id, digest);
    }
  }
  const programs = shared.filter(entry => entry.valid && entry.root === "ServiceDefinitionV4");
  for (const entry of shared) checkReferences(entry, pinned, programs);
  const broken = structuredClone(shared.find(entry => entry.document.schemas !== undefined).document);
  broken.schemas[0].digest = "0".repeat(64);
  assert.throws(() => pinnedSchemas(broken), "a false schema digest fails the check");
});

test("a reader built on JSON.parse fails the refusal cases, so the cases can catch it", () => {
  const broken = source => canonicalJson(JSON.parse(typeof source === "string" ? source : new TextDecoder().decode(source)));
  for (const id of ["duplicate-member", "duplicate-member-by-escape", "number-above-range", "number-fraction", "number-minus-zero"]) {
    const entry = cases.find(item => item.id === id);
    assert.doesNotThrow(() => broken(sourceOf(entry)), `${id} passes JSON.parse, so only the strict reader refuses it`);
  }
});

test("RFC 8785 writes each IEEE 754 test value in its published form", () => {
  const vectors = [
    ["0000000000000000", "0"],
    ["8000000000000000", "0"],
    ["0000000000000001", "5e-324"],
    ["8000000000000001", "-5e-324"],
    ["7fefffffffffffff", "1.7976931348623157e+308"],
    ["ffefffffffffffff", "-1.7976931348623157e+308"],
    ["4340000000000000", "9007199254740992"],
    ["c340000000000000", "-9007199254740992"],
    ["4430000000000000", "295147905179352830000"],
    ["44b52d02c7e14af5", "9.999999999999997e+22"],
    ["44b52d02c7e14af6", "1e+23"],
    ["44b52d02c7e14af7", "1.0000000000000001e+23"],
    ["444b1ae4d6e2ef4e", "999999999999999700000"],
    ["444b1ae4d6e2ef4f", "999999999999999900000"],
    ["444b1ae4d6e2ef50", "1e+21"],
    ["3eb0c6f7a0b5ed8c", "9.999999999999997e-7"],
    ["3eb0c6f7a0b5ed8d", "0.000001"],
    ["41b3de4355555553", "333333333.3333332"],
    ["41b3de4355555554", "333333333.33333325"],
    ["41b3de4355555555", "333333333.3333333"],
    ["41b3de4355555556", "333333333.3333334"],
    ["41b3de4355555557", "333333333.33333343"],
    ["becbf647612f3696", "-0.0000033333333333333333"],
    ["43143ff3c1cb0959", "1424953923781206.2"],
  ];
  for (const [bits, expected] of vectors) {
    const value = Buffer.from(bits, "hex").readDoubleBE(0);
    assert.equal(canonicalJson(value), expected, bits);
  }
  refuses(() => canonicalJson(Number.NaN), "number-form");
  refuses(() => canonicalJson(Number.POSITIVE_INFINITY), "number-form");
});

test("RFC 8785 writes its published example", () => {
  const source = JSON.parse(
    '{"numbers":[333333333.33333329,1E30,4.50,2e-3,0.000000000000000000000000001],' +
      '"string":"\\u20ac$\\u000F\\u000aA\'\\u0042\\u0022\\u005c\\\\\\"\\/","literals":[null,true,false]}',
  );
  assert.equal(
    canonicalJson(source),
    '{"literals":[null,true,false],"numbers":[333333333.3333333,1e+30,4.5,0.002,1e-27],"string":"€$\\u000f\\nA\'B\\"\\\\\\\\\\"/"}',
  );
});

test("a program value meets the same profile as a program text", () => {
  refuses(() => canonicalProgram({ a: 1.5 }), "number-form");
  refuses(() => canonicalProgram([-0]), "number-form");
  refuses(() => canonicalProgram({ a: 2 ** 53 }), "number-range");
  refuses(() => canonicalProgram({ a: "x\u0000" }), "nul");
  refuses(() => canonicalProgram({ "\ud800": 1 }), "unpaired-surrogate");
  refuses(() => canonicalProgram({ a: undefined }), "value-type");
  refuses(() => canonicalProgram({ a: new Date(0) }), "value-type");
  refuses(() => canonicalProgram([1, , 3]), "value-type");
  refuses(() => canonicalJson("\udc00"), "unpaired-surrogate");
  assert.equal(canonicalJson({ a: 1.5, b: "\u0000" }), '{"a":1.5,"b":"\\u0000"}', "the general form accepts what the program profile refuses");
});

test("a refusal names its location", () => {
  assert.throws(() => readProgram('{"a":[1,{"b":1,"b":2}]}'), { refusal: "duplicate-member", location: "offset 15" });
  assert.throws(() => canonicalProgram({ a: [1, { "b/c": 1.5 }] }), { refusal: "number-form", location: "/a/1/b~1c" });
});

test("the depth limit holds for a text and for a value", () => {
  const nested = depth => "[".repeat(depth) + "]".repeat(depth);
  assert.equal(canonicalProgram(nested(canonicalDepthLimit)).text, nested(canonicalDepthLimit));
  refuses(() => canonicalProgram(nested(canonicalDepthLimit + 1)), "depth");
  const value = depth => (depth === 0 ? [] : [value(depth - 1)]);
  assert.equal(canonicalProgram(value(canonicalDepthLimit - 1)).text, nested(canonicalDepthLimit));
  refuses(() => canonicalProgram(value(canonicalDepthLimit)), "depth");
});

test("the reader keeps __proto__ as an ordinary member", () => {
  const value = readProgram('{"__proto__":{"polluted":true}}');
  assert.equal(Object.getPrototypeOf(value), Object.prototype);
  assert.deepEqual(Object.keys(value), ["__proto__"]);
  assert.equal({}.polluted, undefined);
});
