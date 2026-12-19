import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { ServiceDefinitionV4Schema } from "@lvlup-sw/bifrost-contracts/platform";
import * as b from "../dist/index.js";
import { samples } from "./samples.mjs";

const golden = async name => readFile(new URL(`./golden/${name}`, import.meta.url), "utf8");
const digests = JSON.parse(await golden("digests.json"));

/** Gives every object in a document, depth first. */
const objects = (value, found = []) => {
  if (Array.isArray(value)) {
    value.forEach(item => objects(item, found));
  } else if (value !== null && typeof value === "object") {
    found.push(value);
    Object.values(value).forEach(item => objects(item, found));
  }
  return found;
};

test("each golden document equals the program that its sample authors", async () => {
  const programs = samples();
  assert.deepEqual(Object.keys(digests).sort(), Object.keys(programs).sort());
  for (const [name, program] of Object.entries(programs)) {
    assert.equal(program.text + "\n", await golden(`${name}.json`), `${name}: run npm run golden:write and review the diff`);
    assert.equal(program.digest, digests[name], name);
    assert.equal(b.canonicalProgram(program.text).digest, program.digest, `${name} is a fixed point`);
    assert.equal(ServiceDefinitionV4Schema.safeParse(JSON.parse(program.text)).success, true, `${name} is a valid format 4 document`);
    assert.equal("features" in JSON.parse(program.text), false, `${name}: v4.2.0 defines no feature, so the SDK never writes the member`);
  }
});

test("a golden document does not depend on the order of its sets or on the run", () => {
  const first = samples();
  const second = samples();
  const reversed = samples({ reverse: true });
  for (const name of Object.keys(first)) {
    assert.equal(second[name].text, first[name].text, name);
    assert.equal(reversed[name].text, first[name].text, `${name} with each set reversed`);
  }
});

test("the golden documents cover every step kind, route kind, expression kind, operator and value type", () => {
  const document = samples().orders.document;
  const steps = new Set(document.workflows.flatMap(workflow => workflow.steps.map(item => item.kind)));
  assert.deepEqual([...steps].sort(), ["Approval", "Branch", "Dispatch", "End", "Fork", "Join", "Loop", "Signal", "Sleep", "Step", "Subworkflow"]);
  const all = objects(document);
  const routes = new Set(all.filter(item => "label" in item).map(item => item.kind));
  assert.equal(routes.size, 14, [...routes].join());
  const kinds = new Set(all.map(item => item.kind));
  const expressionKinds = ["all", "any", "array", "binary", "field", "if", "literal", "member", "object", "text", "unary", "update"];
  assert.deepEqual(expressionKinds.filter(kind => !kinds.has(kind)), []);
  assert.equal(new Set(all.filter(item => "op" in item).map(item => item.op)).size, 12);
  const values = new Set(all.filter(item => item.kind === "literal").map(item => item.value.type));
  assert.deepEqual([...values].sort(), ["boolean", "decimal", "duration", "instant", "integer", "integer-string", "null", "string"]);
});

test("a program is frozen and leaves the author's values unfrozen", () => {
  const steps = [b.end("finish")];
  const program = b.defineService({
    serviceKey: "frozen",
    workflows: [b.defineWorkflow({ name: "w", version: 1, stateSchema: "s", entry: "finish", steps })],
  });
  assert.equal(Object.isFrozen(program.document.workflows[0].steps[0]), true);
  assert.equal(Object.isFrozen(steps[0]), false);
});

test("a pinned schema states the digest of its sorted shape", () => {
  const shape = { type: "object", closed: true, required: ["b", "a"], properties: { a: { type: "integer" }, b: { type: "string" } } };
  const pinned = b.schema("s.v1", shape);
  assert.deepEqual(pinned.shape.required, ["a", "b"]);
  assert.equal(pinned.digest, b.canonicalProgram({ ...shape, required: ["a", "b"] }).digest);
  assert.deepEqual(shape.required, ["b", "a"], "the author's shape does not change");
});

test("durations, instants and integers have one form", () => {
  assert.equal(b.milliseconds(0), "PT0S");
  assert.equal(b.milliseconds(250), "PT0.25S");
  assert.equal(b.milliseconds(1001), "PT1.001S");
  assert.equal(b.milliseconds(1500), "PT1.5S");
  assert.equal(b.milliseconds(86_400_000), "PT86400S");
  assert.equal(b.seconds(30), "PT30S");
  assert.equal(b.instant(new Date(Date.UTC(2027, 0, 1))), "2027-01-01T00:00:00.000Z");
  assert.equal(b.instant("2028-02-29T23:59:59.999Z"), "2028-02-29T23:59:59.999Z");
  assert.deepEqual(b.integerValue(2n ** 53n), { kind: "literal", value: { type: "integer-string", value: "9007199254740992" } });
  assert.deepEqual(b.integerValue(-5n), { kind: "literal", value: { type: "integer", value: -5 } });
  assert.deepEqual(b.toExpression(7), { kind: "literal", value: { type: "integer", value: 7 } });
});

test("a member read has one form", () => {
  const first = b.elementAt(b.read("arms"), 0);
  assert.deepEqual(b.memberOf(first, "state"), { kind: "member", operand: first, path: ["state"] });
  assert.deepEqual(b.memberOf(b.memberOf(first, "state"), "count"), b.memberOf(first, "state", "count"));
  assert.deepEqual(b.memberOf(b.read("child", "state"), "count"), b.read("child", "state", "count"));
  assert.deepEqual(b.memberOf(b.state(), "count"), b.state("count"));
});

test("authoring refuses what has no portable form", () => {
  const refuses = (action, pattern) => assert.throws(action, error => error instanceof b.AuthoringError && pattern.test(error.message));
  refuses(() => b.constant(1.5), /not an integer/);
  refuses(() => b.toExpression(-0), /not an integer/);
  refuses(() => b.decimalValue("1.50"), /not a canonical decimal/);
  refuses(() => b.milliseconds(-1), /milliseconds/);
  refuses(() => b.milliseconds(0.5), /milliseconds/);
  refuses(() => b.instant("2027-01-01T00:00:00Z"), /three fraction digits/);
  refuses(() => b.instant("2026-02-31T00:00:00.000Z"), /three fraction digits/);
  refuses(() => b.instant("2100-02-29T00:00:00.000Z"), /three fraction digits/);
  refuses(() => b.instant(new Date(Date.UTC(10000, 0, 1))), /three fraction digits/);
  refuses(() => b.decimalValue("0.00000000001"), /not a canonical decimal/);
  refuses(() => b.all(), /at least one operand/);
  refuses(() => b.text(), /at least one operand/);
  refuses(() => b.update(b.state()), /at least one assignment/);
  refuses(() => b.assign([], 1), /at least one segment/);
  refuses(() => b.state("a", ""), /not empty/);
  refuses(() => b.memberOf(b.state()), /at least one segment/);
  refuses(() => b.memberOf(b.state(), ""), /no segment is empty/);
  refuses(() => b.branch("x", { cases: [], otherwise: "y" }), /at least one case/);
  refuses(() => b.fork("x", { arms: [] }), /at least one arm/);
  refuses(() => b.defineWorkflow({ name: "w", version: 1, stateSchema: "s", entry: "a", steps: [b.end("a"), b.end("a")] }), /twice/);
  refuses(() => b.defineWorkflow({ name: "w", version: 1, stateSchema: "s", entry: "b", steps: [b.end("a")] }), /names step b/);
  refuses(() => b.defineWorkflow({ name: "w", version: 1, stateSchema: "s", entry: "a", steps: [b.step("a", { expression: b.state(), then: "gone" })] }), /names step gone/);
  refuses(() => b.defineWorkflow({ name: "w", version: 1, stateSchema: "s", entry: "a", steps: [b.join("a", { sources: ["x"] })] }), /names step x/);
  refuses(() => b.defineService({ serviceKey: "s", requiredCapabilities: ["a", "a"] }), /declared twice/);
  refuses(() => b.defineService({ serviceKey: "s", imports: [{ key: { name: "m", version: 1 }, digest: "a".repeat(64) }, { key: { name: "m", version: 1 }, digest: "b".repeat(64) }] }), /declared twice/);
  refuses(
    () => b.defineService({ serviceKey: "s", pools: [{ key: "p", ordering: "FirstInFirstOut", capacity: 0, perTenantConcurrency: 1, minimumCapacity: 0, maximumCapacity: 1 }] }),
    /not a valid format 4 document[\s\S]*\/pools\/0\/capacity/,
  );
  refuses(() => b.defineService({ serviceKey: "not valid!" }), /serviceKey/);
});

test("a step leaves an absent member out, and a sleep never carries a timeout", () => {
  const sleeping = b.sleep("nap", { duration: b.durationValue(b.seconds(1)), timeout: b.seconds(5), then: "next" });
  assert.equal("timeout" in sleeping, false);
  const local = b.step("only", { expression: b.state() });
  assert.deepEqual(local, { kind: "Step", key: "only", routes: [], expression: { kind: "field", input: "state", path: [] } });
  const waiting = b.dispatch("d", { job: { name: "j", version: 1 }, ifSuperseded: {} });
  assert.deepEqual(waiting.routes, [{ kind: "Superseded", label: "superseded" }]);
  assert.deepEqual(waiting.dispatch, { job: { name: "j", version: 1 } });
});
