import { Ajv2020 } from "ajv/dist/2020.js";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import * as workflow from "@lvlup-sw/bifrost-contracts/workflow";
import * as platform from "@lvlup-sw/bifrost-contracts/platform";

test("the workflow entry point exposes each bundled platform export", () => {
  assert.deepEqual(Object.keys(workflow), Object.keys(platform));
  for (const key of Object.keys(platform)) assert.equal(workflow[key], platform[key]);
});

test("each design-unit document matches the platform build", async () => {
  const source = path => readFile(new URL(`../../src/Bifrost.Platform.Contracts/dist/design-units/${path}`, import.meta.url));
  const packaged = path => readFile(new URL(import.meta.resolve(`@lvlup-sw/bifrost-contracts/design-units/${path}`)));
  const index = await source("index.json");
  assert.deepEqual(await packaged("index.json"), index);
  const { cases, examples } = JSON.parse(index);
  for (const { path } of [...cases, ...examples]) {
    assert.deepEqual(await packaged(path), await source(path), path);
  }
});

test("a non-CLR reader validates payment case tags, versions and exact payloads", async () => {
  const fixture = JSON.parse(await readFile(new URL("./payment-union.json", import.meta.url), "utf8"));
  const fields = new Map([
    ["authorized", "authorizationId"],
    ["declined", "reason"],
    ["requires-review", "reviewId"],
  ]);
  const validate = new Ajv2020().compile({
    oneOf: [...fields].map(([tag, field]) => ({
      type: "object",
      additionalProperties: false,
      required: ["version", "tag", "schema", "value"],
      properties: {
        version: { const: 1 },
        tag: { const: tag },
        schema: { const: "payment." + tag + ".v1" },
        value: {
          type: "object",
          additionalProperties: false,
          required: [field],
          properties: { [field]: { type: "string", pattern: "\\P{White_Space}" } },
        },
      },
    })),
  });

  const read = decision => {
    if (!validate(decision)) throw new Error(JSON.stringify(validate.errors));
    return decision.value[fields.get(decision.tag)];
  };

  assert.deepEqual(fixture.valid.map(read), ["auth-1", "insufficient-funds", "review-1"]);
  assert.deepEqual(fixture.nonBlank.map(read), ["\uFEFF"]);
  assert.equal(read(fixture.retained.decision), "auth-42");
  for (const invalid of fixture.invalid) assert.throws(() => read(invalid), Error);
});
