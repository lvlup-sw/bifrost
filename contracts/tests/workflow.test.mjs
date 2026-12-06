import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import * as workflow from "@lvlup-sw/bifrost-contracts/workflow";
import * as strategos from "@lvlup-sw/strategos-contracts";

test("the workflow entry point exposes each Strategos export", () => {
  assert.deepEqual(Object.keys(workflow), Object.keys(strategos));
  for (const key of Object.keys(strategos)) assert.equal(workflow[key], strategos[key]);
});

test("each design-unit document matches the published Strategos corpus", async () => {
  const load = (name, path) => readFile(new URL(import.meta.resolve(`@lvlup-sw/${name}-contracts/design-units/${path}`)));
  const index = await load("strategos", "index.json");
  assert.deepEqual(await load("bifrost", "index.json"), index);
  const { cases, examples } = JSON.parse(index);
  for (const { path } of [...cases, ...examples]) {
    assert.deepEqual(await load("bifrost", path), await load("strategos", path), path);
  }
});
