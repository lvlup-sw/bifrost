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
