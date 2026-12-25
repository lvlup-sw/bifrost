import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";

const manifest = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));

test("the SDK is private until the npm publisher is ready", () => {
  assert.equal(manifest.name, "@lvlup-sw/bifrost");
  assert.equal(manifest.private, true);
  assert.equal(manifest.license, "Apache-2.0");
});

test("the SDK runs on Node 22 or 24, and the test runtime is one of them", () => {
  assert.equal(manifest.engines.node, "^22.12.0 || ^24.0.0");
  const major = Number(process.versions.node.split(".")[0]);
  assert.ok(major === 22 || major === 24, `Node ${process.versions.node} is not a supported runtime`);
});

test("the SDK takes its types and validators from the contracts package of this tree", async () => {
  assert.equal(manifest.dependencies["@lvlup-sw/bifrost-contracts"], "file:..");
  const contracts = JSON.parse(await readFile(new URL("../../package.json", import.meta.url), "utf8"));
  const resolved = JSON.parse(await readFile(new URL(import.meta.resolve("@lvlup-sw/bifrost-contracts/platform")).pathname.replace(/dist\/platform\/index\.js$/, "package.json"), "utf8"));
  assert.equal(resolved.name, "@lvlup-sw/bifrost-contracts");
  assert.equal(resolved.version, contracts.version);
  assert.equal(manifest.dependencies.zod, JSON.parse(await readFile(new URL("../package-lock.json", import.meta.url), "utf8")).packages["node_modules/zod"].version);
});
