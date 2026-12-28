import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { packSdk, publishableManifest } from "../../../eng/release/pack-sdk.mjs";

const manifest = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));

test("the source manifest is private, and only the release pack makes a publishable one", () => {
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

test("the release manifest has the product version and an exact contracts dependency", async () => {
  const contracts = JSON.parse(await readFile(new URL("../../package.json", import.meta.url), "utf8"));
  const published = publishableManifest(manifest, "4.2.0-rc.1", contracts.version);
  assert.equal(published.version, "4.2.0-rc.1");
  assert.equal(published.private, undefined);
  assert.equal(published.dependencies["@lvlup-sw/bifrost-contracts"], contracts.version);
  assert.equal(published.scripts, undefined);
  assert.equal(published.devDependencies, undefined);
  assert.equal(published.license, "Apache-2.0");
  assert.throws(() => publishableManifest(manifest, "4.2.0", "^0.31.0"), /exact versions/);
  assert.throws(() => publishableManifest(manifest, "latest", "0.31.0"), /exact versions/);
});

function checkPackedExports(names, packed) {
  for (const entry of [".","./fetch","./controller","./cloudflare"]) {
    for (const kind of ["types","default"]) {
      const path = packed.exports[entry][kind];
      assert.ok(names.includes("package/"+path.slice(2)), path);
    }
  }
}

test("the offline pack makes one archive that carries the licence, the notice and no link to this tree", async () => {
  const contracts = JSON.parse(await readFile(new URL("../../package.json", import.meta.url), "utf8"));
  const root = fileURLToPath(new URL("../../../", import.meta.url));
  const out = mkdtempSync(join(tmpdir(), "bifrost-sdk-test-"));
  try {
    packSdk(root, "4.2.0-rc.1", out);
    const archive = join(out, "lvlup-sw-bifrost-4.2.0-rc.1.tgz");
    const read = (name) => execFileSync("tar", ["-xzOf", archive, `package/${name}`]);
    const packed = JSON.parse(read("package.json").toString("utf8"));
    assert.equal(packed.version, "4.2.0-rc.1");
    assert.equal(packed.dependencies["@lvlup-sw/bifrost-contracts"], contracts.version);
    assert.equal(packed.private, undefined);
    assert.ok(read("LICENSE").equals(await readFile(new URL("../../../LICENSE-APACHE", import.meta.url))));
    assert.ok(read("NOTICE").length > 0);
    const names = execFileSync("tar", ["-tzf", archive], { encoding: "utf8" }).split("\n");
    checkPackedExports(names, packed);
    assert.ok(!names.some((name) => name.startsWith("package/node_modules/") || name.startsWith("package/test/") || name.startsWith("package/src/")));
  } finally {
    rmSync(out, { recursive: true, force: true });
  }
});
