#!/usr/bin/env node
// Packs @lvlup-sw/bifrost at the product version, with an exact dependency on the contracts package.
// The source manifest stays private and links the contracts of this tree, so nothing publishes it by accident.
// This script writes the publishable manifest into a staging folder and packs that folder.
import { execFileSync } from "node:child_process";
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const exactVersion = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9a-z-]+(\.[0-9a-z-]+)*)?$/;

export function publishableManifest(source, version, contractsVersion) {
  if (!exactVersion.test(version) || !exactVersion.test(contractsVersion)) {
    throw new Error("The product version and the contracts version must be exact versions.");
  }
  const { private: _private, scripts: _scripts, devDependencies: _devDependencies, ...rest } = source;
  return {
    ...rest,
    version,
    files: ["dist", "NOTICE"],
    publishConfig: { access: "public", provenance: true },
    dependencies: { ...source.dependencies, "@lvlup-sw/bifrost-contracts": contractsVersion },
  };
}

export function packSdk(root, version, destination, contractsVersion) {
  const sdk = join(root, "contracts", "sdk");
  const source = JSON.parse(readFileSync(join(sdk, "package.json"), "utf8"));
  const contracts = JSON.parse(readFileSync(join(root, "contracts", "package.json"), "utf8"));
  if (!existsSync(join(sdk, "dist", "index.js"))) {
    throw new Error("Build contracts/sdk before it is packed.");
  }
  const stage = mkdtempSync(join(tmpdir(), "bifrost-sdk-"));
  try {
    cpSync(join(sdk, "dist"), join(stage, "dist"), { recursive: true });
    copyFileSync(join(sdk, "README.md"), join(stage, "README.md"));
    copyFileSync(join(root, "LICENSE-APACHE"), join(stage, "LICENSE"));
    copyFileSync(join(root, "NOTICE"), join(stage, "NOTICE"));
    writeFileSync(join(stage, "package.json"), JSON.stringify(publishableManifest(source, version, contractsVersion ?? contracts.version), null, 2) + "\n");
    mkdirSync(destination, { recursive: true });
    execFileSync("npm", ["pack", "--ignore-scripts", "--loglevel=error", "--pack-destination", resolve(destination)], { cwd: stage, stdio: ["ignore", "ignore", "inherit"] });
  } finally {
    rmSync(stage, { recursive: true, force: true });
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  const [version, destination, contractsVersion] = process.argv.slice(2);
  if (!version || !destination) {
    console.error("Usage: pack-sdk.mjs VERSION DESTINATION [CONTRACTS_VERSION]");
    process.exit(2);
  }
  packSdk(resolve(dirname(fileURLToPath(import.meta.url)), "..", ".."), version, destination, contractsVersion);
}
