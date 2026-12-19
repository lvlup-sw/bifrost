import { cp, rm } from "node:fs/promises";

const source = new URL("../../src/Bifrost.Platform.Contracts/", import.meta.url);
const target = new URL("../", import.meta.url);
for (const [from, to] of [["dist/", "dist/platform/"], ["schemas/", "schemas/platform/"],
  ["fixtures/service-definition-v4/cases.json", "dist/platform/fixtures/service-definition-v4/cases.json"]]) {
  const destination = new URL(to, target);
  await rm(destination, { recursive: true, force: true });
  await cp(new URL(from, source), destination, { recursive: true });
}
