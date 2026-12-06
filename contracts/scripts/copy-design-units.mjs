import { cp, rm } from "node:fs/promises";

const source = new URL(".", import.meta.resolve("@lvlup-sw/strategos-contracts/design-units/index.json"));
const target = new URL("../dist/design-units/", import.meta.url);
await rm(target, { recursive: true, force: true });
await cp(source, target, { recursive: true });
