import { writeFile } from "node:fs/promises";
import { samples } from "./samples.mjs";

/** Rewrites the golden documents and their digests. Review the diff before you commit it. */
async function main() {
  const digests = {};
  for (const [name, program] of Object.entries(samples())) {
    digests[name] = program.digest;
    await writeFile(new URL(`./golden/${name}.json`, import.meta.url), program.text + "\n");
  }
  await writeFile(new URL("./golden/digests.json", import.meta.url), JSON.stringify(digests, null, 2) + "\n");
}

await main();
