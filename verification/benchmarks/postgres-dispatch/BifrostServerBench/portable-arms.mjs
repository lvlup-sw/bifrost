// The TypeScript worker of the `tsworker` arm of BifrostServerBench.
//
//   node portable-arms.mjs '<options>'
//
// The options are one JSON object: `serverUrl`, `contracts` (the job contracts that the published program pins).
// The worker serves the jobs `add` and `twice` of the portable program, writes {"event":"listening","url":...} as one
// line, and stops when its standard input closes. It needs the built SDK in contracts/sdk/dist and Node 22 or 24.
import { typedJobs } from "./portable-jobs.mjs";
import * as sdk from "../../../../contracts/sdk/dist/index.js";

const options = JSON.parse(process.argv[2] ?? "{}");

/** The job functions. Each one adds to the count and returns the state of the program. */
const behaviours = {
  add: (input) => ({ count: input.count + 1, tags: [] }),
  twice: (input) => ({ count: input.count * 2, tags: [] }),
};

const worker = sdk.createWorker({
  deploymentName: "bench-ts-worker",
  jobs: options.signed ? typedJobs(options.contracts) : options.contracts.map((contract) => ({ contract, run: async (input) => behaviours[contract.jobName](input) })),
  serverUrl: options.serverUrl,
  sessions: !options.signed,
  ...(options.signed ? {transport:{signingKey:new Uint8Array(32).fill(19),signingKeyId:"bench"}} : {}),
});
const url = await worker.listen();
process.stdout.write(JSON.stringify({ event: "listening", url: url.href }) + "\n");
process.stdin.resume();
process.stdin.on("end", async () => {
  await worker.close();
  process.exit(0);
});
