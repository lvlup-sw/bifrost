// A loopback gateway calls a private workerd service. One SQLite namespace
// supplies the replay guard. No provider credentials or public routes are used.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const options = JSON.parse(process.argv[2]);
// One fixed shard count per disposable deployment. Never remap an active receipt.
const sharded = process.env.BIFROST_BENCH_REPLAY === "16";
const directory = await mkdtemp(join(tmpdir(), "bifrost-fetch-arm-"));
let server;
try {
  execFileSync("esbuild", [
    "--bundle", "--platform=neutral", "--format=esm", "--minify", "--external:node:crypto",
    "--external:node:buffer", "--outfile=" + join(directory, "handler.mjs"),
  ], {
    cwd: fileURLToPath(new URL("../../../../contracts/sdk", import.meta.url)),
    input: `
      import { createFetchHandler } from "./dist/fetch.js";
      import { reserveFetchAttempt } from "./dist/cloudflare.js";
      import { typedJobs } from "../../verification/benchmarks/postgres-dispatch/BifrostServerBench/portable-jobs.mjs";
      const jobs = typedJobs(${JSON.stringify(options.contracts)});
      export class Replay {
        constructor(ctx) { this.ctx=ctx; }
        async fetch(request) {
          const [key, until] = await request.json();
          return Response.json(await reserveFetchAttempt(this.ctx.storage,key,until));
        }
      }
      let handler;
      export default {
        fetch(request,env) {
          handler ??= createFetchHandler({
            tenant:${JSON.stringify(options.tenant)}, deploymentName:"bench-fetch", jobs,
            transport:{signingKey:new Uint8Array(32).fill(19),signingKeyId:"bench"},
            async reserveAttempt(key,until) {
              const guard=env.REPLAY.get(env.REPLAY.idFromName("bench" + key.slice(0,${sharded ? 1 : 0})));
              const response=await guard.fetch("http://guard/",{method:"POST",body:JSON.stringify([key,until])});
              if(!response.ok)throw new Error("guard unavailable");
              return await response.json();
            }
          });
          return handler.fetch(request).then(r=>{
            if(!r.ok) console.warn("Fetch attempt refused",r.status);
            return r;
          });
        }
      };
    `,
    stdio: ["pipe","inherit","inherit"],
  });
  await writeFile(join(directory,"bench.capnp"),`
    using Workerd = import "/workerd/workerd.capnp";
    const config :Workerd.Config = (
      sockets=[(name="loopback",address="127.0.0.1:0",http=(),service="bridge")],
      services=[
        (name="bridge",worker=(compatibilityDate="2026-12-01",
          modules=[(name="bridge.mjs",esModule="export default {fetch(r,env){return env.WORKER.fetch(r)}};")],
          bindings=[(name="WORKER",service="job")])),
        (name="job",worker=(compatibilityDate="2026-12-01",
          modules=[(name="handler.mjs",esModule=embed "handler.mjs")],
          durableObjectNamespaces=[(className="Replay",uniqueKey="bench-replays",enableSql=true)],
          durableObjectStorage=(localDisk="store"),
          bindings=[(name="REPLAY",durableObjectNamespace=(className="Replay"))])),
        (name="store",disk=(path=".",writable=true))
      ]);
  `);
  server=spawn("workerd",["serve","bench.capnp","--control-fd","3"],{
    cwd:directory,stdio:["ignore","inherit","inherit","pipe"],
  });
  const closed=once(server,"exit");
  const events=createInterface({input:server.stdio[3]});
  const [message]=await Promise.race([once(events,"line"),closed.then(()=>{throw new Error("workerd stopped");})]);
  const port=JSON.parse(message).port;
  if (!Number.isInteger(port) || port <= 0) throw new Error("No private port.");
  const {size:bytes}=await stat(join(directory,"handler.mjs"));
  console.log(JSON.stringify({bytes,url:"http://127.0.0.1:"+port+"/", pid:server.pid}));
  process.stdin.resume();
  await Promise.race([once(process.stdin,"end"),closed]);
  if(server.exitCode===null && server.signalCode===null) server.kill();
  await closed;
} finally {
  if(server && server.exitCode===null && server.signalCode===null) server.kill();
  await rm(directory,{recursive:true,force:true});
}
