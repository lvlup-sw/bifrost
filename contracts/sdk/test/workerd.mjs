// Local private binding conformance. Uses only loopback and a disposable directory.
import assert from "node:assert/strict";
import {execFileSync, spawn} from "node:child_process";
import {mkdir, mkdtemp, readFile, rm, writeFile} from "node:fs/promises";
import {once} from "node:events";
import {createInterface} from "node:readline";
import {setTimeout as delay} from "node:timers/promises";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {fileURLToPath} from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const temp = await mkdtemp(join(tmpdir(),"bifrost-workerd-"));
try {
  const bundle = (entry, output, input) => execFileSync("esbuild", [
    ...entry, "--bundle", "--format=esm", "--platform=neutral", "--minify",
    "--external:node:crypto", "--external:node:buffer", "--external:node:assert/strict",
    "--outfile="+join(temp,output+".mjs"),"--metafile="+join(temp,output+".json"),
  ], {cwd:root, input, stdio:["pipe","inherit","inherit"]});
  bundle(["dist/fetch.js"],"core");
  const meta = JSON.parse(await readFile(join(temp,"core.json"),"utf8"));
  for (const name of Object.keys(meta.inputs)) {
    assert.doesNotMatch(name,/^dist\/(client|transport|worker|authoring|expressions|index)\.js$/);
  }
  for (const item of Object.values(meta.outputs).flatMap(value=>value.imports)) {
    assert.ok(["node:crypto","node:buffer"].includes(item.path), item.path);
  }
  bundle([], "handler", 'export {default} from "./test/fixtures/fetch.mjs";');
  bundle([], "caller", `
    import {exercise,binding} from "./test/fixtures/fetch.mjs";
    export default {async test(_,env){await exercise(request=>env.HANDLER.fetch(request),binding);}};
  `);
  bundle([], "lifecycle", `
    import assert from "node:assert/strict";
    import {capture,exercise,memory,rotate} from "./test/fixtures/controller.mjs";
    export class Host {
      constructor(ctx){this.ctx=ctx;}
      async fetch(req) {
        const name=new URL(req.url).pathname;
        if(name.startsWith("/replay-")) return Response.json(await capture(name==="/replay-cloud",this.ctx.storage));
        if(name.startsWith("/rotate-")) await rotate(name==="/rotate-cloud",this.ctx.storage);
        else await exercise(name==="/cloud",this.ctx.storage);
        return new Response("ok");
      }
      async alarm(){}
    }
    export default {async test(_,env){
      const expected=await capture(false,memory());
      for (const target of ["portable","cloud"]) {
        const response=await env.HOST.get(env.HOST.idFromName(target)).fetch("https://local/"+target);
        if (await response.text()!=="ok") throw new Error("controller test failed");
        const rotation="rotate-"+target;
        const advanced=await env.HOST.get(env.HOST.idFromName(rotation)).fetch("https://local/"+rotation);
        assert.equal(await advanced.text(),"ok");
        const replay="replay-"+target;
        const actual=await env.HOST.get(env.HOST.idFromName(replay)).fetch("https://local/"+replay);
        assert.deepEqual(await actual.json(),expected);
      }
    }};
  `);
  await writeFile(join(temp,"binding.capnp"),`
    using Workerd = import "/workerd/workerd.capnp";
    const config :Workerd.Config = (services=[
      (name="test",worker=(compatibilityDate="2026-12-01",
        modules=[(name="caller.mjs",esModule=embed "caller.mjs")],bindings=[(name="HANDLER",service="handler")])),
      (name="controller",worker=(compatibilityDate="2026-12-01",
        modules=[(name="lifecycle.mjs",esModule=embed "lifecycle.mjs")],
        durableObjectNamespaces=[(className="Host",uniqueKey="lifecycle-test",enableSql=true)],
        durableObjectStorage=(inMemory=void),
        bindings=[(name="HOST",durableObjectNamespace=(className="Host"))])),
      (name="handler",worker=(compatibilityDate="2026-12-01",
        modules=[(name="handler.mjs",esModule=embed "handler.mjs")]))]);
  `);
  execFileSync("workerd",["test","binding.capnp"],{cwd:temp,stdio:"inherit",timeout:60_000});
  await restart(bundle);
} finally {
  await rm(temp,{recursive:true,force:true});
}

// Reopen the same private SQLite directory after abrupt process loss, including
// one real alarm firing after the independent probe repaired a discarded timer.
async function restart(bundle) {
  await mkdir(join(temp,"store"));
  bundle([], "restart", `
    export {RestartHost} from "./test/fixtures/controller.mjs";
    export default {fetch(request,env) {
      return env.HOST.get(env.HOST.idFromName("restart")).fetch(request);
    }};
  `);
  await writeFile(join(temp,"restart.capnp"),`
    using Workerd = import "/workerd/workerd.capnp";
    const config :Workerd.Config = (
      sockets=[(name="local",address="127.0.0.1:0",http=(),service="test")],
      services=[
        (name="store",disk=(path="store",writable=true)),
        (name="test",worker=(compatibilityDate="2026-12-01",
          modules=[(name="restart.mjs",esModule=embed "restart.mjs")],
          durableObjectNamespaces=[(className="RestartHost",uniqueKey="restart-test",enableSql=true)],
          durableObjectStorage=(localDisk="store"),
          bindings=[(name="HOST",durableObjectNamespace=(className="RestartHost"))]))]);
  `);
  let installed;
  for (const action of ["accept","resume","repair"]) {
    installed = await runRestartStep(action, installed);
  }
  console.log("workerd [ PASS ] SQLite restart and alarm repair");
}

async function runRestartStep(action, installed) {
  const child = spawn("workerd",["serve","restart.capnp","--control-fd","3"],{
    cwd:temp,env:{PATH:process.env.PATH,HOME:temp},stdio:["ignore","inherit","inherit","pipe"],
  });
  const exited = once(child,"exit");
  const control = createInterface({input:child.stdio[3]});
  const signal = AbortSignal.timeout(20_000);
  try {
    const [message] = await Promise.race([once(control,"line",{signal}),
      exited.then(()=>{ throw new Error("Restart Worker exited before readiness."); })]);
    const {port} = JSON.parse(message);
    assert.ok(Number.isInteger(port) && port>0 && port<65536);
    const request = async step => {
      const response = await fetch("http://127.0.0.1:"+port+"/"+step,{signal,redirect:"error"});
      assert.equal(response.status,200);
      return response.json();
    };
    return await checkRestart(action, request, signal, installed);
  } finally {
    control.close();
    if (child.exitCode===null && child.signalCode===null) child.kill("SIGKILL");
    await exited;
  }
}

async function checkRestart(action, request, signal, installed) {
  const row = await request(action);
  if (action==="accept") assert.deepEqual(row,{starts:0,forwards:0});
  if (action==="resume") {
    assert.equal(row.starts,1);
    assert.equal(row.forwards,1);
    assert.ok(row.alarm>Date.now());
    return row.alarm;
  }
  if (action==="repair") {
    assert.equal(row.original,installed);
    assert.ok(row.alarm>0 && row.alarm<=row.due);
    let seen;
    do {
      await delay(100,undefined,{signal});
      seen = await request("observe");
    } while (!seen.starts);
    assert.deepEqual(seen,{starts:1,forwards:0});
  }
  return installed;
}
