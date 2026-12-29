import assert from "node:assert/strict";
import { createHostController } from "../../dist/controller.js";
import { createCloudflareHost, reserveFetchAttempt } from "../../dist/cloudflare.js";

function page(copy, {prefix,limit,startAfter=""}) {
  return new Map([...copy.keys()].filter(k=>k.startsWith(prefix)&&k>startAfter).sort().slice(0,limit)
    .map(k=>[k,structuredClone(copy.get(k))]));
}

export function memory() {
  let data = new Map(), alarm = null, tail = Promise.resolve();
  return {
    async getAlarm() { return alarm; },
    async deleteAlarm() { alarm = null; },
    async transaction(operation) {
      const previous = tail;
      let unlock;
      tail = new Promise(resolve => { unlock = resolve; });
      await previous;
      try {
        const copy = structuredClone(data);
        let at = alarm;
        const result = await operation({
          async get(key) { return structuredClone(copy.get(key)); },
          async put(key,value) { copy.set(key,structuredClone(value)); },
          async delete(key) { return copy.delete(key); },
          async list(options) { return page(copy, options); },
          async getAlarm() { return at; },
          async setAlarm(value) { at = value; },
          async deleteAlarm() { at = null; },
        });
        if (this.before) { this.before = false; throw new Error("lost before commit"); }
        data = copy; alarm = at;
        if (this.after) { this.after = false; throw new Error("lost after commit"); }
        return result;
      } finally { unlock(); }
    },
  };
}

export const event = (id="one", source="github") => ({
  id, source, event:"pull_request", body:new Uint8Array([1,2,3]),
});

export function fixture(cloud, storage, overrides={}) {
  const f = {
    enabled:true, running:false, generation:"", now:Date.now()+86_400_000,
    starts:0, probes:0, reads:0, committed:new Set(), plan:{kind:"idle"},
    async sample() { f.probes++; return f.plan; },
    start(generation) {
      if (f.failed) throw new Error("launch failed");
      f.starts++; f.generation = generation; f.running = true;
    },
    forward(generation, key) {
      assert.equal(generation,f.generation);
      f.reads++;
      f.committed.add(key);
      if (f.lost) throw new Error("lost receipt");
      return f.bad ? "mismatch" : key;
    },
  };
  const common = {
    enabled:()=>f.enabled, now:()=>f.now, deployment:"local", maxPending:2, maxReceipts:4, retentionMs:60000,
  };
  f.open = () => cloud ? createCloudflareHost({
    ...common, storage, port:8080,
    async query(sql) {
      assert.equal(sql,"SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1()");
      const plan = await f.sample();
      if (plan.kind === "unavailable") return {rows:[]};
      return {rows:[{wake_after_ms:plan.kind==="idle"?null:plan.kind==="ready"?"0":String(plan.wakeAfterMs)}]};
    },
    container:{
      get running(){return f.running;},
      monitor:()=>new Promise(resolve=>{f.end=resolve;}),
      getTcpPort(port) {
        assert.equal(port,8080);
        return {async fetch(url,init) {
          assert.equal(new Request(url,init).redirect,"manual");
          const headers = {"bifrost-generation":f.wrong ? "stale" : f.generation};
          if (url.endsWith("ingress")) {
            headers["bifrost-receipt"] = f.forward(init.headers["bifrost-generation"],init.headers["bifrost-receipt"]);
          }
          return new Response(null,{headers});
        }};
      },
    },
    waitUntil(promise){ f.exit = promise; },
    async prepare(generation) { return ()=>f.start(generation); },
    ...overrides,
  }) : createHostController({
    ...common, transaction:fn=>storage.transaction(fn),
    running:()=>f.running, readWakePlan:()=>f.sample(),
    async ensureReady(generation,canStart) {
      if (f.running) return;
      assert.ok(await canStart());
      f.start(generation);
    },
    async forward(generation,key) { return f.forward(generation,key); },
    ...overrides,
  });
  return f;
}

/**
 * Runs unchanged on Node and on a workerd SQLite-backed Durable Object.
 * If the controller is evicted before the stop acknowledgement arrives, replaying the
 * original stop must preserve any earlier alarm that new ingress requested.
 */
export async function exercise(cloud, storage) {
  const f = fixture(cloud,storage);
  let host = f.open();
  await host.probe();
  assert.equal(f.starts,0);
  f.plan = {kind:"scheduled",wakeAfterMs:5000};
  await host.probe();
  assert.equal(await storage.getAlarm(),f.now+5000);
  await host.hint(9000);
  assert.equal(await storage.getAlarm(),f.now+5000);
  await storage.deleteAlarm();
  await host.probe();
  assert.equal(await storage.getAlarm(),f.now+5000);
  f.now+=5000; f.plan={kind:"ready"};
  await storage.deleteAlarm();
  await Promise.all([host.probe(),host.probe(),host.probe()]);
  assert.equal(f.starts,1);
  const first = f.generation;
  assert.equal(await host.ticket("obsolete"),null);
  const stale = await host.ticket(first);
  await host.hint(800);
  assert.equal(await host.suspend(first,stale,9000),false);
  f.plan = {kind:"idle"};
  const valid = await host.ticket(first);
  f.now+=50;
  assert.equal(await host.suspend(first,valid,5000),true);
  assert.equal(await storage.getAlarm(),f.now+4950);
  host = f.open();
  assert.equal(await host.suspend(first,valid,5000),true);
  assert.equal(await host.suspend(first,valid,null),false);
  const results = await Promise.all([host.accept(event()),host.accept(event())]);
  assert.deepEqual(results.sort(),["accepted","duplicate"]);
  assert.equal(await host.accept({...event(),body:new Uint8Array([1,2])}),"conflict");
  assert.equal(await host.accept({...event(),event:"other"}),"conflict");
  assert.equal(await host.accept(event("one","buildkite")),"accepted");
  assert.equal(await host.accept(event("two")),"overloaded");
  await host.probe();
  assert.equal(f.reads,0);
  host=f.open();
  const earlier = await storage.getAlarm();
  assert.ok(earlier !== null && earlier <= f.now+1);
  assert.equal(await host.isCurrent(first),false);
  assert.equal(await host.ticket(first),null);
  assert.equal(await host.suspend(first,valid,6000),false);
  assert.equal(await host.suspend(first,valid,5000),true);
  assert.equal(await storage.getAlarm(),earlier);
  assert.equal(f.reads,0);
  f.running=false;
  await host.exited(first);
  await storage.deleteAlarm();
  f.plan={kind:"unavailable"};
  await assert.rejects(host.probe());
  assert.equal(f.starts,1);
  await host.probe();
  assert.equal(f.starts,1);
  f.now+=2000; f.plan={kind:"idle"}; f.failed=true;
  await assert.rejects(host.probe());
  f.now+=4000; f.failed=false; f.lost=true;
  host=f.open();
  await assert.rejects(host.probe());
  assert.equal(f.starts,2);
  assert.equal(f.committed.size,1);
  assert.equal(await host.ticket(f.generation),null);
  f.now+=8000; f.lost=false;
  await host.probe();
  assert.equal(f.committed.size,2);
  assert.equal(f.reads,3);
  assert.equal(await host.accept(event()),"duplicate");
  await host.exited(first);
  assert.equal(await host.suspend(first,valid,5000),false);
  const end = await host.ticket(f.generation);
  assert.ok(end);
  assert.equal(await host.suspend(f.generation,end,null),true);
  assert.equal(await storage.getAlarm(),null);
  f.running=false;
  await host.exited(f.generation);
  f.now+=61000;
  await storage.deleteAlarm();
  await host.probe();
  assert.equal(f.starts,2);
  assert.equal(await host.accept(event("two")),"accepted");
  const before=f.probes;
  f.enabled=false;
  assert.equal(await host.accept(event("three")),"disabled");
  await host.probe();
  assert.equal(f.probes,before);
  assert.equal(f.starts,2);
  f.enabled=true;
  await host.probe();
  assert.equal(f.starts,3);
  assert.equal(f.committed.size,3);
  const key="c".repeat(64);
  const until=Date.now()+5000;
  assert.equal(await reserveFetchAttempt(storage,key,until),true);
  assert.equal(await reserveFetchAttempt(storage,key,until),false);
  assert.equal(await reserveFetchAttempt(storage,key,0),false);
}

/**
 * Record counters and relative alarm times across a lost acknowledgement and a controller
 * restart while the old process is still alive. Never capture delivery bytes, keys or signed data.
 */
export async function capture(cloud,storage) {
  const f=fixture(cloud,storage);
  const rows=[];
  async function snapshot(...confirmation) {
    const [state,queued,committed,alarm]=await storage.transaction(async tx=>{
      const records=await tx.list({prefix:"receipt/",limit:8});
      return [await tx.get("host"),(await tx.list({prefix:"pending/",limit:8})).size,
        Array.from(records.values()).filter(r=>r.committedAt!==undefined).length,
        await tx.getAlarm()];
    });
    rows.push([f.starts,Number(f.running),queued,committed,f.reads,f.committed.size,
      ["absent","starting","running","stopping"].indexOf(state?.phase??"absent"),
      alarm===null ? 0 : alarm-f.now,...confirmation]);
  }
  let host=f.open();
  f.plan={kind:"scheduled",wakeAfterMs:5000};
  await host.probe();
  await snapshot();
  await storage.deleteAlarm();
  f.now+=5000; f.plan={kind:"ready"};
  await Promise.all([host.probe(),host.probe()]);
  await snapshot();
  const old=f.generation;
  const ticket=await host.ticket(old);
  await host.suspend(old,ticket,20000);
  await snapshot();
  await host.accept(event());
  await host.accept(event());
  await snapshot();
  host=f.open();
  const acknowledged=await host.suspend(old,ticket,20000);
  const admitting=await host.isCurrent(old);
  const replacement=await host.ticket(old);
  await snapshot(Number(acknowledged),Number(admitting),Number(replacement!==null));
  f.running=false;
  await host.exited(old);
  await snapshot();
  await storage.deleteAlarm();
  f.plan={kind:"unavailable"};
  await assert.rejects(host.probe());
  await snapshot();
  f.now+=1000; f.plan={kind:"idle"}; f.lost=true;
  await storage.deleteAlarm();
  host=f.open();
  await assert.rejects(host.probe());
  await snapshot();
  f.now+=2000; f.lost=false;
  await storage.deleteAlarm();
  host=f.open();
  await host.probe();
  await snapshot();
  await host.suspend(old,ticket,null);
  await snapshot();
  await host.suspend(f.generation,await host.ticket(f.generation),null);
  await snapshot();
  f.running=false;
  await host.exited(f.generation);
  await storage.deleteAlarm();
  await host.probe();
  await snapshot();
  f.enabled=false; f.plan={kind:"ready"};
  await host.accept(event("second"));
  await host.probe();
  await snapshot();
  return rows;
}

/** Preserve progress when a persistent failure sits at the front of the first page. */
export async function rotate(cloud,storage) {
  const f=fixture(cloud,storage,{maxPending:19,maxReceipts:19});
  const host=f.open();
  for (let i=0;i<19;i++) assert.equal(await host.accept(event(String(i))),"accepted");
  const forward=f.forward.bind(f);
  let blocked;
  f.forward=(generation,key)=>{
    blocked??=key;
    if (key===blocked) throw new Error("delivery rejected");
    return forward(generation,key);
  };
  await assert.rejects(host.probe(),/delivery rejected/);
  f.now+=2000;
  await f.open().probe();
  assert.equal(f.committed.size,16);
  f.now+=100;
  await assert.rejects(f.open().probe(),/delivery rejected/);
  assert.equal(f.committed.size,18);
  assert.equal(await host.ticket(f.generation),null);
  f.forward=forward;
  f.now+=2000;
  await f.open().probe();
  assert.equal(f.committed.size,19);
  assert.ok(await host.ticket(f.generation));
  assert.equal(f.starts,1);
}

// Each process gets a new container double and controller. Only SQLite survives the kill.
export class RestartHost {
  constructor(ctx) {
    this.storage = ctx.storage;
    this.f = fixture(true,ctx.storage,{now:Date.now});
    this.host = this.f.open();
  }
  async alarm() {
    if (this.due === undefined) return;
    await this.host.probe();
  }
  async fetch(request) {
    const {storage,host,f} = this;
    const action = new URL(request.url).pathname;
    if (action==="/accept") {
      assert.equal(await host.accept(event()),"accepted");
      await storage.deleteAlarm();
      return Response.json({starts:f.starts,forwards:f.reads});
    }
    if (action==="/resume") {
      assert.equal(await storage.getAlarm(),null);
      assert.equal(await host.accept(event()),"duplicate");
      assert.equal(await host.accept({...event(),body:new Uint8Array([9])}),"conflict");
      await Promise.all([host.probe(),host.probe()]);
      const ticket = await host.ticket(f.generation);
      assert.ok(ticket);
      assert.equal(await host.suspend(f.generation,ticket,3_600_000),true);
      return Response.json({starts:f.starts,forwards:f.reads,alarm:await storage.getAlarm()});
    }
    if (action==="/repair") {
      const original = await storage.getAlarm();
      await storage.deleteAlarm();
      assert.equal(await host.accept(event()),"duplicate");
      f.sample = async () => {
        this.due ??= Date.now()+1000;
        const remaining = this.due-Date.now();
        return remaining>0 ? {kind:"scheduled",wakeAfterMs:remaining} : {kind:"ready"};
      };
      await host.probe();
      assert.equal(f.starts,0);
      return Response.json({original,due:this.due,alarm:await storage.getAlarm()});
    }
    if (action!=="/observe") throw new Error("Invalid restart step.");
    return Response.json({starts:f.starts,forwards:f.reads});
  }
}
