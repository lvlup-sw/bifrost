import assert from "node:assert/strict";
import { test } from "node:test";
import { ExpiryIndexKey } from "../dist/controller.js";
import { exercise, fixture, event, memory, rotate } from "./fixtures/controller.mjs";

function registerControllerTests(cloud) {
  const name = cloud ? "Cloudflare" : "portable";
  test(name+" storage, crash and handoff conformance",()=>exercise(cloud,memory()));
  test(name+" delivery commit loss, pending expiry and conflicting duplicates",async()=>{
    const storage=memory(), f=fixture(cloud,storage,{maxPending:1,maxReceipts:1}), host=f.open();
    storage.before=true;
    await assert.rejects(host.accept(event()));
    storage.after=true;
    await assert.rejects(host.accept(event()));
    f.now+=86400000;
    assert.equal(await host.accept(event()),"duplicate");
    assert.equal(await host.accept(event("two")),"overloaded");
    f.bad=true;
    await assert.rejects(host.probe());
    f.now+=3000; f.bad=false;
    await host.probe();
    assert.equal(f.committed.size,1);
    assert.equal(await host.accept(event("two")),"overloaded");
    f.now+=61000;
    assert.equal(await host.accept(event("two")),"accepted");
    assert.equal(await host.accept({...event(),body:new Uint8Array(100000)}),"invalid");
  });
  test(name+" receipt expiry rounds up fractional time and caps long retention after forwarding", async () => {
    for (const retentionMs of [60_000, Number.MAX_SAFE_INTEGER]) {
      const storage = memory();
      const f = fixture(cloud, storage, {retentionMs});
      f.now += 0.5;
      const host = f.open();
      assert.equal(await host.accept(event()), "accepted");
      await host.probe();
      const state = await storage.transaction(tx => tx.get("host"));
      assert.equal(state.pending, 0);
      assert.equal(state.receipts, 1);
      const index = await storage.transaction(tx => tx.list({prefix:ExpiryIndexKey.prefix, limit:2}));
      const expires = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(f.now) + retentionMs);
      assert.equal(index.size, 1);
      assert.equal(ExpiryIndexKey.parseTimestamp([...index.keys()][0]), expires);
      f.now = Math.floor(f.now) + 60_000;
      assert.equal(await host.accept(event()), "duplicate");
      await host.probe();
      assert.equal(f.reads, 1);
    }
  });
  test(name+" reads an uncapped expiry key of an earlier controller", async () => {
    const storage = memory();
    const f = fixture(cloud, storage, {retentionMs: Number.MAX_SAFE_INTEGER});
    const host = f.open();
    assert.equal(await host.accept(event()), "accepted");
    await host.probe();
    const legacy = await storage.transaction(async tx => {
      const [[capped, key]] = await tx.list({prefix: ExpiryIndexKey.prefix, limit: 1});
      const uncapped = `${ExpiryIndexKey.prefix}${f.now + Number.MAX_SAFE_INTEGER}/${key}`;
      await tx.delete(capped);
      await tx.put(uncapped, key);
      return uncapped;
    });
    assert.equal(ExpiryIndexKey.parseTimestamp(legacy), Number.MAX_SAFE_INTEGER);
    assert.equal(await host.accept(event()), "duplicate");
    assert.equal(await host.accept(event("two")), "accepted");
    await host.probe();
    const index = await storage.transaction(tx => tx.list({prefix: ExpiryIndexKey.prefix, limit: 3}));
    assert.equal(index.size, 2);
    assert.ok([...index.keys()].includes(legacy));
  });
  test(name+" one rejected receipt cannot starve a second page across eviction",()=>rotate(cloud,memory()));
  test(name+" late probe cannot overwrite ingress or a new handoff",async()=>{
    const storage=memory(), f=fixture(cloud,storage), host=f.open();
    f.plan={kind:"ready"};
    await host.probe();
    assert.ok(await host.isCurrent(f.generation));
    assert.equal(await host.isCurrent("another"),false);
    f.enabled=false;
    assert.equal(await host.isCurrent(f.generation),false);
    f.enabled=true;
    const obsolete=await host.ticket(f.generation);
    let finish,start;
    const begun=new Promise(resolve=>{start=resolve;});
    f.sample=()=>new Promise(resolve=>{finish=resolve;start();});
    const pending=host.probe();
    await begun;
    assert.equal(await host.accept(event()),"accepted");
    finish({kind:"scheduled",wakeAfterMs:80000});
    await pending;
    assert.equal(await host.suspend(f.generation,obsolete,null),false);
    assert.equal(await storage.getAlarm(),f.now+1);
    f.sample=async()=>({kind:"idle"});
    await host.probe();
    const ticket=await host.ticket(f.generation);
    storage.after=true;
    await assert.rejects(host.suspend(f.generation,ticket,2000));
    assert.equal(await host.suspend(f.generation,ticket,2000),true);
    assert.equal(await host.isCurrent(f.generation),false);
    assert.equal(await host.ticket(f.generation),null);
    assert.equal(await host.suspend(f.generation,ticket,2000),true);
    f.enabled=false;
    assert.equal(await host.ticket(f.generation),null);
  });
  test(name+" 24 simulated idle hours do not launch a host",async()=>{
    const storage=memory(), f=fixture(cloud,storage), host=f.open();
    for(let i=0;i<1440;i++) { await host.probe(); f.now+=60000; }
    assert.equal(f.probes,1440);
    assert.equal(f.starts,0);
    assert.equal(await storage.getAlarm(),null);
  });
}

for (const cloud of [false,true]) registerControllerTests(cloud);

test("Cloudflare refuses a wrong generation, a missing row and an incompatible namespace",async()=>{
  const storage=memory(),f=fixture(true,storage),host=f.open();
  await host.accept(event());
  f.wrong=true;
  await assert.rejects(host.probe(),/Wrong host generation/);
  assert.equal(f.reads,0);
  f.now+=3000;
  await assert.rejects(fixture(true,storage,{deployment:"other"}).open().probe(),/Incompatible/);
  for(const rows of [[],[{}],[{wake_after_ms:"NaN"}],[{wake_after_ms:null},{wake_after_ms:null}]]) {
    const invalid=fixture(true,memory(),{query:async()=>({rows})}).open();
    await assert.rejects(invalid.probe(),/unavailable/);
  }
});

test("an evicted controller cannot launch after a replacement took over",async()=>{
  const storage=memory();
  let finish,start;
  const begun=new Promise(resolve=>{start=resolve;});
  let held=true;
  const f=fixture(true,storage,{
    async prepare(generation) {
      if (held) await new Promise(resolve=>{finish=resolve;start();});
      return ()=>f.start(generation);
    },
  });
  const first=f.open();
  await first.accept(event());
  const obsolete=first.probe();
  await begun;
  const replacement=f.open();
  await replacement.probe();
  assert.equal(f.starts,0);
  f.now+=31000; held=false;
  await replacement.probe();
  assert.equal(f.starts,1);
  finish();
  await assert.rejects(obsolete,/Stale/);
  assert.equal(f.starts,1);
  assert.equal(f.committed.size,1);
});

test("a primary query that never settles releases the probe and arms a retry",async()=>{
  const storage=memory();
  let hung=true,aborted=0;
  const f=fixture(true,storage,{queryMs:20,async query(_sql,signal) {
    if (!hung) return {rows:[{wake_after_ms:null}]};
    signal.addEventListener("abort",()=>{aborted++;});
    return new Promise(()=>{});
  }});
  const host=f.open();
  await assert.rejects(host.probe(),/time limit/);
  assert.equal(aborted,1);
  assert.equal(await storage.getAlarm(),f.now+1000);
  hung=false; f.now+=1000;
  await host.probe();
  assert.equal(f.starts,0);
});

test("a launch preparation that never settles releases the probe",async()=>{
  const storage=memory();
  let hung=true;
  const f=fixture(true,storage,{readinessMs:20,async prepare(generation) {
    if (hung) return new Promise(()=>{});
    return ()=>f.start(generation);
  }});
  const host=f.open();
  await host.accept(event());
  await assert.rejects(host.probe(),/time limit/);
  assert.equal(f.starts,0);
  hung=false; f.now+=31000;
  await host.probe();
  assert.equal(f.starts,1);
  assert.equal(f.committed.size,1);
});

test("a committed stop answers its repeat after the kill switch turned off",async()=>{
  const storage=memory(),f=fixture(true,storage),host=f.open();
  f.plan={kind:"ready"};
  await host.probe();
  f.plan={kind:"idle"};
  const ticket=await host.ticket(f.generation);
  storage.after=true;
  await assert.rejects(host.suspend(f.generation,ticket,2000));
  f.enabled=false;
  assert.equal(await host.suspend(f.generation,ticket,2000),true);
  assert.equal(await host.suspend(f.generation,ticket,3000),false);
  assert.equal(await host.suspend(f.generation,"another",2000),false);
});
