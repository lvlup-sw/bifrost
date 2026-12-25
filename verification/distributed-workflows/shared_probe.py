"""Three private cells, two physical candidates, two sibling invocations."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import time

from cells_probe import Cells, check
from shared_replay import verify
from verify import ROOT, check_lean_and_z3


def wait_until(condition, message):
    for _ in range(200):
        if condition():
            return
        time.sleep(.05)
    raise RuntimeError(message)


def commit(p):
    p.stdin.write("COMMIT;\n")
    p.stdin.close()
    check(p.wait(timeout=20) == 0, p.stderr.read())


def pipeline(c):
    home = c.pg.parent
    exe = c.work/"pipeline"
    subprocess.run(["cc", "-Wall", "-Werror", ROOT/"pipeline.c", "-I", home/"include",
                    "-L", home/"lib", f"-Wl,-rpath,{home}/lib", "-lpq", "-o", exe], check=True)
    out = subprocess.check_output([exe], env={**c.env, "PGPORT": str(c.ports[0])},
                                  timeout=15, text=True)
    check(out.strip() == "{1,5}", out)
    print("pipeline committed only 1 and 5", flush=True)


class Observer:
    """Read stable cuts, including volatile queue events under the lane lock."""
    def __init__(self, c):
        self.sql = c.sql
        self.events = []
        self.programs = {}
        self.ha, self.ready, self.plan = 0, 1, 0
        self.leader, self.queued, self.active = 0, 0, 0

    def observe(self, cmd):
        sql = self.sql
        home, fenced, winner = map(int, sql(0, "SELECT home,fenced::int,winner FROM authority").split("|"))
        gate = 2 if home == 2 else int(sql(1, "SELECT (NOT opened)::int FROM local_gate"))
        check(not fenced or self.ha >= 2, "unexpected fence")
        if self.ha in (1, 2):
            # While offline retain the confirmed destination image. A full
            # byte comparison is required at promotion before any new write.
            _, chunks, hop, cut, _, _, _, _, started, unknown, _, _, _, done, _, _, paid, owners = self.events[-1][1]
        else:
            chunks, started, unknown, done, cut = map(int, sql(2, """
              SELECT coalesce(sum(id),0),coalesce(sum(id) FILTER(WHERE revision>0),0),
                (SELECT coalesce(sum(id),0) FROM charge WHERE uncertain),
                (SELECT coalesce(sum(id),0) FROM receipt),(SELECT resize FROM local_gate)
              FROM invocation""").split("|"))
            check(sql(2, """SELECT NOT EXISTS (SELECT FROM invocation i
                WHERE (revision=1) <> EXISTS (SELECT FROM charge c WHERE c.id=i.id AND c.unit=i.id)
                   OR (revision=2) <> EXISTS (SELECT FROM receipt r WHERE r.id=i.id AND r.digest=i.digest)
                   OR digest<>md5(payload) OR pin<>17)""") == "t", "binding or copy mismatch")
            hop = paid = owners = 0
            for cell in range(3):
                certs, units = map(int, sql(cell, """
                    SELECT (SELECT count(*) FROM certificates),
                        count(*) FILTER (WHERE state='owned') FROM reserve""").split("|"))
                check(certs % 3 == 0 and units in (0, 2, 3), "partial bundle")
                hop += certs//3
                if cell and certs:
                    paid |= cell
                if units:
                    owners |= cell or 4
                    check(units == (2 if cut == 2 else 3), "wrong budget")
        wakes, applied, remaining = map(int, sql(0, """SELECT wakes,
            (SELECT coalesce(sum(id),0) FROM results),remaining FROM parent""").split("|"))
        check(remaining == 2-applied.bit_count(), "parent count")
        self.events.append((cmd, [gate,chunks,hop,cut,self.ha,self.ready,winner,self.plan,
                                  started,unknown,self.queued,self.leader,self.active,done,
                                  applied,wakes,paid,owners]))


def send(o, h):
    check(o.sql(h-1, f"SELECT debit({h})") == "t", "failed debit")
    o.observe("transfer")
    check(o.sql(h-1, f"SELECT debit({h})") == "f", "duplicate debit")


def receive(o, h):
    cert = o.sql(h-1, f"""SELECT concat_ws(',',hop,src,dst,string_agg(unit::text,',' ORDER BY unit))
        FROM certificates WHERE kind='debit' AND hop={h} GROUP BY hop,src,dst""")
    check(cert == f"{h},{h-1},{h},1,2,3", "certificate mismatch")
    check(o.sql(3-h, f"SELECT receive({h},{h-1},{h},ARRAY[1,2,3])") == "f", "misdirected credit")
    check(o.sql(h, f"SELECT receive({h},{h-1},{h},ARRAY[1,3])") == "f", "partial credit")
    check(o.sql(h, f"SELECT receive({h},{h-1},{h},ARRAY[1,2,3])") == "t", "credit")
    o.observe("transfer")


def migrate(c, o):
    sql = c.sql
    # Two independent transactions copy different pieces of the same
    # disabled bucket. The old home cannot mutate the sealed manifest.
    sql(1, "UPDATE local_gate SET opened=false WHERE bucket=7")
    o.observe("seal")
    check(sql(1, "UPDATE invocation SET revision=9 WHERE id=1 AND EXISTS "
                 "(SELECT FROM local_gate WHERE opened) RETURNING id") == "", "sealed source changed")
    def copy(i):
        data = sql(1, f"COPY (SELECT * FROM invocation WHERE id={i}) TO STDOUT")
        return c.session(f"chunk{i}", "BEGIN; COPY invocation FROM STDIN;\n"+data+
                         "\n\\.\nSELECT 'staged'")
    with ThreadPoolExecutor(2) as pool:
        writers = list(pool.map(copy, (1, 2)))
    for p in writers:
        check(p.stdout.readline().strip() == "staged", "copy")
    for i, p in enumerate(writers, 1):
        commit(p)
        o.observe(f"copyRow {i}")
        check(sql(2, "SELECT dispatch(1,1,0,17,0)") == "f", "early grant")
        if i == 1:
            check(sql(2, "SELECT count(*) FROM invocation") == "1", "uncommitted chunk")
    manifest = "COPY (SELECT * FROM invocation ORDER BY id) TO STDOUT"
    check(sql(1, manifest) == sql(2, manifest), "incomplete manifest")
    check(sql(0, "UPDATE authority SET home=2,epoch=1 WHERE home=1 AND epoch=0 RETURNING epoch")
          == "1", "directory CAS")
    sql(2, "UPDATE local_gate SET opened=true WHERE epoch=1")
    o.observe("enable")


def plan(o, cell):
    rows = o.sql(cell, """SELECT epoch,term,id,pin,revision,md5(bytes) FROM local_gate
        JOIN invocation USING(bucket) JOIN program USING(pin) WHERE opened ORDER BY id""")
    parsed = []
    for row in rows.splitlines():
        fields = row.split("|")
        values = list(map(int, fields[:-1]))
        key = values[3], fields[-1]
        if key not in o.programs:
            contents = o.sql(cell, f"SELECT bytes FROM program WHERE pin={key[0]} AND md5(bytes)='{key[1]}'")
            o.programs[key] = json.loads(contents)
        check(o.programs[key]["opcode"] == "dispatch", "unexpected pinned program")
        parsed.append(values)
    check(len(parsed) == 2 and all(x[3] == 17 for x in parsed), "batched read")
    o.plan = 1 + parsed[0][0] + parsed[0][1]
    o.observe("readPlan")
    return parsed


def grants(c, o, old, grouped):
    def call(row):
        e, t, i, pin, rev = row
        return f"SELECT dispatch({i},{e},{t},{pin},{rev})"
    for query in [call(old[0]), "SELECT dispatch(1,1,0,18,0)", "SELECT dispatch(1,1,0,17,7)"]:
        check(c.sql(2, query) == "f", "stale plan")
    current = plan(o, 2)
    check(c.sql(2, "SELECT reserve_chunk(ARRAY[1,9],1,0,17)") == "0", "partial chunk")
    if grouped:
        check(c.sql(2, "SELECT reserve_chunk(ARRAY[2,1,1],1,0,17)") == "2", "chunk reservation")
        o.observe("grant 3")
        check(c.sql(2, call(current[0])) == "f", "same call regranted")
        return
    writers = [c.session(f"worker{i}", "BEGIN; "+call(row)) for i,row in enumerate(current)]
    for p in writers:
        check(p.stdout.readline().strip() == "t", "independent worker blocked")
    for i, p in enumerate(writers, 1):
        commit(p)
        o.observe(f"grant {i}")
    check(c.sql(2, call(current[0])) == "f", "same call regranted")


def election(c, o, preferred):
    sql = c.sql
    image = """SELECT json_build_array((SELECT json_agg(i ORDER BY id) FROM invocation i),
        (SELECT json_agg(c ORDER BY id) FROM charge c),
        (SELECT json_agg(r ORDER BY unit) FROM reserve r),
        (SELECT json_agg(d ORDER BY unit) FROM certificates d),
        (SELECT json_agg(g) FROM local_gate g))"""
    prefix = sql(2, image)
    lsn, lineage, system = sql(2, """SELECT pg_current_wal_flush_lsn(),
        (pg_control_checkpoint()).timeline_id,(pg_control_system()).system_identifier""").split("|")
    sql(0, f"UPDATE authority SET required='{lsn}',timeline={lineage}")
    c.wait(f"SELECT count(*)=2 FROM pg_stat_replication WHERE flush_lsn>='{lsn}'::pg_lsn")
    def replayed(i):
        return sql(i+2, "SELECT pg_last_wal_replay_lsn()")
    def covered(i):
        return sql(i+2, f"SELECT pg_last_wal_replay_lsn()>='{lsn}'::pg_lsn") == "t"
    def compete(i, lsn, t=lineage):
        return f"SELECT compete({i},'{lsn}',{t})"
    wait_until(lambda: covered(1), "first candidate behind")
    check(not covered(2), "second candidate did not lag")
    check(sql(0, compete(1, replayed(1))) == "f", "old primary still live")
    # Crash an elected drainer inside its transaction. Its two successful
    # ordinals have no right to escape to waiters without confirmation.
    o.queued, o.leader = 1, 1
    o.observe("post 1")
    o.queued = 3
    o.observe("post 2")
    o.queued, o.active = 0, 3
    o.observe("take")
    lost = c.session("lost", "BEGIN; SELECT count(*) FROM "
                     "settle(ARRAY[1,2],ARRAY[101,102],1,0,17,false) WHERE outcome='accepted'")
    check(lost.stdout.readline().strip() == "2", "tentative batch")
    check(sql(2, "SELECT count(*) FROM receipt") == "0", "premature visibility")
    c.stop(2)
    o.active = o.leader = 0
    o.ha = 1
    o.observe("fail")
    check(not (c.nodes[2]/"postmaster.pid").exists(), "unfenced writer")
    sql(0, "UPDATE authority SET fenced=true")
    o.ha = 2
    o.observe("fail")
    check(sql(0, compete(2, replayed(2))) == "f", "lagging candidate won")
    check(sql(0, compete(1, replayed(1), 99)) == "f", "wrong timeline won")
    sql(4, "SELECT pg_wal_replay_resume()")
    wait_until(lambda: covered(2), "second candidate failed to catch up")
    for i in (3, 4):
        check(sql(i, "SELECT (pg_control_system()).system_identifier") == system and
              sql(i, "SELECT (pg_control_checkpoint()).timeline_id") == lineage and
              sql(i, image) == prefix, "replica lineage or prefix mismatch")
    o.ready = 3
    o.observe("catchUp")
    other = 3-preferred
    first = c.session("first", "BEGIN; "+compete(preferred, replayed(preferred)), cell=0)
    check(first.stdout.readline().strip() == "t", "CAS failed")
    rival = c.session("rival", compete(other, replayed(other)), cell=0)
    wait_until(lambda: sql(0, "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
                      "application_name='rival' AND wait_event_type='Lock')") == "t", "no CAS race")
    commit(first)
    check(rival.stdout.readline().strip() == "f", "split brain")
    o.observe(f"elect {preferred}")
    winner = 2+preferred
    c.cmd("pg_ctl", "-D", c.nodes[winner], "-w", "promote")
    c.ports[2] = 5630+winner
    check(sql(2, "SELECT pg_is_in_recovery()") == "f" and sql(2, image) == prefix, "prefix loss")
    check(sql(2+other, "SELECT pg_is_in_recovery()") == "t", "rival promoted")
    c.replicate(winner, 5)
    sql(2, "UPDATE local_gate SET term=1; UPDATE charge SET uncertain=true")
    o.ha = 3
    o.observe("promote")
    print("fenced, rejected lag and lineage, candidate", preferred, "won the CAS", flush=True)


class Lane:
    """Bounded two-producer combiner with test barriers at the drain points."""
    def __init__(self, observer, handoff):
        self.o = observer
        self.handoff = handoff
        self.cv = threading.Condition()
        self.confirmed = set()

    def submit(self, i):
        o = self.o
        with self.cv:
            if i == 2:
                # Force the arrival either side of the first snapshot.
                check(self.cv.wait_for(lambda: (o.active if self.handoff else o.queued) == 1,
                                       timeout=20), "first publication")
            o.queued |= i
            o.leader = o.leader or i
            o.observe(f"post {i}")
            self.cv.notify_all()
            if not self.handoff:
                check(self.cv.wait_for(lambda: o.queued == 3 or o.active == 3 or i in self.confirmed,
                                       timeout=20), "batch formation")
            check(self.cv.wait_for(lambda: o.leader == i or i in self.confirmed, timeout=20),
                  "stranded waiter")
            if i in self.confirmed:
                return
            o.active, o.queued = o.queued, 0
            o.observe("take")
            self.cv.notify_all()
            if self.handoff and i == 1:
                check(self.cv.wait_for(lambda: o.queued == 2, timeout=20), "missed arrival")
            batch = [j for j in (2, 1) if j & o.active]
        # No lane mutex is held during the database round trip. Append
        # an invalid ordinal and a valid duplicate to every drain.
        ids = batch + [i,i]
        attempts = [100+j for j in batch]+[99,100+i]
        query = f"SELECT * FROM settle(ARRAY{ids},ARRAY{attempts},1,1,17,true)"
        def expected(result):
            return "\n".join(f"{n}|{result if a != 99 else 'stale'}"
                             for n,a in enumerate(attempts,1))
        check(o.sql(2, "BEGIN; "+query+"; ROLLBACK") == expected("accepted"), "rollback")
        check(o.sql(2, query) == expected("accepted"), "wrong ordinal")
        check(o.sql(2, query) == expected("replay"), "lost acknowledgement")
        with self.cv:
            o.active = 0
            o.leader = 3-i if o.queued else 0
            o.observe("commit")
            self.confirmed.update(batch)
            self.cv.notify_all()


def exercise(c, handoff):
    sql = c.sql
    c.initialize(ROOT/"shared.sql")
    pipeline(c)
    for i in range(3):
        sql(i, f"INSERT INTO site VALUES({i})")
    c.nodes.append(c.work/"node5")
    c.ports.extend([5633,5634])
    c.replicate(2, 3)
    c.replicate(2, 4)
    with (c.nodes[2]/"postgresql.conf").open("a") as conf:
        conf.write("\nsynchronous_standby_names='ANY 2 (*)'\n")
    c.cmd("pg_ctl", "-D", c.nodes[2], "reload")
    c.wait("SELECT count(*)=2 FROM pg_stat_replication WHERE sync_state='quorum'")
    sql(4, "SELECT pg_wal_replay_pause()")
    wait_until(lambda: sql(4, "SELECT pg_get_wal_replay_pause_state()") == "paused", "pause")
    sql(0, """INSERT INTO authority VALUES(7,1,0,false,NULL,NULL,0);
              INSERT INTO parent VALUES(2,0);
              INSERT INTO reserve SELECT i,0,'owned' FROM generate_series(1,3) i""")
    sql(1, """INSERT INTO local_gate VALUES(7,0,0,true,0);
              INSERT INTO invocation SELECT 7,id,b,md5(b),17,0 FROM
                (SELECT id,decode(repeat(md5(id::text),1024),'hex') b FROM generate_series(1,2) id) x""")
    sql(2, "INSERT INTO local_gate VALUES(7,1,0,false,0)")
    o = Observer(c)
    o.observe("init")
    old = plan(o, 1)
    send(o, 1)
    receive(o, 1)
    migrate(c, o)
    send(o, 2)
    check(sql(1, "SELECT receive(1,0,1,ARRAY[1,2,3])") == "f", "repaid old certificate")
    if handoff:
        sql(2, "UPDATE local_gate SET resize=1")
        o.observe("resize")
    receive(o, 2)
    def shrink():
        sql(2, """UPDATE reserve SET state='retired' WHERE unit=3 AND state='owned'
                     AND NOT EXISTS (SELECT FROM charge WHERE unit=3);
                  UPDATE local_gate SET resize=2 WHERE resize=1
                     AND EXISTS (SELECT FROM reserve WHERE unit=3 AND state='retired')""")
        o.observe("resize")
    if handoff:
        check(sql(2,"SELECT dispatch(1,1,0,17,0)") == "f", "grant during freeze")
        shrink()
    grants(c, o, old, handoff)
    if not handoff:
        sql(2, "UPDATE local_gate SET resize=1")
        o.observe("resize")
    election(c, o, 2 if handoff else 1)
    if not handoff:
        shrink()
    check(sql(2, "SELECT receive(2,1,2,ARRAY[1,2,3])") == "f", "repaid retired unit")
    for args in ("1,0,17,true", "1,1,17,false", "1,1,18,true"):
        check(sql(2, f"SELECT * FROM settle(ARRAY[1],ARRAY[101],{args})") == "1|stale",
              "stale completion")
    plan(o, 2)
    check(len(o.programs) == 1, "unexpected recompile")
    lane = Lane(o, handoff)
    with ThreadPoolExecutor(2) as threads:
        list(threads.map(lane.submit, (1,2)))
    check(lane.confirmed == {1,2}, "incomplete lane")
    items = json.loads(sql(2, "SELECT json_agg(r ORDER BY id DESC) FROM receipt r"))
    def relay(rows):
        payload = json.dumps(rows).replace("'", "''")
        return sql(0, f"SELECT relay('{payload}')")
    check(relay(items+[items[0]]) == "2", "grouped delivery")
    o.observe("relay 3")
    check(relay(items) == "0" and relay([dict(items[0],digest="bad")]) == "-1", "conflict")
    check(sql(0, "SELECT remaining,wakes FROM parent") == "0|1", "duplicate wake")
    return o.events


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--handoff", action="store_true", help="late second arrival, candidate 2 wins")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="bfshared-", dir="/tmp") as tmp:
        work = Path(tmp)
        c = Cells(work, args.pg_bin.resolve())
        try:
            history = exercise(c, args.handoff)
            print(c.cmd("pg_ctl", "--version"), "shared bucket exercised", flush=True)
        finally:
            c.close()
        (args.output/"events.json").write_text(json.dumps(history, indent=2)+"\n")
        check_lean_and_z3(work)
        verify(history, work, args.jar.resolve(), args.output)
