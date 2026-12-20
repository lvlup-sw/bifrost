"""Copy actual rows across private clusters and replay confirmed snapshots."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from verify import ROOT, check_lean_and_z3, require, run


def check(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def replay(work, jar, history, output):
    # Feed the same database observations to both tools. Lean collapses
    # Decide/Enable and erases the dormant copy identity (checked by TLC).
    frames = [h["frame"] for h in history]
    lean = []
    for calls, ctrl, server in frames:
        if calls[0][2] != 4:
            lean.append(calls[0][:5] + calls[1][:5] + ctrl + server)
    source = work / "Observed.lean"
    source.write_text("def observed : List (List Nat) := [\n  " +
                      ",\n  ".join(map(str, lean)) + "]\n")
    exe = os.environ.get("LEAN", "lean")
    for name, cwd in [("Observed", work), ("CellsReplay", ROOT)]:
        result = run([exe, "-o", work / (name+".olean"), name+".lean"], cwd, LEAN_PATH=str(work))
        require(result.returncode == 0 and "warning:" not in result.stdout, result)
    shutil.copyfile(ROOT/"Multi.tla", work/"Multi.tla")
    spec = work/"Observed.tla"
    cfg = work/"Observed.cfg"
    spec.write_text(r"""---------------------------- MODULE Observed ----------------------------
EXTENDS Multi
VARIABLE idx
Frames == """ + "<<\n  " + ",\n  ".join(json.dumps(f).replace("[", "<<").replace("]", ">>") for f in frames) + ">>" + r"""
Start == Init /\ idx = 1 /\ vars = Frames[1]
Follow == IF idx = """ + str(len(frames)) + r""" THEN UNCHANGED <<vars,idx>>
          ELSE Action /\ idx' = idx+1 /\ vars' = Frames[idx']
=============================================================================
""")
    cfg.write_text((ROOT/"Multi.cfg").read_text().replace("SPECIFICATION Spec", "INIT Start\nNEXT Follow"))
    # An unmatched successor deadlocks before the terminal self-loop.
    result = run(["java", "-XX:+UseParallelGC", "-Xmx512m", "-cp", jar,
                  "tlc2.TLC", "-workers", "1", "-config", cfg.name, "Observed"], work)
    require(result.returncode == 0 and "No error has been found" in result.stdout and
            f" {len(frames)} distinct states found," in result.stdout, result)
    if output:
        output.mkdir(parents=True, exist_ok=True)
        for path in [source, spec, cfg]:
            shutil.copyfile(path, output/path.name)
        (output/"history.json").write_text(json.dumps(history, indent=2)+"\n")
        (output/"Observed.log").write_text(result.stdout)
    print(len(frames), "snapshots accepted by TLC,", len(lean), "folded snapshots by Lean")


class Cells:
    def __init__(self, work, pg):
        self.work, self.pg = work, pg
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        self.env.update(PGHOST=str(work), PGUSER="probe", PGDATABASE="postgres",
                        PGCONNECT_TIMEOUT="5", PGOPTIONS="-c statement_timeout=15000", LC_ALL="C")
        self.sessions = []
        self.ports = [5630, 5631, 5632]
        self.nodes = [work/f"node{i}" for i in range(5)]

    def cmd(self, tool, *args, data=None):
        return subprocess.check_output([self.pg/tool, *map(str, args)], input=data,
                                       env=self.env, text=True, timeout=50).strip()

    def sql(self, cell, query, data=None):
        return self.cmd("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p",
                        self.ports[cell], "-c", query, data=data)

    def start(self, i):
        self.cmd("pg_ctl", "-D", self.nodes[i], "-l", self.work/f"{i}.log", "-w", "start")

    def stop(self, i, mode="immediate"):
        self.cmd("pg_ctl", "-D", self.nodes[i], "-m", mode, "-w", "stop")

    def wait(self, query, cell=2):
        for _ in range(120):
            if self.sql(cell, query) == "t":
                return
            time.sleep(0.05)
        raise RuntimeError(query)

    def replicate(self, primary, standby):
        self.cmd("pg_basebackup", "--checkpoint=fast", "-D", self.nodes[standby], "-R", "-X", "stream",
                 "-p", self.ports[primary])
        with (self.nodes[standby]/"postgresql.conf").open("a") as f:
            f.write(f"\nport={5630+standby}\nsynchronous_standby_names=''\n")
        self.start(standby)
        with (self.nodes[primary]/"postgresql.conf").open("a") as f:
            f.write("\nsynchronous_standby_names='*'\n")
        self.cmd("pg_ctl", "-D", self.nodes[primary], "reload")
        self.wait("SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync' "
                  "AND state='streaming')", cell=primary)

    def initialize(self, schema):
        for i, node in enumerate(self.nodes[:3]):
            self.cmd("initdb", "-D", node, "--no-locale", "-E", "UTF8", "-U", "probe", "-A", "trust")
            with (node/"postgresql.conf").open("a") as f:
                f.write(f"\nlisten_addresses=''\nunix_socket_directories='{self.work}'\n"
                        f"port={self.ports[i]}\nfsync=on\nsynchronous_commit=on\nwal_level=replica\n")
            self.start(i)
            self.cmd("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", self.ports[i],
                     "-f", schema)

    def setup(self):
        # Keep physical endpoints addressable after cell 2 changes its route.
        self.ports.extend(5630+i for i in range(len(self.ports), len(self.nodes)))
        self.initialize(ROOT/"cells.sql")
        self.replicate(2, 3)
        self.sql(0, "INSERT INTO directory(id,home) VALUES(1,1),(2,2); INSERT INTO budget VALUES(0,0)")
        for i in (1, 2):
            self.sql(i, f"INSERT INTO gate VALUES({i},0,'open')")
        self.sql(2, "INSERT INTO permits VALUES(1,0,'owned'),(2,0,'owned')")

    def session(self, name, query, cell=2):
        p = subprocess.Popen([self.pg/"psql", "-p", str(self.ports[cell]), "-XqAt", "-v", "ON_ERROR_STOP=1"],
                             env={**self.env, "PGAPPNAME": name}, stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.sessions.append(p)
        p.stdin.write(query+";\n")
        p.stdin.flush()
        return p

    def close(self):
        for p in self.sessions:
            if p.poll() is None:
                p.terminate()
            p.wait(timeout=10)
        for i, node in reversed(list(enumerate(self.nodes))):
            if (node/"postmaster.pid").exists():
                self.stop(i)

    def snapshot(self, cell):
        tables = ("directory", "budget", "origins", "gate", "cursor_row", "inbox", "reply",
                  "permits", "transfer", "jobs", "promotion")
        # Compare full binary payloads separately. Retain only a digest here.
        fields = [f"(SELECT coalesce(json_agg(t), '[]') FROM "
                  f"(SELECT * FROM {table} ORDER BY 1) t)" for table in tables]
        fields[tables.index("cursor_row")] = (
            "(SELECT coalesce(json_agg(t ORDER BY id),'[]') FROM "
            "(SELECT id, phase, md5(payload) AS digest, pin FROM cursor_row) t)")
        rows = json.loads(self.sql(cell, "SELECT json_build_array("+",".join(fields)+")"))
        return {k: {next(iter(row.values())): list(row.values())[1:] for row in group}
                for k, group in zip(tables, rows)}


def project(db):
    origin, old, dest = db
    calls = []
    for i in (1, 2):
        home, epoch = origin["directory"][i]
        gate_epoch, state = db[home]["gate"][i]
        check(epoch == gate_epoch, "stale epoch")
        mode, shadow = 0, 0
        if state == "sealed":
            stage = dest["gate"].get(i, [None, "none"])[1]
            mode = {"none": 1, "cursor": 2, "ready": 3}[stage]
            shadow = [0, 0, -1, i][mode]
        elif state == "ready":
            mode, shadow = 4, i
        else:
            check(state == "open", state)
        if i == 1 and (mode >= 2 or epoch == 1):
            check(old["gate"][i] == [0, "sealed"], "unfenced old copy")
            src = old["cursor_row"][i]
            check(dest["cursor_row"][i][1:] == src[1:], "payload or pin changed")
            if mode != 2:
                check(dest["inbox"][i] == old["inbox"][i], "inbox changed")
        phase, result = origin["origins"].get(i, [0, None])
        if i in db[home]["cursor_row"]:
            target, digest, pin = db[home]["cursor_row"][i]
            check(db[home]["inbox"][i] == [digest, 1] and pin == 0, "identity or pin")
            if target == 6:
                check(db[home]["reply"][i] == [digest], "missing reply")
            if phase >= 7:
                check(target == 6 and result == digest, "wrong result")
            else:
                phase = target
        job = db[home]["jobs"].get(i)
        if job:
            check(job[1:] == [epoch, 1, 100+i] and dest["permits"][job[0]][1] == "owned",
                  "lease binding")
        calls.append([home, epoch, mode, phase, job[0] if job else 0, shadow])
    version, (frozen,) = next(iter(origin["budget"].items()))
    wallet = 0
    if 3 in origin["permits"]:
        wallet = 1
        if origin["transfer"]:
            check(origin["transfer"] == {42: [3, 0, 2, 1]} and
                  origin["permits"][3] == [0, "sent"], "debit")
            wallet = 2
        if dest["transfer"]:
            check(wallet == 2 and dest["transfer"] == origin["transfer"], "credit")
            wallet = {"owned": 3, "retired": 4}[dest["permits"][3][1]]
    return [calls, [version, frozen, wallet], [0, next(iter(dest["promotion"])), 0]]


def exercise(cells):
    sql = cells.sql
    history = []

    def read():
        return [cells.snapshot(i) for i in range(3)]

    def record(name):
        db = read()
        history.append(dict(event=name, frame=project(db), db=db))

    def reject(cell, query, expected="f"):
        check(sql(cell, query) == expected and read() == history[-1]["db"], query)

    def copy(table):
        rows = sql(1, f"COPY (SELECT * FROM {table} WHERE id=1) TO STDOUT")
        sql(2, f"COPY {table} FROM STDIN", rows+"\n")

    record("init")
    sql(0, "UPDATE budget SET frozen=1")
    record("freeze")
    sql(0, "INSERT INTO permits VALUES(3,0,'owned'); UPDATE budget SET version=1,frozen=0")
    record("grow")
    for i in (1, 2):
        sql(0, f"INSERT INTO origins VALUES({i},1,NULL)")
        record(f"request {i}")
    for i in (1, 2):
        sql(i, f"INSERT INTO cursor_row VALUES({i},2,decode(repeat(md5('{i}'),4096),'hex'),0);"
               "INSERT INTO inbox SELECT id,md5(payload),1 FROM cursor_row")
        record(f"accept {i}")
    sql(0, "WITH debit AS (UPDATE permits SET status='sent' WHERE unit=3 AND status='owned' "
           "RETURNING unit) INSERT INTO transfer SELECT 42,unit,0,2,1 FROM debit")
    record("send")
    sql(1, "UPDATE gate SET state='sealed' WHERE id=1 AND epoch=0 AND state='open' "
           "AND NOT EXISTS (SELECT FROM jobs WHERE id=1)")
    record("seal")
    copy("cursor_row")
    sql(2, "INSERT INTO gate VALUES(1,1,'cursor')")
    record("cursor")
    reject(2, "SELECT acquire(1,1,1,1)")
    copy("inbox")
    for table in ("cursor_row", "inbox"):
        query = f"COPY (SELECT * FROM {table} WHERE id=1) TO STDOUT"
        check(sql(1, query) == sql(2, query), f"copy mismatch {table}")
    sql(2, "UPDATE gate SET state='ready' WHERE id=1 AND state='cursor'")
    record("verified")
    sql(0, "UPDATE directory SET home=2,epoch=1 WHERE id=1 AND home=1 AND epoch=0")
    record("decide")
    reject(2, "SELECT acquire(1,1,1,1)")
    check(sql(0, "SELECT home,epoch FROM directory WHERE id=1") == "2|1", "no decision")
    sql(2, "UPDATE gate SET state='open' WHERE id=1 AND epoch=1 AND state='ready'")
    record("open")
    reject(1, "UPDATE cursor_row SET phase=3 WHERE id=1 AND EXISTS "
           "(SELECT FROM gate WHERE id=1 AND epoch=0 AND state='open') RETURNING id", "")
    reject(1, "SELECT acquire(1,0,1,1)")
    reject(2, "SELECT acquire(1,0,1,1)")

    # Both grants hold independent locks before either transaction commits.
    writers = [cells.session(f"grant{i}", f"BEGIN; SELECT acquire({i},{2-i},{i},1)")
               for i in (1, 2)]
    for p in writers:
        check(p.stdout.readline().strip() == "t", "grant rejected")
    for i, p in enumerate(writers, 1):
        p.stdin.write("COMMIT;\n")
        p.stdin.close()
        check(p.wait(timeout=15) == 0, p.stderr.read())
        record(f"grant {i}")
    for i in (1, 2):
        sql(2, f"UPDATE cursor_row SET phase=4 WHERE id={i} AND phase=3")
        record(f"dispatch {i}")
    sql(0, "UPDATE budget SET frozen=1")
    record("freeze")
    prefix = history[-1]["db"][2]
    lsn = sql(2, "SELECT pg_current_wal_flush_lsn()")
    cells.wait("SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync' "
               f"AND flush_lsn >= '{lsn}'::pg_lsn)")
    cells.stop(3, "fast")
    writer = cells.session("tentative", "SELECT finish(ARRAY[1],ARRAY[101],false)")
    waiting = "FROM pg_stat_activity WHERE application_name='tentative' AND wait_event='SyncRep'"
    cells.wait("SELECT EXISTS (SELECT "+waiting+")")
    check(sql(2, "SELECT pg_cancel_backend(pid) "+waiting) == "t", "lost SyncRep wait")
    writer.stdin.close()
    writer.wait(timeout=15)
    warning = writer.stderr.read()
    check("synchronous replication" in warning, warning)
    local = read()
    frame = history[-1]["frame"]
    tentative = project(local)
    check(tentative[0][0] == [2, 1, 0, 6, 0, 0] and tentative[0][1] == frame[0][1],
          "wrong tentative suffix")
    # Until promotion the confirmed image is the saved prefix. The old
    # writer's locally visible reply is never relayed.
    def mark(event, ha, **metadata):
        history.append(dict(event=event, frame=[*frame[:2], [ha, 0, 1]], **metadata))

    mark("prepare", 0, local=local[2], warning=warning, lsn=lsn)
    cells.stop(2)
    mark("crash", 1)
    check(not (cells.nodes[2]/"postmaster.pid").exists(), "old primary not excluded")
    mark("fence", 2)
    cells.start(3)
    cells.cmd("pg_ctl", "-D", cells.nodes[3], "-w", "promote")
    cells.ports[2] = cells.ports[3]
    check(sql(2, "SELECT pg_is_in_recovery()") == "f" and cells.snapshot(2) == prefix,
          "lost confirmed data or retained unconfirmed reply")
    cells.replicate(3, 4)
    sql(2, "UPDATE promotion SET term=term+1; UPDATE cursor_row SET phase=5 WHERE phase=4")
    record("promote and quarantine")
    reject(2, "SELECT finish(ARRAY[1],ARRAY[101],false)", "0")
    reject(2, "SELECT finish(ARRAY[1],ARRAY[99],true)", "0")
    reject(2, "SELECT credit(42,3,0,1,1)")
    # No retirement while the unit is still in transit.
    retire = ("WITH removed AS (UPDATE permits SET status='retired' WHERE unit=3 "
              "AND status='owned' AND NOT EXISTS (SELECT FROM jobs WHERE unit=3) "
              "RETURNING unit) SELECT count(*) FROM removed")
    reject(2, retire, "0")
    cert = sql(0, "SELECT concat_ws(',',serial,unit,src,dst,version) FROM transfer")
    check(cert == "42,3,0,2,1", cert)
    credit = f"SELECT credit({cert})"
    check(sql(2, credit) == "t", "credit rejected")
    record("credit")
    reject(2, credit)
    check(sql(2, retire) == "1", "retirement rejected")
    sql(0, "UPDATE budget SET version=2,frozen=0 WHERE version=1 AND frozen=1")
    record("shrink")
    reject(2, credit)
    # Simulated provider confirmations, a repeated item and a stale attempt.
    batch = "SELECT finish(ARRAY[2,1,1,2],ARRAY[102,99,101,102],true)"
    reject(2, "BEGIN; "+batch+"; ROLLBACK", "2")
    check(sql(2, batch) == "2", "batch failed")
    record("batch")
    reject(2, batch, "0")
    for i in (2, 1):
        result = sql(2, f"SELECT result FROM reply WHERE id={i}")
        check(len(result) == 32 and all(c in "0123456789abcdef" for c in result), result)
        relay = f"UPDATE origins SET phase=7,result='{result}' WHERE id={i} AND phase=1"
        sql(0, relay)
        record(f"deliver {i}")
        reject(0, relay, "")
    for i in (1, 2):
        sql(0, f"UPDATE origins SET phase=8 WHERE id={i} AND phase=7")
        record(f"apply {i}")
    return history


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="bfcells-", dir="/tmp") as directory:
        work = Path(directory)
        check_lean_and_z3(work)
        cells = Cells(work, args.pg_bin.resolve())
        try:
            cells.setup()
            history = exercise(cells)
            print(cells.cmd("pg_ctl", "--version"), "three-cell exercise passed", flush=True)
        finally:
            cells.close()
        replay(work, args.jar.resolve(), history, args.output)
