"""Exercise changing quorums, restart exclusion and byte-exact SQL on private PG."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from cells_probe import Cells, check
from shared_probe import wait_until, commit
from verify import ROOT

CENSUS = "SELECT jsonb_agg(image ORDER BY id) FROM census"
SOURCE = "SELECT jsonb_agg(jsonb_build_array(h,octets(input),octets(state),octets(result)) ORDER BY id) FROM proposal"
DESC = "SELECT jsonb_agg(facts ORDER BY op) FROM descriptor"
SHAPE = "SELECT jsonb_agg(ARRAY[tag,x,y,z,inc,body] ORDER BY tag) FROM layout"
IDENTITY = "SELECT (pg_control_system()).system_identifier,(pg_control_checkpoint()).timeline_id"


def dataset():
    rows = []
    for i in range(1, 18):
        h = [1000*i+j for j in range(1, 27)]
        h[0:2] = [42, 10]
        h[3:5] = [1, 0]
        h[7:10] = [7, 1, 1]
        h[17] += 2**40
        h[24] += 2**41
        blobs = [bytes([i, 0, 128, 255]), bytes([0, i, 128, 1, 0]),
                 bytes([255, i, 0, 207]) if i != 3 else b'']
        rows.append([h, *[list(b) for b in blobs]])
    return rows


def apply(i, change=None):
    fields = ["p.h", "p.input", "p.state", "p.result", "d.facts"]
    if change:
        fields[change[0]] = change[1]
    return ("SELECT apply_full(p.id," + ",".join(fields) +
            f") FROM proposal p JOIN descriptor d ON d.op=p.id WHERE p.id={i}")


def transitions(c):
    def sql(q):
        return c.sql(2, q)

    rows = dataset()
    for k, (h, *blobs) in enumerate(rows, 1):
        vals = ",".join(f"decode('{bytes(x).hex()}','hex')" for x in blobs)
        sql(f"INSERT INTO proposal VALUES({k},ARRAY{h}::bigint[],{vals})")
    check(json.loads(sql(SOURCE)) == rows, "input mismatch")
    for i in range(1, 18):
        check(sql(apply(i, (4, "d.facts[2:]"))) == "descriptor", f"omitted fact {i}")
    for field, name in enumerate(("input", "state", "result"), 1):
        check(sql(apply(13, (field, f"p.{name}||decode('00','hex')"))) == "conflict", name)
    for pos in range(1, 27):
        expected = "route" if pos in (9, 10) else "conflict"
        check(sql(apply(13, (0, f"p.h[1:{pos-1}]||ARRAY[0::bigint+899]||p.h[{pos+1}:26]"))) ==
              expected, f"column {pos}")
    # Even an internally consistent client/descriptor pair must account
    # for the spawn's absence check. Roll back the artificial defect.
    check(sql("BEGIN; UPDATE descriptor SET facts=array_remove(facts,2) WHERE op=7; " +
              apply(7) + "; ROLLBACK") == "descriptor", "hidden absence")
    check(sql("BEGIN; " + apply(7) + "; ROLLBACK") == "ok", "rollback setup")
    check(sql("SELECT (SELECT count(*) FROM receipt)+(SELECT count(*) FROM dependency)") == "0",
          "unauthorized effects")
    # Exercise the restricted entry point with literal arguments.
    h, *blobs = rows[0]
    vals = ",".join(f"decode('{bytes(x).hex()}','hex')" for x in blobs)
    check(sql(f"SET ROLE submitter; SELECT apply_full(1,ARRAY{h}::bigint[],{vals},ARRAY[6,8])")
          == "ok", "role")
    for i in range(2, 18):
        check(sql(apply(i)) == "ok", f"accept {i}")
    before = sql(CENSUS)
    for i in range(1, 18):
        check(sql(apply(i)) == "replay", f"replay {i}")
    check(sql(apply(13, (1, "p.input||decode('ff','hex')"))) == "conflict", "changed replay")
    check(sql(CENSUS) == before, "replay mutated rows")
    check(sql("SELECT count(*) FROM checkpoint WHERE id=16") == "0", "late advance")
    check(sql("SELECT count(*) FROM wake") == "1", "wake")
    print("17 complete outcomes and replays, 26 header and three byte conflicts, "
          "17 incomplete descriptors and hidden absence rejected", flush=True)
    return dict(source=rows, images=json.loads(before), facts=json.loads(sql(DESC)),
                layout=json.loads(sql(SHAPE)))


def fence(c, site):
    """Stop one disposable postmaster and retire its configured data path."""
    original = c.nodes[site]
    c.stop(site)
    check(not (original/"postmaster.pid").exists(), "postmaster survived")
    # Same-filesystem rename under the supervisor's private directory.
    # The original launcher cannot restart from this retired path.
    retired = c.work/f"retired-{site}"
    original.rename(retired)
    fd = os.open(retired, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fchmod(fd, 0)
        os.fsync(fd)
    finally:
        os.close(fd)
    original.mkdir(mode=0o700)
    (original/"RETIRED").write_text("restore only after verified reseed\n")
    for directory in [original, c.work]:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    failed = subprocess.run([c.pg/"pg_ctl", "-D", original, "-w", "start"],
                            env=c.env, capture_output=True, text=True, timeout=10)
    check(failed.returncode != 0 and "not a database cluster directory" in failed.stderr,
          failed.stderr)
    # Check the retired path too, including an explicit attempt to
    # relaunch it. The supervisor owns the mode and is a trust boundary.
    direct = subprocess.run([c.pg/"pg_ctl", "-D", retired, "-w", "start"],
                            env=c.env, capture_output=True, text=True, timeout=10)
    check(direct.returncode != 0 and "Permission denied" in direct.stderr, direct.stderr)
    rejected = subprocess.run([c.pg/"pg_isready", "-p", str(c.ports[site])],
                              env=c.env, capture_output=True, timeout=10)
    check(rejected.returncode == 2, "retired socket reachable")
    print("retired", site, "original and direct restart plus socket connection refused", flush=True)


def exercise(c):
    c.nodes.extend([c.work/"node5", c.work/"node6"])
    c.ports.extend([5633, 5634, 5635, 5636])
    c.initialize(ROOT/"assurance.sql")
    c.replicate(0, 3)
    c.replicate(2, 4)
    data = transitions(c)
    ctrl = 0

    def council(q):
        return c.sql(ctrl, q)

    def expect(q, yes):
        actual = council("SELECT " + q)
        check(actual == ("t" if yes else "f"), (q, actual))

    def ballot(e, voter, candidate=0, ok=True, login=None):
        actual = c.cmd("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", c.ports[ctrl],
                       "-U", f"voter_{login or voter}", "-c", f"SELECT vote({e},1,{voter},{candidate})")
        check(actual == ("t" if ok else "f"), ("ballot", e, voter, actual))

    sid, timeline = c.sql(2, IDENTITY).split("|")
    boot_sql = "SELECT (extract(epoch FROM pg_postmaster_start_time())*1000000)::bigint"
    boot = int(c.sql(2, boot_sql))
    required = c.sql(2, "SELECT pg_current_wal_flush_lsn()")
    council(f"UPDATE council SET system_id={sid}, timeline={timeline}, boot={boot}, "
            f"required='{required}'")
    ballot(0, 2, ok=False, login=1)
    ballot(0, 1)
    ballot(0, 2)
    expect("decide(0,1,0)", False)
    ballot(0, 4)
    expect("decide(0,1,0)", True)
    wait_until(lambda: c.sql(3, "SELECT config FROM council") == "1", "joint not replayed")
    check(c.sql(3, IDENTITY) == council(IDENTITY), "control lineage")
    control_flush = council("SELECT pg_current_wal_flush_lsn()")
    wait_until(lambda: c.sql(3, f"SELECT pg_last_wal_replay_lsn()>='{control_flush}'") == "t",
               "control WAL lag")
    fence(c, 0)
    c.cmd("pg_ctl", "-D", c.nodes[3], "-w", "promote")
    ctrl = 3
    c.replicate(ctrl, 5)
    expect("decide(0,1,0)", False)
    expect("decide(1,1,0)", False)
    ballot(1, 3)
    ballot(1, 4)
    expect("decide(1,1,0)", False)
    ballot(1, 2)
    expect("decide(1,1,0)", True)
    ballot(2, 1, 4, False)
    ballot(2, 2, 4)
    ballot(2, 2, 5, False)
    ballot(2, 3, 5)
    expect("decide(2,1,4)", False)
    ballot(2, 4, 4)
    expect("decide(2,1,5)", False)
    # Even a valid majority may not promote on stale physical evidence.
    council(f"INSERT INTO exclusion VALUES(1,1,{boot},{sid},{timeline},'{required}'),"
            f"(2,1,{boot-1},{sid},{timeline},'{required}')")
    expect("decide(2,1,4)", False)
    print("control promotion during joint stage, stale votes, retired voter, split "
          "vote, double vote and wrong fence rejected", flush=True)

    stale = c.session("prior-writer", "BEGIN; INSERT INTO journal VALUES(77,1,'pending')")
    c.wait("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='prior-writer' "
           "AND state='idle in transaction')")
    wait_until(lambda: c.sql(4, CENSUS) == c.sql(2, CENSUS), "payload lag")
    check(c.sql(4, IDENTITY) == f"{sid}|{timeline}", "foreign timeline")
    check(int(c.sql(2, boot_sql)) == boot, "boot changed")
    fence(c, 2)
    stale.stdin.write("COMMIT;\n")
    stale.stdin.close()
    stale.wait(timeout=15)
    check("terminating connection" in stale.stderr.read() or stale.returncode != 0,
          "old session survived")
    wait_until(lambda: c.sql(4, f"SELECT pg_last_wal_replay_lsn()>='{required}'") == "t",
               "data WAL lag")
    replayed = c.sql(4, "SELECT pg_last_wal_replay_lsn()")
    # The trusted issuer presents two invalid candidate observations in
    # rolled-back transactions. Neither may win even with a real fence.
    for line, position in [(int(timeline)+1, replayed), (int(timeline), "0/0")]:
        check(council(f"BEGIN; INSERT INTO exclusion VALUES(2,1,{boot},{sid},{line},'{position}'); "
                      "SELECT decide(2,1,4); ROLLBACK") == "f", "wrong timeline or LSN")
    council(f"INSERT INTO exclusion VALUES(2,1,{boot},{sid},{timeline},'{replayed}')")
    # Two controllers race with the same ticket. Only one CAS can install it.
    first = c.session("first", "BEGIN; SELECT decide(2,1,4)", cell=ctrl)
    wait_until(lambda: council("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
               "application_name='first' AND state='idle in transaction')") == "t", "first")
    other = c.session("other", "SELECT decide(2,1,4)", cell=ctrl)
    wait_until(lambda: council("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
               "application_name='other' AND wait_event_type='Lock')") == "t", "contender")
    commit(first)
    other.stdin.close()
    check(other.wait(timeout=10) == 0 and other.stdout.read().strip() == "f", "second winner")
    check(council("SELECT config,term,winner FROM council") == "2|2|4", "wrong candidate")
    proof_sql = "SELECT row_to_json(elected) FROM elected"
    proof = council(proof_sql)
    check(json.loads(proof)["signers"] == [2, 4], "vote mix")
    # A delayed, conflicting supervisor observation cannot rewrite the
    # adopted decision. The control standby must have the same proof.
    council("UPDATE exclusion SET replayed='0/0' WHERE config=2")
    expect("decide(2,1,4)", False)
    check(council(proof_sql) == proof, "rewritten evidence")
    wait_until(lambda: c.sql(5, proof_sql) == proof, "missing decision proof on standby")
    c.cmd("pg_ctl", "-D", c.nodes[4], "-w", "promote")
    c.replicate(4, 6)
    c.sql(4, "UPDATE installation SET term=2")
    check(c.sql(4, "SELECT count(*) FROM journal WHERE id=77") == "0", "old commit")
    check(c.sql(4, apply(13)) == "route", "old term")
    check(json.loads(c.sql(4, CENSUS)) == data["images"], "promoted payload")
    data["cuts"] = json.loads(council("SELECT json_agg(signers ORDER BY config) FROM cut"))
    data["votes"] = json.loads(council("SELECT json_agg(ARRAY[voter,motion] ORDER BY voter) "
                                       "FROM ballot WHERE config=2"))
    print("old session excluded, second CAS lost, promoted payload byte-exact", flush=True)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="authority-") as tmp:
        c = Cells(Path(tmp), args.pg_bin.resolve())
        try:
            data = exercise(c)
        finally:
            c.close()
            for retired in c.work.glob("retired-*"):
                retired.chmod(0o700)
    args.output.write_text(json.dumps(data, separators=(",", ":"))+"\n")


if __name__ == "__main__":
    main()
