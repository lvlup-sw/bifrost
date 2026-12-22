"""Disposable PostgreSQL exercise for the proposed foundations, no external DSN."""
import argparse
import json
from pathlib import Path
import tempfile

from cells_probe import Cells, check
from shared_probe import commit, wait_until
from verify import ROOT

MATRIX = """SELECT json_agg(json_build_array(j.op,r.slot,coalesce(o.kind,0),
    coalesce(m.kind,0),coalesce(l.kind,0)) ORDER BY j.id)
    FROM job j JOIN receipt r USING(id) LEFT JOIN obligation o USING(id)
    LEFT JOIN outbox m USING(id) LEFT JOIN ledger l USING(id) WHERE j.id<=17"""
ARMS = """SELECT json_build_array(
    (SELECT coalesce(json_agg(id ORDER BY id),'[]') FROM job JOIN receipt USING(id) WHERE op=8),
    (SELECT remaining FROM barrier),(SELECT count(*) FROM wake))"""
LOG = "SELECT coalesce(json_agg(id ORDER BY id),'[]') FROM journal"


def ready(c, name, condition="state='idle in transaction'"):
    c.wait(f"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='{name}' "
           f"AND {condition})")


def finish(p):
    p.stdin.close()
    check(p.wait(timeout=20) == 0, p.stderr.read())
    return p.stdout.read().strip()


def kernel(c):
    def sql(q):
        return c.sql(2, q)

    def drain(ids, extra=""):
        return f"SELECT outcome FROM drain(ARRAY{ids},1,1{extra}) ORDER BY ordinal"

    def cases(ids, expected, extra=""):
        actual = sql("SET ROLE submitter; " + drain(ids, extra)).splitlines()
        check(actual == expected.split(), (ids, actual, expected))

    check(sql("SELECT has_table_privilege('submitter','job','UPDATE')") == "f", "bypass")
    check(sql("SELECT has_function_privilege('enlisted',"
              "'drain(int[],int,int,bool,int,int)','EXECUTE')") == "f", "caller bypass")
    check(sql("SET ROLE enlisted; SELECT outcome FROM enqueue_only(ARRAY[1],1,1)") == "stale",
          "caller obtained grant")
    unsafe = c.session("isolation", "BEGIN ISOLATION LEVEL REPEATABLE READ; " + drain([30]))
    unsafe.stdin.close()
    check(unsafe.wait(timeout=10) != 0 and "requires READ COMMITTED" in unsafe.stderr.read(),
          "accepted stale snapshot isolation")
    check(sql("SELECT eligible(now(),now())") == "f", "expiry equality")
    sql("UPDATE job SET expiry='infinity' WHERE id=27")
    hold = c.session("hold", "BEGIN; SELECT pg_advisory_xact_lock(40601)")
    ready(c, "hold")
    expiry = c.session("expiry", drain([27]))
    ready(c, "expiry", "wait_event='advisory'")
    hold.stdin.write("UPDATE job SET expiry=clock_timestamp() WHERE id=27;\n")
    commit(hold)
    check(finish(expiry) == "stale", "sampled time before gate")
    cases(list(range(21, 30)), "stale " * 9)
    cases([7], "stale", ",false,11")
    cases([7], "stale", ",false,10,4")
    cases([1, 2, 13], "stale stale stale", ",true")
    check(sql("SELECT count(*) FROM receipt") == "0", "unauthorized receipt")
    check(sql("BEGIN; SAVEPOINT entry; " + drain([30], ",true") +
              "; ROLLBACK TO entry; COMMIT") == "ok", "savepoint")
    check(sql("SELECT revision FROM job WHERE id=30") == "0", "rollback leak")

    # Barrier is separate from the parent row. The parent planner cannot
    # be needed for a child completion or for the durable wake.
    parent = c.session("parent", "BEGIN; SELECT * FROM parent FOR UPDATE")
    ready(c, "parent")
    # Negative control: a direct parent FK must wait even on an insert.
    sql("CREATE TABLE broken_wake(id int PRIMARY KEY REFERENCES parent)")
    blocked = c.session("broken", "INSERT INTO broken_wake VALUES(1)")
    ready(c, "broken", "wait_event_type='Lock'")
    arm = c.session("arm", "BEGIN; SELECT * FROM job WHERE id=19 FOR UPDATE")
    ready(c, "arm")
    frames = []

    def capture(ids, eligible, committed):
        frames.append([ids, eligible, int(committed), *json.loads(sql(ARMS))])

    check(sql("BEGIN; " + drain([8, 18, 18]) + "; ROLLBACK") == "ok\nok\nstale", "outer")
    capture([8, 18, 18], [8, 18], False)
    cases([8, 19, 8, 28], "ok busy stale stale")
    capture([8, 19, 8], [8], True)
    commit(arm)
    cases([19, 18, 18, 19, 8], "ok ok stale stale stale")
    capture([19, 18, 18, 19, 8], [18, 19], True)
    cases([18, 19], "stale stale")
    capture([18, 19], [], True)
    check(sql("SELECT rev FROM parent") == "0", "advanced parent under lock")
    commit(parent)
    finish(blocked)
    cases(list(range(1, 18)), "ok " * 7 + "stale " + "ok " * 9)
    check(sql("SELECT count(DISTINCT sample) FROM receipt WHERE id<=17 AND id<>8") == "1",
          "multiple samples")
    check(sql("SELECT count(*) FROM job LEFT JOIN receipt USING(id) WHERE "
              "revision<>(receipt.id IS NOT NULL)::int") == "0", "torn receipt")
    matrix = json.loads(sql(MATRIX))
    check(len(matrix) == 17 and frames[-1][3:] == [[8, 18, 19], 0, 1], "projection")
    print("matrix, mixed Busy, duplicate final arms and rollback observed", flush=True)

    for commit_outer, epoch in [(False, 1), (True, 2)]:
        writer = c.session("caller", "BEGIN; SET ROLE enlisted; SELECT outcome FROM enqueue_only(ARRAY[20]," +
                           str(epoch) + ",1)")
        ready(c, "caller")
        seal = c.session("seal", "BEGIN; SELECT pg_advisory_xact_lock(40601); "
                         "UPDATE installation SET epoch=epoch+1")
        ready(c, "seal", "wait_event='advisory'")
        check(sql("SELECT count(*) FROM receipt WHERE id=20") == "0", "dirty receipt")
        writer.stdin.write("COMMIT;\n" if commit_outer else "ROLLBACK;\n")
        check(finish(writer) == "ok", "caller refused")
        ready(c, "seal")
        old = c.session("cached", f"SELECT outcome FROM drain(ARRAY[999,31],{epoch},1)")
        ready(c, "cached", "wait_event='advisory'")
        commit(seal)
        check(finish(old) == "route\nroute", "pre-gate snapshot")
        check(sql("SELECT count(*) FROM receipt WHERE id=20") == str(int(commit_outer)), "outer")
    check(sql("UPDATE installation SET opened=true WHERE epoch=1 RETURNING epoch") == "",
          "re-enabled old epoch")
    print("seal waited for caller rollback and commit, cached routes refused", flush=True)
    return matrix, frames


def pair(c, authority, writer, peer):
    c.replicate(writer, peer)
    check(c.sql(peer, "SELECT pg_is_in_recovery()") == "t", "not a standby")
    print(authority, "synchronous pair", writer, peer, flush=True)


def isolate(c, writer, peer, event):
    c.sql(peer, "ALTER SYSTEM SET primary_conninfo = ''")
    c.sql(peer, "SELECT pg_reload_conf()")
    wait_until(lambda: c.sql(writer, "SELECT count(*) FROM pg_stat_replication") == "0", "link")
    # The data branch includes a real guarded transition in the same commit.
    apply = ""
    if writer == 2:
        job = 30 if event == 2 else 31
        apply = f"SELECT outcome FROM drain(ARRAY[{job}],3,1,true); "
    p = c.session("uncertain", "BEGIN; " + apply +
                  f"INSERT INTO journal VALUES({event},1,'binding'); COMMIT", writer)
    where = "FROM pg_stat_activity WHERE application_name='uncertain' AND wait_event='SyncRep'"
    wait_until(lambda: c.sql(writer, "SELECT count(*) " + where) == "1", "sync wait")
    check(c.sql(writer, "SELECT pg_cancel_backend(pid) " + where) == "t", "cancel")
    p.stdin.close()
    check(p.wait(timeout=20) == 0, "expected a locally successful statement")
    if writer == 2:
        check(p.stdout.read().strip() == "ok" and
              c.sql(writer, f"SELECT count(*) FROM receipt WHERE id={job}") == "1",
              "missing provisional receipt")
    warning = p.stderr.read()
    check("canceling wait for synchronous replication" in warning, warning)
    check(c.sql(writer, f"SELECT fingerprint FROM journal WHERE id={event}") == "binding",
          "missing uncertain record")
    check(c.sql(peer, f"SELECT count(*) FROM journal WHERE id={event}") == "0", "tail replicated")


def high_availability(c):
    c.nodes.extend([c.work/"node5", c.work/"node6"])
    c.ports.extend([5633, 5634, 5635, 5636])
    pairs = [(0, 0, 3), (1, 2, 4)]
    for a, w, p in pairs:
        pair(c, a, w, p)
    matrix, arms = kernel(c)
    history = []
    published = [[], []]

    def observe(a, w, p, event):
        local = json.loads(c.sql(w, LOG))
        replica = json.loads(c.sql(p, LOG))
        history.append([a, event, local, replica, published[a]])
        check(set(published[a]) <= set(replica), "escaped receipt")

    def cover(a, w, p, event):
        # Never release on mere presence. Bind the earlier record under
        # the current writer term, then commit a fresh WAL marker.
        expected_term = 2 if event == 5 else 1
        earlier = "" if event == 1 else (
            f"AND EXISTS (SELECT FROM journal WHERE id={2 if event == 3 else 3} "
            "AND fingerprint='binding' AND term=1)")
        query = f"""INSERT INTO journal SELECT {event},term,'binding' FROM installation
            WHERE term={expected_term} AND opened {earlier} RETURNING id"""
        check(c.sql(w, query) == str(event), "confirmation failed")
        wait_until(lambda: c.sql(p, LOG) == c.sql(w, LOG), "cover replay")
        published[a] = json.loads(c.sql(w, LOG))
        observe(a, w, p, event)

    for a, w, p in pairs:
        cover(a, w, p, 1)
        original = c.sql(p, "SHOW primary_conninfo")
        isolate(c, w, p, 2)
        observe(a, w, p, 2)
        c.sql(p, "ALTER SYSTEM SET primary_conninfo = '" + original.replace("'", "''") + "'")
        c.sql(p, "SELECT pg_reload_conf()")
        c.wait("SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync')", cell=w)
        cover(a, w, p, 3)
    for a, w, p in pairs:
        isolate(c, w, p, 4)
        observe(a, w, p, 4)
    for a, w, p in pairs:
        identity = "SELECT (pg_control_system()).system_identifier,(pg_control_checkpoint()).timeline_id"
        check(c.sql(w, identity) == c.sql(p, identity), "foreign timeline")
        c.stop(w)
        check(not (c.nodes[w]/"postmaster.pid").exists(), "old writer")
        check(json.loads(c.sql(p, LOG)) == published[a], "unsafe candidate")
        c.cmd("pg_ctl", "-D", c.nodes[p], "-w", "promote")
        pair(c, a, p, p+2)
        c.sql(p, "UPDATE installation SET term=2")
        check(c.sql(p, "SELECT outcome FROM drain(ARRAY[31]," + str(1+2*a) + ",1)") == "route",
              "stale term")
        if a == 1:
            check(c.sql(p, "SELECT id FROM receipt WHERE id IN (30,31)") == "30",
                  "expected only the covered transition")
            check(json.loads(c.sql(p, MATRIX)) == matrix and
                  json.loads(c.sql(p, ARMS)) == [[8, 18, 19], 0, 1], "lost kernel writes")
        cover(a, p, p+2, 5)
    print("both warned suffixes discarded, earlier covered receipts retained", flush=True)
    return matrix, arms, history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="foundation-") as tmp:
        c = Cells(Path(tmp), args.pg_bin.resolve())
        try:
            c.initialize(ROOT/"foundation.sql")
            matrix, arms, ha = high_availability(c)
        finally:
            c.close()
    args.output.write_text(json.dumps(dict(matrix=matrix, arms=arms, ha=ha), indent=2)+"\n")


if __name__ == "__main__":
    main()
