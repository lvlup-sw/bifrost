"""Lose a locally visible final wake, promote and race two real retries."""
import argparse
import json
from pathlib import Path
import tempfile

from cells_probe import Cells, check
from foundation_probe import finish
from shared_probe import commit, wait_until
from verify import ROOT

IMAGE = "SELECT image FROM arm_snapshot"
ITEMS = "ARRAY[8,30,19,19,18]"


def batch(term):
    return f"SELECT array_to_json(combine_arms({ITEMS},{term}))"


def exercise(c):
    c.initialize(ROOT/"final_arm.sql")
    c.ports.extend([5633, 5634])
    writer, peer = 2, 3
    c.replicate(writer, peer)
    frames = []
    published = 0

    def session(name, sql, condition="state='idle in transaction'"):
        p = c.session(name, sql, writer)
        c.wait("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
               f"application_name='{name}' AND {condition})", cell=writer)
        return p

    def capture(label, outcomes="[]", sync=True):
        local = c.sql(writer, IMAGE)
        if sync:
            wait_until(lambda: c.sql(peer, IMAGE) == local, "replay lag")
        remote = c.sql(peer, IMAGE)
        term = int(c.sql(writer, "SELECT term FROM installation"))
        frames.append([label, term, json.loads(outcomes), json.loads(local),
                       json.loads(remote), published])
        # Validate receipt/state coupling independently of the projection.
        for site in (writer, peer):
            check(c.sql(site, "SELECT bool_and(j.revision=(r.id IS NOT NULL)::int) "
                              "FROM job j LEFT JOIN receipt r USING(id)") == "t", "torn revision")

    seed = c.sql(writer, "SELECT array_to_json(combine_arms(ARRAY[8,18],1))")
    capture("seed", seed)
    lock = session("hold", "BEGIN; SELECT * FROM job WHERE id=30 FOR UPDATE")
    rollback = c.sql(writer, f"BEGIN; {batch(1)}; ROLLBACK")
    capture("abort", rollback)
    c.sql(peer, "ALTER SYSTEM SET primary_conninfo = ''")
    c.sql(peer, "SELECT pg_reload_conf()")
    c.wait("SELECT count(*)=0 FROM pg_stat_replication", cell=writer)
    pending = session("pending", f"BEGIN; {batch(1)}; COMMIT", "wait_event='SyncRep'")
    check(c.sql(writer, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
              "WHERE application_name='pending' AND wait_event='SyncRep'") == "t", "cancel")
    pending.stdin.close()
    check(pending.wait(timeout=15) == 0, "unexpected driver exit")
    notice = pending.stderr.read()
    check("canceling wait for synchronous replication" in notice, notice)
    # psql can report a successful SQL result with this warning. Withhold the ACK.
    capture("uncertain", pending.stdout.read(), sync=False)
    check(frames[-1][3] != frames[-1][4], "missing divergent suffix")
    # Even the row-lock holder can wait for SyncRep on COMMIT. Abort its lock.
    lock.stdin.write("ROLLBACK;\n")
    finish(lock)
    c.stop(writer)
    check(not (c.nodes[writer]/"postmaster.pid").exists(), "old writer still running")
    c.cmd("pg_ctl", "-D", c.nodes[peer], "-w", "promote")
    writer, peer = peer, 4
    c.replicate(writer, peer)
    c.sql(writer, "UPDATE installation SET term=term+1")
    capture("old", c.sql(writer, batch(1)))
    lock = session("hold", "BEGIN; SELECT * FROM job WHERE id=30 FOR UPDATE")
    first = session("winner", f"BEGIN; {batch(2)}")
    capture("compete", c.sql(writer, batch(2)))
    commit(first)
    check(not first.stderr.read().strip(), "unexpected commit notice")
    capture("commit", first.stdout.read())
    check(frames[-1][3] == frames[-1][4], "unconfirmed commit")
    published = 1
    capture("duplicate", c.sql(writer, batch(2)))
    commit(lock)
    # Drop all clients and cold-start the same primary. No notifications
    # or waiter state survive. A new session scans the persisted wake.
    c.stop(writer, mode="fast")
    c.start(writer)
    c.wait("SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync')",
           cell=writer)
    check(c.sql(writer, "SELECT id FROM wake WHERE id=1") == "1", "lost wake")
    capture("rescan")
    return frames


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="final-arm-") as tmp:
        c = Cells(Path(tmp), args.pg_bin.resolve())
        try:
            frames = exercise(c)
        finally:
            c.close()
    args.output.write_text(json.dumps(frames, separators=(",", ":"))+"\n")
    print("Captured", len(frames), "cuts across one lost COMMIT, promotion, retry and restart")


if __name__ == "__main__":
    main()
