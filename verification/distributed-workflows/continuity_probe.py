"""Sever two private replication links and test durable turn recovery."""
import argparse
from pathlib import Path
import tempfile

from cells_probe import Cells, check
from sustained_probe import PROJECT
from shared_probe import wait_until

IMAGE = """SELECT term,next_class,
    (SELECT coalesce(array_agg(id ORDER BY id),'{}') FROM receipt),
    (SELECT coalesce(array_agg(id ORDER BY id),'{}') FROM job WHERE revision=2)
    FROM lane"""


def select_slot(term, turn):
    # The commit includes the cursor. A rejected ordinal cannot advance it.
    return f"""WITH accepted AS (
        SELECT * FROM finish(ARRAY[{turn+1}],ARRAY[{101+turn}],{7+term})
    ) UPDATE lane SET next_class=(next_class+1)%3
      WHERE term={term} AND next_class={turn} AND
        EXISTS (SELECT FROM accepted WHERE outcome='accepted')
      RETURNING next_class"""


def exercise(c):
    c.nodes.append(c.work/"node5")
    c.ports.extend([5633, 5634, 5635])
    c.initialize(PROJECT/"settle.sql")
    sql = c.sql
    sql(2, """CREATE TABLE lane(term int,next_class int);
              INSERT INTO lane VALUES(0,0);
              INSERT INTO job SELECT i,i%2,100+i,1,repeat('x',1024)::bytea
                FROM generate_series(1,3) i""")
    c.replicate(2, 3)
    for term in range(2):
        primary, standby = 2+term, 3+term
        check(sql(2, select_slot(term, term)) == str(term+1), "selection failed")
        protected = sql(2, IMAGE)
        lsn, system = sql(2, """SELECT pg_current_wal_flush_lsn(),
                              (pg_control_system()).system_identifier""").split("|")
        wait_until(lambda: sql(standby, f"SELECT pg_last_wal_replay_lsn()>='{lsn}'") == "t",
                   "standby did not replay")
        check(sql(standby, IMAGE) == protected, "confirmed image mismatch")

        # Local test shim for a severed WAL transport. The writer is still alive.
        sql(standby, "ALTER SYSTEM SET primary_conninfo = ''")
        sql(standby, "SELECT pg_reload_conf()")
        c.wait("SELECT NOT EXISTS (SELECT FROM pg_stat_replication)")
        check(sql(standby, "SELECT pg_is_in_recovery()") == "t", "unexpected promotion")
        session = c.session("isolated", select_slot(term, term+1))
        c.wait("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
               "application_name='isolated' AND wait_event='SyncRep')")
        check(sql(standby, IMAGE) == protected, "unconfirmed advance")
        c.stop(primary)
        check(not (c.nodes[primary]/"postmaster.pid").exists(), "writer not excluded")
        session.stdin.close()
        check(session.wait(timeout=10) != 0, "isolated commit acknowledged")
        check(sql(standby, "SELECT (pg_control_system()).system_identifier") == system
              and sql(standby, IMAGE) == protected, "wrong standby")
        c.cmd("pg_ctl", "-D", c.nodes[standby], "-w", "promote")
        c.ports[2] = 5630+standby
        check(sql(2, "SELECT pg_is_in_recovery()") == "f" and sql(2, IMAGE) == protected,
              "lost confirmed prefix or published isolated tail")
        c.replicate(standby, standby+1)
        sql(2, "UPDATE lane SET term=term+1; UPDATE gate SET term=term+1")
        check(sql(2, select_slot(term, term+1)) == "", "accepted stale term")
        check(sql(2, IMAGE) == str(term+1)+protected[1:], "stale turn advanced")
        print(f"promotion {term+1} restored {protected}, rejected old term", flush=True)

    check(sql(2, select_slot(2, 2)) == "0", "recovery class starved")
    check(sql(2, IMAGE) == "2|0|{1,2,3}|{1,2,3}", "final census")
    print("three slots committed once, next class 0")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="continuity-") as tmp:
        c = Cells(Path(tmp), args.pg_bin.resolve())
        try:
            exercise(c)
        finally:
            c.close()


if __name__ == "__main__":
    main()
