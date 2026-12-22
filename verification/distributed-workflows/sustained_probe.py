"""ABBA windows on private physical replicas. Only the driver promotes."""
import argparse
import csv
import json
from pathlib import Path
import subprocess
import tempfile

from cells_probe import Cells, check
from shared_probe import wait_until

PROJECT = Path(__file__).resolve().parents[1] / "benchmarks/postgres-dispatch/CombinerBench"
CASES = [(1200, 128, "none"), (4000, 32, "none"), (2400, 32, "lost"), (2400, 32, "ack")]
DLL = PROJECT / "bin/Release/net10.0/CombinerBench.dll"


def bootstrap(c):
    node = c.nodes[2]
    c.cmd("initdb", "-D", node, "--no-locale", "-E", "UTF8", "-U", "probe", "-A", "trust")
    with (node/"postgresql.conf").open("a") as conf:
        conf.write(f"\nlisten_addresses=''\nunix_socket_directories='{c.work}'\n"
                   "port=5632\nfsync=on\nsynchronous_commit=on\nwal_level=replica\n")
    c.start(2)
    for schema in ("settle.sql", "adaptive.sql", "compact.sql"):
        c.cmd("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", 5632, "-f", PROJECT/schema)
    # Reject wrong term, old cursor, invented next class, partial success and replay.
    checks = """TRUNCATE job,receipt;
        UPDATE scheduler SET version=0,turn=0;
        INSERT INTO job VALUES (1,0,101,1,'x'),(2,1,102,1,'y');
        DO $$
        BEGIN
          BEGIN
            PERFORM drain(ARRAY[1,2],ARRAY[101,999],7,0,0);
            RAISE EXCEPTION 'accepted stale sibling';
          EXCEPTION WHEN raise_exception THEN
            IF SQLERRM<>'incomplete batch' THEN RAISE; END IF;
          END;
          BEGIN
            PERFORM drain(ARRAY[1],ARRAY[101],7,0,0);
            RAISE EXCEPTION 'accepted incorrect cursor';
          EXCEPTION WHEN raise_exception THEN
            IF SQLERRM<>'wrong turn' THEN RAISE; END IF;
          END;
          IF EXISTS (SELECT FROM receipt) OR EXISTS (SELECT FROM job WHERE revision<>1)
             OR EXISTS (SELECT FROM scheduler WHERE version<>0)
          THEN RAISE EXCEPTION 'partial update'; END IF;
          PERFORM drain(ARRAY[1],ARRAY[101],7,0,1);
          BEGIN
            PERFORM drain(ARRAY[2],ARRAY[102],7,0,0);
            RAISE EXCEPTION 'reused version';
          EXCEPTION WHEN no_data_found THEN NULL; END;
          BEGIN
            PERFORM drain(ARRAY[2],ARRAY[102],6,1,0);
            RAISE EXCEPTION 'reused term';
          EXCEPTION WHEN no_data_found THEN NULL; END;
          BEGIN
            PERFORM drain(ARRAY[1],ARRAY[101],7,1,1);
            RAISE EXCEPTION 'duplicate advanced cursor';
          EXCEPTION WHEN raise_exception THEN
            IF SQLERRM<>'incomplete batch' THEN RAISE; END IF;
          END;
          IF (SELECT count(*) FROM receipt)<>1 OR
             NOT EXISTS (SELECT FROM scheduler WHERE version=1 AND turn=1)
          THEN RAISE EXCEPTION 'bad census'; END IF;
        END $$"""
    c.sql(2, checks)
    c.sql(2, checks.replace("PERFORM drain(", "PERFORM compact_drain("))
    compact_checks(c)
    (c.work/"combiner-fixture").touch()
    c.ports.extend([5633, 5634])
    c.replicate(2, 3)
    print(c.sql(2, "SELECT version(),current_setting('synchronous_commit'),"
                "current_setting('fsync'),sync_state FROM pg_stat_replication"), flush=True)


def compact_checks(c):
    """Exercise the subset that cannot be acknowledged with a scalar."""
    c.sql(2, """TRUNCATE job,receipt;
        UPDATE scheduler SET version=0,turn=0;
        INSERT INTO job VALUES (1,0,101,1,'x'),(2,1,102,1,'y'),(3,2,103,1,'z')""")
    holder = c.session("hold", "BEGIN; SELECT id FROM job WHERE id=2 FOR UPDATE")
    check(holder.stdout.readline().strip() == "2", "lock not held")
    c.sql(2, """DO $$
      BEGIN
        BEGIN
          PERFORM compact_drain(ARRAY[1,2],ARRAY[101,102],7,0,0);
          RAISE EXCEPTION 'skipped lock accepted';
        EXCEPTION WHEN raise_exception THEN
          IF SQLERRM<>'incomplete batch' THEN RAISE; END IF;
        END;
        BEGIN
          PERFORM compact_drain(ARRAY[1,1],ARRAY[101,101],7,0,1);
          RAISE EXCEPTION 'duplicate ordinal accepted';
        EXCEPTION WHEN raise_exception THEN
          IF SQLERRM<>'incomplete batch' THEN RAISE; END IF;
        END;
        IF EXISTS (SELECT FROM receipt) OR EXISTS (SELECT FROM job WHERE revision<>1)
           OR EXISTS (SELECT FROM scheduler WHERE version<>0 OR turn<>0)
        THEN RAISE EXCEPTION 'partial batch escaped'; END IF;
      END $$""")
    holder.communicate("ROLLBACK;\n", timeout=5)
    check(holder.returncode == 0, "lock release")
    # The last ordinary ordinal differs from the last tenant in key order.
    check(c.sql(2, "SELECT compact_drain(ARRAY[2,1,3],ARRAY[102,101,103],7,0,1)") == "1"
          and c.sql(2, "SELECT turn,(SELECT count(*) FROM receipt) FROM scheduler") == "1|3",
          "wrong input order or receipt census")


def send(p, msg):
    p.stdin.write(str(msg)+"\n")
    p.stdin.flush()


def promote(c, p=None, fault="ack"):
    old = c.ports[2]-5630
    replica = old+1
    if replica+1 == len(c.nodes):
        c.nodes.append(c.work/f"node{replica+1}")
        c.ports.append(5631+replica)
    lsn, system = c.sql(2, "SELECT pg_current_wal_flush_lsn(),"
                        "(pg_control_system()).system_identifier").split("|")
    wait_until(lambda: c.sql(replica, f"SELECT pg_last_wal_replay_lsn()>='{lsn}'") == "t",
               "standby behind")
    if fault in ("lost", "warning"):
        c.sql(replica, "ALTER SYSTEM SET primary_conninfo = ''")
        c.sql(replica, "SELECT pg_reload_conf()")
        c.wait("SELECT NOT EXISTS (SELECT FROM pg_stat_replication)")
        send(p, "isolated")
        c.wait("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
               "application_name='sustained' AND wait_event='SyncRep')")
    if fault == "warning":
        check(c.sql(2, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE "
                    "application_name='sustained' AND wait_event='SyncRep'") == "t", "lost wait")
        result = p.stdout.readline().split()
        check(len(result) == 3 and result[0] == "withheld", "published unconfirmed batch")
        done, version = map(int, result[1:])
        image = "SELECT (SELECT count(*) FROM receipt),version FROM scheduler"
        local, advanced = map(int, c.sql(2, image).split("|"))
        check(0 < local-done <= 32 and advanced == version+1, "expected local suffix")
    c.stop(old)
    check(not (c.nodes[old]/"postmaster.pid").exists(), "writer not excluded")
    check(c.sql(replica, "SELECT (pg_control_system()).system_identifier") == system and
          c.sql(replica, "SELECT pg_is_in_recovery()") == "t", "wrong standby")
    c.cmd("pg_ctl", "-D", c.nodes[replica], "-w", "promote")
    c.ports[2] = c.ports[replica]
    c.replicate(replica, replica+1)
    c.sql(2, "UPDATE gate SET term=8; UPDATE scheduler SET term=8")
    if fault == "warning":
        check(c.sql(2, image) == f"{done}|{version}", "promoted unconfirmed suffix")
        print("withheld", local-done, "visible items and restored version", version)
    elif p is not None:
        send(p, c.ports[2])


def cursor_check(c):
    """Force both ordinary classes and a recovery-only drain between them."""
    c.sql(2, """TRUNCATE job,receipt;
        UPDATE scheduler SET version=0,turn=0;
        INSERT INTO job VALUES (1,0,101,1,'x'),(2,2,102,1,'y'),(3,1,103,1,'z'),
                               (4,2,104,1,'r')""")

    def image(version, turn):
        query = """SELECT version,turn,(SELECT count(*) FROM receipt),
                   (SELECT count(*) FROM job WHERE revision=2) FROM scheduler"""
        check(c.sql(2, query) == f"{version}|{turn}|{version}|{version}", "cursor image")

    def apply(i, turn, term=7):
        outcome = c.sql(2, f"SELECT compact_drain(ARRAY[{i}],ARRAY[{100+i}],{term},{i-1},{turn})")
        check(outcome == str(i), "missing receipt")
        image(i, turn)

    apply(1, 1)
    apply(2, 1)
    c.sql(2, f"BEGIN; SELECT * FROM compact_drain(ARRAY[3],ARRAY[103],7,2,0); ROLLBACK")
    image(2, 1)
    apply(3, 0)
    promote(c)
    image(3, 0)
    apply(4, 0, 8)
    print("recovery preserved both turns, rollback preserved version 2, promotion restored 3/0")


def window(c, case, policy, mode):
    env = {**c.env, "DOTNET_TieredCompilation": "0",
           "COMBINER_SLEEP_TO_DUE": "1" if mode in ("compare", "low-spin", "timers", "sweep") else "0"}
    if mode in ("low-spin", "timers", "sweep"):
        env["DOTNET_ThreadPool_UnfairSemaphoreSpinLimit"] = "0"
    rate, cap, fault = case
    env["COMBINER_ROUND_UP"] = "1" if mode in ("timers", "sweep") else "0"
    with subprocess.Popen(["dotnet", DLL, c.work, str(rate), policy, str(cap), fault],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                          env=env) as process:
        try:
            send(process, c.ports[2])
            if fault != "none":
                msg = process.stdout.readline().strip()
                check(msg == ("suppress" if fault == "ack" else "disconnect"), msg)
                promote(c, process, fault)
            output = process.stdout.readline()
            check(process.wait(timeout=15) == 0, "combiner failed")
            if fault == "warning":
                check(not output, "unexpected completion after warning")
                return
            row = json.loads(output)
            if mode in ("low-spin", "timers", "sweep"):
                row["spinLimit"] = 0
            return row
        finally:
            if process.poll() is None:
                process.terminate()


def cases_for(mode):
    if mode in ("timers", "sweep"):
        return CASES[1:2]
    return CASES[:2] if mode in ("isolate", "low-spin") else CASES


def order(mode, block):
    if mode == "isolate":
        controls = ["no-cursor", "no-reserve", "no-fill"]
        offset = block % len(controls)
        half = ["adaptive", *controls[offset:], *controls[:offset]]
        return half + half[::-1]
    if mode == "sweep":
        return ["r13", "sweep", "sweep", "r13"]
    return ["r13", "compact", "compact", "r13"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    probes = parser.add_mutually_exclusive_group()
    probes.add_argument("--cursor-only", action="store_true")
    probes.add_argument("--warning-only", action="store_true")
    parser.add_argument("--blocks", type=int, default=2)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--mode", choices=["isolate", "compare", "low-spin", "timers", "sweep"], default="compare")
    args = parser.parse_args()
    if args.mode in ("low-spin", "isolate", "timers") and (args.smoke or args.cursor_only):
        parser.error("experimental controls cannot take over a lane")
    if args.cursor_only and args.mode == "sweep":
        parser.error("use --mode compare for the shared compact SQL cursor test")
    if args.warning_only and args.mode != "compare":
        parser.error("--warning-only needs --mode compare")
    if not args.cursor_only and not args.warning_only and not args.output:
        parser.error("supply --output or use --cursor-only")
    check(args.cursor_only or (DLL.is_file() and args.blocks > 0),
          "build CombinerBench in Release and use positive blocks")
    with tempfile.TemporaryDirectory(prefix="sustained-") as tmp:
        c = Cells(Path(tmp), args.pg_bin.resolve())
        try:
            bootstrap(c)
            if args.warning_only:
                window(c, (2400, 32, "warning"), "compact", args.mode)
                return
            if args.cursor_only:
                cursor_check(c)
                return
            with args.output.open("w", newline="") as out:
                writer = None
                cases = CASES[2:] if args.smoke else cases_for(args.mode)
                if args.smoke and args.mode == "sweep":
                    cases = [(32, 32, "none"), *cases]
                for case in cases:
                    for block in range(1 if args.smoke else args.blocks):
                        for policy in (order(args.mode, block)[1:2] if args.smoke else order(args.mode, block)):
                            row = dict(block=block, **window(c, case, policy, args.mode))
                            if policy == "sweep" and case[0] == 32:
                                check(row["recoveryTimers"] > 0 and row["repairCount"] == 16,
                                      "idle timer did not service scheduled work")
                            if writer is None:
                                writer = csv.DictWriter(out, fieldnames=row, lineterminator="\n")
                                writer.writeheader()
                            writer.writerow(row)
                            out.flush()
                            print(case, block, policy, round(row["perSecond"]), row["cuts"],
                                  row["retries"], row["reconciled"], flush=True)
        finally:
            c.close()


if __name__ == "__main__":
    main()
