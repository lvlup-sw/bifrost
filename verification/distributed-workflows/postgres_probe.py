"""Check a disposable primary/standby history against Fleet.execute with Lean."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from verify import ROOT, check_lean_and_z3, require, run


def view(snapshot):
    routes, catalog, version, rights, high, jobs, receipts = snapshot
    paths = ",".join(f"({c},{e})" for c, e in routes)
    leases = ",".join("⟨" + ",".join(map(str, job)) + "⟩" for job in jobs or [])
    return f"⟨[{paths}],{catalog},{version},{rights or []},{high},[{leases}],{receipts or []}⟩"


def probe(directory, pg, output):
    # Private Unix sockets only. Never inherit a host, service or credentials.
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env.update(PGHOST=str(directory), PGUSER="probe", PGDATABASE="postgres",
               PGCONNECT_TIMEOUT="5", PGOPTIONS="-c statement_timeout=12000")
    primary, standby = directory / "a", directory / "b"
    sessions = []

    def command(tool, *args):
        return subprocess.check_output([pg/tool, *map(str, args)], env=env,
                                       text=True, timeout=45).strip()

    def start(data):
        command("pg_ctl", "-D", data, "-l", directory / (data.name + ".log"), "-w", "start")

    def sql(statement, port=5621):
        return command("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", port, "-c", statement)

    def session(name, stderr=None):
        proc = subprocess.Popen([pg/"psql", "-p", "5621", "-XqAt", "-v", "ON_ERROR_STOP=1"],
                                env={**env, "PGAPPNAME": name}, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=stderr, text=True)
        sessions.append(proc)
        return proc

    def write(proc, query):
        proc.stdin.write(query + ";\n")
        proc.stdin.flush()

    def expect(proc, expected):
        if proc.stdout.readline().strip() != expected:
            raise RuntimeError(f"expected {expected} from held session")

    def wait_for(query):
        for _ in range(100):
            if sql(query) == "t":
                return
            time.sleep(0.05)
        raise RuntimeError("Timed out waiting for " + query)

    def image(port=5621):
        return json.loads(sql("SELECT image FROM snapshot", port))

    history = []
    proof = ["import Fleet", "open Bifrost.Fleet", "set_option maxRecDepth 4000"]

    def record(cmd, result):
        before = history[-1]["image"]
        after = image()
        if result not in ("t", "f"):
            raise RuntimeError(result)
        if result == "f" and before != after:
            raise RuntimeError("a rejected operation changed committed state")
        rhs = f"some {view(after)}" if result == "t" else "none"
        proof.append(f"example : execute {view(before)} ({cmd}) = {rhs} := by decide")
        history.append(dict(cmd=cmd, result=result, image=after))

    def action(cmd, statement):
        record(cmd, sql("SELECT " + statement))

    def job(op, values):
        args = ",".join(map(str, values))
        action(f".{op} ⟨{args}⟩", f"{'grant_job' if op == 'grant' else 'settle'}({args})")

    def roundtrip(proc):
        write(proc, "COMMIT; SELECT 'committed'")
        expect(proc, "committed")

    try:
        command("initdb", "-D", primary, "--no-locale", "-E", "UTF8", "-U", "probe", "-A", "trust")
        with (primary/"postgresql.conf").open("a") as f:
            f.write(f"\nlisten_addresses=''\nunix_socket_directories='{directory}'\n"
                    "port=5621\nfsync=on\nsynchronous_commit=on\nwal_level=replica\n")
        start(primary)
        command("pg_basebackup", "-D", standby, "-R", "-X", "stream", "-p", "5621")
        with (standby/"postgresql.conf").open("a") as f:
            f.write("\nport=5622\n")
        start(standby)
        with (primary/"postgresql.conf").open("a") as f:
            f.write("\nsynchronous_standby_names='*'\n")
        command("pg_ctl", "-D", primary, "reload")
        wait_for("SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync' "
                 "AND state='streaming')")
        command("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", "5621",
                "-f", ROOT/"projection.sql")
        history.append(dict(cmd="init", image=image()))
        proof.append(f"example : initial [(0,0),(1,0)] = {view(image())} := by decide")

        # Both sessions hold different bucket locks. A third session must
        # wait for bucket 1 and then reject its old epoch.
        first, second, stale = session("first"), session("second"), session("stale")
        for proc, query in [(first, "move_bucket(0,0,0,1)"), (second, "move_bucket(1,1,0,0)")]:
            write(proc, "BEGIN; SELECT " + query)
            expect(proc, "t")
        write(stale, "SELECT grant_job(1,1,1,0,0,0,7)")
        wait_for("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='stale' "
                 "AND wait_event_type='Lock')")
        roundtrip(first)
        record(".move 0 0 0 1", "t")
        roundtrip(second)
        expect(stale, "f")
        record(".move 1 1 0 0", "t")
        record(".grant ⟨1,1,1,0,0,0,7⟩", "f")

        a = (1, 1, 0, 1, 0, 0, 10)
        b = (0, 2, 1, 1, 0, 0, 11)
        job("grant", a)
        job("grant", b)
        action(".retire 2 0", "resize(2,0)")
        action(".activate 0", "activate(0)")
        action(".activate 0", "activate(0)")
        action(".move 0 1 1 0", "move_bucket(0,1,1,0)")
        job("settle", b)
        job("grant", (0, 2, 1, 1, 0, 0, 12))
        action(".retire 2 0", "resize(2,0)")
        action(".issue 1", "resize(0,1)")
        job("grant", (0, 3, 1, 1, 1, 1, 13))
        job("grant", (0, 3, 1, 1, 1, 2, 14))
        job("settle", b)
        job("settle", (0, 3, 1, 1, 1, 2, 14))
        job("grant", (0, 3, 1, 1, 1, 2, 14))
        job("grant", (0, 3, 1, 1, 1, 2, 15))
        job("settle", (0, 3, 1, 1, 1, 2, 14))
        # A rolled-back settlement must not release the old pinned grant.
        sql("BEGIN; SELECT settle(1,1,0,1,0,0,10); ROLLBACK")
        if image() != history[-1]["image"]:
            raise RuntimeError("rollback changed the projection")

        # Make a locally visible but unconfirmed suffix by disconnecting
        # the synchronous standby. No client may release that job yet.
        # No new writes are accepted in the probe after loss of redundancy.
        lsn = sql("SELECT pg_current_wal_flush_lsn()")
        wait_for(f"SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state='sync' "
                 f"AND flush_lsn >= '{lsn}'::pg_lsn)")
        command("pg_ctl", "-D", standby, "-m", "fast", "-w", "stop")
        writer = session("unconfirmed", subprocess.PIPE)
        write(writer, "SELECT settle(1,1,0,1,0,0,10)")
        wait_for("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
                 "application_name='unconfirmed' AND wait_event='SyncRep')")
        # A backend still waiting in SyncRep can retain its MVCC locks.
        # Interrupt only our own waiting backend after local commit.
        if sql("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE "
               "application_name='unconfirmed' AND wait_event='SyncRep'") != "t":
            raise RuntimeError("lost the replication wait before cancellation")
        writer.stdin.close()
        writer.wait(timeout=10)
        warning = writer.stderr.read()
        if "synchronous replication" not in warning:
            raise RuntimeError("missing cancellation warning: " + warning)
        local = image()
        if local == history[-1]["image"] or len(local[5]) != 1:
            raise RuntimeError("expected one locally visible but unconfirmed settlement")
        # Fence the old writer, then restart and promote the intact prefix.
        command("pg_ctl", "-D", primary, "-m", "immediate", "-w", "stop")
        start(standby)
        command("pg_ctl", "-D", standby, "-w", "promote")
        if sql("SELECT pg_is_in_recovery()", 5622) != "f" or image(5622) != history[-1]["image"]:
            raise RuntimeError("promotion lost the acknowledged projection")
        history.append(dict(cmd="promote", image=image(5622), flush_lsn=lsn, lost_tail=local,
                            warning=warning.strip()))
        proof.append(f"example : execute {view(history[-2]['image'])} "
                     f"(.settle ⟨1,1,0,1,0,0,10⟩) = some {view(local)} := by decide")
        proof.append(f"example : ({view(history[-2]['image'])} : View) = "
                     f"{view(history[-1]['image'])} := by decide")
        source = directory / "Replay.lean"
        source.write_text("\n".join(proof) + "\n")
        if output:
            output.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(source, output/"Replay.lean")
            (output/"history.json").write_text(json.dumps(history, indent=2) + "\n")
        lean = os.environ.get("LEAN", "lean")
        result = run([lean, source.name], directory, LEAN_PATH=str(directory))
        require(result.returncode == 0, result)
        print(command("pg_ctl", "--version"), len(history)-2,
              "SQL commands checked by Lean, rollback and promotion preserved snapshot")
    finally:
        for proc in sessions:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)
        for data in (standby, primary):
            if (data/"postmaster.pid").exists():
                command("pg_ctl", "-D", data, "-m", "immediate", "-w", "stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="bfpg-", dir="/tmp") as tmp:
        work = Path(tmp)
        check_lean_and_z3(work)
        probe(work, args.pg_bin.resolve(), args.output)
