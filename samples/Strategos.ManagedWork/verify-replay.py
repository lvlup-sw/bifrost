"""Verify real provider replay after terminating the process at each receipt boundary."""

import argparse
from contextlib import closing, contextmanager
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile
import time
from uuid import uuid4


def wait_for(check, timeout, description):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {description}")


def rows(database, query):
    with closing(sqlite3.connect(database)) as db:
        return db.execute(query).fetchall()


def effects(database):
    return rows(database, "SELECT OperationId, Input, Output FROM Effects")


def inbox(database):
    return rows(database, "SELECT id, status FROM wolverine_incoming_envelopes")


def attempt(log, operation):
    admissions = re.findall(rf"^admitted {re.escape(operation)} ([\w-]+)$", log, re.MULTILINE)
    if len(admissions) != 1:
        raise RuntimeError(f"Expected one admission of {operation}:\n{log}")
    return admissions[0]


def require(condition, failure):
    if not condition:
        raise RuntimeError(failure)


def execute(dll, directory, label, args, expected=0):
    run = subprocess.run(["dotnet", str(dll), *map(str, args)], text=True, capture_output=True, timeout=45)
    log = run.stdout + run.stderr
    (directory / f"{label}.log").write_text(log, encoding="utf-8")
    require(run.returncode == expected, f"{label} returned {run.returncode}, expected {expected}:\n{log}")
    return log


@contextmanager
def worker(dll, path, args):
    with path.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(["dotnet", str(dll), *map(str, args)], stdout=output, stderr=subprocess.STDOUT)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def verify_case(dll, directory, runtime, boundary, timeout):
    database = directory / "sample.sqlite3"
    operation = f"{runtime}-{boundary}-{uuid4().hex}"
    input_text = f"Document for {operation}"
    expected_effect = [(operation, input_text, f"Indexed {input_text}")]

    if runtime == "agent":
        execute(dll, directory, "submit", [runtime, "submit", database, operation])
        initial_command = "worker"
    else:
        initial_command = "submit"

    cut = execute(dll, directory, "cut", [runtime, initial_command, database, operation, boundary], expected=86)
    first_attempt = attempt(cut, operation)
    require(f"process cut {boundary}" in cut, "The process missed the intended cut.")
    require(effects(database) == ([] if boundary == "before" else expected_effect), "Unexpected effect at the cut.")

    if runtime == "wolverine":
        require(rows(database, "SELECT OperationId, Text FROM Documents") == [(operation, input_text)],
                "The outbox command was delivered without its document.")
        pending = inbox(database)
        require(len(pending) == 1 and pending[0][1] == "Incoming", "The inbox item was settled before the cut.")
        envelope_id = pending[0][0]

    def status():
        return execute(dll, directory, "status", [runtime, "status", database, operation])

    def settled():
        if runtime == "agent":
            return f"completed {operation}" in status()
        return inbox(database) == [(envelope_id, "Handled")]

    replay_log = directory / "replay.log"
    with worker(dll, replay_log, [runtime, "worker", database, operation]) as process:
        def live_and_settled():
            require(process.poll() is None, f"Replay worker exited early. See {replay_log}.")
            return settled()

        wait_for(live_and_settled, timeout, f"{runtime} settlement after {boundary} cut")
        log = replay_log.read_text(encoding="utf-8")
        require(attempt(log, operation) != first_attempt, "Redelivery reused the old local receipt.")
        require(f"acknowledging {operation}" in log, "The worker did not wait for local success.")

    require(effects(database) == expected_effect, "Replay must leave exactly one effect with the original ID and input.")
    if runtime == "agent":
        require(f"completed {operation}" in status(), "The recorded success disappeared after worker exit.")
        history = execute(dll, directory, "history", [runtime, "history", database, operation])
        require("activities scheduled 1 completed 1" in history, "Orchestration replay must reuse the recorded activity success.")
    print(f"{runtime} {boundary}: new receipt, original operation, one effect, provider settled", flush=True)


def verify_rollback(dll, directory):
    database = directory / "sample.sqlite3"
    run = execute(dll, directory, "submit", ["wolverine", "submit", database, "rolled-back", "rollback"])
    require("transaction rolled back" in run, "Expected EF Core to reject the transaction.")
    require(rows(database, "SELECT OperationId FROM Documents") == [("rollback-blocker",)], "Document survived rollback.")
    require(not inbox(database) and not effects(database), "Command survived rollback.")
    print("wolverine rollback: neither document nor command committed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dll", type=Path, help="Path to the built sample DLL")
    parser.add_argument("--runtime", choices=("agent", "wolverine", "both"), default="both")
    parser.add_argument("--boundary", choices=("before", "after", "both"), default="both")
    parser.add_argument("--timeout", type=float, default=360, help="Maximum seconds to wait for each replay")
    options = parser.parse_args()
    dll = options.dll.resolve()
    if not dll.is_file():
        parser.error(f"Build the sample first. DLL is missing at {dll}.")

    os.environ.setdefault("DURABLE_AGENTS_DEPLOYMENT_MODE", "isolated_v2")
    directory = Path(tempfile.mkdtemp(prefix="strategos-managed-replay-"))
    print(f"Replay evidence: {directory}", flush=True)
    runtimes = ("agent", "wolverine") if options.runtime == "both" else (options.runtime,)
    boundaries = ("before", "after") if options.boundary == "both" else (options.boundary,)
    for runtime in runtimes:
        for boundary in boundaries:
            case = directory / f"{runtime}-{boundary}"
            case.mkdir()
            verify_case(dll, case, runtime, boundary, options.timeout)

    if "wolverine" in runtimes:
        case = directory / "wolverine-rollback"
        case.mkdir()
        verify_rollback(dll, case)


if __name__ == "__main__":
    main()
