"""Check a finished session without changing it or the published site.

    qualify.py SESSION REVISION             the seven-engine baseline (drains, three-step workflows, paced latency)
    qualify.py --suites SESSION REVISION    Suites A to D of the session, against the profile and matrix of REVISION
"""
import argparse
import csv
import json
import math
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

import compare
import suite_schema

MODES = ("inngest-live", "inngest-workflow", "inngest-latency")
# These recorded variables select tools, or compare.py overrides them for every driver.
HARMLESS_VARIABLES = ("DOTNET_ROOT", "DOTNET_CLI_", "DOTNET_NOLOGO", "DOTNET_SKIP_FIRST_TIME_EXPERIENCE", "DOTNET_PROCESSOR_COUNT", "GOMAXPROCS", "GOTOOLCHAIN")
SITE = compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"


def check_session(host, revision):
    if not host.get("finished_utc") or host["bifrost_commit"] != revision:
        raise ValueError("Expected a completed run of the specified commit")
    if sorted(host.get("inngest_modes", "").split(",")) != sorted(MODES):
        raise ValueError("All three Inngest modes are required")
    count = host["repeats"]
    if count < 5 or count % 2 == 0 or [r["round"] for r in host["rounds"]] != list(range(1, count + 1)):
        raise ValueError("Expected five or more complete rounds and an odd sample count")
    for r in host["rounds"]:
        if r.get("failed_blocks") or any(r["order"].count(mode) != 1 for mode in MODES):
            raise ValueError(f"Incomplete round {r['round']}")
    preflight = host.get("parity_preflight")
    if not isinstance(preflight, dict) or preflight.get("passed") is not True:
        raise ValueError("Missing or failed parity_preflight verdict in host.json")
    arms = preflight.get("arms", {})
    for wf in ("bifrost-workflow", "bifrost-server-workflow", "dbos-workflow", "restate-go-workflow", "inngest-workflow"):
        if not arms.get(wf, {}).get("step_barrier_verified"):
            raise ValueError(f"Workflow arm {wf} lacks verified step durability barrier in host.json")
    return count


def check_arrivals(file, rate):
    expected = 3 * rate
    with file.open(encoding="utf-8") as stream:
        for sample in csv.DictReader(stream):
            handler = float(sample["handler_ms"])
            finish = float(sample["complete_ms"])
            if (int(sample["job"]) != expected or not math.isfinite(handler) or not math.isfinite(finish)
                    or handler < 0 or finish < 0 or finish < handler - 2):
                raise ValueError(f"Invalid Inngest sample in {file} at position {expected}")
            expected += 1
    if expected != 23 * rate:
        raise ValueError(f"Missing Inngest arrivals in {file}")


def qualify(session, revision):
    host = json.loads((session / "host.json").read_text())
    rounds = check_session(host, revision)
    validate = runpy.run_path(str(SITE))["validate_cells"]
    for paced, name in ((False, "summary"), (True, "latency-summary")):
        with (session / f"{name}.csv").open(encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        validate(session, rows, rounds, paced=paced, inngest_modes=host["inngest_modes"])
        if any(int(row["runs"]) != rounds for row in rows):
            raise ValueError("Wrong sample count in " + name)
        print(f"{name} checked {len(rows)} cells over {rounds} rounds")
    for rnd in range(1, rounds + 1):
        for rate in (100, 1000, 4000):
            check_arrivals(session / "latency" / f"Inngest__inngest-latency__{rate}__r{rnd}.csv", rate)
    with tempfile.TemporaryDirectory() as temp:
        out = Path(temp)
        (out / "latency").symlink_to((session / "latency").resolve(), target_is_directory=True)
        compare.write_latency_csv(out)
        for name in ("latency.csv", "latency-summary.csv"):
            if (session / name).read_text() != (out / name).read_text():
                raise ValueError(f"Per-job timestamps do not reproduce {name}")
    print(f"Verified all seven engines at {revision}")


def suite_host_errors(host, revision, digests, minimum):
    """Rules about the whole session: one clean revision, the standard settings, complete rounds and recorded stores."""
    errors = []

    def need(ok, message):
        if not ok:
            errors.append(message)

    need(host.get("finished_utc"), "the session is not finished")
    need(host.get("bifrost_commit") == revision, f"the session ran {host.get('bifrost_commit')}")
    need(host.get("dirty") is False, f"dirty={host.get('dirty')!r}: the checkout must be clean before and after the builds")
    need(host.get("diagnostic") is False, "the session allowed unverified barriers")
    locked = host.get("locked") or {}
    need(locked.get("--profile") == "standard", f"the profile is {locked.get('--profile')!r}")
    for name, digest in digests.items():
        need(locked.get(name) == digest, f"{name} differs from the file at {revision}")
    for option in ("--workloads", "--suite-engines"):
        need(option in locked and locked[option] is None, f"{option} {locked.get(option)!r} leaves out a part of the matrix")
    # README.md calls larger segments and a warm store separate experiments, and the contract has one PostgreSQL configuration.
    for option, value in (("--wal-compression", "off"), ("--wal-segment-mb", "16"), ("--warm-wal", "False")):
        need(locked.get(option) == value, f"{option} is {locked.get(option)!r}, not {value!r}")
    overrides = sorted(k for k in locked.get("environment", ["(not recorded)"]) if not k.startswith(HARMLESS_VARIABLES))
    need(not overrides, f"the caller set variables that can change a result: {', '.join(overrides)}")
    if missing := [name for name in compare.MACHINE if not locked.get(name)]:
        errors.append(f"the session did not record its {', '.join(missing)}, so a resume could change them")
    need(host.get("drivers"), "the session did not run its drivers from a recorded copy")
    for name in (compare.DBOS_DIR.name, compare.RESTATE_GO_DIR.name):
        settings = (host.get("go_builds") or {}).get(name)
        need(settings, f"the Go settings of {name} are not recorded")
        flags = [f"{k}={v}" for k, v in sorted((settings or {}).items()) if compare.GO_BUILD.get(k) != v and not k.startswith(compare.GO_BUILD_FREE)]
        need(not flags, f"{name} was built with {', '.join(flags)}")
    rounds, count = host.get("rounds") or [], host.get("repeats") or 0
    need(count % 2 == 1 and count >= minimum, f"{count} rounds; an odd number of at least {minimum} is needed")
    need([r.get("round") for r in rounds] == list(range(1, count + 1)), f"the recorded rounds are {[r.get('round') for r in rounds]}")
    for r in rounds:
        need(r.get("finished_utc") and r.get("failed_blocks") == [], f"round {r.get('round')}: unfinished, or failed blocks {r.get('failed_blocks')!r}")
        fit = r.get("host_fit") or {}
        errors += [f"round {r.get('round')}: {e}" for e in compare.host_fit_errors(fit, locked.get("--store-cpus") or "", locked.get("--worker-cpus") or "")]
        for block in r.get("suite_order") or []:
            errors += [f"round {r.get('round')}: {e} before the block {block}" for e in compare.busy_errors((r.get("busy_cpus") or {}).get(block))]
        need(r.get("pin_modes") == ["cgroup-cpuset"], f"round {r.get('round')}: the containers were held on their CPUs by {r.get('pin_modes')}, not by a cgroup cpuset")
    for first, second in zip(rounds[::2], rounds[1::2]):
        need(first.get("suite_order") and first["suite_order"] == (second.get("suite_order") or [])[::-1], f"round {second.get('round')} does not have the reverse order of the round before it")
    probes = [(r.get("host_fit") or {}).get("fsync_usecs") for r in rounds]
    need(probes and all(probes) and max(probes) <= compare.MAX_FSYNC_RATIO * min(probes), f"the fsync times {probes} us differ by more than the factor {compare.MAX_FSYNC_RATIO}")
    disk = host.get("store_disk") or {}
    need(disk.get("device") and disk.get("filesystem") not in (None, "", "tmpfs", "ramfs", "overlay"), f"the stores need one recorded disk, not {disk!r}")
    preflight = host.get("suite_preflight") or {}
    need(preflight.get("passed") is True and not preflight.get("failures"), f"the suite preflight failed: {preflight.get('failures')}")
    return errors


def wal_errors(session, cells, rounds):
    """Each measured cell starts on a new PostgreSQL store, so all of them start with the same number of WAL segments."""
    stores = [path.read_text(encoding="utf-8").splitlines() for path in (session / "suites").glob("*.r*/*.postgres.txt")]
    states = {line for lines in stores for line in lines if line.startswith("initial_wal_segments=")}
    wanted = rounds * sum(c["driver"] != "external" for c in cells)
    if len(stores) != wanted or len(states) != 1:
        return [f"{len(stores)} of {wanted} PostgreSQL cells have a record of their new store, with the WAL states {sorted(states)}"]
    return []


def block_errors(session, host, cells):
    """The file of each block holds exactly what its driver calls wrote, for exactly the cells of the matrix."""
    errors, blocks = [], {}
    for cell in cells:
        blocks.setdefault(suite_schema.block_name(cell), []).append(cell)
    wanted = {name: {suite_schema.label(c): c for c in json.loads(suite_schema.cells_json(block))} for name, block in blocks.items()}
    for r in host.get("rounds") or []:
        for name in blocks:
            stem = session / "suites" / f"{name}.r{r.get('round')}"
            path = stem.with_name(stem.name + ".csv")
            if not path.is_file():
                continue  # suite_schema.check names the missing rows.
            if suite_schema.sha256(path.read_bytes()) != (r.get("block_sha256") or {}).get(name):
                errors.append(f"{path.name} differs from the SHA-256 that host.json has for it")
            try:
                calls = sorted(stem.glob("*.rows.csv"), key=lambda p: int(p.name.split(".")[0]))
                asked = [c for p in calls for c in json.loads(p.with_name(p.name.replace("rows.csv", "cells.json")).read_text(encoding="utf-8"))]
                rows = [row for p in calls for row in suite_schema.read_rows(p)]
                same = rows == suite_schema.read_rows(path)
                labels = [suite_schema.label(c) for c in asked]
            except (OSError, ValueError, KeyError, TypeError) as error:
                errors.append(f"the files of the driver calls in {stem.name} are not readable ({type(error).__name__}: {error})")
                continue
            if not same:
                errors.append(f"{path.name} differs from the rows that the driver wrote in {stem.name}")
            if labels != [suite_schema.label(row) for row in rows] or dict(zip(labels, asked)) != wanted[name]:
                errors.append(f"the cells that the driver got in {stem.name} differ from its rows or from the matrix and the profile")
    return errors


def resumes(host):
    """The history of a session that did not run in one piece."""
    lines = [f"resumed at {r['utc']} from round {r.get('from_round')}" for r in host.get("resumed") or []]
    return lines + [f"superseded round {r['round']} of {r['started_utc']}: " + (f"failed blocks {', '.join(r['failed_blocks'])}" if r.get("failed_blocks") else "interrupted")
                    for r in host.get("superseded") or []]


def committed(revision, name):
    path = (compare.HERE / name).relative_to(compare.ROOT)
    return subprocess.check_output(["git", "show", f"{revision}:{path}"], cwd=compare.ROOT)


def qualify_suites(session, revision):
    """The strict gate for Suites A to D. Returns every error."""
    host = json.loads((session / "host.json").read_text(encoding="utf-8"))
    raw, matrix = suite_schema.resolve("standard", committed(revision, "profile.json")), committed(revision, "matrix.json")
    digests = {"profile_sha256": suite_schema.sha256(raw), "matrix_sha256": suite_schema.sha256(matrix)}
    profile = json.loads(raw)
    errors = suite_host_errors(host, revision, digests, profile["session"]["min_rounds"])
    for name, content in (("profile.json", raw), ("matrix.json", matrix)):
        if not (session / name).is_file() or (session / name).read_bytes() != content:
            errors.append(f"the session's {name} differs from the file at {revision}")
    suites = compare.parse_suites(host["suites"]) - {"baseline"}
    if not suites:
        return [*errors, "the session has no suite"]
    cells, exclusions = suite_schema.expected(profile, json.loads(matrix), suites)
    errors += suite_schema.floor_errors(profile, cells)
    preflight = host.get("suite_preflight") or {}
    rows = suite_schema.session_rows(session, cells, preflight)
    errors += suite_schema.check(rows, cells, profile, digests["profile_sha256"], host["repeats"])
    probed = preflight.get("effective") or {}
    if silent := sorted({c["driver"] + ("-vector" if c["vector_store"] else "") for c in cells} - set(probed)):
        errors.append(f"no effective values of {', '.join(silent)}")
    for driver, effective in probed.items():
        retry_delay = suite_schema.has_retry_delay(json.loads(matrix), driver.removesuffix("-vector"))
        errors += [f"{driver}: {e}" for e in suite_schema.check_effective(effective, profile, retry_delay)]
    used = {"postgres"} | {name for c in cells for name in ("pgvector",) * c["vector_store"] + compare.DRIVER_IMAGES.get(c["driver"], ())}
    images = host.get("images") or {}
    errors += [f"image {name} has no digest" for name in sorted(used) if not str(images.get(name, {}).get("digest", "")).startswith("sha256:")]
    errors += wal_errors(session, cells, host["repeats"])
    errors += block_errors(session, host, cells)
    known = {suite_schema.block_name(c) for c in cells}
    errors += [f"unexpected file {p.name}" for p in (session / "suites").glob("*.csv") if p.name.rsplit(".r", 1)[0] not in known]
    if errors:
        return errors
    with tempfile.TemporaryDirectory() as temp:
        suite_schema.write_reports(Path(temp), rows, cells, exclusions, profile, preflight["pg_major"])
        return [f"the raw rows do not reproduce {name}" for name in suite_schema.REPORTS
                if not (session / name).is_file() or (session / name).read_bytes() != (Path(temp) / name).read_bytes()]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--suites", action="store_true", help="Check Suites A to D instead of the baseline.")
    parser.add_argument("session", type=Path)
    parser.add_argument("revision", help="Full Bifrost commit hash")
    args = parser.parse_args()
    if not args.suites:
        qualify(args.session, args.revision)
        return 0
    errors = qualify_suites(args.session, args.revision)
    for line in resumes(json.loads((args.session / "host.json").read_text(encoding="utf-8"))):
        print(line)
    for error in errors:
        print(error, file=sys.stderr)
    if not errors:
        with (args.session / "suite-verdicts.csv").open(newline="", encoding="utf-8") as stream:
            print("{verdicts} verdicts, and about {wrong_by_chance} of them would be wrong by chance if no real difference existed".format(**next(csv.DictReader(stream))))
    print(f"{len(errors)} error(s)" if errors else f"Verified the suites at {args.revision}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
