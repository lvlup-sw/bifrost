#!/usr/bin/env python3
"""Publish one qualified session of Suites A to D to the benchmarks site.

    suite-site-data.py SESSION REVISION    qualify SESSION against REVISION and write its results
    suite-site-data.py --plan              refresh only the list of what a session measures

SESSION is an output directory of compare.py and REVISION is the full commit hash that it measured. The rules are those
of `qualify.py --suites`. A session that breaks one of them changes nothing, and the exit code is 1.

suites.json holds `plan`, which is the current matrix, the standard profile and the floors of the gate, and `sessions`. A new session replaces
the published results of its own suites and keeps those of the other suites, so each suite can have its own session. Run
`--plan` after each change of matrix.json or profile.json. test_suite_site_data.py fails if the plan is old.
"""
import argparse
import csv
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "verification/benchmarks/postgres-dispatch"))
import qualify  # noqa: E402
import suite_schema  # noqa: E402

DATA = ROOT / "benchmarks/site/src/data/suites.json"
SCHEMA = 1
NUMBERS = {
    *suite_schema.NUMBER_COLUMNS, "run", "runs", "metric_median", "metric_min", "metric_max", "saturated_runs",
    "rounds", "ratio", "low", "high", "coverage", "verdicts", "wrong_by_chance",
}


def entries_of(profile: dict, matrix: dict, suites) -> list[dict]:
    """The arms, cells, exclusions and notes of each workload."""
    cells, exclusions = suite_schema.expected(profile, matrix, suites)
    entries: dict[str, dict] = {}

    def entry_of(item: dict) -> dict:
        name = item["entry"]
        spec, settings = matrix["entries"][name], profile["workloads"][name]
        return entries.setdefault(name, dict(
            suite=spec["suite"], code=spec["code"], entry=name, load=settings["load"], metric=spec["metric"], better=spec["better"],
            cells=[], arms=[], exclusions=[], notes=spec.get("notes", {})))

    for cell in cells:
        entry = entry_of(cell)
        shape = dict(depth=cell["depth"], variant=cell["variant"])
        if shape not in entry["cells"]:
            entry["cells"].append(shape)
        arm = dict(arm=cell["arm"], engine=cell["engine"], role=cell["role"], bucket=cell["bucket"])
        if arm not in entry["arms"]:
            entry["arms"].append(arm)
    for exclusion in exclusions:
        entry_of(exclusion)["exclusions"].append(dict(engine=exclusion["engine"], reason=exclusion["reason"]))
    return list(entries.values())


def current_plan() -> dict:
    """What a standard session of this checkout measures."""
    profile, matrix = suite_schema.resolve("standard"), suite_schema.MATRIX.read_bytes()
    return dict(profileSha256=suite_schema.sha256(profile), matrixSha256=suite_schema.sha256(matrix),
                floors=dict(suite_schema.FLOORS, samples=suite_schema.SAMPLE_FLOORS),
                entries=entries_of(json.loads(profile), json.loads(matrix), suite_schema.SUITES))


def read_report(path: Path) -> list[dict]:
    """The rows of one report. A blank field is left out, because a blank is not a zero."""
    def value(column: str, text: str):
        if column not in NUMBERS:
            return text
        number = float(text)
        return int(number) if number.is_integer() else number

    with path.open(newline="", encoding="utf-8") as stream:
        return [{c: value(c, text) for c, text in row.items() if text != ""} for row in csv.DictReader(stream)]


def provenance_of(host: dict) -> dict:
    """The revision, the host and the software of the session. It leaves out the command line and the paths of the operator."""
    locked, disk = host["locked"], host["store_disk"]
    return dict(
        revision=host["bifrost_commit"], describe=host["bifrost_describe"], started=host["started_utc"], finished=host["finished_utc"],
        rounds=host["repeats"], seed=host["order_seed"], pgMajor=host["suite_preflight"]["pg_major"],
        profileSha256=locked["profile_sha256"], matrixSha256=locked["matrix_sha256"],
        host=dict(cpu=locked["cpu_model"], cpus=host["nproc"], memory=host["meminfo_total"], kernel=host["kernel"], storeCpus=host["store_cpus"],
                  workerCpus=host["worker_cpus"], filesystem=disk["filesystem"], containerRuntime=host["container_runtime"], fsync=host["pg_test_fsync"]),
        tools=dict(host["tools"], node=host["node"], dotnetRuntimes=[line.split(" [")[0] for line in host["dotnet_runtimes"]], goBuilds=host["go_builds"]),
        postgresSettings=host["postgres_settings"],
        images={name: dict(reference=image["reference"], digest=image["digest"]) for name, image in host["images"].items()},
        drivers=host["drivers"],
        roundStarts=[dict(round=r["round"], started=r["started_utc"], loadavg=r["host_fit"]["loadavg"], busyCpus=r["host_fit"]["busy_cpus"],
                          maxBlockBusyCpus=max(r["busy_cpus"].values()), fsyncUs=r["host_fit"]["fsync_usecs"]) for r in host["rounds"]],
        resumes=[dict(utc=r["utc"], fromRound=r["from_round"]) for r in host.get("resumed", [])],
        superseded=[dict(round=r["round"], started=r["started_utc"], finished=bool(r.get("finished_utc")), failedBlocks=r["failed_blocks"], hostErrors=r.get("host_errors", []))
                    for r in host.get("superseded", [])],
    )


def session_of(session: Path) -> dict:
    """The published form of a session that qualified."""
    host = json.loads((session / "host.json").read_text(encoding="utf-8"))
    profile, matrix = (json.loads((session / name).read_bytes()) for name in ("profile.json", "matrix.json"))
    summaries = read_report(session / "suite-summary.csv")
    suites = sorted({row["suite"] for row in summaries})
    return dict(
        suites=suites, provenance=provenance_of(host), entries=entries_of(profile, matrix, suites), summaries=summaries,
        verdicts=read_report(session / "suite-verdicts.csv")[0], comparisons=read_report(session / "suite-comparisons.csv"), rows=read_report(session / "suite-cells.csv"),
    )


def without(session: dict, suites: list[str]) -> dict:
    """SESSION without the results of SUITES."""
    names = {entry["entry"] for entry in session["entries"] if entry["suite"] not in suites}
    kept = {key: [row for row in session[key] if row["entry"] in names] for key in ("entries", "summaries", "comparisons", "rows")}
    return dict(session, suites=[suite for suite in session["suites"] if suite not in suites], **kept)


def refusals(session: Path, revision: str) -> list[str]:
    """Why the session cannot be published."""
    try:
        return qualify.qualify_suites(session, revision)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as error:
        return [f"the session is not readable ({type(error).__name__}: {error})"]


def write(path: Path, data: dict) -> None:
    text = json.dumps(data, indent=1, ensure_ascii=False)
    path.write_text(text + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("session", type=Path, nargs="?")
    parser.add_argument("revision", nargs="?", help="Full Bifrost commit hash")
    parser.add_argument("--plan", action="store_true", help="Refresh the plan and keep the published sessions.")
    parser.add_argument("--data", type=Path, default=DATA)
    args = parser.parse_args()
    if args.plan == bool(args.session) or bool(args.session) != bool(args.revision):
        parser.error("give SESSION and REVISION, or --plan")

    published = json.loads(args.data.read_text(encoding="utf-8"))["sessions"] if args.data.exists() else []
    if args.session:
        if errors := refusals(args.session, args.revision):
            print("\n".join(errors), file=sys.stderr)
            print(f"The session does not qualify: {len(errors)} error(s). {args.data.name} is unchanged.", file=sys.stderr)
            return 1
        new = session_of(args.session)
        kept = [without(session, new["suites"]) for session in published]
        published = [*(session for session in kept if session["suites"]), new]
        print(f"wrote {len(new['summaries'])} cells of {', '.join(new['suites'])} to {args.data}")
    write(args.data, dict(schema=SCHEMA, plan=current_plan(), sessions=published))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
