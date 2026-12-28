#!/usr/bin/env python3
"""Compile every project with --no-dependencies and collect BFI diagnostics.

Usage: measure.py OUT.tsv [--jobs N] [--only substring ...]
Requires a prior successful solution build (referenced project outputs must exist in bin/).
Each project compiles into a private intermediate/output directory so the shared tree is not disturbed.
"""
import concurrent.futures
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = "/home/user/bifrost"
SCRATCH = "/tmp/claude-0/s/249023665523/scratchpad/measure"
DIAG = re.compile(r"^(?P<file>[^(\s][^(]*)\((?P<line>\d+),(?P<col>\d+)\): (?P<sev>error|warning) (?P<id>[A-Z]+\d+): (?P<msg>.*?)(?: \[(?P<proj>[^\]]+)\])?$")


def projects():
    tree = ET.parse(os.path.join(ROOT, "bifrost.slnx"))
    out = []
    for node in tree.iter("Project"):
        path = node.get("Path")
        if path and path.endswith(".csproj"):
            out.append(path.replace("\\", "/"))
    return sorted(set(out))


def build(proj):
    name = os.path.splitext(os.path.basename(proj))[0]
    obj = os.path.join(SCRATCH, name, "obj") + "/"
    out = os.path.join(SCRATCH, name, "bin") + "/"
    cmd = [
        "dotnet", "build", proj, "--no-dependencies", "--no-restore", "-v", "q", "-nologo",
        "-clp:NoSummary", f"-p:IntermediateOutputPath={obj}", f"-p:OutDir={out}",
        "-p:_GlobalPropertiesToRemoveFromProjectReferences=IntermediateOutputPath%3BOutDir",
    ]
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    return proj, res.returncode, res.stdout + res.stderr


def main():
    out_path = sys.argv[1]
    jobs = 3
    only = []
    args = sys.argv[2:]
    while args:
        a = args.pop(0)
        if a == "--jobs":
            jobs = int(args.pop(0))
        elif a == "--only":
            only.append(args.pop(0))
    plist = [p for p in projects() if not only or any(o in p for o in only)]
    seen = set()
    rows = []
    other = {}
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        for proj, code, text in pool.map(build, plist):
            n_bfi = 0
            n_other = 0
            for line in text.splitlines():
                m = DIAG.match(line.strip())
                if not m:
                    continue
                f = os.path.relpath(m["file"], ROOT) if os.path.isabs(m["file"]) else m["file"]
                key = (f, m["line"], m["col"], m["id"], m["msg"])
                if m["id"].startswith("BFI"):
                    n_bfi += 1
                    if key in seen:
                        continue
                    seen.add(key)
                    rows.append((m["id"], proj, f, m["line"], m["col"], m["msg"]))
                elif m["sev"] == "error":
                    n_other += 1
                    other.setdefault(proj, []).append(line.strip()[:300])
            print(f"{code:3d} bfi={n_bfi:5d} other={n_other:4d} {proj}", flush=True)
    rows.sort()
    with open(out_path, "w") as fh:
        for r in rows:
            fh.write("\t".join(r) + "\n")
    with open(out_path + ".other", "w") as fh:
        for proj, lines in sorted(other.items()):
            fh.write(f"## {proj}\n")
            for l in sorted(set(lines))[:40]:
                fh.write(l + "\n")
    print(f"total unique BFI diagnostics: {len(rows)}; projects with non-BFI errors: {len(other)}")


if __name__ == "__main__":
    main()
