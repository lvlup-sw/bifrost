"""Materialize the same measured trace for Lean and TLC, offline or live."""
import os
import shutil

from pathlib import Path

ROOT = Path(__file__).resolve().parent


def materialize(events, work):
    rows = [str(values) for _, values in events]
    lean = ",\n  ".join(f"(.{cmd}, {values})" for cmd, values in events[1:])
    (work/"SharedReplay.lean").write_text(f"""import Shared
open Bifrost.Shared
set_option maxRecDepth 8000
set_option maxHeartbeats 2000000
example : State.frame {{}} = {rows[0]} := by decide
example : replay {{}} [
  {lean}] = true := by decide
""")
    data = ",\n  ".join(r.replace("[", "<<").replace("]", ">>") for r in rows)
    (work/"SharedReplay.tla").write_text(r"""-------------------------- MODULE SharedReplay --------------------------
EXTENDS Shared
VARIABLE idx
Samples == <<
  """ + data + r""">>
Start == Init /\ idx = 1 /\ Frame = Samples[1]
Follow == IF idx = """ + str(len(rows)) + r""" THEN UNCHANGED <<vars,idx>>
          ELSE Action /\ idx' = idx+1 /\ Frame' = Samples[idx']
=========================================================================
""")
    cfg = (ROOT/"Shared.cfg").read_text().replace("SPECIFICATION Spec", "INIT Start\nNEXT Follow")
    (work/"SharedReplay.cfg").write_text(cfg)


def verify(events, work, jar, output):
    from verify import run, require

    materialize(events, work)
    exe = os.environ.get("LEAN", "lean")
    result = run([exe, "SharedReplay.lean"], work, LEAN_PATH=str(work))
    require(result.returncode == 0 and "warning:" not in result.stdout, result)
    shutil.copyfile(ROOT/"Shared.tla", work/"Shared.tla")
    result = run(["java", "-XX:+UseParallelGC", "-Xmx512m", "-cp", jar, "tlc2.TLC",
                  "-workers", "1", "-config", "SharedReplay.cfg", "SharedReplay"], work)
    require(result.returncode == 0 and "No error has been found" in result.stdout and
            f" {len(events)} distinct states found," in result.stdout, result)
    for path in work.glob("SharedReplay.*"):
        shutil.copyfile(path, output/path.name)
    (output/"SharedReplay.log").write_text(result.stdout)
    print(len(events), "shared observations accepted by Lean and TLC")
