"""Encode only raw SQL observations. Both models compute their own expected cuts."""
import copy
import json
from pathlib import Path


def samples(path=None):
    data = json.loads((path or Path(__file__).with_name("arms.json")).read_text())
    if (len(data) != 8 or any(len(r) != 6 or not r[0].isalpha() or
            any(type(v) is not int or v < 0 for v in [r[1], *r[2], *r[3], *r[4], r[5]])
            for r in data)):
        raise ValueError("unexpected arm capture")
    yield "ArmTrace", data
    for name, row, column, offset in [
        ("Escape", 2, 5, None), ("StaleWrite", 3, 3, 2),
        ("DoubleArm", 5, 2, 3), ("ForgottenWake", 7, 4, 5),
        ("SkippedCursor", 6, 3, 6)
    ]:
        broken = copy.deepcopy(data)
        if offset is None:
            broken[row][column] += 1
        else:
            broken[row][column][offset] += 1
        yield name, broken


def lean(work, frames):
    tuples = ["(" + json.dumps(row)[1:-1] + ")" for row in frames]
    (work/"ArmTrace.lean").write_text(
        "import ArmCheck\nopen Bifrost.ArmCheck\n"
        "set_option maxRecDepth 4096\nset_option maxHeartbeats 4000000\n"
        "def observed : List Frame := [" + ",\n".join(tuples) + "]\n"
        "example : paired observed := by\n  rw [show observed = sample by decide +kernel]\n"
        "  exact matched\n")


def tla(work, frames):
    data = json.dumps(frames).replace("[", "<<").replace("]", ">>")
    (work/"Captured.tla").write_text(
        "----- MODULE Captured -----\nFrames == " + data + "\n=====\n")
