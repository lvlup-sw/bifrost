"""Render only ground values from the database recorder into both witnesses."""
from copy import deepcopy
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def render(data, work):
    def ground(x):
        if isinstance(x, list):
            return [ground(y) for y in x]
        if type(x) is not int or x < 0:
            raise ValueError(x)
        return x

    def tuples(xs):
        return "[" + ",\n    ".join(str(tuple(x)) for x in xs) + "]"

    matrix, frames, events = (ground(data[k]) for k in ("matrix", "arms", "ha"))
    (work/"EvidenceReplay.lean").write_text(f"""import Evidence
open Bifrost.Evidence
set_option maxRecDepth 6000
set_option maxHeartbeats 4000000
example : valid {matrix}
    {tuples(frames)}
    {tuples(events)} = true := by decide
""")
    lines = ["------------------------- MODULE Samples -------------------------"]
    for name, values in (("Rows", matrix), ("Frames", frames), ("Events", events)):
        lines.append(name + " == " + json.dumps(values).replace("[", "<<").replace("]", ">>"))
    (work/"Samples.tla").write_text("\n".join(lines) + "\n" + "="*65 + "\n")


def read():
    return json.loads((ROOT/"foundation.json").read_text())


def corruptions():
    for key, field, value in (("arms", 5, 2), ("ha", 4, [1, 2, 3, 4])):
        data = deepcopy(read())
        data[key][-2 if key == "arms" else -3][field] = value
        yield key, data
