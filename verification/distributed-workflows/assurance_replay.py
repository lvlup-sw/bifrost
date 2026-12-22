"""Turn PostgreSQL observations into closed Lean examples and TLC constants."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def load(path=None):
    return json.loads((path or ROOT/"assurance.json").read_text())


def render(data, work):
    def safe(value):
        if isinstance(value, list):
            return [safe(x) for x in value]
        if type(value) is not int or value < 0:
            raise ValueError("expected unsigned fields")
        return value

    def sequence(xs):
        # TLC 2.19 has bounded integers. Absolute times are opaque values
        # in this model, so preserve all digits as distinct string atoms.
        if isinstance(xs, list):
            return "<<" + ", ".join(sequence(x) for x in xs) + ">>"
        return str(xs) if xs < 2**31 else json.dumps("u" + str(xs))

    samples = ["------------------------- MODULE Layout -------------------------"]
    for key, name in (("source", "Commands"), ("images", "Images"), ("cuts", "Cuts"),
                      ("layout", "LayoutRows"), ("facts", "Facts"), ("votes", "Ballots")):
        samples.append(name + " == " + sequence(safe(data[key])))
    (work/"Layout.tla").write_text("\n".join(samples) + "\n" + "="*65 + "\n")
    assertions = ["""import Audit
open Bifrost Bifrost.Authority Bifrost.Audit Bifrost.Payload
set_option maxRecDepth 6000
set_option maxHeartbeats 4000000"""]
    if (len(data["source"]), len(data["images"]), len(data["cuts"])) != (17, 17, 2):
        raise ValueError("wrong census size")
    for i, ((h, arg, state, result), image) in enumerate(zip(data["source"], data["images"])):
        if len(h) != 26:
            raise ValueError("bad command")
        fields = ", ".join(map(str, [*h, arg, state, result]))
        assertions.append(f"example : reference ⟨{fields}⟩ (Evidence.ops[{i}]'(by decide)) = {image} := by decide")
    assertions.append(f"""example : descriptors = {data["facts"]} := by decide
example : indices = {data["layout"]} := by decide""")
    for e, ids in enumerate(data["cuts"]):
        assertions.append(f"""example : accepts (.joint old newGroup)
    (cutBallot (change {e}) {ids}) (change {e}) := by
  unfold accepts majority
  decide""")
    assertions.append(f"""example : majority newGroup (election {data["votes"]}) elect := by
  unfold majority
  decide""")
    (work/"SqlReplay.lean").write_text("\n".join(assertions) + "\n")


def mutations():
    for name in ("bytes", "missing", "voter"):
        data = load()
        if name == "bytes":
            data["images"][12][-1][-1] ^= 1
        elif name == "missing":
            data["images"][6].pop()
        else:
            data["votes"][-1][1] = 5
        yield name, data
