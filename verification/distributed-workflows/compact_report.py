"""Validate mirrored ablations and screen the optimized arm against DR-15 ratios."""
import argparse
import csv
import math
from pathlib import Path
from statistics import mean, median, pstdev

from sustained_probe import CASES, cases_for, order

ROOT = Path(__file__).parent
METRICS = ("perSecond", "p99", "recoveryP99", "neighborP99", "clientUs", "backendUs",
           "allocBytes", "walBytes", "fillUs", "sqlP50Ms", "outageMs", "postRate")
LIMITS = {"perSecond": .97, "p99": 1.10, "clientUs": 1.10, "backendUs": 1.10}


def validate(row, case, block, policy):
    rate, cap, fault = case
    is_new = policy not in ("r13", "no-cursor")
    total = rate * (8 if fault == "none" else 10)
    if (row["policy"] != policy or row["fault"] != fault or int(row["rate"]) != rate or
            int(row["cap"]) != cap or int(row["block"]) != block):
        raise ValueError("wrong case or ABBA order")

    def num(name):
        return int(row[name])

    if (num("completed") != total or num("repairCount") != total // 16 or
            num("version") != (num("commits") if is_new else 0) or
            num("turn") not in (0, 1) or not 0 < num("duringOffer") <= total or
            not 0 < num("recoveryDrains") <= num("commits") or
            not total <= num("commits") * cap or
            abs(float(row["perSecond"]) * float(row["durationMs"]) / 1000 - total) > .001):
        raise ValueError("inconsistent completion or version census")
    reserved = policy not in ("r13", "no-reserve")
    adaptive = policy not in ("r13", "no-fill")
    if (not 8 <= num("minTarget") <= cap or
            not int(reserved) <= num("mixed") <= (num("commits") if reserved else 0) or
            not int(adaptive) <= num("urgent") + num("targetHits") <= (num("commits") if adaptive else 0) or
            (not adaptive and num("minTarget") != cap)):
        raise ValueError("unexpected selection evidence")
    if fault == "none":
        if any(num(k) for k in ("cuts", "retries", "reconciled")):
            raise ValueError("unexpected failure")
    else:
        if (num("cuts") != 1 or not 0 < num("atCut") < total or
                num("restoredTurn") not in (0, 1) or
                not 0 < float(row["outageMs"]) <= float(row["firstRepairMs"]) or
                not 0 < num("repairAtCut") < num("repairCount") or
                not 0 < num("retries" if fault == "lost" else "reconciled") <= cap or
                num("reconciled" if fault == "lost" else "retries") != 0 or
                (is_new and not 0 < num("restoredVersion") < num("version"))):
            raise ValueError("failed promotion or reconciliation")


def load(path, mode, blocks):
    cases = cases_for(mode)
    with path.open() as source:
        rows = list(csv.DictReader(source))
    expected = [(case, block, policy) for case in cases for block in range(blocks)
                for policy in order(mode, block)]
    if len(rows) != len(expected) or blocks < 2:
        raise ValueError("need complete repeated blocks")
    for row, args in zip(rows, expected, strict=True):
        validate(row, *args)
        if row.get("sleepToDue", "False") != str(mode in ("compare", "low-spin", "timers", "sweep")):
            raise ValueError("unexpected publisher clock")
        if row.get("spinLimit") != ("0" if mode in ("low-spin", "timers", "sweep") else None):
            raise ValueError("wrong spin setting")
        if row.get("roundUp", "False") != str(mode in ("timers", "sweep")):
            raise ValueError("unexpected timer policy")
        if mode in ("timers", "sweep") and not 0 <= int(row["recoveryTimers"]) <= int(row["timers"]):
            raise ValueError("invalid timer census")
        count = int(row["completed"])
        for src, dst in [("clientCpuMs", "clientUs"), ("backendCpuMs", "backendUs"),
                         ("allocations", "allocBytes"), ("wal", "walBytes")]:
            if src == "backendCpuMs" and row["fault"] != "none":
                if row[src]:
                    raise ValueError("backend replaced")
                continue
            row[dst] = float(row[src]) * (1000 if src.endswith("Ms") else 1) / count
        if row["fault"] != "none":
            jobs = count - sum(int(row[k]) for k in ("atCut", "retries", "reconciled"))
            ms = float(row["durationMs"]) - float(row["cutMs"]) - float(row["outageMs"])
            if min(jobs, ms) <= 0:
                raise ValueError("missing post-failover work")
            row["postRate"] = jobs * 1000 / ms
        for key in (*METRICS, "durationMs", "firstRepairMs"):
            if (key == "backendUs" and row["fault"] != "none") or (
                    key == "postRate" and row["fault"] == "none"):
                continue
            value = float(row.get(key, "nan"))
            if not math.isfinite(value) or value < 0 or (key in LIMITS and not value):
                raise ValueError(f"invalid {key}")
    return rows


def screen(metric, base, candidate):
    # Mirror ab.py's maximum within-arm population coefficient of variation.
    limit = LIMITS[metric]
    ratio = median(candidate) / median(base)
    noise = max(pstdev(a) / mean(a) for a in (base, candidate))
    inside = ratio >= limit if metric == "perSecond" else ratio <= limit
    status = "no signal" if noise > abs(1-limit)/2 else "inside" if inside else "outside"
    return ratio, noise, status


def report(path, mode, blocks):
    rows = load(path, mode, blocks)
    print(mode, len(rows), "windows", {k: sum(int(r[k]) for r in rows) for k in
          ("completed", "repairCount", "cuts", "retries", "reconciled")})
    for rate, _, fault in CASES:
        group = [r for r in rows if int(r["rate"]) == rate and r["fault"] == fault]
        if not group:
            continue
        base, *others = dict.fromkeys(order(mode, 0))
        keys = [k for k in METRICS if k in group[0]]
        if mode in ("timers", "sweep"):
            keys.extend(("timers", "recoveryTimers"))
        print(rate, fault, *keys)

        def samples(arm, key, block=None):
            return [float(r[key]) for r in group if r["policy"] == arm
                    and (block is None or int(r["block"]) == block)]

        for arm in [base, *others]:
            print(arm, *(round(median(samples(arm, k)), 3) for k in keys))
        for arm in others:
            for k in LIMITS:
                if k not in keys:
                    continue
                ratio, cv, status = screen(k, samples(base, k), samples(arm, k))
                paired = [round(mean(samples(arm, k, i)) / mean(samples(base, k, i)), 3)
                          for i in range(blocks)]
                print(f"{arm}/{base} {k} {ratio:.4f} CV {cv:.4f}", paired,
                      status if mode != "isolate" else "")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks", type=int, default=2)
    parser.add_argument("--isolate", type=Path, default=ROOT/"isolate.csv")
    parser.add_argument("--compare", type=Path, default=ROOT/"compact.csv")
    parser.add_argument("--low-spin", type=Path, default=ROOT/"low-spin.csv")
    parser.add_argument("--timers", type=Path, default=ROOT/"timers.csv")
    parser.add_argument("--sweep", type=Path, default=ROOT/"sweep.csv")
    args = parser.parse_args()
    report(args.isolate, "isolate", args.blocks)
    report(args.compare, "compare", args.blocks)
    report(args.low_spin, "low-spin", args.blocks)
    report(args.timers, "timers", args.blocks)
    report(args.sweep, "sweep", args.blocks)
