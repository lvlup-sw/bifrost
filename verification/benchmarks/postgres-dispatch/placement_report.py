"""Summarize complete mirrored placement screens. A local screen cannot qualify a provider."""
import argparse
import itertools
import json
import math
from pathlib import Path
import statistics as stats


def check_census(cell, runs):
    observed = {key: cell.get(key) for key in ("confirmed", "checkpoints", "retries", "decisionFailures", "queued", "slots")}
    if observed != dict(confirmed=runs, checkpoints=4*runs, retries=0, decisionFailures=0, queued=0, slots=0):
        raise ValueError(f"Incomplete or unexpected outcome for {runs} runs: {observed}")
    durations = cell["durations"]
    if runs < 1 or len(durations) != runs or any(t < 0 or not math.isfinite(t) for t in durations):
        raise ValueError("Incomplete workflow census")


def summarize(data, control):
    settings, cells = data["settings"], data["cells"]
    source = data.get("storeCpu")
    if source not in ("linux-processes-100hz", "isolated-cgroup") or not data.get("verifiedStoreCpus"):
        raise ValueError("Store CPU isolation and accounting were not verified")
    arms = settings["arms"]
    n = settings["blocks"]
    if settings["smoke"] or n < 2 or control not in arms or len(arms) < 2 or len(set(arms)) != len(arms):
        raise ValueError("Supply a mirrored multi-arm screen with at least two complete blocks")
    if len(cells) != 2 * n * len(arms):
        raise ValueError("Missing or extra observations")
    samples = {}
    for i, cell in enumerate(cells):
        block, pos = divmod(i, len(arms) * 2)
        rotation = block % len(arms)
        order = arms[rotation:] + arms[:rotation]
        name = (order + order[::-1])[pos]
        if cell["block"] != block or cell["arm"] != name:
            raise ValueError(f"Unpaired observations in block {block}")
        check_census(cell, settings["runs"])
        if cell["runs"] != settings["runs"]:
            raise ValueError("Incomplete workflow census")
        observed_p99 = sorted(cell["durations"])[math.ceil(.99 * cell["runs"]) - 1]
        if cell["p99"] != observed_p99:
            raise ValueError("Tail latency disagrees with the stored workflow durations")
        if cell["storeMs"] is None or cell["clientMs"] is None:
            raise ValueError("Need both client and store CPU")
        if source == "linux-processes-100hz":
            start, end = cell.get("storeTicks", ())
            if end <= start or not math.isclose((end - start) * 10 / cell["runs"], cell["storeMs"], abs_tol=.000051):
                raise ValueError("Inconsistent store CPU observations")
        row = {key: cell[key] for key in ("throughput", "p99", "clientMs", "storeMs")}
        row["cpu"] = row["clientMs"] + row["storeMs"]
        if not all(x > 0 and math.isfinite(x) for x in row.values()):
            raise ValueError("Invalid or empty result")
        samples.setdefault(name, []).append(row)
    result = {}
    for name in arms:
        if name == control:
            continue
        metrics = {}
        for metric, gate, cv_limit in (("throughput", .97, .015), ("p99", 1.10, .05),
                                       ("clientMs", 1.10, .05), ("storeMs", 1.10, .05),
                                       ("cpu", 1.10, .05)):
            def measure(key):
                window = [r[metric] for r in samples[key]]
                return window, stats.pstdev(window) / stats.mean(window)
            before, base_cv = measure(control)
            after, candidate_cv = measure(name)
            # Keep the mirrored pair together. The two observations in a block
            # have opposite order. Never resample individual jobs as independent hosts.
            blocks = [math.log(stats.median(after[i:i + 2]) / stats.median(before[i:i + 2]))
                      for i in range(0, len(before), 2)]
            low, high = paired_interval(blocks)
            point = math.exp(stats.mean(blocks))
            higher = metric == "throughput"
            within = low >= gate if higher else high <= gate
            outside = high < gate if higher else low > gate
            if max(base_cv, candidate_cv) > cv_limit:
                verdict = "inconclusive-variance"
            elif within:
                verdict = "within-screen-budget"
            elif outside:
                verdict = "outside-screen-budget"
            else:
                verdict = "inconclusive-interval"
            # Planning estimate only, two-sided 5%, 80% power, normal approximation.
            pilots = ((1.96 + .842) * stats.stdev(blocks) / abs(math.log(gate))) ** 2
            metrics[metric] = dict(control=stats.median(before), candidate=stats.median(after), ratio=point,
                                   low95=low, high95=high, controlCV=base_cv, candidateCV=candidate_cv,
                                   estimatedBlocks=max(2, math.ceil(pilots)), verdict=verdict)
        result[name] = metrics
    return {"screenOnly": True, "reference": control, "blocks": n, "completed": sum(c["runs"] for c in cells),
            "comparisons": result}


def paired_interval(blocks):
    """Percentile bootstrap on paired log ratios. Enumerate small pilots exactly."""
    n = len(blocks)
    if n <= 6:
        resamples = itertools.product(blocks, repeat=n)
    else:
        import random
        generator = random.Random(20261226)
        resamples = (generator.choices(blocks, k=n) for _ in range(20_000))
    values = sorted(math.exp(stats.mean(sample)) for sample in resamples)
    return values[math.ceil(.025 * len(values)) - 1], values[math.ceil(.975 * len(values)) - 1]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("--control", required=True)
    args = parser.parse_args()
    report = summarize(json.loads((args.session / "progress.json").read_text()), args.control)
    print(json.dumps(report, indent=2, allow_nan=False))
