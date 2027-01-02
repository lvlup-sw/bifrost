"""Run the distributed protocol models. Requires Lean, Z3 and a local TLC jar."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import arm_replay
import assurance_replay
import foundation_replay
import runtime_replay
from shared_replay import materialize

ROOT = Path(__file__).resolve().parent
MUTANTS = {
    "SkipSeal": "Placement",
    "Stale": "Placement",
    "Rollback": "Placement",
    "SkipDrain": "Admission",
    "DoubleGrant": "Admission",
    "Refund": "Admission",
    "ReplayCredit": "Escrow",
    "DropReceipt": "Invocation",
    "Revive": "Invocation",
    "ReplayReply": "Invocation",
    "Early": "Durability",
}
PROBES = ["NoContention", "NoReturn", "NoLatePacket"]
FLEET_FAULTS = {
    "Overlap": "Barriers",
    "PartialCut": "Barriers",
    "StaleRights": "Barriers",
    "ShrinkBusy": "Rights",
    "LoseAck": "Durable",
    "PublishLocal": "Durable",
    "Repin": "Refinement",
    "SplitBrain": "Fencing",
    "Overwrite": "NoLostSeal",
}
UNIFIED_FAULTS = {
    "PartialImage": "CopyIntegrity",
    "LosePin": "CopyIntegrity",
    "ChangePin": "NoRepin",
    "OldCredit": "Conservation",
    "Redirect": "Conservation",
    "Undrained": "DrainBeforeCut",
    "RetireHeld": "Coupling",
    "NoFence": "FencedPromotion",
    "RefundUnknown": "Coupling",
    "RestoreDebit": "Conservation",
    "RestoreInbox": "ExactlyOnce",
}


def run(args, cwd, **env):
    return subprocess.run(args, cwd=cwd, env={**os.environ, **env}, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=600)


def require(ok, result):
    if not ok:
        raise SystemExit(f"Unexpected result from {result.args}\n{result.stdout}")


def compile_lean(work, selected=None):
    lean = os.environ.get("LEAN", "lean")
    # The audit imports every proof in dependency order. Fail closed if a
    # source is added without enrolling it in compilation and axiom checks.
    audit = ROOT / "ProofAudit.lean"
    modules = [name for name in re.findall(r"^import (\w+)$", audit.read_text(), re.M)
               if name != "Lean"] + [audit.stem]
    sources = {path.stem for path in ROOT.glob("*.lean")}
    if set(modules) != sources or len(modules) != len(sources):
        raise SystemExit(f"Invalid Lean inventory in {audit.name}: {set(modules) ^ sources}")
    for name in modules:
        if selected and name not in selected:
            continue
        result = run([lean, "-o", work / f"{name}.olean", f"{name}.lean"],
                     ROOT, LEAN_PATH=str(work))
        require(result.returncode == 0 and "sorry" not in result.stdout
                and "warning:" not in result.stdout, result)
        if name == audit.stem:
            require("theorem declarations" in result.stdout, result)
            print(result.stdout.strip(), flush=True)


def check_lean_and_z3(work, history=None, capture=None, arms=None):
    compile_lean(work)
    lean = os.environ.get("LEAN", "lean")
    for name, data in arm_replay.samples(arms):
        arm_replay.lean(work, data)
        result = run([lean, "ArmTrace.lean"], work, LEAN_PATH=str(work))
        if name == "ArmTrace":
            require(result.returncode == 0 and "warning:" not in result.stdout, result)
            print("Lean: final-arm recovery replay passed", flush=True)
        else:
            require(result.returncode != 0 and "false" in result.stdout and "decide" in result.stdout,
                    result)
            print(f"Lean: rejected corrupted {name}", flush=True)
    for name, data in [("live", assurance_replay.load(capture)), *assurance_replay.mutations()]:
        assurance_replay.render(data, work)
        result = run([lean, "SqlReplay.lean"], work, LEAN_PATH=str(work))
        if name == "live":
            require(result.returncode == 0 and "warning:" not in result.stdout, result)
            print("Lean: SQL payload and membership replay passed", flush=True)
        else:
            require(result.returncode != 0 and "false" in result.stdout and "decide" in result.stdout,
                    result)
            print(f"Lean: rejected corrupted {name}", flush=True)
    foundation_replay.render(history if history is not None else foundation_replay.read(), work)
    result = run([lean, "EvidenceReplay.lean"], work, LEAN_PATH=str(work))
    require(result.returncode == 0 and "warning:" not in result.stdout, result)
    print("Lean: foundation replay passed", flush=True)
    for name, corrupted in foundation_replay.corruptions():
        foundation_replay.render(corrupted, work)
        result = run([lean, "EvidenceReplay.lean"], work, LEAN_PATH=str(work))
        require(result.returncode != 0 and "false" in result.stdout and "decide" in result.stdout,
                result)
        print(f"Lean: rejected corrupted {name}", flush=True)
    for schedule in ("combined", "handoff"):
        materialize(json.loads((ROOT / f"{schedule}.json").read_text()), work)
        result = run([lean, "SharedReplay.lean"], work, LEAN_PATH=str(work))
        require(result.returncode == 0 and "warning:" not in result.stdout, result)
        print(f"Lean: {schedule} replay passed", flush=True)
    result = run(["z3", "safety.smt2"], ROOT)
    rows = result.stdout.splitlines()
    require(result.returncode == 0 and len(rows) == 15 and all(
        rows[i+1:i+5] == ["unsat", "unsat", "sat", "sat"] for i in (0, 5, 10)), result)
    print("Z3: all 12 queries matched", flush=True)


def check_tlc(work, jar, logs, suite, history=None, capture=None, arms=None, no_build=False):
    shutil.copyfile(ROOT / "Unified.tla", work / "Unified.tla")
    shutil.copyfile(ROOT / "Observed.tla", work / "Observed.tla")
    combined = (ROOT / "Unified.cfg").read_text()
    combined_fair = combined.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    shutil.copyfile(ROOT / "Composition.tla", work / "Composition.tla")
    shutil.copyfile(ROOT / "Fleet.tla", work / "Fleet.tla")
    fleet = (ROOT / "Fleet.cfg").read_text()
    fair_fleet = fleet.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Recovery\n"
    safety = (ROOT / "Safety.cfg").read_text()
    progress = (ROOT / "Progress.cfg").read_text()
    print("TLC jar SHA-256", hashlib.sha256(jar.read_bytes()).hexdigest(), flush=True)

    def check(name, config, expected=None, module="Composition", states=None):
        (work / "Run.cfg").write_text(config)
        # Use a single worker for reproducible breadth-first counterexamples.
        workers = "1" if expected else "3"
        temporal = name.endswith("Progress")
        fp = "1" if temporal else "0"
        # Consecutive short checks can collide in TLC's second-resolution directory.
        metadata = work / f"states-{name}"
        result = run(["java", "-XX:+UseParallelGC", "-Xmx1300m", "-cp", jar,
                      "tlc2.TLC", "-workers", workers, "-fp", fp, "-terse",
                      "-metadir", metadata, "-config", "Run.cfg", module], work)
        text = result.stdout
        if logs:
            (logs / f"{name}.log").write_text(text)
            (logs / f"{name}.cfg").write_text(config)
        if expected:
            message = ("Temporal properties were violated" if expected == "Progress"
                       else f"Invariant {expected} is violated")
            if expected in ("Monotone", "Refinement", "Fencing", "NoLostSeal", "NoRepin",
                            "DrainBeforeCut", "FencedPromotion", "Drain", "AllRecovered",
                            "Revalidate", "RecoverAll", "Control", "Stops", "Both", "Adapts",
                            "AfterCommit", "Fresh"):
                message = f"Action property {expected} is violated"
            require(result.returncode != 0 and message in text and "State 1:" in text, result)
            print(f"{name}: witnessed {expected} ({text.count('State ')} states)", flush=True)
        else:
            summary = re.search(r"\d+ states generated, \d+ distinct states found, 0 states left", text)
            require(result.returncode == 0 and "No error has been found" in text and summary
                    and (not temporal or "temporal properties for the complete state space" in text),
                    result)
            if states is not None:
                require(f" {states} distinct states found," in text, result)
            print(f"{name}: {summary.group()}", flush=True)

    if suite in ("all", "models", "controls", "suspension"):
        for module in ("Contract", "Suspension", "SuspensionResources", "SuspensionCapacity", "SuspensionRaces"):
            shutil.copyfile(ROOT / f"{module}.tla", work / f"{module}.tla")
        life = (ROOT / "Suspension.cfg").read_text()
        service = (ROOT / "SuspensionProgress.cfg").read_text()
        effects = life.replace("SPECIFICATION Spec", "SPECIFICATION Effects").replace(
            "INVARIANTS Coverage Handoff Retention", "INVARIANT Fenced")
        resources = life.replace("SPECIFICATION Spec", "SPECIFICATION Resources").replace(
            "INVARIANTS Coverage Handoff Retention", "INVARIANTS Discovery ControllerFresh")
        capacity = life.replace("    MaxCrashes = 2", "").replace(
            "INVARIANTS Coverage Handoff Retention", "INVARIANTS Admission Cleanup Ownership")
        races = life.replace("    MaxCrashes = 2", "").replace(
            "INVARIANTS Coverage Handoff Retention", "INVARIANTS Discovery Retained Drained")
        if suite != "controls":
            check("SuspensionRaces", races, module="SuspensionRaces")
            check("SuspensionCapacity", capacity, module="SuspensionCapacity")
            check("SuspensionLargerPool", capacity.replace("Last = 2", "Last = 3"), module="SuspensionCapacity")
            check("SuspensionResources", resources, module="SuspensionResources")
            check("Suspension", life, module="Suspension")
            check("SuspensionEffects", effects, module="Suspension")
            check("SuspensionProgress", service, module="Suspension")
            check("SuspensionMoreTime", service.replace("Last = 2", "Last = 3"), module="Suspension")
            check("SuspensionMoreCrashes", service.replace("MaxCrashes = 1", "MaxCrashes = 2"), module="Suspension")
            check("SuspensionWideProgress", service.replace("Last = 2", "Last = 3")
                  .replace("MaxCrashes = 1", "MaxCrashes = 2"), module="Suspension")
        if suite != "models":
            for cfg, module, cases in (
                (races, "SuspensionRaces", {"Discovery": ("ForgetLatest", "ReviveOld", "WrongGrace"),
                                              "Retained": ("DropWake", "SweepAfterStop"),
                                              "Drained": ("LateCallback", "EarlyRead")}),
                (capacity, "SuspensionCapacity", {"Admission": ("PendingPool", "PendingTenant"),
                                                 "Cleanup": ("SkipCleanup",),
                                                 "Ownership": ("StealLease", "MixOwners")}),
                (life, "Suspension", {"Coverage": ("IgnoreReady", "OwnLease"),
                        "Handoff": ("Overwrite", "StaleAck", "LateAdmit", "SkipDrain", "Missing", "ResumeUnknown"),
                        "Retention": ("EarlyClear", "Double", "DropDuringStop")}),
                (effects, "Suspension", {"Fenced": ("Repeat", "Stale", "OldHead", "Disabled")}),
                (resources, "SuspensionResources", {"Discovery": ("OmitCarrier", "EarlyCarrier", "OmitOrphan", "ForeignOwner"), "ControllerFresh": ("OldController",)}),
                (service, "Suspension", {"Progress": ("NoProbe",)}),
            ):
                for expected, faults in cases.items():
                    for fault in faults:
                        check("Suspension" + fault, cfg.replace('"None"', f'"{fault}"'),
                              expected, module)
            check("SuspensionReclaimedRoom", capacity + "\nINVARIANT NoReclaimedRoom\n",
                  "NoReclaimedRoom", "SuspensionCapacity")
            for goal in ("NoReview", "NoResume"):
                check("Suspension" + goal, races + f"\nINVARIANT {goal}\n", goal, "SuspensionRaces")
            for cfg, goals in ((life, ("NoStop", "NoRecovery", "NoAlarmRepair", "NoDisabled", "NoReplay")),
                               (effects, ("NoReconciliation",))):
                for goal in goals:
                    check("Suspension" + goal, cfg + f"\nINVARIANT {goal}\n", goal, "Suspension")
        if suite == "suspension":
            return

    if suite == "runtime":
        frames = runtime_replay.capture(work, logs, no_build)
        compile_lean(work, {"Escrow", "Composition", "Fleet", "Unified", "Multi", "Shared",
                            "Continuity", "Adaptive", "Locality", "Kernel", "Suspension", "Runtime"})
        for module in ("Runtime", "Continuity", "Contract", "Adaptive"):
            shutil.copyfile(ROOT / f"{module}.tla", work / f"{module}.tla")
        for name, data in runtime_replay.samples(frames):
            (work / "Recorded.lean").write_text(
                "import Runtime\nset_option maxRecDepth 4096\nset_option maxHeartbeats 4000000\n"
                f"example : Bifrost.Runtime.agrees {json.dumps(data)} = true := by decide +kernel\n")
            result = run([os.environ.get("LEAN", "lean"), "Recorded.lean"], work, LEAN_PATH=str(work))
            if name == "Runtime":
                require(result.returncode == 0 and "warning:" not in result.stdout, result)
            else:
                require(result.returncode != 0 and "false" in result.stdout and "decide" in result.stdout, result)
            print(f"Lean: {name} {'matched' if name == 'Runtime' else 'rejected'}", flush=True)
            arm_replay.tla(work, data)
            check(name, 'CONSTANT Fault = "None"\nINIT BeginRuntime\nNEXT ReplayRuntime\n'
                  'INVARIANT Correspondence\n', None if name == "Runtime" else "Correspondence", "Runtime", states=26)
        return

    for module in ("Five", "FinalArm", "ArmReplay", "Overlap", "ArmJoint"):
        shutil.copyfile(ROOT / f"{module}.tla", work / f"{module}.tla")
    five = (ROOT / "Five.cfg").read_text()
    service = five.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    if suite in ("all", "models", "five"):
        check("Five", five, module="Five")
        check("FiveProgress", service, module="Five")
        check("Overlap", five.replace("SPECIFICATION Spec", "INIT BeginTrace\nNEXT Walk")
              + "\nINVARIANT FinishTrace\n", module="Overlap", states=36)
    if suite in ("all", "controls", "five"):
        for fault, expected in [
            ("OldEpoch", "Authority"), ("OldEnable", "Authority"), ("Repin", "Authority"),
            ("Early", "Durable"), ("LostWake", "Durable"), ("Split", "Durable"),
            ("Revive", "Invocation"), ("WrongVisit", "Invocation"), ("Conflict", "Invocation"),
            ("ReplayCredit", "Monotone"), ("Partial", "Capacity"), ("Refund", "Capacity"),
            ("StaleHolder", "Capacity"), ("Forget", "Recover"), ("Reset", "Monotone"), ("OldHost", "Capacity"),
            ("Starve", "Progress"), ("FreezeCredit", "Progress")
        ]:
            cfg = service if expected == "Progress" else five
            check("Five" + fault, cfg.replace('"None"', f'"{fault}"'), expected, "Five")
        for goal in ("NoReturn", "NoRetry", "NoCancel", "NoResize", "NoRecovery", "NoJoint"):
            check("Five" + goal, five + f"\nINVARIANT {goal}\n", goal, "Five")
    if suite in ("all", "models", "controls", "five"):
        for name, frames in arm_replay.samples(arms):
            arm_replay.tla(work, frames)
            if logs:
                shutil.copyfile(work / "Captured.tla", logs / f"Captured-{name}.tla")
            check(name, 'CONSTANT Fault = "None"\nINIT BeginSQL\nNEXT RunSQL\n'
                  'INVARIANT Authority Durable Invocation Capacity Recover Correspondence\n',
                  None if name == "ArmTrace" else "Correspondence", "ArmJoint", states=9)
    for module in ("Contract", "Pair", "Locality", "Kernel", "Measured", "Gate"):
        shutil.copyfile(ROOT / f"{module}.tla", work / f"{module}.tla")
    for module in ("Authority", "Payload", "Records", "Audit"):
        shutil.copyfile(ROOT / f"{module}.tla", work / f"{module}.tla")
    assurance_replay.render(assurance_replay.load(capture), work)
    if logs:
        shutil.copyfile(work / "Layout.tla", logs / "Layout.tla")
    positive = suite in ("all", "models", "assurance")
    negative = suite in ("all", "controls", "assurance")
    for module, faults in (
        ("Authority", {"OldOnly": "Membership", "Rollback": "Membership", "Reuse": "Fresh",
                       "Orphan": "Physical", "Reattach": "Physical", "PidOnly": "Physical",
                       "Stale": "Physical", "BootId": "Physical", "Timeline": "Physical",
                       "Lag": "Physical", "Rewrite": "Physical", "Two": "Election", "Mix": "Election",
                       "Minority": "Election"}),
        ("Payload", {"Negative": "Complete", "Budget": "Complete", "Signal": "Complete",
                     "Pin": "Exact", "Missing": "Exact", "WrongBytes": "Exact",
                     "Truncate": "Exact", "AdvanceLate": "Exact"}),
    ):
        config = (ROOT / f"{module}.cfg").read_text()
        if positive:
            check(module, config, module=module)
        if negative:
            for fault, expected in faults.items():
                check(module + fault, config.replace('"None"', f'"{fault}"'), expected, module)
            if module == "Authority":
                check("AuthorityNoRecovery", config + "\nINVARIANT NoRecovery\n", "NoRecovery", module)
    audit = (ROOT / "Audit.cfg").read_text()
    if positive or suite == "five":
        check("Audit", audit, module="Audit", states=18)
    if negative:
        for key, corrupted in assurance_replay.mutations():
            assurance_replay.render(corrupted, work)
            check("Audit" + key, audit, "Membership" if key == "voter" else "Verified", "Audit")
            if logs:
                shutil.copyfile(work / "Layout.tla", logs / f"Layout-{key}.tla")
    if suite in ("all", "models", "foundations", "five"):
        foundation_replay.render(history if history is not None else foundation_replay.read(), work)
        check("Measured", (ROOT / "Measured.cfg").read_text(), module="Measured", states=15)
        if logs:
            shutil.copyfile(work / "Samples.tla", logs / "Samples.tla")
    if suite in ("all", "controls", "foundations"):
        for key, corrupted in foundation_replay.corruptions():
            foundation_replay.render(corrupted, work)
            check("Measured" + key, (ROOT / "Measured.cfg").read_text(), "MeasuredRows", "Measured")
            if logs:
                shutil.copyfile(work / "Samples.tla", logs / f"Samples-{key}.tla")
    for module, faults, probes in (
        ("Gate", dict.fromkeys(("EarlyUnlock", "OldSnapshot", "Savepoint", "Omit",
                                "OldEnable"), "Install"), ["NoABA"]),
        ("Pair", {"Async": "Durable", "Timeout": "Single", "Warning": "Durable",
                  "Restore": "Durable", "LocalRoute": "Causal"}, ["NoOverlap", "NoFork"]),
        ("Locality", dict.fromkeys(("Forge", "CutEdge", "Cycle", "Trust", "Unique",
                                    "SkipCancel"), "Certified"), []),
        ("Kernel", dict.fromkeys(("Epoch", "Nonce", "EqualExpiry", "CallerGrant", "SkipBusy",
                                  "Ordinal", "PerArm", "Rollback", "LocalAck"), "Serial"), ["NoMixed"]),
    ):
        config = (ROOT / f"{module}.cfg").read_text()
        if suite in ("all", "models", "foundations"):
            check(module, config, module=module)
        if suite in ("all", "controls", "foundations"):
            for fault, expected in faults.items():
                check(module + fault, config.replace('"None"', f'"{fault}"'), expected, module)
            for probe in probes:
                check(module + probe, config + f"\nINVARIANT {probe}\n", probe, module)

    shutil.copyfile(ROOT / "Compact.tla", work / "Compact.tla")
    compact = (ROOT / "Compact.cfg").read_text()
    if suite in ("all", "models", "adaptive"):
        check("Compact", compact, module="Compact")
    if suite in ("all", "controls", "adaptive"):
        for fault in ("OldTicket", "KeyOrder", "Dedup", "Partial", "AckLost"):
            check("Compact" + fault, compact.replace('"None"', f'"{fault}"'), "Scalar", "Compact")

    shutil.copyfile(ROOT / "Adaptive.tla", work / "Adaptive.tla")
    adaptive = (ROOT / "Adaptive.cfg").read_text()
    loaded = adaptive.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    if suite in ("all", "models", "adaptive"):
        check("Adaptive", adaptive, module="Adaptive")
        check("AdaptiveProgress", loaded, module="Adaptive")
    if suite in ("all", "controls", "adaptive"):
        for fault, expected in [("Steal", "Intake"), ("NoReserve", "Both"),
                                ("AllRepair", "Both"), ("Overwait", "Stops"),
                                ("WrongTarget", "Adapts"), ("Tentative", "Durable"),
                                ("RotateRepair", "Durable"), ("SplitCursor", "Durable"), ("Forget", "Durable"),
                                ("EarlyAck", "AfterCommit"), ("Repeat", "Durable")]:
            check("Adaptive" + fault, adaptive.replace('"None"', f'"{fault}"'), expected, "Adaptive")
        check("AdaptiveWaitFull", loaded.replace('"None"', '"WaitFull"'), "Progress", "Adaptive")
        for probe in ("NoRecoveryOnly", "NoUrgent", "NoRetry", "NoSuppressed"):
            check("Adaptive" + probe, adaptive + f"\nINVARIANT {probe}\n", probe, "Adaptive")

    shutil.copyfile(ROOT / "Continuity.tla", work / "Continuity.tla")
    continuity = (ROOT / "Continuity.cfg").read_text()
    sustained = continuity.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    if suite in ("all", "models", "continuity"):
        check("Continuity", continuity, module="Continuity")
        check("ContinuityProgress", sustained, module="Continuity")
    if suite in ("all", "controls", "continuity"):
        for fault, expected in [("TimeoutFence", "Exclusive"), ("Minority", "Control"),
                                ("Race", "Winner"), ("Behind", "Prefix"), ("ABA", "Exclusive"),
                                ("Priority", "Progress"), ("ResetTurn", "Progress")]:
            cfg = sustained if expected == "Progress" else continuity
            check(fault, cfg.replace('"None"', f'"{fault}"'), expected, "Continuity")
        for condition in ("Weak", "Unhealed"):
            check(condition, sustained.replace("SPECIFICATION Fair", f"SPECIFICATION {condition}"),
                  "Progress", "Continuity")
        for probe in ("NoReturn", "NoStall"):
            check("Continuity" + probe, continuity + f"\nINVARIANT {probe}\n", probe, "Continuity")
    for name in ("Shared", "Pipeline"):
        shutil.copyfile(ROOT / f"{name}.tla", work / f"{name}.tla")
    shared = (ROOT / "Shared.cfg").read_text()
    pipe = (ROOT / "Pipeline.cfg").read_text()
    live = shared.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    if suite in ("all", "models", "shared"):
        for schedule in ("combined", "handoff"):
            events = json.loads((ROOT / f"{schedule}.json").read_text())
            materialize(events, work)
            check(schedule, (work / "SharedReplay.cfg").read_text(),
                  module="SharedReplay", states=len(events))
        check("Shared", shared, module="Shared")
        check("SharedProgress", live, module="Shared")
        check("Pipeline", pipe, module="Pipeline")
    if suite in ("all", "controls", "shared"):
        check("BeforeSync", pipe.replace('"None"', '"BeforeSync"'), "Confirmed", "Pipeline")
        for fault, expected in [("ShortCopy", "Complete"), ("PayTwice", "Funded"),
                                ("SkipCredit", "Funded"), ("NoExclusion", "Election"),
                                ("Lagging", "Election"), ("TwoWinners", "Election"),
                                ("StalePlan", "Revalidate"), ("ForgetPeer", "RecoverAll"),
                                ("ExposeEarly", "Ownership"), ("LostWake", "Ownership"),
                                ("PerItemWake", "Delivery"), ("StopCredit", "Progress")]:
            cfg = live if expected == "Progress" else shared
            check(fault, cfg.replace('"None"', f'"{fault}"'), expected, "Shared")
        for probe in ("NoRace", "NoHandoff", "NoCombined"):
            check(probe, shared + f"\nINVARIANT {probe}\n", probe, "Shared")
    shutil.copyfile(ROOT / "Multi.tla", work / "Multi.tla")
    multi = (ROOT / "Multi.cfg").read_text()
    wide = multi.replace("Last = 2 Count = 2", "Last = 3 Count = 3")
    fair = multi.replace("SPECIFICATION Spec", "SPECIFICATION Fair") + "\nPROPERTY Progress\n"
    if suite in ("all", "models", "multi"):
        check("Observed", (ROOT / "Observed.cfg").read_text(), module="Observed", states=29)
        check("Multi", multi, module="Multi")
        check("MultiProgress", fair, module="Multi")
        check("Wide", wide, module="Multi")
        check("WideProgress", wide.replace("SPECIFICATION Spec", "SPECIFICATION Fair")
              + "\nPROPERTY Progress\n", module="Multi")
    if suite in ("all", "controls", "multi"):
        for fault, expected in [("MixImage", "Images"), ("ShareUnit", "Exclusive"),
                                ("CutEarly", "Drain"), ("MissSibling", "AllRecovered"),
                                ("BlockDrain", "Progress")]:
            cfg = fair if expected == "Progress" else multi
            check(fault, cfg.replace('"None"', f'"{fault}"'), expected, "Multi")
        for probe, cfg in [("NoOverlap", multi), ("NoParallelCopy", wide),
                           ("NoTripleRecovery", wide)]:
            check(probe, cfg + f"\nINVARIANT {probe}\n", probe, "Multi")
    if suite in ("all", "models", "unified"):
        check("Unified", combined, module="Unified")
        check("UnifiedProgress", combined_fair, module="Unified")
    if suite in ("all", "controls", "unified"):
        for fault, expected in UNIFIED_FAULTS.items():
            check(fault, combined.replace('"None"', f'"{fault}"'), expected, "Unified")
        check("FreezeCredit", combined_fair.replace('"None"', '"FreezeCredit"')
              .replace('Cuts = {"resize","activate"}', 'Cuts = {"resize"}')
              .replace("Moves = {0,1}", "Moves = {}"), "Progress", "Unified")
        for probe in ("NoConcurrentCopy", "NoUncertainCut", "NoJourney"):
            config = combined + f"\nINVARIANT {probe}\n"
            if probe == "NoJourney":
                config = config.replace('"None"', '"Journey"')
            check(probe, config, probe, "Unified")
    if suite in ("all", "models", "fleet"):
        check("Fleet", fleet, module="Fleet")
        check("FleetProgress", fair_fleet, module="Fleet")
    if suite in ("all", "controls", "fleet"):
        for fault, expected in FLEET_FAULTS.items():
            check(fault, fleet.replace('"None"', f'"{fault}"'), expected, "Fleet")
        check("Starve", fair_fleet.replace('"None"', '"Starve"'), "Progress", "Fleet")
        for probe in ("NoParallel", "NoSurvivor"):
            check(probe, fleet + f"\nINVARIANT {probe}\n", probe, "Fleet")
    if suite in ("all", "controls"):
        for fault, expected in MUTANTS.items():
            check(fault, safety.replace('"None"', f'"{fault}"'), expected)
        stalled = progress.replace('"None"', '"NoReconcile"').replace("{1, 2}", "{1}")
        check("NoReconcile", stalled.replace("Moves = 2", "Moves = 0"), "Progress")
        for probe in PROBES:
            config = safety
            if probe != "NoContention":
                config = config.replace("{1, 2}", "{1}")
            check(probe, config + f"\nINVARIANT {probe}\n", probe)
    if suite in ("all", "models"):
        check("Safety", safety)
        check("Progress", progress)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, default=os.environ.get("TLA2TOOLS_JAR"))
    parser.add_argument("--logs", type=Path, help="retain TLC traces and configurations")
    parser.add_argument("--suite", choices=["all", "runtime", "models", "controls", "proofs", "suspension", "fleet",
                                             "unified", "multi", "shared", "continuity", "adaptive", "foundations", "assurance", "five"], default="all")
    parser.add_argument("--history", type=Path, help="foundation_probe.py observations to replay")
    parser.add_argument("--capture", type=Path, help="assurance_probe.py output for SQL replay")
    parser.add_argument("--arms", type=Path, help="arm_probe.py final-arm capture")
    parser.add_argument("--pg-bin", type=Path,
                        help="run local disposable PostgreSQL probes instead of using captures")
    parser.add_argument("--no-build", action="store_true", help="run prebuilt Release runtime captures at the current commit")
    args = parser.parse_args()
    if args.no_build and args.suite != "runtime":
        parser.error("--no-build requires --suite runtime")
    if args.pg_bin and (args.suite not in ("five", "all") or args.history or args.capture or args.arms):
        parser.error("--pg-bin requires --suite five or all and no saved input paths")
    if args.arms and args.suite not in ("all", "five", "proofs", "models", "controls"):
        parser.error("--arms requires a suite with the final-arm model")
    if args.capture and args.suite not in ("assurance", "proofs", "five", "all"):
        parser.error("--capture requires --suite assurance, proofs, five or all")
    if args.history and args.suite not in ("foundations", "proofs", "five", "all"):
        parser.error("--history requires --suite foundations, proofs, five or all")
    if args.suite != "proofs" and not (args.jar and args.jar.is_file()):
        parser.error("supply --jar or set TLA2TOOLS_JAR to a local tla2tools.jar")
    if args.logs:
        args.logs.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(prefix="bifrost-models-") as temp:
        work = Path(temp)
        if args.pg_bin:
            for probe, flag in (("foundation", "history"), ("assurance", "capture"), ("arm", "arms")):
                path = work / f"{flag}.json"
                # The probes create private clusters. Never accept an existing DSN.
                subprocess.run([sys.executable, "-B", ROOT / f"{probe}_probe.py",
                                "--pg-bin", args.pg_bin.resolve(), "--output", path], check=True)
                if args.logs:
                    shutil.copyfile(path, args.logs / path.name)
                setattr(args, flag, path)
        history = json.loads(args.history.read_text()) if args.history else None
        if args.suite in ("all", "proofs", "unified", "multi", "shared", "continuity", "adaptive", "foundations", "assurance", "five"):
            check_lean_and_z3(work, history, args.capture, args.arms)
        if args.suite == "suspension":
            compile_lean(work, {"Escrow", "Composition", "Fleet", "Unified", "Multi", "Shared",
                                "Continuity", "Locality", "Kernel", "Suspension"})
        if args.suite != "proofs":
            check_tlc(work, args.jar.resolve(), args.logs, args.suite, history, args.capture, args.arms, args.no_build)


if __name__ == "__main__":
    main()
