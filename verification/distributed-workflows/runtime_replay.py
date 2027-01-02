"""Feed only raw, local integration-test observations to both models."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent


def _load_frames(path):
    data = json.loads(path.read_text())
    return data["frames"] if isinstance(data, dict) and "frames" in data else data


def _binaries(folder, suite, revision):
    required = {"Bifrost.dll", "Bifrost.Durable.dll", suite + ".dll"}
    if suite == "Bifrost.Server.Tests":
        required.add("Bifrost.Server.dll")
    files = {}
    for path in sorted(folder.glob("Bifrost*.dll")):
        binary = path.read_bytes()
        if path.name in required and ("+" + revision).encode() not in binary:
            raise ValueError(f"Stale runtime binary {path} for {revision}")
        files[path.name] = hashlib.sha256(binary).hexdigest()
    if not required <= files.keys():
        raise ValueError(f"Incomplete {suite} build, missing {sorted(required - files.keys())}")
    return {"revision": revision, "files": files}


def _check_tests(path, methods):
    root = ET.parse(path).getroot()
    rows = root.findall(".//{*}UnitTestResult")
    names = {row.attrib["testName"].split("(")[0] for row in rows}
    counts = root.find(".//{*}Counters")
    if (not rows or names != set(methods) or counts is None
            or any(row.get("outcome") != "Passed" for row in rows)
            or any(int(counts.get(k, -1)) != len(rows) for k in ("total", "executed", "passed"))):
        raise ValueError(f"Incomplete or unsuccessful runtime capture in {path}, methods differ by {names ^ set(methods)}")


def _run_tests(project, methods, work, logs, no_build):
    repo = ROOT.parents[1]
    suite = Path(project).stem
    results = ((logs or work) / suite).resolve()
    results.mkdir(exist_ok=False)
    cmd = ["dotnet", "run", "-c", "Release", "--project", project, "--"]
    if no_build:
        folder = repo / Path(project).parent / "bin/Release/net10.0"
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
        identity = _binaries(folder, suite, revision)
        (results / "binaries.json").write_text(json.dumps(identity, indent=2) + "\n")
        cmd = ["dotnet", str(folder / (suite + ".dll"))]
    subprocess.run([*cmd, "--maximum-parallel-tests", "1", "--treenode-filter",
                    "/*/*/*/(" + "|".join(methods) + ")", "--report-trx", "--report-trx-filename", "capture.trx",
                    "--results-directory", str(results)], cwd=repo,
                   env={**os.environ, "BIFROST_MODEL_CAPTURE": str(work)}, check=True)
    _check_tests(results / "capture.trx", methods)
    if no_build and _binaries(folder, suite, revision) != identity:
        raise ValueError(f"Runtime binaries changed while capturing {suite}")


def capture(work, logs, no_build=False):
    if not os.environ.get("BIFROST_ALLOCATION_TEST_CONN"):
        raise SystemExit("Set BIFROST_ALLOCATION_TEST_CONN to a disposable local PostgreSQL database")
    if not os.environ.get("BIFROST_RECOVERY_CONTROL_TEST_CONN"):
        raise SystemExit("Set BIFROST_RECOVERY_CONTROL_TEST_CONN to a second disposable local PostgreSQL cluster")
    project = "tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj"
    methods = ("ExpiredLeaseCannotWriteBeforeOrAfterReplacementAndOutcomeCanRollBack",
               "GrantNextHonorsTenantAndKeyTurnsBusyFencesAndCapacity",
               "Failover_DuringARun_RenewsInProcessRefusesEverySendPreparedUnderTheOldEpoch",
               "Failover_PermitInFlight_StaleWriteIsRefusedAtCommitBeforeAndAfterRenewal",
               "TransactionalAdmissionRunsOneEffectForDuplicateAndConflictingRequests",
               "ColdDiscoveryIncludesCommittedLockedWorkAndThePreviousOwnersLease",
               "WakeUsesTheClaimantsExecutionLimits",
               "AOneShotPoolWakeWaitsForTheHandoffDecision",
               "ChangingToSupervisionReleasesOnlyOrphanedSlotsBeforeAdmittingTheNextRun",
               "CompletionReplayPreservesOneSqlOutcomeAndResultPerVisit",
               "OnlyTheSupervisedLeaseCanAuthorizeOneSendOrRecordItsReceipt",
               "CapacityReservationsRotateReturningTenantsAcrossCompetingGrantsAndHandoff",
               "SupervisionFindsOlderExpiredFastCarriersPastNewerCompletedAndLeasedWork",
               "KernelTwoHostFourArmForkJoinConcurrencyRaceParityAsync",
               "AdaptiveFillingProbesAllBoundariesAndReconcilesAmbiguousCommitsAtomically",
               "ClaimMixedFloorBatchGuaranteesRecoveryBoundUnderOrdinaryFloodAndPreservesCursor",
               "MultiCellEscrowConservesCapacityUnderRetriesFreezesAndOnlineResize",
               "CrossDomainInvocationAndReplyAreExactlyOnceUnderDuplicatesReorderingCrashesAndSupersededVisits",
               "BucketOwnershipMovePreservesSingleWriterZeroLostWritesAndUncertainChargesAcrossInterruptions")
    _run_tests(project, methods, work, logs, no_build)
    server = "tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj"
    _run_tests(server, ("IndependentProbeRecoversCommittedTimerAfterProcessLoss",
                        "ACommittedDispatchWakesWhenTheRecoverySweepCanAdmitIt",
                        "FetchWaitsForAnAdmittedPermitBeforeConsultingTheLedger"), work, logs, no_build)
    frames = [_load_frames(work / f"{name}.json")
              for name in ("lease", "barrier", "turns", "epochs", "admission", "replies",
                           "Elastic", "Protected", "resize", "reclaim32", "reclaim160", "pacing",
                           "adaptive_r14", "recovery_floor_r14", "escrow_r14",
                           "cross_domain_r14", "bucket_move_r14", "suspension", "cold_process")]
    sdk = ROOT.parents[1] / "contracts/sdk"
    subprocess.run(["node", "node_modules/typescript/bin/tsc", "--project", "tsconfig.json"],
                   cwd=sdk, check=True)
    controller = subprocess.check_output([
        "node", "--input-type=module", "-e",
        'import {capture,memory} from "./test/fixtures/controller.mjs";'
        'const rows=await capture(false,memory());'
        'if(JSON.stringify(rows)!==JSON.stringify(await capture(true,memory())))throw Error("Adapter drift");'
        'console.log(JSON.stringify(rows));'], cwd=sdk)
    frames.append(json.loads(controller))
    frames.append(_load_frames(work / "supervised_effects.json"))
    frames.append([row for case in ("128_1_1_b", "128_2_1_a", "128_2_1_b", "1_2_2_a", "1_3_2_a")
                   for row in _load_frames(work / f"execution_{case}.json")])
    frames.append(_load_frames(work / "carrier_switch.json"))
    for group in (("wake_resume", "wake_stop"), ("staged_run", "staged_latest"),
                  ("callback_completed", "callback_yield", "callback_truncated", "callback_unavailable")):
        frames.append([row for case in group for row in _load_frames(work / f"{case}.json")])
    if os.environ.get("BIFROST_VERIFY_WORKERD") == "1":
        subprocess.run(["node", "test/workerd.mjs"], cwd=sdk, check=True)
    if logs:
        (logs / "runtime.json").write_text(json.dumps(frames, indent=2) + "\n")
    if not all(type(x) is int and x >= 0 for rows in frames for row in rows for x in row):
        raise ValueError("Expected natural numbers in runtime observations")
    return frames


def samples(frames):
    yield "Runtime", frames
    for name, series, row, index in [
            ("StaleWrite", 0, 3, 2), ("RollbackLeak", 0, 4, 3),
            ("Duplicate", 0, 6, 3), ("EarlyJoin", 1, 3, 1),
            ("LostJoin", 1, 4, 1), ("WrongTurn", 2, 4, 0), ("Overbook", 2, 5, 1),
            ("OldEpoch", 3, 1, 20), ("DuplicateStart", 4, 2, 3), ("DoubleNotice", 5, 3, 0),
            ("StaleHandoff", 6, 4, 0), ("BorrowFloor", 7, 0, 0), ("LiveResize", 8, 1, 0),
            ("SkipExpired", 10, 0, 0), ("Overwait", 11, 4, 3), ("OversizedTarget", 11, 6, 5),
            ("AdaptiveOverwait", 12, 14, 5), ("RecoveryStarve", 13, 0, 5),
            ("EscrowLeak", 14, 2, 6), ("CrossDomainDoubleStart", 15, 2, 0),
            ("SplitBucketWriter", 16, 1, 2), ("NullReady", 17, 2, 4),
            ("LostLease", 17, 5, 4), ("MessageLease", 17, 6, 3),
            ("LateAlarm", 17, 7, 4), ("StaleSample", 17, 9, 1),
            ("IgnoreOrphan", 17, 11, 4), ("ForeignLease", 17, 10, 4), ("GhostSlot", 17, 15, 5),
            ("CrashLoss", 18, 1, 1), ("MissedDeadline", 18, 2, 2),
            ("StaleContinuation", 18, 3, 3), ("DuplicateWake", 18, 4, 4),
            ("StartOnUnavailable", 19, 6, 0), ("MissingReceipt", 19, 3, 2),
            ("DuplicateCommit", 19, 8, 5), ("PostExitTicket", 19, 9, 6),
            ("DisabledStart", 19, 12, 0), ("PostponeHint", 19, 3, 7),
            ("ResumeAfterLostAck", 19, 4, 9), ("LostAlarmOnReplay", 19, 4, 7),
            ("NewTicketAfterStop", 19, 4, 10), ("RejectedReplay", 19, 4, 8),
            ("LaunchAsLease", 20, 0, 2), ("DuplicateSend", 20, 2, 5),
            ("MissingProof", 20, 4, 6), ("ExpiredSend", 20, 5, 2),
            ("LateProof", 20, 6, 3),
            ("FullPoolWake", 21, 0, 5), ("FullTenantGrant", 21, 1, 6),
            ("LostNeighbor", 21, 2, 5), ("PendingVeto", 21, 3, 5),
            ("AbandonLease", 22, 0, 1), ("UnreleasedSlot", 22, 1, 0),
            ("DuplicateCarrier", 22, 1, 2),
            ("MissedWake", 23, 0, 0), ("LateSweep", 23, 1, 1),
            ("WrongGrace", 24, 0, 2), ("ForgetLatest", 24, 1, 6), ("ReviveOld", 24, 1, 8),
            ("EarlyRead", 25, 0, 1), ("LateCallback", 25, 1, 2),
            ("TruncatedRetry", 25, 2, 4), ("StatusRetry", 25, 3, 4)]:
        changed = copy.deepcopy(frames)
        decrease = ("ForgetLatest", "LateCallback", "TruncatedRetry", "StatusRetry", "LostNeighbor", "PendingVeto", "AbandonLease", "IgnoreOrphan",
                    "RejectedReplay", "MissingProof", "MissingReceipt", "LostJoin",
                    "OldEpoch", "Overwait", "AdaptiveOverwait", "RecoveryStarve")
        changed[series][row][index] += -1 if name in decrease else 1
        yield "Runtime" + name, changed
