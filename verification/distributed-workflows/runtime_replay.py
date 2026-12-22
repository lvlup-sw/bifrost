"""Feed only raw, local integration-test observations to both models."""
import copy
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent


def capture(work, logs):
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
               "CallerOwnedCompletion_RetryThroughEitherEntryPoint_ReturnsDuplicateWithoutSecondNotice",
               "CapacityReservationsRotateReturningTenantsAcrossCompetingGrantsAndHandoff",
               "SupervisionFindsOlderExpiredFastCarriersPastNewerCompletedAndLeasedWork",
               "KernelTwoHostFourArmForkJoinConcurrencyRaceParityAsync")
    subprocess.run(["dotnet", "run", "-c", "Release", "--project", project, "--",
                    "--maximum-parallel-tests", "1", "--treenode-filter",
                    "/*/*/*/(" + "|".join(methods) + ")"], cwd=ROOT.parents[1],
                   env={**os.environ, "BIFROST_MODEL_CAPTURE": str(work)}, check=True)
    frames = [json.loads((work / f"{name}.json").read_text())
              for name in ("lease", "barrier", "turns", "epochs", "admission", "replies",
                           "Elastic", "Protected", "resize", "reclaim32", "reclaim160", "pacing")]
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
            ("SkipExpired", 10, 0, 0), ("Overwait", 11, 4, 3), ("OversizedTarget", 11, 6, 5)]:
        changed = copy.deepcopy(frames)
        changed[series][row][index] += -1 if name in ("LostJoin", "OldEpoch", "Overwait") else 1
        yield "Runtime" + name, changed
