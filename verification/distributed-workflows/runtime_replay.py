"""Feed only raw, local integration-test observations to both models."""
import copy
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent


def _load_frames(path):
    data = json.loads(path.read_text())
    return data["frames"] if isinstance(data, dict) and "frames" in data else data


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
               "KernelTwoHostFourArmForkJoinConcurrencyRaceParityAsync",
               "AdaptiveFillingProbesAllBoundariesAndReconcilesAmbiguousCommitsAtomically",
               "ClaimMixedFloorBatchGuaranteesRecoveryBoundUnderOrdinaryFloodAndPreservesCursor",
               "MultiCellEscrowConservesCapacityUnderRetriesFreezesAndOnlineResize",
               "CrossDomainInvocationAndReplyAreExactlyOnceUnderDuplicatesReorderingCrashesAndSupersededVisits",
               "BucketOwnershipMovePreservesSingleWriterZeroLostWritesAndUncertainChargesAcrossInterruptions")
    subprocess.run(["dotnet", "run", "-c", "Release", "--project", project, "--",
                    "--maximum-parallel-tests", "1", "--treenode-filter",
                    "/*/*/*/(" + "|".join(methods) + ")"], cwd=ROOT.parents[1],
                   env={**os.environ, "BIFROST_MODEL_CAPTURE": str(work)}, check=True)
    frames = [_load_frames(work / f"{name}.json")
              for name in ("lease", "barrier", "turns", "epochs", "admission", "replies",
                           "Elastic", "Protected", "resize", "reclaim32", "reclaim160", "pacing",
                           "adaptive_r14", "recovery_floor_r14", "escrow_r14",
                           "cross_domain_r14", "bucket_move_r14")]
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
            ("SplitBucketWriter", 16, 1, 2)]:
        changed = copy.deepcopy(frames)
        changed[series][row][index] += -1 if name in ("LostJoin", "OldEpoch", "Overwait", "AdaptiveOverwait", "RecoveryStarve") else 1
        yield "Runtime" + name, changed
