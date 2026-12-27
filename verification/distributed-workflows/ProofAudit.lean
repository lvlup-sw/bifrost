import Lean
import Escrow
import Composition
import Fleet
import Replay
import Unified
import Journey
import Multi
import Observed
import CellsReplay
import Shared
import Continuity
import Adaptive
import Compact
import Prefix
import Locality
import Kernel
import Evidence
import Gate
import Refinement
import Authority
import Payload
import Audit
import Persistence
import Five
import History
import FiveWitness
import ArmCheck
import Suspension
import Runtime

/- Audit the kernel's dependencies, including private lemmas. Require
   actual theorem declarations at the public verification boundary. -/
open Lean in
run_cmd do
  let env ← getEnv
  let roots := #[
    `Bifrost.Suspension.successor, `Bifrost.Suspension.committed, `Bifrost.Suspension.minimum,
    `Bifrost.Suspension.orphanWakes, `Bifrost.Suspension.liveSlot,
    `Bifrost.Suspension.executionRoom, `Bifrost.Suspension.keepDirect, `Bifrost.Suspension.freeLastSlot,
    `Bifrost.Suspension.noFalseIdle, `Bifrost.Suspension.noLateAlarm,
    `Bifrost.Suspension.checkpointEligible, `Bifrost.Suspension.checkpointCovered,
    `Bifrost.Suspension.wakeRetained, `Bifrost.Suspension.finalLedger,
    `Bifrost.Suspension.retained, `Bifrost.Suspension.handoff, `Bifrost.Suspension.earlierHint,
    `Bifrost.Suspension.retryAfterLoss, `Bifrost.Suspension.rejectedStop,
    `Bifrost.Suspension.sampledExit, `Bifrost.Suspension.prerequisites,
    `Bifrost.Suspension.fenced, `Bifrost.Suspension.recoveryTurn, `Bifrost.Suspension.service,
    `Bifrost.Adaptive.admission, `Bifrost.Adaptive.atomic, `Bifrost.Adaptive.compareGuard,
    `Bifrost.Adaptive.finiteFill, `Bifrost.Adaptive.flush, `Bifrost.Adaptive.history,
    `Bifrost.Adaptive.nextDrain, `Bifrost.Adaptive.oneReceipt, `Bifrost.Adaptive.reconcileOnce,
    `Bifrost.Adaptive.recoveryBound, `Bifrost.Adaptive.split, `Bifrost.Adaptive.stable,
    `Bifrost.Adaptive.stale, `Bifrost.Adaptive.targetRange, `Bifrost.Adaptive.validRebind,
    `Bifrost.ArmCheck.matched, `Bifrost.ArmCheck.stable, `Bifrost.Audit.eligible,
    `Bifrost.Authority.handoff, `Bifrost.Authority.promotion, `Bifrost.Authority.qualified,
    `Bifrost.Authority.winner, `Bifrost.CellsReplay.replay, `Bifrost.Compact.collectPrefix,
    `Bifrost.Compact.collectService, `Bifrost.Compact.complete, `Bifrost.Compact.full,
    `Bifrost.Compact.refines, `Bifrost.Compact.valid, `Bifrost.Composition.budgetBound,
    `Bifrost.Composition.chargedAuthority, `Bifrost.Composition.invariant,
    `Bifrost.Composition.localIdle, `Bifrost.Composition.oneCharge,
    `Bifrost.Composition.replaySafety, `Bifrost.Composition.singleWriter,
    `Bifrost.Composition.staleForever, `Bifrost.Composition.uncertaintyRetainsCharge,
    `Bifrost.Continuity.bounded, `Bifrost.Continuity.history, `Bifrost.Continuity.noStarvation,
    `Bifrost.Continuity.safe, `Bifrost.Continuity.serialSlot,
    `Bifrost.Continuity.staleAfterReturn, `Bifrost.Escrow.conservation,
    `Bifrost.Escrow.uniqueOwner, `Bifrost.Evidence.matchesSteps, `Bifrost.Five.Witness.witness,
    `Bifrost.Five.advances, `Bifrost.Five.budget, `Bifrost.Five.completes,
    `Bifrost.Five.composition, `Bifrost.Five.correct, `Bifrost.Five.creditDuringFreeze,
    `Bifrost.Five.exclusive, `Bifrost.Five.fenced, `Bifrost.Five.fixed, `Bifrost.Five.increasing,
    `Bifrost.Five.legal, `Bifrost.Five.mandate, `Bifrost.Five.noDuplicate, `Bifrost.Five.noReplay,
    `Bifrost.Five.once, `Bifrost.Five.preserve, `Bifrost.Five.receiver, `Bifrost.Five.recover,
    `Bifrost.Five.safety, `Bifrost.Five.staleRelease, `Bifrost.Five.survives,
    `Bifrost.Fleet.barrierSafe, `Bifrost.Fleet.currentLimit, `Bifrost.Fleet.diamond,
    `Bifrost.Fleet.liftSafety, `Bifrost.Fleet.linearize, `Bifrost.Fleet.pinsSurviveCut,
    `Bifrost.Fleet.recoveredLimit, `Bifrost.Fleet.simulation, `Bifrost.Fleet.stable,
    `Bifrost.Gate.commitGuard, `Bifrost.Gate.noResurrection, `Bifrost.Journey.witness,
    `Bifrost.Runtime.readyTurn,
    `Bifrost.Kernel.duplicate, `Bifrost.Kernel.localStep, `Bifrost.Kernel.refine,
    `Bifrost.Locality.closed, `Bifrost.Locality.deterministic, `Bifrost.Locality.sound,
    `Bifrost.Multi.everyRunner, `Bifrost.Multi.prefixes, `Bifrost.Multi.separate,
    `Bifrost.Payload.full, `Bifrost.Payload.localized, `Bifrost.Payload.lossless,
    `Bifrost.Persistence.accepted, `Bifrost.Persistence.protectedPayload, `Bifrost.Prefix.stale,
    `Bifrost.Prefix.survives, `Bifrost.Refinement.contains, `Bifrost.Refinement.durableLocal,
    `Bifrost.Shared.complete, `Bifrost.Shared.discard, `Bifrost.Shared.independent,
    `Bifrost.Shared.manifest, `Bifrost.Shared.noLostWake, `Bifrost.Shared.noReplay,
    `Bifrost.Shared.pipeline, `Bifrost.Shared.promotion, `Bifrost.Shared.relayOnce,
    `Bifrost.Shared.replaySound, `Bifrost.Shared.safe, `Bifrost.Shared.serial,
    `Bifrost.Shared.settlementOnly, `Bifrost.Shared.stale, `Bifrost.Shared.uniqueWinner,
    `Bifrost.Unified.combinedSafety, `Bifrost.Unified.composition, `Bifrost.Unified.copyExact,
    `Bifrost.Unified.creditIrreversible, `Bifrost.Unified.drainEnabled,
    `Bifrost.Unified.durableAuthority, `Bifrost.Unified.projects, `Bifrost.Unified.recoverySafe,
    `Bifrost.Unified.versionBarrier]
  for root in roots do
    unless (env.find? root).any (·.isTheorem) do
      throwError "Missing proof {root}"
  let mut n : Nat := 0
  for imp in env.header.imports do
    if imp.module == `Lean || imp.module == `Init then continue
    let some idx := env.getModuleIdx? imp.module | throwError "Missing module {imp.module}"
    for c in env.header.moduleData[idx.toNat]!.constants do
      if c.isTheorem then n := n+1
      for dep in ← collectAxioms c.name do
        unless #[`propext, `Classical.choice, `Quot.sound].contains dep do
          throwError "{c.name} depends on unapproved axiom {dep}"
  if n == 0 then throwError "Empty theorem inventory"
  logInfo m!"Audited {n} theorem declarations, {roots.size} required roots"
