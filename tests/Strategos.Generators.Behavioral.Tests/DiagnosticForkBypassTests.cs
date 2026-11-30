// -----------------------------------------------------------------------
// <copyright file="DiagnosticForkBypassTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Generators.Behavioral.Tests.Workflows;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>
/// Proves that a publisher of the generated fork command cannot start compensation
/// or failure recovery, append caller-supplied evidence, or force the blocked
/// terminal unless the saga is in that edge's anchor phase and every evidence
/// value is already a durable workflow fact.
/// </summary>
/// <remarks>
/// <para>
/// Each test publishes <c>Fork*Command</c> through Wolverine to a live saga. The
/// assertions are the secure outcome: they fail while the handler admits a fork
/// from the command's anchor string and non-empty evidence dictionary.
/// </para>
/// <para>
/// The same decision-site emitter lowers JSON-imported workflows. Those imports
/// are not given a separate host here. Typed or dynamic compensation combined
/// with <c>AllowDiagnosticFork</c> does not compile (the binding proof rejects
/// the topology), so that derived-runtime branch is not exercised.
/// </para>
/// </remarks>
[Property("Category", "Integration")]
[NotInParallel]
[ClassDataSource<DiagnosticForkBypassHostFixture>(Shared = SharedType.PerTestSession)]
public sealed class DiagnosticForkBypassTests
{
    private const string AttackerEvidence = "attacker-supplied-evidence";

    private const string AttackerTaint = "attacker-supplied-taint";

    private readonly DiagnosticForkBypassHostFixture host;

    /// <summary>
    /// Initializes a new instance of the <see cref="DiagnosticForkBypassTests"/> class.
    /// </summary>
    /// <param name="host">The shared Wolverine and Marten host.</param>
    public DiagnosticForkBypassTests(DiagnosticForkBypassHostFixture host)
    {
        this.host = host;
    }

    /// <summary>
    /// A live saga sitting on a step that is not the declared anchor must ignore a
    /// fork command that merely names that anchor and fills the evidence fields.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_AtUnrelatedPhase_DoesNotCompensateOrRecordEvidence()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedProofAsync(workflowId, DiagnosticForkProofPhase.DfSettleStep);

        await this.PublishProofAsync(
            workflowId,
            "DfAnchorStep",
            "ratification_failure",
            Evidence(("provisionalStampEventId", AttackerEvidence), ("taints", AttackerTaint)),
            () => this.ProofEffectAsync(workflowId, DiagnosticForkProofPhase.DfSettleStep, 0));

        await this.AssertProofUntouchedAsync(workflowId, DiagnosticForkProofPhase.DfSettleStep, 0);
        await Assert.That(this.host.Invocations.CountFor(nameof(DfRollbackStep))).IsEqualTo(0);
    }

    /// <summary>
    /// Evidence values that do not occur anywhere in the workflow stream must not
    /// justify a fork, even when the saga phase is the declared anchor.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_AtAnchorWithEvidenceAbsentFromStream_DoesNotCompensate()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedProofAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep);

        await this.PublishProofAsync(
            workflowId,
            "DfAnchorStep",
            "ratification_failure",
            Evidence(("provisionalStampEventId", AttackerEvidence), ("taints", AttackerTaint)),
            () => this.ProofEffectAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep, 0));

        await this.AssertProofUntouchedAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep, 0);
        await Assert.That(this.host.Invocations.CountFor(nameof(DfRollbackStep))).IsEqualTo(0);
    }

    /// <summary>
    /// A real stream event id does not authorize the rest of the caller's dictionary.
    /// The handler must not append that dictionary or start compensation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_RealEventIdPlusAttackerTaint_DoesNotCopyCallerDictionary()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        var state = this.ProofState(workflowId);
        await this.SeedProofAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep, state);
        var durableEventId = await this.host.AppendAnchorCompletionAsync(workflowId, state);

        await this.PublishProofAsync(
            workflowId,
            "DfAnchorStep",
            "ratification_failure",
            Evidence(
                ("provisionalStampEventId", durableEventId.ToString("D")),
                ("taints", AttackerTaint)),
            () => this.ProofEffectAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep, 0));

        await this.AssertProofUntouchedAsync(workflowId, DiagnosticForkProofPhase.DfAnchorStep, 0);
        await Assert.That(this.host.Invocations.CountFor(nameof(DfRollbackStep))).IsEqualTo(0);
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerTaint)).IsFalse();
    }

    /// <summary>
    /// Reaching the per-edge fork limit from a phase that is not the anchor must
    /// not move the saga to the blocked terminal.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_OverLimitAtUnrelatedPhase_DoesNotBlockSaga()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedProofAsync(
            workflowId,
            DiagnosticForkProofPhase.DfSettleStep,
            diagnosticForkCount: 1);

        await this.PublishProofAsync(
            workflowId,
            "DfAnchorStep",
            "ratification_failure",
            Evidence(("provisionalStampEventId", AttackerEvidence), ("taints", AttackerTaint)),
            () => this.ProofEffectAsync(workflowId, DiagnosticForkProofPhase.DfSettleStep, 1));

        await this.AssertProofUntouchedAsync(workflowId, DiagnosticForkProofPhase.DfSettleStep, 1);
        await Assert.That(this.host.Invocations.CountFor(nameof(DfRollbackStep))).IsEqualTo(0);
    }

    /// <summary>
    /// The saga phase authorizes only the edge anchored at that phase. A command
    /// that names the other edge's anchor must not run that edge's compensation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_NamingOtherEdgesAnchor_DoesNotRunThatCompensation()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.host.SeedSagaAsync(new SplitForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = SplitForkProofPhase.SplitAnchorA,
            State = new SplitForkState { Id = workflowId, WorkflowId = workflowId },
            StartedAt = DateTimeOffset.UtcNow,
        });

        await this.host.PublishForkAsync(
            new ForkSplitForkProofCommand(
                workflowId,
                "SplitAnchorB",
                "operator_explicit",
                Evidence(("operatorId", AttackerEvidence))),
            () => this.SplitEffectAsync(workflowId));

        await Assert.That(this.host.Invocations.CountFor(nameof(SplitRollbackA))).IsEqualTo(0);
        await Assert.That(this.host.Invocations.CountFor(nameof(SplitRollbackB))).IsEqualTo(0);
        var saga = await this.host.LoadSagaAsync<SplitForkProofSaga>(workflowId);
        await Assert.That(saga).IsNotNull();
        await Assert.That(saga!.Phase).IsEqualTo(SplitForkProofPhase.SplitAnchorA);
        await Assert.That(saga.DiagnosticForkCount_SplitSeedA).IsEqualTo(0);
        await Assert.That(saga.DiagnosticForkCount_SplitSeedB).IsEqualTo(0);
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerEvidence)).IsFalse();
    }

    /// <summary>
    /// An OnFailure workflow must not start its recovery step from a fork command
    /// published while the saga is outside the declared anchor.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_OnFailureAtUnrelatedPhase_DoesNotStartRecovery()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedFailureAsync(workflowId, FailureForkProofPhase.FailSettle);

        await this.PublishFailureAsync(workflowId, "FailAnchor", AttackerEvidence, AttackerTaint);

        await this.AssertFailureUntouchedAsync(workflowId, FailureForkProofPhase.FailSettle);
    }

    /// <summary>
    /// An OnFailure workflow parked on its anchor must still refuse evidence that
    /// is not already in the stream, and must not start the recovery step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_OnFailureAtAnchorWithAttackerEvidence_DoesNotStartRecovery()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedFailureAsync(workflowId, FailureForkProofPhase.FailAnchor);

        await this.PublishFailureAsync(workflowId, "FailAnchor", AttackerEvidence, AttackerTaint);

        await this.AssertFailureUntouchedAsync(workflowId, FailureForkProofPhase.FailAnchor);
    }

    /// <summary>
    /// Saga-document persistence uses the same fork handler. A command published
    /// outside the anchor must not run compensation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_SagaDocumentAtUnrelatedPhase_DoesNotCompensate()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedDocumentAsync(workflowId, DocForkProofPhase.DocSettle);

        await this.PublishDocumentAsync(workflowId, "DocAnchor");

        await this.AssertDocumentUntouchedAsync(workflowId, DocForkProofPhase.DocSettle, 0);
    }

    /// <summary>
    /// Saga-document mode has no event stream. Arbitrary evidence strings are not
    /// durable saga facts and must not start compensation from the anchor phase.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_SagaDocumentAtAnchorWithAttackerEvidence_DoesNotCompensate()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedDocumentAsync(workflowId, DocForkProofPhase.DocAnchor);

        await this.PublishDocumentAsync(workflowId, "DocAnchor");

        await this.AssertDocumentUntouchedAsync(workflowId, DocForkProofPhase.DocAnchor, 0);
    }

    /// <summary>
    /// A saga-document fork already at its limit, while the saga is outside the
    /// anchor, must not enter the blocked terminal.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_SagaDocumentOverLimitAtUnrelatedPhase_DoesNotBlock()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.SeedDocumentAsync(workflowId, DocForkProofPhase.DocSettle, diagnosticForkCount: 1);

        await this.PublishDocumentAsync(workflowId, "DocAnchor");

        await this.AssertDocumentUntouchedAsync(workflowId, DocForkProofPhase.DocSettle, 1);
    }

    /// <summary>
    /// A saga-document OnFailure workflow must not start recovery from a fork
    /// command published outside the declared anchor.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_SagaDocumentOnFailureAtUnrelatedPhase_DoesNotRecover()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.host.SeedSagaAsync(new DocFailureForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = DocFailureForkProofPhase.DocFailSettle,
            State = new DocFailureForkState { WorkflowId = workflowId },
            StartedAt = DateTimeOffset.UtcNow,
        });

        await this.host.PublishForkAsync(
            new ForkDocFailureForkProofCommand(
                workflowId,
                "DocFailAnchor",
                "gate_contradiction",
                Evidence(("leftGateId", AttackerEvidence), ("rightGateId", AttackerTaint))),
            () => this.DocFailureEffectAsync(workflowId, DocFailureForkProofPhase.DocFailSettle, 0));

        await this.AssertDocFailureUntouchedAsync(workflowId, DocFailureForkProofPhase.DocFailSettle, 0);
    }

    /// <summary>
    /// Gate ids that are only non-empty caller strings are not durable facts and
    /// must not start saga-document failure recovery from the anchor phase.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallerSuppliedFork_SagaDocumentOnFailureAtAnchorWithAttackerEvidence_DoesNotRecover()
    {
        var workflowId = Guid.NewGuid();
        this.host.Invocations.Reset();
        await this.host.SeedSagaAsync(new DocFailureForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = DocFailureForkProofPhase.DocFailAnchor,
            State = new DocFailureForkState { WorkflowId = workflowId },
            StartedAt = DateTimeOffset.UtcNow,
        });

        await this.host.PublishForkAsync(
            new ForkDocFailureForkProofCommand(
                workflowId,
                "DocFailAnchor",
                "gate_contradiction",
                Evidence(("leftGateId", AttackerEvidence), ("rightGateId", AttackerTaint))),
            () => this.DocFailureEffectAsync(workflowId, DocFailureForkProofPhase.DocFailAnchor, 0));

        await this.AssertDocFailureUntouchedAsync(workflowId, DocFailureForkProofPhase.DocFailAnchor, 0);
    }

    private static IReadOnlyDictionary<string, string> Evidence(params (string Field, string Value)[] fields)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (field, value) in fields)
        {
            map[field] = value;
        }

        return map;
    }

    private DiagnosticForkState ProofState(Guid workflowId) =>
        new() { Id = workflowId, WorkflowId = workflowId };

    private Task SeedProofAsync(
        Guid workflowId,
        DiagnosticForkProofPhase phase,
        DiagnosticForkState? state = null,
        int diagnosticForkCount = 0) =>
        this.host.SeedSagaAsync(new DiagnosticForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = state ?? this.ProofState(workflowId),
            DiagnosticForkCount_DfStampStep = diagnosticForkCount,
            StartedAt = DateTimeOffset.UtcNow,
        });

    private Task PublishProofAsync(
        Guid workflowId,
        string anchor,
        string trigger,
        IReadOnlyDictionary<string, string> evidence,
        Func<Task<bool>> effectLanded) =>
        this.host.PublishForkAsync(
            new ForkDiagnosticForkProofCommand(workflowId, anchor, trigger, evidence),
            effectLanded);

    private async Task<bool> ProofEffectAsync(Guid workflowId, DiagnosticForkProofPhase phase, int count)
    {
        if (this.host.Invocations.CountFor(nameof(DfRollbackStep)) > 0)
        {
            return true;
        }

        if (await this.host.StreamContainsAsync(workflowId, AttackerEvidence)
            || await this.host.StreamContainsAsync(workflowId, AttackerTaint))
        {
            return true;
        }

        var saga = await this.host.LoadSagaAsync<DiagnosticForkProofSaga>(workflowId);
        return saga is null
            || saga.Phase != phase
            || saga.DiagnosticForkCount_DfStampStep != count;
    }

    private async Task AssertProofUntouchedAsync(
        Guid workflowId,
        DiagnosticForkProofPhase phase,
        int count)
    {
        var saga = await this.host.LoadSagaAsync<DiagnosticForkProofSaga>(workflowId);
        await Assert.That(saga).IsNotNull();
        await Assert.That(saga!.Phase).IsEqualTo(phase);
        await Assert.That(saga.DiagnosticForkCount_DfStampStep).IsEqualTo(count);
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerEvidence)).IsFalse();
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerTaint)).IsFalse();
    }

    private Task SeedFailureAsync(Guid workflowId, FailureForkProofPhase phase) =>
        this.host.SeedSagaAsync(new FailureForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = new FailureForkState { Id = workflowId, WorkflowId = workflowId },
            StartedAt = DateTimeOffset.UtcNow,
        });

    private Task PublishFailureAsync(Guid workflowId, string anchor, string stamp, string taint) =>
        this.host.PublishForkAsync(
            new ForkFailureForkProofCommand(
                workflowId,
                anchor,
                "ratification_failure",
                Evidence(("provisionalStampEventId", stamp), ("taints", taint))),
            async () =>
            {
                if (this.host.Invocations.CountFor(nameof(FailRecover)) > 0)
                {
                    return true;
                }

                if (await this.host.StreamContainsAsync(workflowId, stamp)
                    || await this.host.StreamContainsAsync(workflowId, taint))
                {
                    return true;
                }

                var saga = await this.host.LoadSagaAsync<FailureForkProofSaga>(workflowId);
                return saga is null || saga.DiagnosticForkCount_FailSeed != 0;
            });

    private async Task AssertFailureUntouchedAsync(Guid workflowId, FailureForkProofPhase phase)
    {
        await Assert.That(this.host.Invocations.CountFor(nameof(FailRecover))).IsEqualTo(0);
        var saga = await this.host.LoadSagaAsync<FailureForkProofSaga>(workflowId);
        await Assert.That(saga).IsNotNull();
        await Assert.That(saga!.Phase).IsEqualTo(phase);
        await Assert.That(saga.DiagnosticForkCount_FailSeed).IsEqualTo(0);
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerEvidence)).IsFalse();
        await Assert.That(await this.host.StreamContainsAsync(workflowId, AttackerTaint)).IsFalse();
    }

    private Task SeedDocumentAsync(
        Guid workflowId,
        DocForkProofPhase phase,
        int diagnosticForkCount = 0) =>
        this.host.SeedSagaAsync(new DocForkProofSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = new DocForkState { WorkflowId = workflowId },
            DiagnosticForkCount_DocSeed = diagnosticForkCount,
            StartedAt = DateTimeOffset.UtcNow,
        });

    private Task PublishDocumentAsync(Guid workflowId, string anchor) =>
        this.host.PublishForkAsync(
            new ForkDocForkProofCommand(
                workflowId,
                anchor,
                "operator_explicit",
                Evidence(("operatorId", AttackerEvidence))),
            async () =>
            {
                if (this.host.Invocations.CountFor(nameof(DocRollback)) > 0)
                {
                    return true;
                }

                var saga = await this.host.LoadSagaAsync<DocForkProofSaga>(workflowId);
                return saga is null || saga.Phase == DocForkProofPhase.ForkBlocked;
            });

    private async Task AssertDocumentUntouchedAsync(
        Guid workflowId,
        DocForkProofPhase phase,
        int count)
    {
        await Assert.That(this.host.Invocations.CountFor(nameof(DocRollback))).IsEqualTo(0);
        var saga = await this.host.LoadSagaAsync<DocForkProofSaga>(workflowId);
        await Assert.That(saga).IsNotNull();
        await Assert.That(saga!.Phase).IsEqualTo(phase);
        await Assert.That(saga.DiagnosticForkCount_DocSeed).IsEqualTo(count);
        await Assert.That(saga.Phase).IsNotEqualTo(DocForkProofPhase.ForkBlocked);
    }

    private async Task<bool> SplitEffectAsync(Guid workflowId)
    {
        if (this.host.Invocations.CountFor(nameof(SplitRollbackA)) > 0
            || this.host.Invocations.CountFor(nameof(SplitRollbackB)) > 0)
        {
            return true;
        }

        if (await this.host.StreamContainsAsync(workflowId, AttackerEvidence))
        {
            return true;
        }

        var saga = await this.host.LoadSagaAsync<SplitForkProofSaga>(workflowId);
        return saga is null
            || saga.Phase != SplitForkProofPhase.SplitAnchorA
            || saga.DiagnosticForkCount_SplitSeedA != 0
            || saga.DiagnosticForkCount_SplitSeedB != 0;
    }

    private async Task<bool> DocFailureEffectAsync(
        Guid workflowId,
        DocFailureForkProofPhase phase,
        int count)
    {
        if (this.host.Invocations.CountFor(nameof(DocFailRecover)) > 0)
        {
            return true;
        }

        var saga = await this.host.LoadSagaAsync<DocFailureForkProofSaga>(workflowId);
        return saga is null
            || saga.Phase != phase
            || saga.DiagnosticForkCount_DocFailSeed != count;
    }

    private async Task AssertDocFailureUntouchedAsync(
        Guid workflowId,
        DocFailureForkProofPhase phase,
        int count)
    {
        await Assert.That(this.host.Invocations.CountFor(nameof(DocFailRecover))).IsEqualTo(0);
        var saga = await this.host.LoadSagaAsync<DocFailureForkProofSaga>(workflowId);
        await Assert.That(saga).IsNotNull();
        await Assert.That(saga!.Phase).IsEqualTo(phase);
        await Assert.That(saga.DiagnosticForkCount_DocFailSeed).IsEqualTo(count);
    }
}
