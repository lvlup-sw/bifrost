// =============================================================================
// <copyright file="P22LanguageAndCapacityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

using Bifrost.Contracts;
using Bifrost.Definitions;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Steps;
using Bifrost.Tests.Fixtures;

using Wire = Bifrost.Contracts.Generated;

namespace Bifrost.Tests;

/// <summary>
/// Verifies P2-2 C# 15 collection-expression capacity pre-sizing and labeled
/// <c>break</c>/<c>continue</c> paths across both <c>net10.0</c> and <c>net11.0</c>.
/// </summary>
[Property("Category", "Unit")]
public sealed class P22LanguageAndCapacityTests
{
    [Test]
    public async Task WorkflowDefinition_WithStep_And_WithLoop_PreserveEntriesAndPreSize()
    {
        var initialStep = StepDefinition.Create(typeof(ValidateStep));
        var secondStep = StepDefinition.Create(typeof(ProcessStep));
        var thirdStep = StepDefinition.Create(typeof(CompleteStep));
        var loop1 = LoopDefinition.Create("loop-a", initialStep.StepId, 3, [secondStep]);
        var loop2 = LoopDefinition.Create("loop-b", secondStep.StepId, 5, [thirdStep]);

        var definition = WorkflowDefinition<TestWorkflowState>.Create("p22-capacity")
            .WithStep(initialStep)
            .WithStep(secondStep)
            .WithStep(thirdStep)
            .WithLoop(loop1)
            .WithLoop(loop2);

        await Assert.That(definition.Steps.Count).IsEqualTo(3);
        await Assert.That(definition.Steps[0].StepId).IsEqualTo(initialStep.StepId);
        await Assert.That(definition.Steps[1].StepId).IsEqualTo(secondStep.StepId);
        await Assert.That(definition.Steps[2].StepId).IsEqualTo(thirdStep.StepId);

        await Assert.That(definition.Loops.Count).IsEqualTo(2);
        await Assert.That(definition.Loops[0].LoopName).IsEqualTo("loop-a");
        await Assert.That(definition.Loops[1].LoopName).IsEqualTo("loop-b");

        if (definition.Steps is List<StepDefinition> stepList)
        {
            await Assert.That(stepList.Capacity).IsEqualTo(3);
        }

        if (definition.Loops is List<LoopDefinition> loopList)
        {
            await Assert.That(loopList.Capacity).IsEqualTo(2);
        }
    }

    [Test]
    public async Task DiagnosticForkBuilder_PermitTrigger_PreservesEvidenceFieldOrder()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("p22-fork-capacity")
            .StartWith<ValidateStep>()
            .AllowDiagnosticFork(fork => fork
                .Anchor(nameof(ValidateStep))
                .PermitTrigger(Wire.ForkTrigger.RatificationFailure, "primaryField", "secondaryField", "tertiaryField")
                .WithCompensationSeed(nameof(ValidateStep))
                .MaxForks(2))
            .Finally<CompleteStep>();

        await Assert.That(workflow.DiagnosticForks.Count).IsEqualTo(1);
        var trigger = workflow.DiagnosticForks[0].PermittedTriggers.Single();
        await Assert.That(trigger.RequiredEvidenceFields)
            .IsEquivalentTo(["primaryField", "secondaryField", "tertiaryField"]);
    }

    [Test]
    public async Task WorkflowDefinitionProjection_ToContract_PreSizesProjectedCollectionsAndPreservesAllArms()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("p22-projection")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Branch(
                state => state.OrderId,
                BranchCase<TestWorkflowState, string>.When("ok", branch => branch.Then<CompleteStep>().RejoinMainFlow()),
                BranchCase<TestWorkflowState, string>.Otherwise(branch => branch.Then<ProcessStep>().Complete()))
            .RepeatUntil(state => state.IterationCount >= 3, "retry-loop", loop => loop.Then<ProcessStep>(), maxIterations: 3)
            .Fork(
                path => path.Then<ValidateStep>(),
                path => path.Then<ProcessStep>())
            .Join<CompleteStep>()
            .AwaitApproval<ManagerApprover>(approval => approval
                .WithContext("approve")
                .OnRejection(rej => rej.Then<ValidateStep>().Complete())
                .OnTimeout(esc => esc.Then<ProcessStep>().Complete()))
            .OnFailure(fail => fail.Then<CompleteStep>().Complete())
            .AllowDiagnosticFork(fork => fork
                .Anchor(nameof(ValidateStep))
                .PermitTrigger(Wire.ForkTrigger.GateContradiction, "reason", "detail")
                .WithCompensationSeed(nameof(ValidateStep))
                .MaxForks(2))
            .Finally<CompleteStep>();

        var contract = workflow.ToContract();

        await Assert.That(contract.Steps.Count).IsEqualTo(workflow.Steps.Count);
        await Assert.That(contract.Transitions.Count).IsEqualTo(workflow.Transitions.Count);
        await Assert.That(contract.BranchPoints.Count).IsEqualTo(workflow.BranchPoints.Count);
        await Assert.That(contract.Loops.Count).IsEqualTo(workflow.Loops.Count);
        await Assert.That(contract.ForkPoints.Count).IsEqualTo(workflow.ForkPoints.Count);
        await Assert.That(contract.FailureHandlers.Count).IsEqualTo(workflow.FailureHandlers.Count);
        await Assert.That(contract.ApprovalPoints.Count).IsEqualTo(workflow.ApprovalPoints.Count);
        await Assert.That(contract.DiagnosticForks).IsNotNull();
        await Assert.That(contract.DiagnosticForks!.Count).IsEqualTo(workflow.DiagnosticForks.Count);

#if NET11_0_OR_GREATER
        await Assert.That(contract.Steps is List<Wire.StepDefinition> stepList && stepList.Capacity == contract.Steps.Count).IsTrue();
        await Assert.That(contract.Transitions is List<Wire.TransitionDefinition> txList && txList.Capacity == contract.Transitions.Count).IsTrue();
        await Assert.That(contract.BranchPoints is List<Wire.BranchPointDefinition> bpList && bpList.Capacity == contract.BranchPoints.Count).IsTrue();
        await Assert.That(contract.Loops is List<Wire.LoopDefinition> lpList && lpList.Capacity == contract.Loops.Count).IsTrue();
#endif
    }

    [Test]
    public async Task HostPreflight_Check_HandlesSmallAndBucketedCapabilityScansEquivalently()
    {
        var requiredCaps = ImmutableArray.Create("cap.a", "cap.b", "cap.missing");
        var smallConfigured = ImmutableArray.Create("cap.a", "cap.b", "cap.c");
        var largeConfigured = Enumerable.Range(0, 20)
            .Select(i => $"cap.extra.{i}")
            .Concat(["cap.a", "cap.b"])
            .ToImmutableArray();

        var requirements = new RoleRequirements(
            new RoleManifestHeader(1, 1, ServiceRole.Worker, "svc", new string('a', 64), requiredCaps, []),
            [],
            ["schema.1"],
            []);

        var smallMissing = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], smallConfigured, []),
            HostExecutionMode.Local);
        var largeMissing = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], largeConfigured, []),
            HostExecutionMode.Local);

        await Assert.That(smallMissing.Select(d => (d.Code, d.Path)))
            .IsEquivalentTo([("BF204", "capabilities/cap.missing")]);
        await Assert.That(largeMissing.Select(d => (d.Code, d.Path)))
            .IsEquivalentTo([("BF204", "capabilities/cap.missing")]);

        var satisfied = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], [.. largeConfigured, "cap.missing"], []),
            HostExecutionMode.Local);
        await Assert.That(satisfied).IsEmpty();
    }

    [Test]
    public async Task ServiceCompiler_Compile_CoversDuplicateEdgeAndEmitFormatVersionPaths()
    {
        var emit = new TerminalEmission(
            new BindingReference("proj-1", ["state.v1", TerminalEmission.ReceiptSchema], "out.v1"),
            1);
        var startNode = new NodeDefinition(
            "start",
            NodeKind.End,
            [
                new EdgeDefinition(EdgeKind.Next, "dup", "start"),
                new EdgeDefinition(EdgeKind.Next, "dup", "start"),
            ])
        {
            Emit = emit,
        };
        var workflow = new Bifrost.Services.WorkflowDefinition(
            new VersionedKey("flow-a", 1),
            "state.v1",
            "start",
            [startNode]);
        var service = new ServiceDefinition(
            "p22-svc",
            1,
            [],
            [],
            [workflow],
            [],
            [],
            [],
            []);

        var result = ServiceCompiler.Compile(service);
        await Assert.That(result.Diagnostics.Any(d => d.Code == "BF102" && d.Path == "formatVersion")).IsTrue();
        await Assert.That(result.Diagnostics.Any(d => d.Code == "BF101" && d.Path.Contains("/edges/dup", StringComparison.Ordinal))).IsTrue();
    }

    private sealed class ManagerApprover;
}
