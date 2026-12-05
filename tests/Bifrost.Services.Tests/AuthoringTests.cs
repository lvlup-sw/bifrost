// =============================================================================
// <copyright file="AuthoringTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Strategos.Services;

using Strategos.Builders;

namespace Strategos.Services.Tests;

/// <summary>Checks the typed DSL and the resulting portable definition before compiler lowering.</summary>
public sealed class AuthoringTests
{
    /// <summary>Repeated builds are deterministic and retain no application methods or CLR type names.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task AssuranceHasDeterministicPortableIdentity()
    {
        var first = Build("pr-assurance", AssuranceDeclaration.Define);
        var second = Build("pr-assurance", AssuranceDeclaration.Define);
        var serialized = JsonSerializer.Serialize(first);
        await Assert.That(serialized).IsEqualTo(JsonSerializer.Serialize(second));
        await Assert.That(serialized.Contains(nameof(AssuranceDeclaration), StringComparison.Ordinal)).IsFalse();

        var graph = JsonSerializer.Deserialize<ServiceDefinition>(serialized)!;
        var workflow = graph.Workflows.Single();
        var review = workflow.Nodes.Single(node => node.Kind == NodeKind.Dispatch);
        var binding = review.Dispatch!;
        await Assert.That(workflow.Entry).IsEqualTo("review-head");
        await Assert.That(binding.Job).IsEqualTo(new VersionedKey("review-pr", 1));
        await Assert.That(binding.Request!.OutputSchema).IsEqualTo("assurance.request.v1");
        await Assert.That(binding.Operation!.OutputSchema).IsEqualTo(PlatformSchemas.OperationKey);
        await Assert.That(binding.Deadline!.OutputSchema).IsEqualTo(PlatformSchemas.Instant);
        await Assert.That(review.Retry).IsEqualTo(new RetryPolicy(3, TimeSpan.FromSeconds(2)));
        await Assert.That(review.Timeout).IsEqualTo(TimeSpan.FromMinutes(4));
        await Assert.That(review.Edges.Single(edge => edge.Kind == EdgeKind.Failure).Function!.InputSchemas[1])
            .IsEqualTo(PlatformSchemas.Failure);
        await Assert.That(review.Edges.Single(edge => edge.Kind == EdgeKind.Cancelled).Function!.InputSchemas[1])
            .IsEqualTo(PlatformSchemas.Cancellation);
        await Assert.That(review.Edges.Single(edge => edge.Kind == EdgeKind.Superseded).Function!.InputSchemas[1])
            .IsEqualTo(PlatformSchemas.Supersession);
        await Assert.That(review.Edges.Single(edge => edge.Kind == EdgeKind.ReviewRequired).Target).IsEqualTo("review-decision");
        await Assert.That(workflow.Nodes.Single(node => node.Kind == NodeKind.Approval).ApprovalGrant).IsEqualTo("assurance.reconcile");
    }

    /// <summary>Two jobs can use the same CLR request while keeping distinct runtime identities and result schemas.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task OrdersUseIndependentJobsWithTheSameClrRequest()
    {
        var graph = Build("order-export", OrderExportDeclaration.Define);
        var workflow = graph.Workflows.Single(workflow => workflow.Key.Name == "prepare-export");
        var preview = workflow.Nodes.Single(node => node.Key == "preview");
        var export = workflow.Nodes.Single(node => node.Key == "write");
        var previewJob = graph.Jobs.Single(job => job.Key == preview.Dispatch!.Job);
        var exportJob = graph.Jobs.Single(job => job.Key == export.Dispatch!.Job);

        await Assert.That(previewJob.InputSchema).IsEqualTo(exportJob.InputSchema);
        await Assert.That(previewJob.Key).IsNotEqualTo(exportJob.Key);
        await Assert.That(previewJob.Handler!.Id).IsNotEqualTo(exportJob.Handler!.Id);
        await Assert.That(preview.Edges.Single(edge => edge.Kind == EdgeKind.Success).Function!.InputSchemas[1])
            .IsEqualTo(previewJob.ResultSchema);
        await Assert.That(export.Edges.Single(edge => edge.Kind == EdgeKind.Success).Function!.InputSchemas[1])
            .IsEqualTo(exportJob.ResultSchema);
        await Assert.That(export.Edges.Single(edge => edge.Kind == EdgeKind.ReviewRequired).Function).IsNull();
        await Assert.That(export.Edges.Length).IsEqualTo(5);
    }

    /// <summary>Branch, join, child, approval, compensation and schedule structures survive serialization.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task OrdersRetainPortableControlFlowAndSchedule()
    {
        var definition = Build("order-export", OrderExportDeclaration.Define);
        var graph = JsonSerializer.Deserialize<ServiceDefinition>(JsonSerializer.Serialize(definition))!;
        var workflow = graph.Workflows.Single(workflow => workflow.Key.Name == "prepare-export");
        var fork = workflow.Nodes.Single(node => node.Kind == NodeKind.Fork);
        var join = workflow.Nodes.Single(node => node.Kind == NodeKind.Join);
        var branch = workflow.Nodes.Single(node => node.Kind == NodeKind.Branch);
        var loop = workflow.Nodes.Single(node => node.Kind == NodeKind.Loop);
        var child = workflow.Nodes.Single(node => node.Kind == NodeKind.Subworkflow).Subworkflow!;
        var compensation = workflow.Nodes.Single(node => node.Key == "preview").Compensation!;
        var schedule = graph.Schedules.Single();

        await Assert.That(fork.Edges[0].Target).IsEqualTo("load-window");
        await Assert.That(join.JoinSources[0]).IsEqualTo("load-columns");
        await Assert.That(join.JoinSources[1]).IsEqualTo("load-window");
        await Assert.That(branch.Edges[0].Function!.OutputSchema).IsEqualTo(PlatformSchemas.Boolean);
        await Assert.That(branch.Edges[1].Kind).IsEqualTo(EdgeKind.Otherwise);
        await Assert.That(loop.MaxIterations).IsEqualTo(5);
        await Assert.That(loop.Edges.Single(edge => edge.Kind == EdgeKind.Iterate).Target).IsEqualTo("consume-page");
        await Assert.That(child.Workflow).IsEqualTo(new VersionedKey("group-orders", 1));
        await Assert.That(child.Input.OutputSchema).IsEqualTo(child.Completion.InputSchemas[1]);
        await Assert.That(compensation.Key).IsEqualTo("release-preview");
        await Assert.That(compensation.Function.InputSchemas[1]).IsEqualTo(PlatformSchemas.Compensation);
        await Assert.That(schedule.Generation).IsEqualTo(3);
        await Assert.That(schedule.TimeZone).IsEqualTo("America/Los_Angeles");
        await Assert.That(schedule.Missed).IsEqualTo(MissedOccurrencePolicy.Replay);
        await Assert.That(schedule.ReplayLimit).IsEqualTo(2);
        await Assert.That(schedule.Input!.InputSchemas[0]).IsEqualTo(PlatformSchemas.Occurrence);
    }

    /// <summary>A captured delegate cannot be represented as a named portable binding.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task CapturedBindingsAreRejected()
    {
        var service = Service.Create("example");
        var state = new Schema<int>("example.state.v1");
        var increment = 1;
        await Assert.That(() => service.Workflow("flow", 1, state).Step("step", "local-step", current => current + increment))
            .Throws<ArgumentException>();
    }

    /// <summary>Declaration snapshots do not retain mutable builder state or caller configuration arrays.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task DeclarationSnapshotIsImmutable()
    {
        var service = Service.Create("example");
        var mustSupport = new[] { "durable" };
        var pool = service.Pool("work").PerTenantConcurrency(2);
        service.RequireRole(ServiceRole.Coordinator, 1, mustSupport);

        var original = service.Build();
        mustSupport[0] = "changed";
        pool.PerTenantConcurrency(5);
        service.Pool("other");

        await Assert.That(original.Pools.Length).IsEqualTo(1);
        await Assert.That(original.Pools[0].PerTenantConcurrency).IsEqualTo(2);
        await Assert.That(original.RoleContracts[0].RequiredCapabilities[0]).IsEqualTo("durable");
        await Assert.That(service.Build().Pools.Length).IsEqualTo(2);
    }

    private static ServiceDefinition Build(string key, Action<ServiceBuilder> define)
    {
        var service = Service.Create(key);
        define(service);
        return service.Build();
    }
}
