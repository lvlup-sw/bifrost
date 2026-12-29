using Bifrost.Durable.Allocation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task RecordingRechecksGenerationAfterLockWaitAndPreservesEarlierDecisions()
    {
        await using var source = await this.StartAsync();
        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(source);
        var owner = ownerScope.Connection;
        await using var contenderScope = await WorkflowConnectionScope.OpenAsync(source);
        var contender = contenderScope.Connection;
        var original = NewRequest();
        await InTransactionAsync(owner, tx => this.RecordAsync(tx, original));
        var next = original with { InvocationId = Guid.NewGuid(), OperationKey = "new-op" };
        await using var hold = await owner.BeginTransactionAsync();
        await this.allocator.AdvanceGenerationAsync(hold, original.Tenant, original.Scope, original.Generation + 1);
        var waiting = InTransactionAsync(contender, tx => this.allocator.RecordIntentAsync(tx, next));
        await Assert.That(waiting.IsCompleted).IsFalse();
        await FencedCommit.CommitOnceAsync(hold);
        await Assert.That(await waiting).IsEqualTo(IntentStatus.Superseded);
        await Assert.That(await InTransactionAsync(contender, tx => this.allocator.RecordIntentAsync(tx, original)))
            .IsEqualTo(IntentStatus.Duplicate);
        await Assert.That(await InTransactionAsync(contender, tx => this.allocator.RecordIntentAsync(tx, original with { Payload = "changed" })))
            .IsEqualTo(IntentStatus.Conflict);
        var current = next with { Generation = original.Generation + 1 };
        await Assert.That(await InTransactionAsync(contender, tx => this.allocator.RecordIntentAsync(tx, current))).IsEqualTo(IntentStatus.Recorded);
    }
}
