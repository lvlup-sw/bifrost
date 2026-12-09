using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Tests;

/// <summary>The zero members added for the API convention are never accepted as real values.</summary>
public sealed class DefaultEnumMemberGuardTests
{
    [Test]
    public async Task CompleteRejectsTheNoneOutcomeBeforeAnySql()
    {
        var allocator = new PostgresAllocator();
        var outcome = new AllocationOutcome(AllocationOutcomeKind.None, Reason: "no disposition");

        await Assert.That(() => allocator.CompleteAsync(null!, "tenant", Guid.NewGuid(), Guid.NewGuid(), outcome))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task RecoveryReferenceRejectsTheNoneKind()
    {
        await Assert.That(() => new RecoveryReference(
                "scope", RecoveryReferenceKind.None, "location", "v1", 0, new string('a', 64)))
            .Throws<ArgumentOutOfRangeException>();
    }
}
