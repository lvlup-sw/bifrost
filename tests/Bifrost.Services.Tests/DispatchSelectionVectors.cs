using System.Collections.Immutable;

using Strategos.Execution;

namespace Strategos.Services.Tests;

internal static class DispatchSelectionVectors
{
    internal const string Expected = "a-interactive,b-batch,c-batch,a-batch,a-tied-interactive,a-later-interactive";

    // Use a 10-second interactive credit. All six items are eligible before the first claim.
    internal static ImmutableArray<Admission> Admissions { get; } =
    [
        new("a", "a-batch", 0, PoolWorkClass.Batch),
        new("a", "a-interactive", 5, PoolWorkClass.Interactive),
        new("b", "b-batch", 6, PoolWorkClass.Batch),
        new("a", "a-tied-interactive", 10, PoolWorkClass.Interactive),
        new("a", "a-later-interactive", 15, PoolWorkClass.Interactive),
        new("c", "c-batch", 15, PoolWorkClass.Batch),
    ];

    internal sealed record Admission(string Tenant, string Input, int Seconds, PoolWorkClass Class);
}
