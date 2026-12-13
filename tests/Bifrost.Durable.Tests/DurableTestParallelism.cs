using TUnit.Core.Interfaces;

[assembly: ParallelLimiter<Bifrost.Durable.Tests.DurableTestParallelism>]

namespace Bifrost.Durable.Tests;

/// <summary>Limits simultaneous durable tests to one per processor, between 2 and 8.</summary>
/// <remarks>
/// Each durable test starts its own Wolverine host and PostgreSQL pools. Without a limit, a plain
/// <c>dotnet test</c> run starts far more hosts than a small machine can serve, and their deadlines
/// fail. The bounds are the ones the coverage step passes on the command line.
/// </remarks>
public sealed class DurableTestParallelism : IParallelLimit
{
    /// <inheritdoc />
    public int Limit { get; } = TestTiming.Parallelism(2, 8);
}
