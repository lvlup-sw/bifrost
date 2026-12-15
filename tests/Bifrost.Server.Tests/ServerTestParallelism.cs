using TUnit.Core.Interfaces;

[assembly: ParallelLimiter<Bifrost.Server.Tests.ServerTestParallelism>]

namespace Bifrost.Server.Tests;

/// <summary>Limits simultaneous server tests to one per processor, between 2 and 8.</summary>
/// <remarks>
/// Each server test starts its own Kestrel HTTP/2 host, SDK worker, and PostgreSQL connection pools.
/// Bounding concurrency matches <c>DurableTestParallelism</c> so plain <c>dotnet test</c> runs stay
/// well within PostgreSQL's <c>max_connections=400</c> ceiling on high-core machines.
/// </remarks>
public sealed class ServerTestParallelism : IParallelLimit
{
    /// <inheritdoc />
    public int Limit { get; } = Math.Clamp(Environment.ProcessorCount, 2, 8);
}
