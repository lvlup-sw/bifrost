using TUnit.Core.Interfaces;

[assembly: ParallelLimiter<Bifrost.Tests.Concurrency.ConcurrencyTestParallelism>]

namespace Bifrost.Tests.Concurrency;

/// <summary>Limits simultaneous concurrency tests to two, as the CI steps do on the command line.</summary>
/// <remarks>
/// Each test starts its own dedicated threads and calibrates its thread counts to the processor
/// count. Two tests at once already fill a four-processor host, so a plain <c>dotnet test</c> run
/// gets the same load as CI.
/// </remarks>
public sealed class ConcurrencyTestParallelism : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => 2;
}
