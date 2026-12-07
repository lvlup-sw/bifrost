// -----------------------------------------------------------------------
// <copyright file="GeneratorTestParallelism.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using TUnit.Core.Interfaces;

[assembly: ParallelLimiter<Bifrost.Generators.Tests.GeneratorTestParallelism>]

namespace Bifrost.Generators.Tests;

/// <summary>
/// Limits simultaneous Roslyn compilations during instrumented test runs.
/// </summary>
public sealed class GeneratorTestParallelism : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => 8;
}
