// =============================================================================
// <copyright file="BenchmarkMetric.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Captures deterministic latency, throughput, and allocation metrics for a benchmark scenario.
/// </summary>
public sealed record BenchmarkMetric(
    string Name,
    int OperationsPerSample,
    int Samples,
    double MedianMicrosecondsPerOp,
    double MeanMicrosecondsPerOp,
    double OperationsPerSecond,
    double AllocatedBytesPerOp);
