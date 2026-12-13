// =============================================================================
// <copyright file="WorkflowKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>PostgreSQL persistence shared by workflow hosts. Each host supplies its pool and lease settings.</summary>
internal abstract partial class WorkflowKernel
{
    protected abstract NpgsqlDataSource DataSource { get; }

    protected abstract string DefaultPool { get; }

    protected abstract TimeSpan StepLeaseDuration { get; }

    protected abstract string SerializeCarrierStubPayload(string workflowName, int workflowVersion);

    internal readonly record struct Run(
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long Generation);

    /// <summary>
    /// Gets or sets how long a lane's queue must stay unchanged before the lane flushes, in microseconds. Zero flushes at
    /// once.
    /// </summary>
    internal static int LanePaceQuietMicroseconds { get; set; } = 50;

    /// <summary>Gets or sets the longest time a lane waits for its queue to fill before it flushes, in microseconds.</summary>
    internal static int LanePaceCapMicroseconds { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the number of starts in a slot-lane flush from which the step lane waits for that flush before it
    /// takes its own batch. Zero turns the wait off.
    /// </summary>
    /// <remarks>
    /// A flush with many starts releases as many first steps when it commits. The step lane waits for it, so one
    /// step-lane flush carries those hand-offs together with the ones it already holds (#533 DR-5).
    /// </remarks>
    internal static int LaneRoundMinimumStarts { get; set; } = 4;

    /// <summary>Gets or sets the longest time the step lane waits for a slot-lane flush, in milliseconds.</summary>
    internal static int LaneRoundCapMilliseconds { get; set; } = 2;
}
