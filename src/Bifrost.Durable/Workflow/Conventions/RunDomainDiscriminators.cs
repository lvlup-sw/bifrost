// =============================================================================
// <copyright file="RunDomainDiscriminators.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Bifrost.Conventions;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Closed discriminator replacing raw <c>"program:"</c> string-prefix checks across workflow
/// retirement, recovery snapshots, wait reconstruction, and start-view routing (DR-25, U-19).
/// </summary>
[ClosedOutcome]
internal abstract class RunArtifactOrigin
{
    private const string ProgramPrefix = "program:";

    private RunArtifactOrigin()
    {
    }

    /// <summary>Parses a persisted deployment identifier into a total <see cref="RunArtifactOrigin"/>.</summary>
    /// <param name="deploymentId">The stored deployment identifier.</param>
    /// <returns>The parsed artifact origin.</returns>
    public static RunArtifactOrigin Parse(string deploymentId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        return deploymentId.StartsWith(ProgramPrefix, StringComparison.Ordinal)
            ? new PublishedProgram(deploymentId.Substring(ProgramPrefix.Length))
            : new WorkerDeployment(deploymentId);
    }

    /// <summary>Total exhaustive visitor over every artifact origin case.</summary>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="workerDeployment">Handler for worker-backed deployments.</param>
    /// <param name="publishedProgram">Handler for published portable programs.</param>
    /// <returns>The matched result.</returns>
    public abstract TResult Match<TResult>(
        Func<WorkerDeployment, TResult> workerDeployment,
        Func<PublishedProgram, TResult> publishedProgram);

    /// <summary>A workflow run backed by a registered worker deployment.</summary>
    internal sealed class WorkerDeployment(string deploymentId) : RunArtifactOrigin
    {
        /// <summary>Gets the worker deployment identifier.</summary>
        public string DeploymentId { get; } = deploymentId;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<WorkerDeployment, TResult> workerDeployment,
            Func<PublishedProgram, TResult> publishedProgram) => workerDeployment(this);
    }

    /// <summary>A workflow run pinned to a published portable program artifact.</summary>
    internal sealed class PublishedProgram(string programKey) : RunArtifactOrigin
    {
        /// <summary>Gets the published program key (without the <c>"program:"</c> wire prefix).</summary>
        public string ProgramKey { get; } = programKey;

        /// <summary>Gets the canonical storage deployment identifier.</summary>
        public string StorageDeploymentId => ProgramPrefix + this.ProgramKey;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<WorkerDeployment, TResult> workerDeployment,
            Func<PublishedProgram, TResult> publishedProgram) => publishedProgram(this);
    }
}

/// <summary>
/// Closed discriminator replacing raw <c>"sub:"</c> and <c>"arm:"</c> scope prefix branching
/// across operator commands, wait reconstruction, and recovery census (DR-25, U-19).
/// </summary>
[ClosedOutcome]
internal abstract class RunScopeKind
{
    private const string SubworkflowPrefix = "sub:";
    private const string ForkArmPrefix = "arm:";

    private RunScopeKind()
    {
    }

    /// <summary>Parses a persisted workflow scope key into a total <see cref="RunScopeKind"/>.</summary>
    /// <param name="scopeKey">The persisted run scope key.</param>
    /// <returns>The parsed scope kind.</returns>
    public static RunScopeKind Parse(string scopeKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        if (scopeKey.StartsWith(SubworkflowPrefix, StringComparison.Ordinal))
        {
            return new Subworkflow(scopeKey);
        }

        if (scopeKey.StartsWith(ForkArmPrefix, StringComparison.Ordinal))
        {
            return new ForkArm(scopeKey);
        }

        return new Root(scopeKey);
    }

    /// <summary>Total exhaustive visitor over every workflow scope kind.</summary>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="root">Handler for root runs.</param>
    /// <param name="subworkflow">Handler for child subworkflow runs.</param>
    /// <param name="forkArm">Handler for parallel fork-arm runs.</param>
    /// <returns>The matched result.</returns>
    public abstract TResult Match<TResult>(
        Func<Root, TResult> root,
        Func<Subworkflow, TResult> subworkflow,
        Func<ForkArm, TResult> forkArm);

    /// <summary>A top-level root workflow run.</summary>
    internal sealed class Root(string scopeKey) : RunScopeKind
    {
        /// <summary>Gets the scope key.</summary>
        public string ScopeKey { get; } = scopeKey;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Root, TResult> root,
            Func<Subworkflow, TResult> subworkflow,
            Func<ForkArm, TResult> forkArm) => root(this);
    }

    /// <summary>A child subworkflow run.</summary>
    internal sealed class Subworkflow(string scopeKey) : RunScopeKind
    {
        /// <summary>Gets the scope key.</summary>
        public string ScopeKey { get; } = scopeKey;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Root, TResult> root,
            Func<Subworkflow, TResult> subworkflow,
            Func<ForkArm, TResult> forkArm) => subworkflow(this);
    }

    /// <summary>A parallel fork-arm child run.</summary>
    internal sealed class ForkArm(string scopeKey) : RunScopeKind
    {
        /// <summary>Gets the scope key.</summary>
        public string ScopeKey { get; } = scopeKey;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Root, TResult> root,
            Func<Subworkflow, TResult> subworkflow,
            Func<ForkArm, TResult> forkArm) => forkArm(this);
    }
}
