// =============================================================================
// <copyright file="StagedDispatchEnvelope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// Closed outcome describing how a transition persists its staged dispatch into
/// <c>workflow_run.staged_dispatch</c> and <c>workflow_checkpoint.staged_dispatch</c> (U-12, U-19).
/// Deterministic dispatches whose step input can be reconstructed from <c>state_envelope</c>
/// (or a pinned <c>PortableProgram</c>) use <see cref="ReconstructibleFromCheckpoint"/> so
/// duplicate payload bytes never amplify checkpoint WAL.
/// </summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract record StagedDispatchEnvelope
{
    private StagedDispatchEnvelope()
    {
    }

    /// <summary>Gets the JSON text persisted to <c>staged_dispatch</c>, or empty when no dispatch is staged.</summary>
    internal abstract string ToStoredJson();

    /// <summary>Exhaustively matches the closed staged-dispatch storage strategy.</summary>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="onNone">Invoked when no staged dispatch is persisted.</param>
    /// <param name="onReconstructible">Invoked when the step input is reconstructed from checkpoint state or program.</param>
    /// <param name="onExplicit">Invoked when the staged dispatch carries an explicit stored payload.</param>
    /// <returns>The matched result.</returns>
    internal abstract TResult Match<TResult>(
        Func<TResult> onNone,
        Func<ReconstructibleFromCheckpoint, TResult> onReconstructible,
        Func<ExplicitPayload, TResult> onExplicit);

    /// <summary>No staged dispatch is stored for this transition.</summary>
    internal sealed record None : StagedDispatchEnvelope
    {
        /// <summary>The singleton empty envelope.</summary>
        internal static readonly None Instance = new();

        private None()
        {
        }

        /// <inheritdoc/>
        internal override string ToStoredJson() => string.Empty;

        /// <inheritdoc/>
        internal override TResult Match<TResult>(
            Func<TResult> onNone,
            Func<ReconstructibleFromCheckpoint, TResult> onReconstructible,
            Func<ExplicitPayload, TResult> onExplicit) => onNone();
    }

    /// <summary>
    /// Compact metadata only; the step input payload is reconstructed deterministically on recovery
    /// from the committed <c>state_envelope</c> or pinned <c>PortableProgram</c> (U-12).
    /// </summary>
    /// <param name="CompactMetadataJson">The compact staged dispatch JSON omitting duplicate input payload bytes.</param>
    internal sealed record ReconstructibleFromCheckpoint(string CompactMetadataJson) : StagedDispatchEnvelope
    {
        /// <inheritdoc/>
        internal override string ToStoredJson() => this.CompactMetadataJson;

        /// <inheritdoc/>
        internal override TResult Match<TResult>(
            Func<TResult> onNone,
            Func<ReconstructibleFromCheckpoint, TResult> onReconstructible,
            Func<ExplicitPayload, TResult> onExplicit) => onReconstructible(this);
    }

    /// <summary>
    /// Explicit staged dispatch JSON carrying a payload or metadata that cannot be reconstructed
    /// solely from <c>state_envelope</c>.
    /// </summary>
    /// <param name="StoredJson">The full stored staged dispatch JSON.</param>
    internal sealed record ExplicitPayload(string StoredJson) : StagedDispatchEnvelope
    {
        /// <inheritdoc/>
        internal override string ToStoredJson() => this.StoredJson;

        /// <inheritdoc/>
        internal override TResult Match<TResult>(
            Func<TResult> onNone,
            Func<ReconstructibleFromCheckpoint, TResult> onReconstructible,
            Func<ExplicitPayload, TResult> onExplicit) => onExplicit(this);
    }
}
