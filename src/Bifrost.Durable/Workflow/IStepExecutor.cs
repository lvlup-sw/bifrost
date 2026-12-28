// =============================================================================
// <copyright file="IStepExecutor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Executes one leased workflow step or standalone job visit without writing supervisor launch documents.</summary>
public interface IStepExecutor
{
    /// <summary>Executes <paramref name="request"/> under the caller's lease-bounded <paramref name="cancellationToken"/>.</summary>
    /// <param name="request">The leased step identity, pinned activation, and UTF-8 JSON input payload.</param>
    /// <param name="cancellationToken">Cancels execution when the step lease is lost, expires, or the host stops.</param>
    /// <returns>The terminal or yielded step execution outcome.</returns>
    ValueTask<StepExecutionOutcome> ExecuteAsync(
        StepExecutionRequest request,
        CancellationToken cancellationToken = default);
}

/// <summary>Describes one leased workflow step or standalone visit dispatched to an <see cref="IStepExecutor"/>.</summary>
public sealed record StepExecutionRequest
{
    internal int AttemptNumber { get; init; } = 1;

    /// <summary>Gets the canonical dispatch address for the visit.</summary>
    public required DispatchAddress Address { get; init; }

    /// <summary>Gets the allocator work identifier.</summary>
    public required Guid WorkId { get; init; }

    /// <summary>Gets the active allocator lease identifier fencing this execution.</summary>
    public required Guid LeaseId { get; init; }

    /// <summary>Gets the unique attempt identifier for telemetry and tracing.</summary>
    public required Guid AttemptId { get; init; }

    /// <summary>Gets the stable effect scope shared across retries of the same visit.</summary>
    public required Guid EffectId { get; init; }

    /// <summary>Gets the pinned activation identity.</summary>
    public required string ActivationId { get; init; }

    /// <summary>Gets the compiled service graph digest.</summary>
    public required string GraphDigest { get; init; }

    /// <summary>Gets the pinned job executable descriptor.</summary>
    public required ActivatedJobExecutable Executable { get; init; }

    /// <summary>Gets the idempotent operation key for the visit.</summary>
    public required string OperationKey { get; init; }

    /// <summary>Gets the input schema identifier.</summary>
    public required string InputSchema { get; init; }

    /// <summary>Gets the UTF-8 JSON input bytes.</summary>
    public required ReadOnlyMemory<byte> InputUtf8 { get; init; }

    /// <summary>Gets the expected result schema identifier.</summary>
    public required string ResultSchema { get; init; }

    /// <summary>Gets the wall-clock execution deadline for this attempt.</summary>
    public required DateTimeOffset ExecutionDeadline { get; init; }

    /// <summary>
    /// Gets the time that the attempt may take, when the deadline comes from the storage clock. The host counts it on its
    /// monotonic clock, so a difference between the two clocks neither shortens nor extends the attempt.
    /// </summary>
    internal TimeSpan? ExecutionBudget { get; init; }

    /// <summary>Gets the optional standalone submission context when the visit originated outside a workflow.</summary>
    public DurableSubmittedWork? SubmittedWork { get; init; }

    /// <summary>Gets the optional expected workflow run revision for speculative continuation evaluation.</summary>
    public long? ExpectedRunRevision { get; init; }
}

/// <summary>Carries the outcome produced by an <see cref="IStepExecutor"/> for a leased step.</summary>
public sealed record StepExecutionOutcome
{
    /// <summary>Gets the allocator outcome kind and optional diagnostic reason.</summary>
    public required AllocationOutcome Outcome { get; init; }

    /// <summary>Gets the typed JSON result when <see cref="Outcome"/> succeeded.</summary>
    public DurableTypedResult? Result { get; init; }

    /// <summary>Gets the optional recheck timestamp when the handler yielded its lease for a later poll.</summary>
    public DateTimeOffset? YieldRecheckAt { get; init; }

    /// <summary>Gets the optional diagnostic reason associated with <see cref="YieldRecheckAt"/>.</summary>
    public string? YieldReason { get; init; }

    /// <summary>Gets a value indicating whether the handler reported a non-retryable final failure.</summary>
    public bool IsFinalFailure { get; init; }
}

/// <summary>Configures supervisor-free step claiming, concurrency, and batched lease renewal.</summary>
public sealed class StepExecutionOptions
{
    private TimeSpan leaseDuration = TimeSpan.FromSeconds(30);
    private TimeSpan pollInterval = TimeSpan.FromMilliseconds(10);
    private TimeSpan executionTimeout = TimeSpan.FromMinutes(5);
    private int maxInFlight = 128;

    /// <summary>Initializes a new instance of the <see cref="StepExecutionOptions"/> class.</summary>
    public StepExecutionOptions()
    {
    }

    /// <summary>Gets or sets the lease duration granted to each claimed step and renewed in batches.</summary>
    public TimeSpan LeaseDuration
    {
        get => this.leaseDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(200), nameof(value));
            this.leaseDuration = value;
        }
    }

    /// <summary>Gets or sets the fallback wake-poll interval for idle direct pools.</summary>
    public TimeSpan PollInterval
    {
        get => this.pollInterval;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(5), nameof(value));
            this.pollInterval = value;
        }
    }

    /// <summary>Gets or sets the default attempt execution timeout when a visit defines no explicit timeout.</summary>
    public TimeSpan ExecutionTimeout
    {
        get => this.executionTimeout;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromSeconds(1), nameof(value));
            this.executionTimeout = value;
        }
    }

    /// <summary>Gets or sets the maximum number of concurrent steps held in flight per physical pool on this host.</summary>
    public int MaxInFlight
    {
        get => this.maxInFlight;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, nameof(value));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 4096, nameof(value));
            this.maxInFlight = value;
        }
    }
}

internal sealed class DirectStepExecutionActive;

internal sealed class ManualSupervisionMarker;
