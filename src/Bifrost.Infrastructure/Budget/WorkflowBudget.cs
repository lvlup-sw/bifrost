// =============================================================================
// <copyright file="WorkflowBudget.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Orchestration.Budget;

namespace Bifrost.Infrastructure.Budget;

/// <summary>
/// Represents the aggregate budget across all resource types for a workflow.
/// </summary>
/// <remarks>
/// <para>
/// The workflow budget provides a unified view of resource consumption and enables
/// scarcity-aware decision making based on the worst-case resource availability.
/// </para>
/// <para>
/// This is part of the recoverable state tuple used for workflow checkpointing.
/// </para>
/// </remarks>
public sealed record WorkflowBudget : IWorkflowBudget
{
    private int _cachedScarcityState;

    /// <summary>
    /// Initializes a new instance of the <see cref="WorkflowBudget"/> class.
    /// </summary>
    public WorkflowBudget()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="WorkflowBudget"/> class.
    /// Copy constructor that resets the cached scarcity value for the copied record.
    /// </summary>
    /// <param name="original">The original record being copied.</param>
    private WorkflowBudget(WorkflowBudget original)
    {
        BudgetId = original.BudgetId;
        WorkflowId = original.WorkflowId;
        Resources = original.Resources;
        CreatedAt = original.CreatedAt;
        UpdatedAt = original.UpdatedAt;
        _cachedScarcityState = 0;
    }

    /// <inheritdoc />
    public required string BudgetId { get; init; }

    /// <inheritdoc />
    public required string WorkflowId { get; init; }

    /// <inheritdoc />
    public required IReadOnlyDictionary<ResourceType, IResourceBudget> Resources { get; init; }

    /// <summary>
    /// Gets the timestamp when this budget was created.
    /// </summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>
    /// Gets the timestamp when this budget was last updated.
    /// </summary>
    public DateTimeOffset UpdatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <inheritdoc />
    public ScarcityLevel OverallScarcity
    {
        get
        {
            var state = Volatile.Read(ref _cachedScarcityState);
            if (state != 0)
            {
                return (ScarcityLevel)(state - 1);
            }

            var computed = ComputeOverallScarcity();
            Volatile.Write(ref _cachedScarcityState, (int)computed + 1);
            return computed;
        }
    }

    /// <inheritdoc />
    public bool Equals(WorkflowBudget? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        return string.Equals(BudgetId, other.BudgetId, StringComparison.Ordinal)
            && string.Equals(WorkflowId, other.WorkflowId, StringComparison.Ordinal)
            && EqualityComparer<IReadOnlyDictionary<ResourceType, IResourceBudget>>.Default.Equals(Resources, other.Resources)
            && CreatedAt.Equals(other.CreatedAt)
            && UpdatedAt.Equals(other.UpdatedAt);
    }

    /// <inheritdoc />
    public override int GetHashCode() =>
        HashCode.Combine(BudgetId, WorkflowId, Resources, CreatedAt, UpdatedAt);

    // Return the most severe (highest ordinal) scarcity level
    private ScarcityLevel ComputeOverallScarcity()
    {
        if (Resources is null || Resources.Count == 0)
        {
            return ScarcityLevel.Abundant;
        }

        var max = ScarcityLevel.Abundant;
        foreach (var resource in Resources.Values)
        {
            var level = resource.Scarcity;
            if (level > max)
            {
                max = level;
            }
        }

        return max;
    }

    /// <inheritdoc />
    public double ScarcityMultiplier => OverallScarcity switch
    {
        ScarcityLevel.Abundant => 1.0,
        ScarcityLevel.Normal => 1.5,
        ScarcityLevel.Scarce => 3.0,
        ScarcityLevel.Critical => 10.0,
        _ => 1.0
    };

    /// <summary>
    /// Creates a new workflow budget with default allocations.
    /// </summary>
    /// <param name="workflowId">The workflow identifier.</param>
    /// <param name="steps">Allocated steps budget.</param>
    /// <param name="tokens">Allocated tokens budget.</param>
    /// <param name="executions">Allocated executions budget.</param>
    /// <param name="toolCalls">Allocated tool calls budget.</param>
    /// <param name="wallTimeSeconds">Allocated wall time in seconds.</param>
    /// <returns>A new workflow budget with the specified allocations.</returns>
    /// <exception cref="ArgumentNullException">Thrown when workflowId is null.</exception>
    public static WorkflowBudget Create(
        string workflowId,
        double steps = 25,
        double tokens = 50000,
        double executions = 15,
        double toolCalls = 40,
        double wallTimeSeconds = 300)
    {
        ArgumentNullException.ThrowIfNull(workflowId, nameof(workflowId));

        var budgetId = $"budget-{Guid.NewGuid():N}";
        var resources = new Dictionary<ResourceType, IResourceBudget>
        {
            [ResourceType.Steps] = ResourceBudget.Create(ResourceType.Steps, steps),
            [ResourceType.Tokens] = ResourceBudget.Create(ResourceType.Tokens, tokens),
            [ResourceType.Executions] = ResourceBudget.Create(ResourceType.Executions, executions),
            [ResourceType.ToolCalls] = ResourceBudget.Create(ResourceType.ToolCalls, toolCalls),
            [ResourceType.WallTime] = ResourceBudget.Create(ResourceType.WallTime, wallTimeSeconds)
        };

        return new WorkflowBudget
        {
            BudgetId = budgetId,
            WorkflowId = workflowId,
            Resources = resources
        };
    }

    /// <inheritdoc />
    public bool HasSufficientBudget(ResourceType resourceType, double amount)
    {
        return !Resources.TryGetValue(resourceType, out var budget) || budget.HasSufficient(amount);
    }

    /// <inheritdoc />
    public IWorkflowBudget WithConsumption(ResourceType resourceType, double amount)
    {
        if (!Resources.TryGetValue(resourceType, out var budget))
        {
            return this;
        }

        var updatedBudget = budget.WithConsumption(amount);
        var updatedResources = new Dictionary<ResourceType, IResourceBudget>(Resources)
        {
            [resourceType] = updatedBudget
        };

        return this with
        {
            Resources = updatedResources,
            UpdatedAt = DateTimeOffset.UtcNow
        };
    }

    /// <inheritdoc />
    public IWorkflowBudget WithResource(ResourceType resourceType, IResourceBudget resource)
    {
        ArgumentNullException.ThrowIfNull(resource, nameof(resource));

        var updatedResources = new Dictionary<ResourceType, IResourceBudget>(Resources)
        {
            [resourceType] = resource
        };

        return this with
        {
            Resources = updatedResources,
            UpdatedAt = DateTimeOffset.UtcNow
        };
    }
}
