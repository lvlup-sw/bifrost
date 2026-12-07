// =============================================================================
// <copyright file="SagaWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Linq.Expressions;
using Bifrost.Contracts.Generated;

namespace Bifrost.Steps.Declarations
{
    /// <summary>Base class for ergonomic C# collection-expression event-sourced domain and agent saga workflows.</summary>
    /// <typeparam name="TState">The immutable workflow state type.</typeparam>
    public abstract class SagaWorkflow<TState>
        where TState : class, IWorkflowState
    {
        /// <summary>Gets the ordered step plan lowered into a generated Wolverine saga.</summary>
        public abstract StepPlan<TState> Flow { get; }

        /// <summary>Gets a terminal marker that completes the current branch, approval, or failure path.</summary>
        protected static Complete<TState> Complete => new();

        /// <summary>Gets a marker that rejoins the main workflow path from a conditional case.</summary>
        protected static Rejoin<TState> Rejoin => new();

        /// <summary>Declares an occurrence of a typed workflow step.</summary>
        /// <typeparam name="TStep">The step implementation type.</typeparam>
        /// <param name="instanceName">The optional occurrence name distinguishing repeated uses of <typeparamref name="TStep"/>.</param>
        /// <param name="compensate">The optional typed compensation configuration.</param>
        /// <param name="confidence">The optional minimum confidence score in <c>[0.0, 1.0]</c>.</param>
        /// <param name="onLowConfidence">The optional alternate path executed when confidence falls below <paramref name="confidence"/>.</param>
        /// <param name="context">The optional context sources assembled before execution.</param>
        /// <param name="retryCount">The optional maximum retry attempt budget.</param>
        /// <param name="timeout">The optional step execution timeout.</param>
        /// <param name="retryDelay">The optional initial exponential-backoff delay when <paramref name="retryCount"/> is set.</param>
        /// <param name="action">The optional ontology action reference performed by this occurrence.</param>
        /// <param name="validate">The optional state precondition guard evaluated before dispatch.</param>
        /// <param name="validationError">The optional error message reported when <paramref name="validate"/> fails.</param>
        /// <param name="options">The optional pre-built step options descriptor.</param>
        /// <returns>A <see cref="RunStep{TState, TStep}"/> declaration.</returns>
        protected static RunStep<TState, TStep> Step<TStep>(
            string? instanceName = null,
            StepCompensation<TState>? compensate = null,
            double? confidence = null,
            ImmutableArray<StepPlanNode<TState>> onLowConfidence = default,
            ImmutableArray<StepContextSource<TState>> context = default,
            int? retryCount = null,
            TimeSpan? timeout = null,
            TimeSpan? retryDelay = null,
            WorkflowActionReference? action = null,
            Expression<Func<TState, bool>>? validate = null,
            string? validationError = null,
            StepOptions<TState>? options = null)
            where TStep : class, IWorkflowStep<TState>
        {
            var resolvedOptions = options;
            if (resolvedOptions is null &&
                (compensate is not null
                    || confidence is not null
                    || !onLowConfidence.IsDefault
                    || !context.IsDefault
                    || retryCount is not null
                    || timeout is not null
                    || action is not null
                    || validate is not null))
            {
                resolvedOptions = new StepOptions<TState>
                {
                    Action = action,
                    RequiredConfidence = confidence,
                    OnLowConfidence = onLowConfidence,
                    Compensation = compensate,
                    Retry = retryCount is { } attempts ? new StepRetry { MaxAttempts = attempts, InitialDelay = retryDelay } : null,
                    Timeout = timeout,
                    Validation = validate is not null
                        ? new StepValidation<TState> { Predicate = validate, ErrorMessage = validationError ?? "Validation failed." }
                        : null,
                    Context = context,
                };
            }

            return new RunStep<TState, TStep>
            {
                InstanceName = instanceName,
                Options = resolvedOptions,
            };
        }

        /// <summary>Declares a typed compensation step for rolling back a completed occurrence.</summary>
        /// <typeparam name="TCompensationStep">The compensation step implementation type.</typeparam>
        /// <param name="inverseAction">The optional inverse ontology action reference.</param>
        /// <param name="timeout">The optional compensation execution timeout.</param>
        /// <returns>A <see cref="StepCompensation{TState, TStep}"/> descriptor.</returns>
        protected static StepCompensation<TState, TCompensationStep> Compensate<TCompensationStep>(
            WorkflowActionReference? inverseAction = null,
            TimeSpan? timeout = null)
            where TCompensationStep : class, IWorkflowStep<TState> =>
            new()
            {
                InverseAction = inverseAction,
                Timeout = timeout,
            };

        /// <summary>Declares an inline named delegate step.</summary>
        /// <param name="name">The step name.</param>
        /// <param name="run">The in-process step delegate.</param>
        /// <returns>An <see cref="InlineStep{TState}"/> declaration.</returns>
        protected static InlineStep<TState> Inline(string name, StepDelegate<TState> run) =>
            new()
            {
                Name = name,
                Run = run,
            };

        /// <summary>Declares a typed approval checkpoint with optional rejection and timeout escalation paths.</summary>
        /// <typeparam name="TApprover">The approver marker type.</typeparam>
        /// <param name="prompt">The optional static review prompt.</param>
        /// <param name="promptFrom">The optional state-derived review prompt selector.</param>
        /// <param name="timeout">The optional approval timeout.</param>
        /// <param name="options">The optional ordered choices presented to the reviewer.</param>
        /// <param name="onRejected">The optional path executed on rejection.</param>
        /// <param name="onTimeout">The optional escalation path executed on timeout.</param>
        /// <param name="metadata">The optional static or state-derived metadata entries.</param>
        /// <returns>A <see cref="StepReview{TState, TApprover}"/> declaration.</returns>
        protected static StepReview<TState, TApprover> Approve<TApprover>(
            string? prompt = null,
            Func<TState, string>? promptFrom = null,
            TimeSpan? timeout = null,
            ImmutableArray<StepReviewOption> options = default,
            ImmutableArray<StepPlanNode<TState>> onRejected = default,
            ImmutableArray<StepPlanNode<TState>> onTimeout = default,
            ImmutableArray<StepReviewMetadata<TState>> metadata = default)
            where TApprover : class =>
            new()
            {
                Prompt = prompt,
                PromptFrom = promptFrom,
                Timeout = timeout,
                Options = options.IsDefault ? [] : options,
                Metadata = metadata.IsDefault ? [] : metadata,
                OnRejection = onRejected,
                OnTimeout = onTimeout,
            };

        /// <summary>Declares one reviewer option for an <see cref="Approve{TApprover}"/> gate.</summary>
        /// <param name="id">The stable option identifier.</param>
        /// <param name="label">The display label.</param>
        /// <param name="description">The optional description shown to the reviewer.</param>
        /// <param name="isDefault">Whether this option is preselected.</param>
        /// <returns>A <see cref="StepReviewOption"/> descriptor.</returns>
        protected static StepReviewOption Option(
            string id,
            string label,
            string? description = null,
            bool isDefault = false) =>
            new()
            {
                Id = id,
                Label = label,
                Description = description ?? string.Empty,
                IsDefault = isDefault,
            };

        /// <summary>Declares a fixed metadata entry for an <see cref="Approve{TApprover}"/> gate.</summary>
        /// <param name="key">The metadata key.</param>
        /// <param name="value">The fixed metadata value.</param>
        /// <returns>A <see cref="StepReviewMetadata{TState}"/> descriptor.</returns>
        protected static StepReviewMetadata<TState> Metadata(string key, object? value) =>
            new()
            {
                Key = key,
                Value = value,
            };

        /// <summary>Declares a state-derived metadata entry for an <see cref="Approve{TApprover}"/> gate.</summary>
        /// <param name="key">The metadata key.</param>
        /// <param name="valueFrom">The state projection producing the metadata value.</param>
        /// <returns>A <see cref="StepReviewMetadata{TState}"/> descriptor.</returns>
        protected static StepReviewMetadata<TState> MetadataFrom(string key, Func<TState, object> valueFrom) =>
            new()
            {
                Key = key,
                ValueFrom = valueFrom,
            };

        /// <summary>Declares parallel execution paths synchronized at a typed join step.</summary>
        /// <typeparam name="TJoin">The join step implementation type.</typeparam>
        /// <param name="paths">The ordered parallel execution arms.</param>
        /// <param name="options">The optional join step options.</param>
        /// <param name="timeout">The optional join step execution timeout.</param>
        /// <param name="retryCount">The optional join step retry count.</param>
        /// <param name="retryDelay">The optional join step retry delay.</param>
        /// <returns>A <see cref="ParallelPaths{TState, TJoin}"/> declaration.</returns>
        protected static ParallelPaths<TState, TJoin> Parallel<TJoin>(
            ImmutableArray<ImmutableArray<StepPlanNode<TState>>> paths,
            StepOptions<TState>? options = null,
            TimeSpan? timeout = null,
            int? retryCount = null,
            TimeSpan? retryDelay = null)
            where TJoin : class, IWorkflowStep<TState>
        {
            var joinOptions = options;
            if (joinOptions is null && (timeout is not null || retryCount is not null))
            {
                joinOptions = new StepOptions<TState>
                {
                    Timeout = timeout,
                    Retry = retryCount is { } attempts ? new StepRetry { MaxAttempts = attempts, InitialDelay = retryDelay } : null,
                };
            }

            return new ParallelPaths<TState, TJoin>
            {
                Paths = paths,
                Options = joinOptions,
            };
        }

        /// <summary>Declares a bounded loop that repeats <paramref name="body"/> until <paramref name="until"/> holds.</summary>
        /// <param name="name">The loop name.</param>
        /// <param name="maxIterations">The maximum number of loop iterations.</param>
        /// <param name="until">The exit condition predicate.</param>
        /// <param name="body">The ordered loop body.</param>
        /// <returns>A <see cref="Repeat{TState}"/> declaration.</returns>
        protected static Repeat<TState> Repeat(
            string name,
            int maxIterations,
            Func<TState, bool> until,
            ImmutableArray<StepPlanNode<TState>> body) =>
            new()
            {
                Name = name,
                MaxIterations = maxIterations,
                Until = until,
                Body = body,
            };

        /// <summary>Selects a matching conditional case or default fallback path.</summary>
        /// <typeparam name="TValue">The discriminator value type.</typeparam>
        /// <param name="select">The state discriminator projection.</param>
        /// <param name="cases">The ordered cases.</param>
        /// <returns>A <see cref="Choose{TState, TValue}"/> declaration.</returns>
        protected static Choose<TState, TValue> Switch<TValue>(
            Func<TState, TValue> select,
            ImmutableArray<Choice<TState, TValue>> cases) =>
            new()
            {
                Select = select,
                Cases = cases,
            };

        /// <summary>Declares a value-matched case for <see cref="Switch{TValue}"/>.</summary>
        /// <typeparam name="TValue">The discriminator value type.</typeparam>
        /// <param name="value">The discriminator value to match.</param>
        /// <param name="steps">The ordered steps executed when <paramref name="value"/> matches.</param>
        /// <returns>A <see cref="Choice{TState, TValue}"/> descriptor.</returns>
        protected static Choice<TState, TValue> Case<TValue>(
            TValue value,
            ImmutableArray<StepPlanNode<TState>> steps) =>
            new()
            {
                Value = value,
                Steps = steps,
            };

        /// <summary>Declares an explicitly typed fallback case for <see cref="Switch{TValue}"/>.</summary>
        /// <typeparam name="TValue">The discriminator value type.</typeparam>
        /// <param name="steps">The ordered fallback steps.</param>
        /// <returns>A <see cref="Choice{TState, TValue}"/> descriptor.</returns>
        protected static Choice<TState, TValue> Default<TValue>(
            ImmutableArray<StepPlanNode<TState>> steps) =>
            new()
            {
                Steps = steps,
            };

        /// <summary>Declares a type-inferred fallback case for <see cref="Switch{TValue}"/>.</summary>
        /// <param name="steps">The ordered fallback steps.</param>
        /// <returns>A <see cref="DefaultChoice{TState}"/> convertible to <see cref="Choice{TState, TValue}"/>.</returns>
        protected static DefaultChoice<TState> Default(
            ImmutableArray<StepPlanNode<TState>> steps) =>
            new(steps);

        /// <summary>Declares a retrieval context source over a typed collection.</summary>
        /// <typeparam name="TCollection">The collection marker type.</typeparam>
        /// <param name="query">The optional fixed query string.</param>
        /// <param name="queryFrom">The optional state-derived query selector.</param>
        /// <param name="topK">The optional result count cap.</param>
        /// <param name="minRelevance">The optional minimum relevance threshold.</param>
        /// <param name="filters">The optional retrieval filters.</param>
        /// <returns>A <see cref="RetrievalContext{TState, TCollection}"/> context source.</returns>
        protected static RetrievalContext<TState, TCollection> Retrieve<TCollection>(
            string? query = null,
            Func<TState, string>? queryFrom = null,
            int? topK = null,
            decimal? minRelevance = null,
            ImmutableArray<RetrievalFilter<TState>> filters = default) =>
            new()
            {
                Query = query,
                QueryFrom = queryFrom,
                TopK = topK,
                MinRelevance = minRelevance,
                Filters = filters.IsDefault ? [] : filters,
            };

        /// <summary>Declares a fixed literal text context source.</summary>
        /// <param name="text">The fixed context text.</param>
        /// <returns>A <see cref="LiteralContext{TState}"/> context source.</returns>
        protected static LiteralContext<TState> LiteralContext(string text) =>
            new()
            {
                Text = text,
            };

        /// <summary>Declares a state-projected context source.</summary>
        /// <typeparam name="TValue">The selected state property type.</typeparam>
        /// <param name="selector">The state property expression.</param>
        /// <returns>A <see cref="StateContext{TState, TValue}"/> context source.</returns>
        protected static StateContext<TState, TValue> StateContext<TValue>(
            Expression<Func<TState, TValue>> selector) =>
            new()
            {
                Selector = selector,
            };

        /// <summary>Declares a fixed-value retrieval filter.</summary>
        /// <param name="key">The filter field key.</param>
        /// <param name="value">The fixed comparison value.</param>
        /// <returns>A <see cref="FixedFilter{TState}"/> descriptor.</returns>
        protected static FixedFilter<TState> Filter(string key, object value) =>
            new()
            {
                Key = key,
                Value = value,
            };

        /// <summary>Declares a state-derived retrieval filter.</summary>
        /// <typeparam name="TValue">The comparison value type.</typeparam>
        /// <param name="key">The filter field key.</param>
        /// <param name="selector">The state value selector.</param>
        /// <returns>A <see cref="StateFilter{TState, TValue}"/> descriptor.</returns>
        protected static StateFilter<TState, TValue> Filter<TValue>(
            string key,
            Func<TState, TValue> selector) =>
            new()
            {
                Key = key,
                Selector = selector,
            };

        /// <summary>Declares a workflow or parallel-arm failure recovery handler.</summary>
        /// <param name="steps">The ordered recovery steps.</param>
        /// <returns>An <see cref="OnFailure{TState}"/> declaration.</returns>
        protected static OnFailure<TState> OnFailure(
            ImmutableArray<StepPlanNode<TState>> steps) =>
            new()
            {
                Steps = steps,
            };

        /// <summary>Declares a diagnostic fork attached to named anchor steps.</summary>
        /// <param name="anchors">The anchor step identities.</param>
        /// <param name="triggers">The permitted diagnostic fork triggers and evidence requirements.</param>
        /// <param name="compensationSeed">The compensation seed step identity.</param>
        /// <param name="maxForks">The maximum number of diagnostic forks.</param>
        /// <returns>A <see cref="DiagnosticFork{TState}"/> declaration.</returns>
        protected static DiagnosticFork<TState> DiagnosticFork(
            ImmutableArray<string> anchors,
            ImmutableArray<DiagnosticTrigger> triggers,
            string compensationSeed,
            int maxForks) =>
            new()
            {
                Anchors = anchors,
                Triggers = triggers,
                CompensationSeed = compensationSeed,
                MaxForks = maxForks,
            };

        /// <summary>Declares one permitted diagnostic trigger and its required evidence fields.</summary>
        /// <param name="trigger">The diagnostic fork trigger kind.</param>
        /// <param name="evidence">The required evidence field names.</param>
        /// <returns>A <see cref="DiagnosticTrigger"/> descriptor.</returns>
        protected static DiagnosticTrigger Trigger(
            ForkTrigger trigger,
            ImmutableArray<string> evidence) =>
            new()
            {
                Trigger = trigger,
                Evidence = evidence,
            };
    }
}

namespace Bifrost.Workflows
{
    internal static class WorkflowNamespaceMarker;
}
