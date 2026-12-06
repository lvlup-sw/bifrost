---
title: Step workflow fluent API inventory
description: Migration obligations for the in-process step workflow API.
---

The former step-authoring surface included the root factory, the continuation returned at each point in a workflow, the branch-case constructors used in those continuations, diagnostic-fork extensions, and publicly constructible approval builders. The signatures below include each overload; they identify the APIs removed in 4.0.

| Authoring surface | Observable migration contract |
|---|---|
| Start, then, finally | Preserve typed and named occurrences, inline delegate execution, configurations, generated phase and command names. |
| Branch, loop, fork and join | Preserve discriminators and predicates, default cases, branch completion versus rejoin, iteration limits, ordered fork results, nested paths and join configuration. |
| Per-step configuration | Preserve validation, action IDs, confidence threshold and alternate paths, retry count and delay, timeouts and all four compensation overloads. |
| Context and retrieval | Preserve ordered literal/state/retrieval sources, collection type, query text or state delegate, relevance threshold, top K, and ordered constant and state-bound filters. |
| Approval | Preserve approver identity, prompt/context, metadata, option order and defaults. Exercise approval, terminal and rejoining rejection, expiration, and nested escalation separately. |
| Failure and diagnostic forks | Preserve handler scope, compensating and terminal behavior, allowed anchors, trigger kinds, required evidence, compensation seed and fork limit. |
| Standalone builders | Use `StepReview<TState,TApprover>.Compile(precedingStepId)` when the caller supplies the occurrence ID. `StepRejectionPath<TState>.Compile()` and `StepEscalationPath<TState>.Compile()` expose built step occurrences, nested approvals and terminal flags independently. |

The fluent step compiler has two observable outputs. The runtime builder populates a typed definition; the generator analyzes C# syntax and emits Wolverine handlers. For example, the approval builder stores a dynamic metadata factory's delegate description, whereas the generator models the rejection and escalation paths independently. The migrated plan and frozen baseline emit a first approval request with the stock prompt, four-hour timeout and empty options. Nested escalation requests use their stock escalation prompt. The typed definition retains configured timeout, context, options and metadata. A host that renders these from the definition needs to distinguish them from the generated request payload. Comparing only exported JSON misses handler behavior. The JSON importer deliberately rejects some C#-only carriers, including inline delegates and discriminator expressions. A retirement decision therefore requires a packed consumer that builds and executes the migrated source and checks generated commands, history and final state alongside the typed definition.

## Historical signatures removed in 4.0

```csharp
Bifrost.Builders.ApprovalBuilder<TState, TApprover>.ApprovalBuilder(string precedingStepId)
Bifrost.Builders.ApprovalEscalationBuilder<TState>.ApprovalEscalationBuilder()
Bifrost.Builders.ApprovalRejectionBuilder<TState>.ApprovalRejectionBuilder()
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.OnRejection(System.Action<Bifrost.Builders.IApprovalRejectionBuilder<TState>> configure)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.OnTimeout(System.Action<Bifrost.Builders.IApprovalEscalationBuilder<TState>> configure)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithContext(string context)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithContextFrom(System.Func<TState, string> contextFactory)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithMetadata(string key, object value)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithMetadataFrom(string key, System.Func<TState, object> valueFactory)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithOption(string optionId, string label, string description, bool isDefault = false)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.ApprovalBuilder<TState, TApprover>.WithTimeout(System.TimeSpan timeout)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.OnRejection(System.Action<Bifrost.Builders.IApprovalRejectionBuilder<TState>> configure)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.OnTimeout(System.Action<Bifrost.Builders.IApprovalEscalationBuilder<TState>> configure)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithContext(string context)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithContextFrom(System.Func<TState, string> contextFactory)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithMetadata(string key, object value)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithMetadataFrom(string key, System.Func<TState, object> valueFactory)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithOption(string optionId, string label, string description, bool isDefault = false)
Bifrost.Builders.IApprovalBuilder<TState, TApprover> Bifrost.Builders.IApprovalBuilder<TState, TApprover>.WithTimeout(System.TimeSpan timeout)
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.ApprovalEscalationBuilder<TState>.EscalateTo<TNextApprover>(System.Action<Bifrost.Builders.IApprovalBuilder<TState, TNextApprover>> configure) where TNextApprover : class
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.ApprovalEscalationBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.ApprovalEscalationBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.IApprovalEscalationBuilder<TState>.EscalateTo<TNextApprover>(System.Action<Bifrost.Builders.IApprovalBuilder<TState, TNextApprover>> configure) where TNextApprover : class
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.IApprovalEscalationBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalEscalationBuilder<TState> Bifrost.Builders.IApprovalEscalationBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalRejectionBuilder<TState> Bifrost.Builders.ApprovalRejectionBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalRejectionBuilder<TState> Bifrost.Builders.ApprovalRejectionBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalRejectionBuilder<TState> Bifrost.Builders.IApprovalRejectionBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IApprovalRejectionBuilder<TState> Bifrost.Builders.IApprovalRejectionBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IBranchBuilder<TState> Bifrost.Builders.IBranchBuilder<TState>.AwaitApproval<TApprover>(System.Action<Bifrost.Builders.IApprovalBuilder<TState, TApprover>> configure) where TApprover : class
Bifrost.Builders.IBranchBuilder<TState> Bifrost.Builders.IBranchBuilder<TState>.RejoinMainFlow()
Bifrost.Builders.IBranchBuilder<TState> Bifrost.Builders.IBranchBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IBranchBuilder<TState> Bifrost.Builders.IBranchBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IBranchBuilder<TState> Bifrost.Builders.IBranchBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IContextBuilder<TState> Bifrost.Builders.IContextBuilder<TState>.FromLiteral(string literal)
Bifrost.Builders.IContextBuilder<TState> Bifrost.Builders.IContextBuilder<TState>.FromRetrieval<TCollection>(System.Action<Bifrost.Builders.IRetrievalBuilder<TState, TCollection>> configure)
Bifrost.Builders.IContextBuilder<TState> Bifrost.Builders.IContextBuilder<TState>.FromState<TValue>(System.Linq.Expressions.Expression<System.Func<TState, TValue>> selector)
Bifrost.Builders.IDiagnosticForkClosure<TState> Bifrost.Builders.IDiagnosticForkClosure<TState>.MaxForks(int maxForks)
Bifrost.Builders.IDiagnosticForkClosure<TState> Bifrost.Builders.IDiagnosticForkClosure<TState>.PermitTrigger(Bifrost.Contracts.Generated.ForkTrigger trigger, string requiredEvidenceField, params string[] additionalEvidenceFields)
Bifrost.Builders.IDiagnosticForkClosure<TState> Bifrost.Builders.IDiagnosticForkClosure<TState>.WithCompensationSeed(string compensationSeedStepId)
Bifrost.Builders.IDiagnosticForkClosure<TState> Bifrost.Builders.IDiagnosticForkTriggerStage<TState>.PermitTrigger(Bifrost.Contracts.Generated.ForkTrigger trigger, string requiredEvidenceField, params string[] additionalEvidenceFields)
Bifrost.Builders.IDiagnosticForkTriggerStage<TState> Bifrost.Builders.IDiagnosticForkAnchorStage<TState>.Anchor(string anchorStepId, params string[] additionalAnchorStepIds)
Bifrost.Builders.IFailureBuilder<TState> Bifrost.Builders.IFailureBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IFailureBuilder<TState> Bifrost.Builders.IFailureBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IFailureBuilder<TState> Bifrost.Builders.IFailureBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IForkJoinBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Fork(params System.Action<Bifrost.Builders.IForkPathBuilder<TState>>[] paths)
Bifrost.Builders.IForkPathBuilder<TState> Bifrost.Builders.IForkPathBuilder<TState>.OnFailure(System.Action<Bifrost.Builders.IFailureBuilder<TState>> handler)
Bifrost.Builders.IForkPathBuilder<TState> Bifrost.Builders.IForkPathBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IForkPathBuilder<TState> Bifrost.Builders.IForkPathBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IForkPathBuilder<TState> Bifrost.Builders.IForkPathBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.Branch<TDiscriminator>(System.Func<TState, TDiscriminator> discriminator, params Bifrost.Definitions.BranchCase<TState, TDiscriminator>[] cases)
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.RepeatUntil(System.Func<TState, bool> condition, string loopName, System.Action<Bifrost.Builders.ILoopBuilder<TState>> body, int maxIterations = 100)
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopForkJoinBuilder<TState>.Join<TJoinStep>() where TJoinStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopBuilder<TState> Bifrost.Builders.ILoopForkJoinBuilder<TState>.Join<TJoinStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TJoinStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.ILoopForkJoinBuilder<TState> Bifrost.Builders.ILoopBuilder<TState>.Fork(params System.Action<Bifrost.Builders.IForkPathBuilder<TState>>[] paths)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.Filter(string key, object value)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.Filter<TValue>(string key, System.Func<TState, TValue> valueSelector)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.MinRelevance(decimal threshold)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.Query(System.Func<TState, string> queryFactory)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.Query(string queryText)
Bifrost.Builders.IRetrievalBuilder<TState, TCollection> Bifrost.Builders.IRetrievalBuilder<TState, TCollection>.TopK(int count)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.Compensate<TCompensation>() where TCompensation : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(Bifrost.Definitions.WorkflowActionReference inverseAction) where TCompensation : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(Bifrost.Definitions.WorkflowActionReference inverseAction, System.TimeSpan timeout) where TCompensation : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(System.TimeSpan timeout) where TCompensation : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.OnLowConfidence(System.Action<Bifrost.Builders.IBranchBuilder<TState>> handler)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.Performs(Bifrost.Definitions.WorkflowActionReference action)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.RequireConfidence(double threshold)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.ValidateState(System.Linq.Expressions.Expression<System.Func<TState, bool>> predicate, string errorMessage)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.WithContext(System.Action<Bifrost.Builders.IContextBuilder<TState>> configure)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.WithRetry(int maxAttempts)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.WithRetry(int maxAttempts, System.TimeSpan initialDelay)
Bifrost.Builders.IStepConfiguration<TState> Bifrost.Builders.IStepConfiguration<TState>.WithTimeout(System.TimeSpan timeout)
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.DiagnosticForkWorkflowBuilderExtensions.AllowDiagnosticFork<TState>(Bifrost.Builders.IWorkflowBuilder<TState> builder, System.Func<Bifrost.Builders.IDiagnosticForkAnchorStage<TState>, Bifrost.Builders.IDiagnosticForkClosure<TState>> configure) where TState : class, Bifrost.Abstractions.IWorkflowState
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IForkJoinBuilder<TState>.Join<TJoinStep>() where TJoinStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IForkJoinBuilder<TState>.Join<TJoinStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TJoinStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.AwaitApproval<TApprover>(System.Action<Bifrost.Builders.IApprovalBuilder<TState, TApprover>> configure) where TApprover : class
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Branch<TDiscriminator>(System.Func<TState, TDiscriminator> discriminator, params Bifrost.Definitions.BranchCase<TState, TDiscriminator>[] cases)
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.OnFailure(System.Action<Bifrost.Builders.IFailureBuilder<TState>> handler)
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.RepeatUntil(System.Func<TState, bool> condition, string loopName, System.Action<Bifrost.Builders.ILoopBuilder<TState>> body, int maxIterations = 100)
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.StartWith<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(string instanceName, System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Then(string stepName, Bifrost.Steps.StepDelegate<TState> stepDelegate)
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Then<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Then<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Builders.IWorkflowBuilder<TState> Bifrost.Builders.Workflow<TState>.Create(string name)
Bifrost.Definitions.ApprovalDefinition Bifrost.Builders.ApprovalBuilder<TState, TApprover>.Build()
Bifrost.Definitions.ApprovalDefinition Bifrost.Builders.IApprovalBuilder<TState, TApprover>.Build()
Bifrost.Definitions.ApprovalEscalationDefinition Bifrost.Builders.ApprovalEscalationBuilder<TState>.Build()
Bifrost.Definitions.ApprovalEscalationDefinition Bifrost.Builders.IApprovalEscalationBuilder<TState>.Build()
Bifrost.Definitions.ApprovalRejectionDefinition Bifrost.Builders.ApprovalRejectionBuilder<TState>.Build()
Bifrost.Definitions.ApprovalRejectionDefinition Bifrost.Builders.IApprovalRejectionBuilder<TState>.Build()
Bifrost.Definitions.BranchCase<TState, TDiscriminator> Bifrost.Definitions.BranchCase<TState, TDiscriminator>.Otherwise(System.Action<Bifrost.Builders.IBranchBuilder<TState>> pathBuilder)
Bifrost.Definitions.BranchCase<TState, TDiscriminator> Bifrost.Definitions.BranchCase<TState, TDiscriminator>.When(TDiscriminator value, System.Action<Bifrost.Builders.IBranchBuilder<TState>> pathBuilder)
Bifrost.Definitions.WorkflowDefinition<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Finally<TStep>() where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
Bifrost.Definitions.WorkflowDefinition<TState> Bifrost.Builders.IWorkflowBuilder<TState>.Finally<TStep>(System.Action<Bifrost.Builders.IStepConfiguration<TState>> configure) where TStep : class, Bifrost.Abstractions.IWorkflowStep<TState>
System.Action<Bifrost.Builders.IBranchBuilder<TState>> Bifrost.Definitions.BranchCase<TState, TDiscriminator>.PathBuilder
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.ApprovalDefinition> Bifrost.Builders.ApprovalEscalationBuilder<TState>.NestedApprovals
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.ApprovalDefinition> Bifrost.Builders.IApprovalEscalationBuilder<TState>.NestedApprovals
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.StepDefinition> Bifrost.Builders.ApprovalEscalationBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.StepDefinition> Bifrost.Builders.ApprovalRejectionBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.StepDefinition> Bifrost.Builders.IApprovalEscalationBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Bifrost.Definitions.StepDefinition> Bifrost.Builders.IApprovalRejectionBuilder<TState>.Steps
TDiscriminator Bifrost.Definitions.BranchCase<TState, TDiscriminator>.Value
bool Bifrost.Builders.ApprovalEscalationBuilder<TState>.IsTerminal
bool Bifrost.Builders.ApprovalRejectionBuilder<TState>.IsTerminal
bool Bifrost.Builders.IApprovalEscalationBuilder<TState>.IsTerminal
bool Bifrost.Builders.IApprovalRejectionBuilder<TState>.IsTerminal
bool Bifrost.Definitions.BranchCase<TState, TDiscriminator>.IsDefault
void Bifrost.Builders.ApprovalEscalationBuilder<TState>.Complete()
void Bifrost.Builders.ApprovalRejectionBuilder<TState>.Complete()
void Bifrost.Builders.IApprovalEscalationBuilder<TState>.Complete()
void Bifrost.Builders.IApprovalRejectionBuilder<TState>.Complete()
void Bifrost.Builders.IBranchBuilder<TState>.Complete()
void Bifrost.Builders.IFailureBuilder<TState>.Complete()
```
