---
title: Step workflow fluent API inventory
description: Migration obligations for the in-process step workflow API.
---

The compiled step-authoring surface includes the root factory, the continuation returned at each point in a workflow, the branch-case constructors used in those continuations, diagnostic-fork extensions, and publicly constructible approval builders. The signatures below include each overload; the public API regression test reads this page and compares it to the assembly.

| Authoring surface | Observable migration contract |
|---|---|
| Start, then, finally | Preserve typed and named occurrences, inline delegate execution, configurations, generated phase and command names. |
| Branch, loop, fork and join | Preserve discriminators and predicates, default cases, branch completion versus rejoin, iteration limits, ordered fork results, nested paths and join configuration. |
| Per-step configuration | Preserve validation, action IDs, confidence threshold and alternate paths, retry count and delay, timeouts and all four compensation overloads. |
| Context and retrieval | Preserve ordered literal/state/retrieval sources, collection type, query text or state delegate, relevance threshold, top K, and ordered constant and state-bound filters. |
| Approval | Preserve approver identity, prompt/context, metadata, option order and defaults. Exercise approval, terminal and rejoining rejection, expiration, and nested escalation separately. |
| Failure and diagnostic forks | Preserve handler scope, compensating and terminal behavior, allowed anchors, trigger kinds, required evidence, compensation seed and fork limit. |
| Standalone builders | Use `StepReview<TState,TApprover>.Compile(precedingStepId)` when the caller supplies the occurrence ID. `StepRejectionPath<TState>.Compile()` and `StepEscalationPath<TState>.Compile()` expose built step occurrences, nested approvals and terminal flags independently. Existing binaries still reference the concrete fluent builders. |

The fluent step compiler has two observable outputs. The runtime builder populates a typed definition; the generator analyzes C# syntax and emits Wolverine handlers. For example, the approval builder stores a dynamic metadata factory's delegate description, whereas the generator models the rejection and escalation paths independently. Both authoring styles currently emit a first approval request with the stock prompt, four-hour timeout and empty options. Nested escalation requests use their stock escalation prompt. The typed definition retains configured timeout, context, options and metadata. A host that renders these from the definition needs to distinguish them from the generated request payload. Comparing only exported JSON misses handler behavior. The JSON importer deliberately rejects some C#-only carriers, including inline delegates and discriminator expressions. A retirement decision therefore requires a packed consumer that builds and executes the migrated source and checks generated commands, history and final state alongside the typed definition.

## Consumer-visible signatures

```csharp
Strategos.Builders.ApprovalBuilder<TState, TApprover>.ApprovalBuilder(string precedingStepId)
Strategos.Builders.ApprovalEscalationBuilder<TState>.ApprovalEscalationBuilder()
Strategos.Builders.ApprovalRejectionBuilder<TState>.ApprovalRejectionBuilder()
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.OnRejection(System.Action<Strategos.Builders.IApprovalRejectionBuilder<TState>> configure)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.OnTimeout(System.Action<Strategos.Builders.IApprovalEscalationBuilder<TState>> configure)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithContext(string context)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithContextFrom(System.Func<TState, string> contextFactory)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithMetadata(string key, object value)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithMetadataFrom(string key, System.Func<TState, object> valueFactory)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithOption(string optionId, string label, string description, bool isDefault = false)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.ApprovalBuilder<TState, TApprover>.WithTimeout(System.TimeSpan timeout)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.OnRejection(System.Action<Strategos.Builders.IApprovalRejectionBuilder<TState>> configure)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.OnTimeout(System.Action<Strategos.Builders.IApprovalEscalationBuilder<TState>> configure)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithContext(string context)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithContextFrom(System.Func<TState, string> contextFactory)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithMetadata(string key, object value)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithMetadataFrom(string key, System.Func<TState, object> valueFactory)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithOption(string optionId, string label, string description, bool isDefault = false)
Strategos.Builders.IApprovalBuilder<TState, TApprover> Strategos.Builders.IApprovalBuilder<TState, TApprover>.WithTimeout(System.TimeSpan timeout)
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.ApprovalEscalationBuilder<TState>.EscalateTo<TNextApprover>(System.Action<Strategos.Builders.IApprovalBuilder<TState, TNextApprover>> configure) where TNextApprover : class
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.ApprovalEscalationBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.ApprovalEscalationBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.IApprovalEscalationBuilder<TState>.EscalateTo<TNextApprover>(System.Action<Strategos.Builders.IApprovalBuilder<TState, TNextApprover>> configure) where TNextApprover : class
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.IApprovalEscalationBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalEscalationBuilder<TState> Strategos.Builders.IApprovalEscalationBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalRejectionBuilder<TState> Strategos.Builders.ApprovalRejectionBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalRejectionBuilder<TState> Strategos.Builders.ApprovalRejectionBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalRejectionBuilder<TState> Strategos.Builders.IApprovalRejectionBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IApprovalRejectionBuilder<TState> Strategos.Builders.IApprovalRejectionBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IBranchBuilder<TState> Strategos.Builders.IBranchBuilder<TState>.AwaitApproval<TApprover>(System.Action<Strategos.Builders.IApprovalBuilder<TState, TApprover>> configure) where TApprover : class
Strategos.Builders.IBranchBuilder<TState> Strategos.Builders.IBranchBuilder<TState>.RejoinMainFlow()
Strategos.Builders.IBranchBuilder<TState> Strategos.Builders.IBranchBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IBranchBuilder<TState> Strategos.Builders.IBranchBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IBranchBuilder<TState> Strategos.Builders.IBranchBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IContextBuilder<TState> Strategos.Builders.IContextBuilder<TState>.FromLiteral(string literal)
Strategos.Builders.IContextBuilder<TState> Strategos.Builders.IContextBuilder<TState>.FromRetrieval<TCollection>(System.Action<Strategos.Builders.IRetrievalBuilder<TState, TCollection>> configure)
Strategos.Builders.IContextBuilder<TState> Strategos.Builders.IContextBuilder<TState>.FromState<TValue>(System.Linq.Expressions.Expression<System.Func<TState, TValue>> selector)
Strategos.Builders.IDiagnosticForkClosure<TState> Strategos.Builders.IDiagnosticForkClosure<TState>.MaxForks(int maxForks)
Strategos.Builders.IDiagnosticForkClosure<TState> Strategos.Builders.IDiagnosticForkClosure<TState>.PermitTrigger(Strategos.Contracts.Generated.ForkTrigger trigger, string requiredEvidenceField, params string[] additionalEvidenceFields)
Strategos.Builders.IDiagnosticForkClosure<TState> Strategos.Builders.IDiagnosticForkClosure<TState>.WithCompensationSeed(string compensationSeedStepId)
Strategos.Builders.IDiagnosticForkClosure<TState> Strategos.Builders.IDiagnosticForkTriggerStage<TState>.PermitTrigger(Strategos.Contracts.Generated.ForkTrigger trigger, string requiredEvidenceField, params string[] additionalEvidenceFields)
Strategos.Builders.IDiagnosticForkTriggerStage<TState> Strategos.Builders.IDiagnosticForkAnchorStage<TState>.Anchor(string anchorStepId, params string[] additionalAnchorStepIds)
Strategos.Builders.IFailureBuilder<TState> Strategos.Builders.IFailureBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IFailureBuilder<TState> Strategos.Builders.IFailureBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IFailureBuilder<TState> Strategos.Builders.IFailureBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IForkJoinBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Fork(params System.Action<Strategos.Builders.IForkPathBuilder<TState>>[] paths)
Strategos.Builders.IForkPathBuilder<TState> Strategos.Builders.IForkPathBuilder<TState>.OnFailure(System.Action<Strategos.Builders.IFailureBuilder<TState>> handler)
Strategos.Builders.IForkPathBuilder<TState> Strategos.Builders.IForkPathBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IForkPathBuilder<TState> Strategos.Builders.IForkPathBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IForkPathBuilder<TState> Strategos.Builders.IForkPathBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.Branch<TDiscriminator>(System.Func<TState, TDiscriminator> discriminator, params Strategos.Definitions.BranchCase<TState, TDiscriminator>[] cases)
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.RepeatUntil(System.Func<TState, bool> condition, string loopName, System.Action<Strategos.Builders.ILoopBuilder<TState>> body, int maxIterations = 100)
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopForkJoinBuilder<TState>.Join<TJoinStep>() where TJoinStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopBuilder<TState> Strategos.Builders.ILoopForkJoinBuilder<TState>.Join<TJoinStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TJoinStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.ILoopForkJoinBuilder<TState> Strategos.Builders.ILoopBuilder<TState>.Fork(params System.Action<Strategos.Builders.IForkPathBuilder<TState>>[] paths)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.Filter(string key, object value)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.Filter<TValue>(string key, System.Func<TState, TValue> valueSelector)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.MinRelevance(decimal threshold)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.Query(System.Func<TState, string> queryFactory)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.Query(string queryText)
Strategos.Builders.IRetrievalBuilder<TState, TCollection> Strategos.Builders.IRetrievalBuilder<TState, TCollection>.TopK(int count)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.Compensate<TCompensation>() where TCompensation : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(Strategos.Definitions.WorkflowActionReference inverseAction) where TCompensation : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(Strategos.Definitions.WorkflowActionReference inverseAction, System.TimeSpan timeout) where TCompensation : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.Compensate<TCompensation>(System.TimeSpan timeout) where TCompensation : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.OnLowConfidence(System.Action<Strategos.Builders.IBranchBuilder<TState>> handler)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.Performs(Strategos.Definitions.WorkflowActionReference action)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.RequireConfidence(double threshold)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.ValidateState(System.Linq.Expressions.Expression<System.Func<TState, bool>> predicate, string errorMessage)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.WithContext(System.Action<Strategos.Builders.IContextBuilder<TState>> configure)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.WithRetry(int maxAttempts)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.WithRetry(int maxAttempts, System.TimeSpan initialDelay)
Strategos.Builders.IStepConfiguration<TState> Strategos.Builders.IStepConfiguration<TState>.WithTimeout(System.TimeSpan timeout)
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.DiagnosticForkWorkflowBuilderExtensions.AllowDiagnosticFork<TState>(Strategos.Builders.IWorkflowBuilder<TState> builder, System.Func<Strategos.Builders.IDiagnosticForkAnchorStage<TState>, Strategos.Builders.IDiagnosticForkClosure<TState>> configure) where TState : class, Strategos.Abstractions.IWorkflowState
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IForkJoinBuilder<TState>.Join<TJoinStep>() where TJoinStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IForkJoinBuilder<TState>.Join<TJoinStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TJoinStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.AwaitApproval<TApprover>(System.Action<Strategos.Builders.IApprovalBuilder<TState, TApprover>> configure) where TApprover : class
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Branch<TDiscriminator>(System.Func<TState, TDiscriminator> discriminator, params Strategos.Definitions.BranchCase<TState, TDiscriminator>[] cases)
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.OnFailure(System.Action<Strategos.Builders.IFailureBuilder<TState>> handler)
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.RepeatUntil(System.Func<TState, bool> condition, string loopName, System.Action<Strategos.Builders.ILoopBuilder<TState>> body, int maxIterations = 100)
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.StartWith<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.StartWith<TStep>(string instanceName, System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Then(string stepName, Strategos.Steps.StepDelegate<TState> stepDelegate)
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Then<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Then<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.IWorkflowBuilder<TState>.Then<TStep>(string instanceName) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Builders.IWorkflowBuilder<TState> Strategos.Builders.Workflow<TState>.Create(string name)
Strategos.Definitions.ApprovalDefinition Strategos.Builders.ApprovalBuilder<TState, TApprover>.Build()
Strategos.Definitions.ApprovalDefinition Strategos.Builders.IApprovalBuilder<TState, TApprover>.Build()
Strategos.Definitions.ApprovalEscalationDefinition Strategos.Builders.ApprovalEscalationBuilder<TState>.Build()
Strategos.Definitions.ApprovalEscalationDefinition Strategos.Builders.IApprovalEscalationBuilder<TState>.Build()
Strategos.Definitions.ApprovalRejectionDefinition Strategos.Builders.ApprovalRejectionBuilder<TState>.Build()
Strategos.Definitions.ApprovalRejectionDefinition Strategos.Builders.IApprovalRejectionBuilder<TState>.Build()
Strategos.Definitions.BranchCase<TState, TDiscriminator> Strategos.Definitions.BranchCase<TState, TDiscriminator>.Otherwise(System.Action<Strategos.Builders.IBranchBuilder<TState>> pathBuilder)
Strategos.Definitions.BranchCase<TState, TDiscriminator> Strategos.Definitions.BranchCase<TState, TDiscriminator>.When(TDiscriminator value, System.Action<Strategos.Builders.IBranchBuilder<TState>> pathBuilder)
Strategos.Definitions.WorkflowDefinition<TState> Strategos.Builders.IWorkflowBuilder<TState>.Finally<TStep>() where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
Strategos.Definitions.WorkflowDefinition<TState> Strategos.Builders.IWorkflowBuilder<TState>.Finally<TStep>(System.Action<Strategos.Builders.IStepConfiguration<TState>> configure) where TStep : class, Strategos.Abstractions.IWorkflowStep<TState>
System.Action<Strategos.Builders.IBranchBuilder<TState>> Strategos.Definitions.BranchCase<TState, TDiscriminator>.PathBuilder
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.ApprovalDefinition> Strategos.Builders.ApprovalEscalationBuilder<TState>.NestedApprovals
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.ApprovalDefinition> Strategos.Builders.IApprovalEscalationBuilder<TState>.NestedApprovals
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.StepDefinition> Strategos.Builders.ApprovalEscalationBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.StepDefinition> Strategos.Builders.ApprovalRejectionBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.StepDefinition> Strategos.Builders.IApprovalEscalationBuilder<TState>.Steps
System.Collections.Generic.IReadOnlyList<Strategos.Definitions.StepDefinition> Strategos.Builders.IApprovalRejectionBuilder<TState>.Steps
TDiscriminator Strategos.Definitions.BranchCase<TState, TDiscriminator>.Value
bool Strategos.Builders.ApprovalEscalationBuilder<TState>.IsTerminal
bool Strategos.Builders.ApprovalRejectionBuilder<TState>.IsTerminal
bool Strategos.Builders.IApprovalEscalationBuilder<TState>.IsTerminal
bool Strategos.Builders.IApprovalRejectionBuilder<TState>.IsTerminal
bool Strategos.Definitions.BranchCase<TState, TDiscriminator>.IsDefault
void Strategos.Builders.ApprovalEscalationBuilder<TState>.Complete()
void Strategos.Builders.ApprovalRejectionBuilder<TState>.Complete()
void Strategos.Builders.IApprovalEscalationBuilder<TState>.Complete()
void Strategos.Builders.IApprovalRejectionBuilder<TState>.Complete()
void Strategos.Builders.IBranchBuilder<TState>.Complete()
void Strategos.Builders.IFailureBuilder<TState>.Complete()
```
