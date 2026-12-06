namespace Strategos.Generators.Helpers;

internal static partial class StepAnalysisGrammar
{
    private const string Signatures = """
        // Roslyn binds this private grammar only in the temporary analysis compilation.
        // The saga extractors consume its operations. No type in this file is emitted to the application.
        namespace BifrostStepAnalysis
        {
            using System;
            using System.Linq.Expressions;
            using Strategos.Abstractions;
            using Strategos.Definitions;
            using Strategos.Steps;
            using ForkTrigger = Strategos.Contracts.Generated.ForkTrigger;

            file static class Workflow<TState> where TState : class, IWorkflowState
            {
                public static IWorkflowBuilder<TState> Create(string name) => throw new NotSupportedException();
            }

            file sealed class BranchCase<TState, TValue> where TState : class, IWorkflowState
            {
                public static BranchCase<TState, TValue> When(TValue value, Action<IBranchBuilder<TState>> pathBuilder) => throw new NotSupportedException();
                public static BranchCase<TState, TValue> Otherwise(Action<IBranchBuilder<TState>> pathBuilder) => throw new NotSupportedException();
            }

            file static class DiagnosticForkWorkflowBuilderExtensions
            {
                public static IWorkflowBuilder<TState> AllowDiagnosticFork<TState>(this IWorkflowBuilder<TState> builder,
                    Func<IDiagnosticForkAnchorStage<TState>, IDiagnosticForkClosure<TState>> configure)
                    where TState : class, IWorkflowState => throw new NotSupportedException();
            }

            file interface IApprovalBuilder<TState, TApprover>
                where TState : class, IWorkflowState
                where TApprover : class
            {
                IApprovalBuilder<TState, TApprover> WithContext(string context);
                IApprovalBuilder<TState, TApprover> WithContextFrom(Func<TState, string> contextFactory);
                IApprovalBuilder<TState, TApprover> WithTimeout(TimeSpan timeout);
                IApprovalBuilder<TState, TApprover> WithOption(
                    string optionId,
                    string label,
                    string description,
                    bool isDefault = false);
                IApprovalBuilder<TState, TApprover> WithMetadata(string key, object value);
                IApprovalBuilder<TState, TApprover> WithMetadataFrom(string key, Func<TState, object> valueFactory);
                IApprovalBuilder<TState, TApprover> OnTimeout(
                    Action<IApprovalEscalationBuilder<TState>> configure);
                IApprovalBuilder<TState, TApprover> OnRejection(
                    Action<IApprovalRejectionBuilder<TState>> configure);
            }

            file interface IApprovalEscalationBuilder<TState>
                where TState : class, IWorkflowState
            {
                IApprovalEscalationBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IApprovalEscalationBuilder<TState> Then<TStep>(
                    Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IApprovalEscalationBuilder<TState> EscalateTo<TNextApprover>(
                    Action<IApprovalBuilder<TState, TNextApprover>> configure)
                    where TNextApprover : class;
                void Complete();
            }

            file interface IApprovalRejectionBuilder<TState>
                where TState : class, IWorkflowState
            {
                IApprovalRejectionBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IApprovalRejectionBuilder<TState> Then<TStep>(
                    Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                void Complete();
            }

            file interface IBranchBuilder<TState>
                where TState : class, IWorkflowState
            {
                IBranchBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IBranchBuilder<TState> Then<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                IBranchBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                void Complete();
                IBranchBuilder<TState> RejoinMainFlow();
                IBranchBuilder<TState> AwaitApproval<TApprover>(
                    Action<IApprovalBuilder<TState, TApprover>> configure)
                    where TApprover : class;
            }

            file interface IFailureBuilder<TState>
                where TState : class, IWorkflowState
            {
                IFailureBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IFailureBuilder<TState> Then<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                IFailureBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                void Complete();
            }

            file interface IForkJoinBuilder<TState>
                where TState : class, IWorkflowState
            {
                IWorkflowBuilder<TState> Join<TJoinStep>()
                    where TJoinStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Join<TJoinStep>(Action<IStepConfiguration<TState>> configure)
                    where TJoinStep : class, IWorkflowStep<TState>;
            }

            file interface IForkPathBuilder<TState>
                where TState : class, IWorkflowState
            {
                IForkPathBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IForkPathBuilder<TState> Then<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                IForkPathBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IForkPathBuilder<TState> OnFailure(Action<IFailureBuilder<TState>> handler);
            }

            file interface ILoopBuilder<TState>
                where TState : class, IWorkflowState
            {
                ILoopBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                ILoopBuilder<TState> Then<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                ILoopBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                ILoopBuilder<TState> RepeatUntil(
                    Func<TState, bool> condition,
                    string loopName,
                    Action<ILoopBuilder<TState>> body,
                    int maxIterations = 100);
                ILoopForkJoinBuilder<TState> Fork(params Action<IForkPathBuilder<TState>>[] paths);
                ILoopBuilder<TState> Branch<TDiscriminator>(
                    Func<TState, TDiscriminator> discriminator,
                    params BranchCase<TState, TDiscriminator>[] cases);
            }

            file interface ILoopForkJoinBuilder<TState>
                where TState : class, IWorkflowState
            {
                ILoopBuilder<TState> Join<TJoinStep>()
                    where TJoinStep : class, IWorkflowStep<TState>;
                ILoopBuilder<TState> Join<TJoinStep>(Action<IStepConfiguration<TState>> configure)
                    where TJoinStep : class, IWorkflowStep<TState>;
            }

            file interface IStepConfiguration<TState>
                where TState : class, IWorkflowState
            {
                IStepConfiguration<TState> Performs(WorkflowActionReference action);
                IStepConfiguration<TState> RequireConfidence(double threshold);
                IStepConfiguration<TState> OnLowConfidence(Action<IBranchBuilder<TState>> handler);
                IStepConfiguration<TState> Compensate<TCompensation>()
                    where TCompensation : class, IWorkflowStep<TState>;
                IStepConfiguration<TState> Compensate<TCompensation>(WorkflowActionReference inverseAction)
                    where TCompensation : class, IWorkflowStep<TState>;
                IStepConfiguration<TState> Compensate<TCompensation>(TimeSpan timeout)
                    where TCompensation : class, IWorkflowStep<TState>;
                IStepConfiguration<TState> Compensate<TCompensation>(
                    WorkflowActionReference inverseAction,
                    TimeSpan timeout)
                    where TCompensation : class, IWorkflowStep<TState>;
                IStepConfiguration<TState> WithRetry(int maxAttempts);
                IStepConfiguration<TState> WithRetry(int maxAttempts, TimeSpan initialDelay);
                IStepConfiguration<TState> WithTimeout(TimeSpan timeout);
                IStepConfiguration<TState> ValidateState(
                    Expression<Func<TState, bool>> predicate,
                    string errorMessage);
                IStepConfiguration<TState> WithContext(Action<IContextBuilder<TState>> configure);
            }

            file interface IWorkflowBuilder<TState>
                where TState : class, IWorkflowState
            {
                IWorkflowBuilder<TState> StartWith<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> StartWith<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> StartWith<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> StartWith<TStep>(string instanceName, Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Then<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Then<TStep>(string instanceName)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Then(string stepName, StepDelegate<TState> stepDelegate);
                WorkflowDefinition<TState> Finally<TStep>()
                    where TStep : class, IWorkflowStep<TState>;
                WorkflowDefinition<TState> Finally<TStep>(Action<IStepConfiguration<TState>> configure)
                    where TStep : class, IWorkflowStep<TState>;
                IWorkflowBuilder<TState> Branch<TDiscriminator>(
                    Func<TState, TDiscriminator> discriminator,
                    params BranchCase<TState, TDiscriminator>[] cases);
                IWorkflowBuilder<TState> RepeatUntil(
                    Func<TState, bool> condition,
                    string loopName,
                    Action<ILoopBuilder<TState>> body,
                    int maxIterations = 100);
                IWorkflowBuilder<TState> OnFailure(Action<IFailureBuilder<TState>> handler);
                IWorkflowBuilder<TState> AwaitApproval<TApprover>(
                    Action<IApprovalBuilder<TState, TApprover>> configure)
                    where TApprover : class;
                IForkJoinBuilder<TState> Fork(params Action<IForkPathBuilder<TState>>[] paths);
            }

            file interface IDiagnosticForkAnchorStage<TState>
                where TState : class, IWorkflowState
            {
                IDiagnosticForkTriggerStage<TState> Anchor(
                    string anchorStepId,
                    params string[] additionalAnchorStepIds);
            }

            file interface IDiagnosticForkTriggerStage<TState>
                where TState : class, IWorkflowState
            {
                IDiagnosticForkClosure<TState> PermitTrigger(
                    ForkTrigger trigger,
                    string requiredEvidenceField,
                    params string[] additionalEvidenceFields);
            }

            file interface IDiagnosticForkClosure<TState>
                where TState : class, IWorkflowState
            {
                IDiagnosticForkClosure<TState> PermitTrigger(
                    ForkTrigger trigger,
                    string requiredEvidenceField,
                    params string[] additionalEvidenceFields);
                IDiagnosticForkClosure<TState> WithCompensationSeed(string compensationSeedStepId);
                IDiagnosticForkClosure<TState> MaxForks(int maxForks);
            }

            file interface IContextBuilder<TState>
                where TState : class, IWorkflowState
            {
                IContextBuilder<TState> FromState<TValue>(Expression<Func<TState, TValue>> selector);
                IContextBuilder<TState> FromRetrieval<TCollection>(
                    Action<IRetrievalBuilder<TState, TCollection>> configure);
                IContextBuilder<TState> FromLiteral(string literal);
            }

            file interface IRetrievalBuilder<TState, TCollection>
                where TState : class, IWorkflowState
            {
                IRetrievalBuilder<TState, TCollection> Query(Func<TState, string> queryFactory);
                IRetrievalBuilder<TState, TCollection> Query(string queryText);
                IRetrievalBuilder<TState, TCollection> TopK(int count);
                IRetrievalBuilder<TState, TCollection> MinRelevance(decimal threshold);
                IRetrievalBuilder<TState, TCollection> Filter(string key, object value);
                IRetrievalBuilder<TState, TCollection> Filter<TValue>(
                    string key,
                    Func<TState, TValue> valueSelector);
            }
        }
        """;
}
