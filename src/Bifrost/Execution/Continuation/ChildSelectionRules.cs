using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Services;

namespace Bifrost.Execution.Continuation;

internal static class ChildSelectionRules
{
    internal static Guid Id(Guid occurrence, string key) =>
        Utf8Sha256.DeterministicGuid($"first-child.v1:{occurrence:N}:{key}");

    internal static ChildSelection<JsonElement> Read(JsonElement value, IEnumerable<string> owned, int limit)
    {
        var plan = value.Deserialize(ContinuationJsonContext.Default.ChildSelection);
        var keys = owned.ToHashSet(StringComparer.Ordinal);
        if (plan is null || plan.Starts.IsDefault || plan.Eligible.IsDefault || limit is < 1 or > 128 ||
            plan.Starts.Length > limit - keys.Count || plan.Eligible.Length > limit)
        {
            throw new InvalidOperationException("Child selection requires bounded starts and eligible keys within MaxOutstanding.");
        }

        foreach (var start in plan.Starts)
        {
            if (start is null || string.IsNullOrWhiteSpace(start.Key) || start.Key.Length > 128 ||
                start.Input.ValueKind == JsonValueKind.Undefined || !keys.Add(start.Key))
            {
                throw new InvalidOperationException("Child starts require distinct, nonempty keys and defined input.");
            }
        }

        if (plan.Complete ? keys.Count != 0 || !plan.Eligible.IsEmpty : plan.Eligible.IsEmpty)
        {
            throw new InvalidOperationException("A parent must select an eligible child or explicitly complete after draining all children.");
        }

        foreach (var key in plan.Eligible)
        {
            if (!keys.Remove(key))
            {
                throw new InvalidOperationException("Each eligible child must be owned by this wait and selected only once.");
            }
        }

        return plan;
    }

    internal static WorkflowCodeOutcome<ChildSelection<JsonElement>> TryRead(
        IContinuationBindings bindings,
        BindingReference input,
        JsonElement state,
        IEnumerable<string> owned,
        int limit) =>
        WorkflowCodeGateway.Invoke(bindings, input, [state], "child-input").Match(
            (Owned: owned, Limit: limit, Id: input.Id),
            static (ctx, value) => WorkflowCodeGateway.Run(
                (Value: value, ctx.Owned, ctx.Limit),
                static s => Read(s.Value, s.Owned, s.Limit),
                "child-input",
                ctx.Id),
            static (_, failure) => WorkflowCodeOutcome<ChildSelection<JsonElement>>.Failed(failure));

    internal static WorkflowCodeOutcome<JsonElement> TryFold(
        IContinuationBindings bindings,
        SubworkflowDefinition link,
        JsonElement state,
        ChildCompletion<JsonElement> outcome)
    {
        if (outcome.Outcome is not (EdgeKind.Success or EdgeKind.Cancelled or EdgeKind.Failure))
        {
            return WorkflowCodeOutcome<JsonElement>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("A child wait requires a final success, cancellation or failure."),
                "child-completion",
                link.Completion.Id));
        }

        var payload = JsonSerializer.SerializeToElement(outcome, ContinuationJsonContext.Default.ChildCompletion);
        return WorkflowCodeGateway.InvokeCloned(bindings, link.Completion, [state, payload], "child-completion");
    }

    internal static JsonElement Fold(IContinuationBindings bindings, SubworkflowDefinition link, JsonElement state,
        ChildCompletion<JsonElement> outcome) =>
        TryFold(bindings, link, state, outcome).Match(
            static value => value,
            static failure =>
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure.Exception).Throw();
                return default;
            });
}
