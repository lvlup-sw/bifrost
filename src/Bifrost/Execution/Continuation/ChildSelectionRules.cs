using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Services;

namespace Bifrost.Execution.Continuation;

internal static class ChildSelectionRules
{
    internal static Guid Id(Guid occurrence, string key) =>
        new(SHA256.HashData(Encoding.UTF8.GetBytes($"first-child.v1:{occurrence:N}:{key}")).AsSpan(0, 16));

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

    internal static JsonElement Fold(IContinuationBindings bindings, SubworkflowDefinition link, JsonElement state,
        ChildCompletion<JsonElement> outcome)
    {
        if (outcome.Outcome is not (EdgeKind.Success or EdgeKind.Cancelled or EdgeKind.Failure))
        {
            throw new InvalidOperationException("A child wait requires a final success, cancellation or failure.");
        }

        var payload = JsonSerializer.SerializeToElement(outcome, ContinuationJsonContext.Default.ChildCompletion);
        return bindings.Invoke(link.Completion, [state, payload]).Clone();
    }
}
