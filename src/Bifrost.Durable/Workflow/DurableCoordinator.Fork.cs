using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Identifies a declared arm within one structured fork visit.</summary>
public sealed record WorkflowForkArmAddress(Guid Fork, int Index);

/// <summary>The saved cursor and terminal facts of one arm.</summary>
public sealed record WorkflowForkArmState(
    string Label, JsonElement State, ImmutableDictionary<string, int> Iterations,
    string? Node, Guid? Cursor, Guid? Invocation, string? Terminal, string? End = null);

public sealed partial class DurableCoordinator
{
    private const int MaxPooledJoinBufferCapacity = 64 * 1024;
    private static readonly ConditionalWeakTable<WorkflowTransitionTable, ConcurrentDictionary<string, WorkflowForkPlan?>> ForkPlans = new();

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? joinMergeBuffer;

    [ThreadStatic]
    private static Utf8JsonWriter? joinMergeWriter;

    internal static WorkflowForkPlan? FindCachedFork(WorkflowTransitionTable table, string node)
    {
        var plans = ForkPlans.GetValue(table, static _ => new ConcurrentDictionary<string, WorkflowForkPlan?>(StringComparer.Ordinal));
        return plans.TryGetValue(node, out var plan)
            ? plan
            : plans.GetOrAdd(node, static (key, source) => source.FindFork(key), table);
    }

    internal static JsonElement InvokeJoinMerge(
        IContinuationBindings bindings,
        BindingReference merge,
        JsonElement seed,
        ImmutableArray<WorkflowForkArmState> arms)
    {
        var buffer = joinMergeBuffer;
        if (buffer is null)
        {
            buffer = new ArrayBufferWriter<byte>(512);
        }
        else
        {
            joinMergeBuffer = null;
            buffer.Clear();
        }

        var writer = joinMergeWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { SkipValidation = true });
        }
        else
        {
            joinMergeWriter = null;
            writer.Reset(buffer);
        }

        try
        {
            writer.WriteStartArray();
            foreach (var arm in arms)
            {
                writer.WriteStartObject();
                writer.WriteString("arm"u8, arm.Label);
                writer.WriteString("outcome"u8, arm.Terminal);
                writer.WritePropertyName("state"u8);
                writer.WriteRawValue(JsonMarshal.GetRawUtf8Value(arm.State), skipInputValidation: true);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.Flush();

            using var valuesDoc = JsonDocument.Parse(buffer.WrittenMemory);
            return bindings.Invoke(merge, [seed, valuesDoc.RootElement]).Clone();
        }
        finally
        {
            writer.Reset(Stream.Null);
            joinMergeWriter = writer;
            if (buffer.Capacity <= MaxPooledJoinBufferCapacity)
            {
                buffer.Clear();
                joinMergeBuffer = buffer;
            }
        }
    }

    internal static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success or EdgeKind.Signaled => "succeeded",
        EdgeKind.Failure or EdgeKind.TimedOut => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException("The fork received a non-outcome edge."),
    };
}
