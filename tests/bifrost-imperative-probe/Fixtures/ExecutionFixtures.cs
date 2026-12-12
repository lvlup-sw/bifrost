using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.ImperativeProbe;

/// <summary>Identical business inputs, codecs and deadlines for the two declaration forms.</summary>
internal static class ExecutionFixtures
{
    internal const string Grant = "billing.review";
    internal const string Actor = "reviewer";
    internal const string Tenant = "tenant-test";
    internal const int Amount = 50;

    // Local virtual time starts here. PostgreSQL uses the database clock. The durable
    // fixture makes cursors due only after asserting the real scheduled durations.
    internal static DateTimeOffset Start { get; } = new(2090, 1, 1, 0, 0, 0, TimeSpan.Zero);
    internal static DateTimeOffset Deadline => Start.AddDays(4);
    internal static Invoice Issued => new(Amount, Deadline);
    internal static Receipt Sent => new("message-42");
    internal static Order Open => new(42, Deadline, new Payment(new Review("pending")), "open");
    internal static WorkflowSignal Signal => new() { Name = "payment", DeliveryKey = "payment-1", PayloadSchema = "durable.value" };
    internal static JsonTypeInfo<T> Metadata<T>() => (JsonTypeInfo<T>)JsonSerializerOptions.Web.GetTypeInfo(typeof(T));
    internal static JsonElement Json<T>(T value) => JsonSerializer.SerializeToElement(value, Metadata<T>());
}

/// <summary>Capture every binding invocation, including speculative validation before a commit.</summary>
internal sealed class ObservedBindings(IContinuationBindings bindings) : IContinuationBindings
{
    internal List<BindingCall> Calls { get; } = [];

    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args)
    {
        var result = bindings.Invoke(binding, args);
        Calls.Add(new(binding.Id, [.. args.Select(arg => arg.Clone())], result.Clone()));
        return result;
    }
}

internal sealed record BindingCall(string Id, ImmutableArray<JsonElement> Inputs, JsonElement Result);
