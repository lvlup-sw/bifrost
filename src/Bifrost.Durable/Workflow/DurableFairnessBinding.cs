using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>Binds a compiled dispatcher fairness projection to the original durable input codec.</summary>
public sealed class DurableFairnessBinding
{
    private readonly KeyProjection projection;
    private readonly string schema;

    private DurableFairnessBinding(string graphDigest, string pool, string bindingId, string schema, KeyProjection projection) =>
        (this.GraphDigest, this.Pool, this.BindingId, this.schema, this.projection) = (graphDigest, pool, bindingId, schema, projection);

    private delegate string KeyProjection(ReadOnlySpan<byte> json);

    internal string GraphDigest { get; }

    internal string Pool { get; }

    internal string BindingId { get; }

    /// <summary>Registers the pure projection and typed codec for one exact dispatcher graph and logical pool.</summary>
    public static DurableFairnessBinding Create<T>(string graphDigest, string pool, string binding,
        Schema<T> input, JsonTypeInfo<T> serializer, Func<T, string> select)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        _ = new OperationKey(pool);
        _ = new OperationKey(binding);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(select);
        return new(graphDigest, pool, binding, input.Id, json => select(JsonSerializer.Deserialize(json, serializer)!));
    }

    internal bool Matches(BindingReference contract, string jobInput) => contract.Id == this.BindingId &&
        contract.OutputSchema == PlatformSchemas.FairnessKey &&
        contract.InputSchemas is [var input] && input == this.schema && input == jobInput;

    internal string Select(ReadOnlySpan<byte> json)
    {
        string key = this.projection(json);
        if (key is null || key.Contains('\0') || Encoding.UTF8.GetByteCount(key) > 512)
        {
            throw new InvalidOperationException("The fairness projection must return a bounded key without NUL characters.");
        }

        return key;
    }
}
