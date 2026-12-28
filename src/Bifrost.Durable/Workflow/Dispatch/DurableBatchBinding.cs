
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Projects independently submitted items into bounded, activation-specific batches.</summary>
public sealed class DurableBatchBinding
{
    private readonly JobKeyV1 job;
    private readonly string input;
    private readonly Action<BatchPolicy> validate;
    private readonly DurableInputProjection<string> select;

    private DurableBatchBinding(JobKeyV1 job, string input, string result, Action<BatchPolicy> validate,
        DurableInputProjection<string> select, int pending, int pendingPerKey)
    {
        this.job = job;
        this.input = input;
        this.Result = result;
        this.validate = validate;
        this.select = select;
        this.Pending = pending;
        this.PendingPerKey = pendingPerKey;
    }

    internal int Pending { get; }
    internal int PendingPerKey { get; }
    internal string Result { get; }

    /// <summary>Binds the generated item contract to a pure, versioned key projection and host limits.</summary>
    public static DurableBatchBinding Create<T, TResult>(JobHandle<T, TResult> job, BatchBinding<T> binding)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(binding);
        return new(job.Key, job.InputSchema, job.ResultSchema, binding.Validate,
            DurableInputProjection<string>.Create(binding.Input, binding.Select, requireMember: true),
            binding.Pending, binding.PendingPerKey);
    }

    internal void Validate(BatchPolicy policy, string service, VersionedKey key, string inputSchema)
    {
        if (job != new JobKeyV1(service, key.Name, key.Version) || inputSchema != input)
            throw new ArgumentException("Batch binding must belong to the declared service, job, version and input contract.");
        this.validate(policy);
    }

    internal string Select(byte[] bytes) => this.select.Read(bytes);
}
