using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Core;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Selects an external lifetime and dependency reservation mode from a job's submitted typed input.</summary>
public sealed class DurableExternalWorkBinding
{
    private readonly DurableInputProjection<DispatchExternalWorkOptions?> projection;
    private readonly string inputSchema;
    private readonly string service;

    private DurableExternalWorkBinding(string graphDigest, JobKeyV1 job, string input, string result, DurableInputProjection<DispatchExternalWorkOptions?> projection)
    {
        GraphDigest = graphDigest;
        Job = new(job.Job, checked((int)job.Version));
        service = job.Service;
        inputSchema = input;
        ResultSchema = result;
        this.projection = projection;
    }

    internal string GraphDigest { get; }

    internal VersionedKey Job { get; }

    internal string ResultSchema { get; }

    internal bool Matches(string serviceKey, string input) => service == serviceKey && inputSchema == input;

    /// <summary>Binds a trusted pure selector to an exact graph, generated versioned job and its input codec.</summary>
    public static DurableExternalWorkBinding Create<T, TResult>(string graphDigest, JobHandle<T, TResult> job,
        JsonTypeInfo<T> codec, Func<T, DispatchExternalWorkOptions?> select)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(codec);
        ArgumentNullException.ThrowIfNull(select);
        return new(graphDigest, job.Key, job.InputSchema, job.ResultSchema,
            DurableInputProjection<DispatchExternalWorkOptions?>.Create(codec, select));
    }

    internal DispatchExternalWorkOptions? Select(ReadOnlySpan<byte> input) => projection.Read(input);
}
