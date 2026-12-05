using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>Pins trusted per-submission limits from a declared standalone job and its typed input.</summary>
public sealed class DurableSubmissionBinding
{
    private delegate StandaloneSubmissionPolicy Projection(ReadOnlySpan<byte> input);
    private readonly Projection projection;
    private readonly string inputSchema;
    private readonly string service;

    private DurableSubmissionBinding(string graphDigest, JobKeyV1 job, string input, string result, Projection projection)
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
    public static DurableSubmissionBinding Create<T, TResult>(string graphDigest, JobHandle<T, TResult> job,
        JsonTypeInfo<T> codec, Func<T, StandaloneSubmissionPolicy> select)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(codec);
        ArgumentNullException.ThrowIfNull(select);
        return new(graphDigest, job.Key, job.InputSchema, job.ResultSchema, input => select(JsonSerializer.Deserialize(input, codec)!));
    }

    internal StandaloneSubmissionPolicy Select(ReadOnlySpan<byte> input) => projection(input);
}

/// <summary>Trusted standalone admission cutoff, first grant instant, work class and optional authored failure ceiling.</summary>
public sealed record StandaloneSubmissionPolicy(DateTimeOffset? Deadline, DateTimeOffset? NotBefore,
    WorkflowWorkClass WorkClass, int? MaximumFailures = null, bool ReplayExpiredClaims = false)
{
    internal bool IsValid(RetryPolicy? retry) =>
        Enum.IsDefined(WorkClass) && !(NotBefore?.UtcTicks > DateTimeOffset.MaxValue.Ticks - 9) &&
        !(Deadline?.UtcTicks > DateTimeOffset.MaxValue.Ticks - 9) &&
        (MaximumFailures is not { } maximum || (maximum >= 1 && maximum <= (retry?.MaxAttempts ?? 1)));
}
