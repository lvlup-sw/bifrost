using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>Structured non-success outcome that an isolated worker writes to <see cref="WorkerIsolationProtocol.OutcomePath"/>.</summary>
public enum IsolatedWorkerOutcomeKind
{
    /// <summary>The handler deferred execution without spending an attempt; retry at <see cref="IsolatedWorkerOutcome.RetryAt"/>.</summary>
    Deferred,

    /// <summary>The handler failed permanently; another attempt cannot fix it.</summary>
    FinalFailure,
}

/// <summary>The outcome payload that an isolated worker writes to <see cref="WorkerIsolationProtocol.OutcomePath"/> when deferring or failing permanently.</summary>
/// <param name="Kind">Whether the worker deferred or failed permanently.</param>
/// <param name="RetryAt">For <see cref="IsolatedWorkerOutcomeKind.Deferred"/>, the UTC time at which the supervisor may retry.</param>
/// <param name="Reason">An optional operator-readable reason for the deferral or final failure.</param>
public sealed record IsolatedWorkerOutcome(
    [property: JsonRequired, JsonIgnore(Condition = JsonIgnoreCondition.Never)] IsolatedWorkerOutcomeKind Kind,
    DateTimeOffset? RetryAt = null,
    string? Reason = null);

/// <summary>The portable contract between an isolation backend and the worker image it starts.</summary>
/// <remarks>
/// A backend writes the request to <see cref="RequestPath"/> with <see cref="Request"/> and reads the worker's result from
/// <see cref="ResultPath"/>, or a structured non-success outcome from <see cref="OutcomePath"/> with <see cref="Outcome"/>.
/// Every backend uses the same paths and bytes, so one worker image runs on any backend. The type information is the trusted
/// runner's wire contract: camel case, string enums, and no unknown members.
/// </remarks>
public static class WorkerIsolationProtocol
{
    /// <summary>The directory inside the worker that holds the request and the result.</summary>
    public const string WorkDirectory = "/bifrost";

    /// <summary>The request file that the worker reads.</summary>
    public const string RequestPath = "/bifrost/request.json";

    /// <summary>The directory that the worker writes its result to.</summary>
    public const string OutputDirectory = "/bifrost/out";

    /// <summary>The result file that the worker writes. Exit code 0 with this file is a success.</summary>
    public const string ResultPath = "/bifrost/out/result.json";

    /// <summary>The optional outcome file that a worker writes before exiting nonzero to report a deferral or final failure.</summary>
    public const string OutcomePath = "/bifrost/out/outcome.json";

    /// <summary>The environment variable that names the request file.</summary>
    public const string RequestVariable = "BIFROST_REQUEST";

    /// <summary>The environment variable that names the result file.</summary>
    public const string ResultVariable = "BIFROST_RESULT";

    /// <summary>The environment variable that names the non-success outcome file.</summary>
    public const string OutcomeVariable = "BIFROST_OUTCOME";

    /// <summary>The JSON contract of the request that a backend gives to the worker.</summary>
    public static JsonTypeInfo<IsolatedWorkerRequest> Request => SupervisorWireContext.Default.IsolatedWorkerRequest;

    /// <summary>The JSON contract of an observation that a runner reports.</summary>
    public static JsonTypeInfo<IsolatedWorkerObservation> Observation => SupervisorWireContext.Default.IsolatedWorkerObservation;

    /// <summary>The JSON contract of a structured non-success outcome that a worker writes to <see cref="OutcomePath"/>.</summary>
    public static JsonTypeInfo<IsolatedWorkerOutcome> Outcome => SupervisorWireContext.Default.IsolatedWorkerOutcome;
}
