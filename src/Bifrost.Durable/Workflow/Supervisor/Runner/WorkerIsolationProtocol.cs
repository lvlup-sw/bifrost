using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>The portable contract between an isolation backend and the worker image it starts.</summary>
/// <remarks>
/// A backend writes the request to <see cref="RequestPath"/> with <see cref="Request"/> and reads the worker's result from
/// <see cref="ResultPath"/>. Every backend uses the same paths and bytes, so one worker image runs on any backend. The type
/// information is the trusted runner's wire contract: camel case, string enums, and no unknown members.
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

    /// <summary>The environment variable that names the request file.</summary>
    public const string RequestVariable = "BIFROST_REQUEST";

    /// <summary>The environment variable that names the result file.</summary>
    public const string ResultVariable = "BIFROST_RESULT";

    /// <summary>The JSON contract of the request that a backend gives to the worker.</summary>
    public static JsonTypeInfo<IsolatedWorkerRequest> Request => SupervisorWireContext.Default.IsolatedWorkerRequest;

    /// <summary>The JSON contract of an observation that a runner reports.</summary>
    public static JsonTypeInfo<IsolatedWorkerObservation> Observation => SupervisorWireContext.Default.IsolatedWorkerObservation;
}
