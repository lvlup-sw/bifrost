namespace Bifrost.Diagnostics;

/// <summary>
/// The one list of every meter and activity source name Bifrost creates. Core publishes it as <c>BifrostTelemetry</c>, and the
/// Aspire integration compiles the same file, so neither can drift; an architecture test refuses a name created under src/ that
/// is missing here.
/// </summary>
internal static class BifrostTelemetryNames
{
    /// <summary>The meters, comma separated.</summary>
    internal const string Meters = "Bifrost.Execution,Bifrost.Dispatch.PostgreSql,Bifrost.Durable,Bifrost.Scheduling,Bifrost.Steps";

    /// <summary>The activity sources, comma separated.</summary>
    internal const string ActivitySources = "Bifrost.AspNetCore,Bifrost.Client,Bifrost.Durable,Bifrost.Durable.Producer,Bifrost.Agents.AgentFramework,Bifrost.Steps,Bifrost.Server,Bifrost.Server.Sdk";
}
