using System.Text.Json;
using Bifrost.Services.Compilation;

namespace Bifrost.ImperativeProbe;

internal static class TraceComparison
{
    internal static string Artifacts(CompiledService service) =>
        JsonSerializer.Serialize(new
        {
            service.Digest,
            service.PortableJson,
            Tables = service.Transitions.Select(table => new
            {
                table.Key,
                table.Entry,
                table.StateSchema,
                Nodes = table.Nodes.OrderBy(pair => pair.Key, StringComparer.Ordinal),
            }),
            Coordinator = RoleArtifacts.Write(service.Coordinator),
            Dispatcher = RoleArtifacts.Write(service.Dispatcher),
            Worker = RoleArtifacts.Write(service.Worker),
            service.Coordinator.Bindings,
        });

    // Source locations retain their original line and column. Only the absolute
    // test output directory varies between builds. No graph or binding ID changes.
    internal static string NormalizeMap(string raw) =>
        raw.Replace(JsonEncodedText.Encode(AppContext.BaseDirectory).ToString(), "", StringComparison.Ordinal);

    internal static void Save(string name, string raw, string? normalized = null)
    {
        var directory = Environment.GetEnvironmentVariable("BIFROST_PROBE_EVIDENCE") ??
            Path.Combine(AppContext.BaseDirectory, "TestResults", "Probe");
        Directory.CreateDirectory(directory);
        File.WriteAllText(Path.Combine(directory, name + ".raw.json"), raw);
        File.WriteAllText(Path.Combine(directory, name + ".normalized.json"), normalized ?? raw);
    }
}
