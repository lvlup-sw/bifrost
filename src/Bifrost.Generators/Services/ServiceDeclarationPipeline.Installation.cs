using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;

using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;

namespace Strategos.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    // Only the unbound template is embedded. Every exported digest and artifact comes from compilation after installation.
    private static void EmitInstallRelativeCompilation(StringBuilder source, CompiledService service,
        Dictionary<(string Key, long Generation), TimeSpan> installationOffsets)
    {
        var template = ServiceCompiler.ReadPortableJson(service.PortableJson, out _)!;
        var schedules = template.Schedules.ToBuilder();
        var assignments = new StringBuilder();
        for (int index = 0; index < schedules.Count; index++)
        {
            var schedule = schedules[index];
            if (!installationOffsets.TryGetValue((schedule.Key, schedule.Generation), out var offset))
            {
                continue;
            }

            schedules[index] = schedule with { Cadence = schedule.Cadence with { At = null } };
            var position = index.ToString(CultureInfo.InvariantCulture);
            assignments.Append("        schedules[").Append(position).Append("] = schedules[").Append(position)
                .Append("] with { Cadence = global::Strategos.Services.CadenceDefinition.Once(installationAnchor.ToUniversalTime().AddTicks(")
                .Append(offset.Ticks.ToString(CultureInfo.InvariantCulture)).Append("L)) };\n");
        }

        var json = JsonSerializer.Serialize(template with { Schedules = schedules.ToImmutable() }, CompilerJsonContext.Default.ServiceDefinition);
        source.Append("    public static global::Strategos.Services.Compilation.CompiledService Compile(global::System.DateTimeOffset installationAnchor)\n    {\n")
            .Append("        var template = global::Strategos.Services.Compilation.ServiceCompiler.ReadPortableJson(")
            .Append(Quoted(json)).Append(", out _)!;\n        var schedules = template.Schedules.ToBuilder();\n").Append(assignments)
            .Append("        return global::Strategos.Services.Compilation.ServiceCompiler.Compile(template with { Schedules = schedules.ToImmutable() }");
    }
}
