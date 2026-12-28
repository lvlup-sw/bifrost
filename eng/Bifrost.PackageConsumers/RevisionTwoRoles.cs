// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Text.Json;
using System.Text.Json.Nodes;

namespace Bifrost.PackageConsumers;

internal static class RevisionTwoRoles
{
    private const string Prefix = "LevelUp.Bifrost";
    private sealed record Policy(string[] Uses, string[] Frameworks, string[] Requires, string[] Forbidden);
    private static readonly Dictionary<string, Policy> Policies = new(StringComparer.Ordinal)
    {
        [""] = new([".Contracts"], [], [], ["Npgsql", "Marten", "Wolverine", "Quartz", "ModelContextProtocol", "Microsoft.Extensions.AI"]),
        [".Client"] = new([".Contracts"], [], [], []),
        [".AspNetCore"] = new(["", ".Contracts"], ["Microsoft.AspNetCore.App"], [], ["Npgsql", "Marten", "Wolverine", "Quartz"]),
        [".Durable"] = new(["", ".Contracts"], [], ["Npgsql", "Marten", "WolverineFx.Postgresql"], ["Quartz", "Microsoft.AspNetCore", "ModelContextProtocol"]),
        [".Quartz"] = new([".Durable"], [], ["Quartz"], ["ModelContextProtocol"]),
        [".Knowledge"] = new([], [], ["Npgsql", "Pgvector"], ["Marten", "Wolverine", "Quartz", "ModelContextProtocol"]),
        [".Agents"] = new([""], [], ["Microsoft.Extensions.AI.Abstractions"], ["Npgsql", "Pgvector", "ModelContextProtocol"]),
        [".Mcp"] = new([], [], ["ModelContextProtocol"], ["Npgsql", "Marten", "Wolverine", "Quartz"]),
        [".Testing"] = new([""], [], ["Microsoft.Extensions.TimeProvider.Testing"], ["Npgsql", "Marten", "Wolverine", "Quartz"]),
    };

    internal static string Inspect(string directory)
    {
        var root = Path.GetFullPath(directory);
        var catalog = Read(Path.Combine(root, "packages/runtime-components.json"));
        var runtime = Field(catalog, "runtime").AsObject();
        var framework = Field(catalog, "targetFramework").GetValue<string>();
        var contracts = Field(catalog, "contracts");
        var wire = Field(contracts, "project").GetValue<string>();
        string Absolute(string relative) => Canonical(Path.GetFullPath(relative, root));
        JsonNode Assets(string component) => Read(Path.Combine(Path.GetDirectoryName(Absolute(component))!, "obj/project.assets.json"));

        var owners = new Dictionary<string, string>(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal) { [Absolute(wire)] = Field(contracts, "id").GetValue<string>() };
        foreach (var (id, components) in runtime)
        {
            foreach (var node in (components ?? throw new InvalidDataException($"Missing component list for {id}.")).AsArray())
            {
                var component = (node ?? throw new InvalidDataException("Missing component path.")).GetValue<string>();
                Require(owners.TryAdd(Absolute(component), id), $"{component} has more than one package owner");
            }
        }

        foreach (var node in Field(catalog, "sourceOnly").AsArray())
        {
            var file = Absolute((node ?? throw new InvalidDataException("Missing component path.")).GetValue<string>());
            Require(File.Exists(file) && !owners.ContainsKey(file), $"Invalid source-only component declaration: {file}");
        }

        Require(runtime.Count == Policies.Count && Policies.Keys.All(name => runtime.ContainsKey(Prefix + name)), "Public runtime package roster differs from the supported roles");
        var roles = new SortedDictionary<string, object>(StringComparer.Ordinal);
        foreach (var (suffix, policy) in Policies)
        {
            ProcessPolicies(root, runtime, framework, owners, roles, suffix, policy);
        }

        var contract = Field(Assets(wire), "project");
        Require(!Entries(Field(Field(Field(contract, "restore"), "frameworks"), framework)["projectReferences"]).Any(), "Wire contracts reference a source project");
        Require(Entries(Field(Field(contract, "frameworks"), framework)["dependencies"]).All(p => (string?)p.Value?["suppressParent"] == "All"),
            "Wire contracts have a public package dependency");
        return JsonSerializer.Serialize(roles, new JsonSerializerOptions { WriteIndented = true });

        void ProcessPolicies(
            string? root,
            JsonObject runtime,
            string framework,
            Dictionary<string, string> owners,
            SortedDictionary<string, object> roles,
            string suffix,
            Policy policy)
        {
            var id = Prefix + suffix;
            var packages = new SortedDictionary<string, string>(StringComparer.Ordinal);
            var uses = new SortedSet<string>(StringComparer.Ordinal);
            var frameworks = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var node in runtime[id]!.AsArray())
            {
                var component = (node ?? throw new InvalidDataException("Missing component path.")).GetValue<string>();
                var assets = Assets(component);
                var project = Field(assets, "project");
                var settings = Field(Field(project, "frameworks"), framework);
                var target = Field(Field(assets, "targets"), framework).AsObject();
                var selected = target.Where(pair => Field(pair.Value, "type").GetValue<string>() == "package")
                    .Select(pair => pair.Key.Split('/')).ToDictionary(pair => pair[0], pair => pair[1], StringComparer.Ordinal);
                foreach (var (dependency, options) in Entries(settings["dependencies"]))
                {
                    if ((string?)options?["suppressParent"] == "All")
                    {
                        continue;
                    }

                    var version = selected[dependency];
                    Require(!packages.TryGetValue(dependency, out var old) || old == version, $"{id} selects both {old} and {version} for {dependency}");
                    packages[dependency] = version;
                }

                foreach (var (path, _) in Entries(Field(Field(Field(project, "restore"), "frameworks"), framework)["projectReferences"]))
                {
                    Require(owners.TryGetValue(Absolute(path), out var owner), $"{component} references unowned project {path}");
                    if (!(owner != id))
                    {
                        continue;
                    }

                    uses.Add(owner!);
                }

                frameworks.UnionWith(Entries(settings["frameworkReferences"]).Select(pair => pair.Key));
            }

            frameworks.Remove("Microsoft.NETCore.App");
            Require(uses.SetEquals(policy.Uses.Select(name => Prefix + name)), $"{id} has unexpected component edges.");
            Require(frameworks.SetEquals(policy.Frameworks), $"{id} has unexpected framework references.");
            Require(suffix != ".Client" || packages.Count == 0, "Client may only reference the wire contracts");
            Require(policy.Requires.All(packages.ContainsKey), $"{id} is missing dependencies.");
            foreach (var name in packages.Keys)
            {
                Require(!policy.Forbidden.Any(f => name.StartsWith(f, StringComparison.OrdinalIgnoreCase)), $"{id} unexpectedly depends on {name}");
            }

            roles.Add(id, new { frameworks, packages, uses });
        }
    }

    private static JsonNode Field(JsonNode? node, string name) =>
        node?[name] ?? throw new InvalidDataException($"Missing package catalog field {name}.");

    private static string Canonical(string absolute)
    {
        var current = Path.GetPathRoot(absolute)!;
        foreach (var segment in absolute[current.Length..].Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, segment);
            FileSystemInfo file = Directory.Exists(current) ? new DirectoryInfo(current) : new FileInfo(current);
            if (file.LinkTarget is not null)
            {
                current = file.ResolveLinkTarget(returnFinalTarget: true)?.FullName ?? throw new InvalidDataException($"Broken component link {current}.");
            }
        }

        return current;
    }

    private static IEnumerable<KeyValuePair<string, JsonNode?>> Entries(JsonNode? node) => node?.AsObject() ?? [];
    private static JsonNode Read(string path) => JsonNode.Parse(File.ReadAllBytes(path)) ?? throw new InvalidDataException($"Empty JSON at {path}.");

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }
}
