using Strategos.Services.Compilation;

var json = await File.ReadAllTextAsync(args.Single());
var expected = ServiceCompiler.CompileJson(json).Service!;
var authored = Assurance.CompiledService;
var artifact = Strategos.Generated.ServiceCatalog.For("pr-assurance");
if (authored.PortableJson != expected.PortableJson || artifact.GraphDigest != expected.Digest ||
    artifact.ManifestJson != RoleArtifacts.Write(expected.Coordinator) ||
    artifact.RequirementsJson != RoleArtifacts.Write(RoleArtifacts.Requirements(expected.Coordinator)) ||
    Assurance.Workflows.RepairFindingV1.Workflow != "repair-finding")
{
    throw new InvalidOperationException("Installed route declarations diverged from the portable Assurance contract.");
}

Console.WriteLine($"Installed review and repair definitions verified: {artifact.GraphDigest}");
