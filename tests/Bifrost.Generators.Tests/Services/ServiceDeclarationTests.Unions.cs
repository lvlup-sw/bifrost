// =============================================================================
// <copyright file="ServiceDeclarationTests.Unions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Runtime.Versioning;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string PaymentProgram = """
        using System.Text.Json;
        using System.Text.Json.Serialization;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using Payments;

        var graph = Checkout.CompiledService;
        Bifrost.Contracts.JobHandle<string, PaymentDecision> job = Checkout.Jobs.ChargeV1;
        var table = graph.Transitions.Single();
        var binding = new CheckoutContinuationBindings(OrderJson.Default.Options);
        var success = table.FindEdge("charge", EdgeKind.Success)!;
        var initial = JsonSerializer.SerializeToElement(new Order("1", DateTimeOffset.UnixEpoch,
            new PaymentDecision(new RequiresReview("pending"))), OrderJson.Default.Order);
        using var fixtures = JsonDocument.Parse(File.ReadAllBytes(args[0]));
        foreach (var envelope in fixtures.RootElement.GetProperty("valid").EnumerateArray())
        {
            var state = binding.Invoke(success.Function!, [initial, envelope]);
            var saved = JsonSerializer.Deserialize(state, OrderJson.Default.Order)!;
            var replayed = JsonSerializer.SerializeToElement(saved, OrderJson.Default.Order);
            if (!JsonElement.DeepEquals(state, replayed)) throw new Exception("State changed during replay.");
            var selected = table.SelectBranch("decision", guard => binding.Invoke(guard, [replayed]).GetBoolean());
            var expected = saved.Decision.Value switch
            {
                Authorized => "approved",
                Declined => "refused",
                RequiresReview => "manual",
                _ => throw new Exception("No accepted case."),
            };
            if (selected.Target != expected || table.FindEdge("charge", EdgeKind.Failure)!.Target != "failed")
                throw new Exception("A business decision was routed as an execution failure.");
            Console.WriteLine(graph.Digest + " " + expected + " " + replayed.GetRawText());
        }

        if (args.Length == 2)
        {
            foreach (var line in File.ReadLines(args[1]))
            {
                var parts = line.Split(' ', 3);
                var stored = JsonSerializer.Deserialize(parts[2], OrderJson.Default.Order)!;
                var checkpoint = JsonSerializer.SerializeToElement(stored, OrderJson.Default.Order);
                if (parts[0] != graph.Digest || parts[2] != checkpoint.GetRawText() ||
                    parts[1] != table.SelectBranch("decision", guard => binding.Invoke(guard, [checkpoint]).GetBoolean()).Target)
                    throw new Exception("An exchanged checkpoint changed identity, bytes or route.");
            }
        }

        var retained = fixtures.RootElement.GetProperty("retained").GetProperty("decision");
        var restored = binding.Invoke(success.Function!, [initial, retained]);
        var original = JsonSerializer.Deserialize(restored, OrderJson.Default.Order)!;
        if (original.Decision.Value is not Authorized("auth-42") ||
            table.SelectBranch("decision", guard => binding.Invoke(guard, [restored]).GetBoolean()).Target != "approved")
            throw new Exception("The retained decision did not replay.");

        foreach (var invalid in fixtures.RootElement.GetProperty("invalid").EnumerateArray())
        {
            try
            {
                binding.Invoke(success.Function!, [initial, invalid]);
                throw new Exception("An invalid result reached the reducer.");
            }
            catch (JsonException) { }
        }

        public sealed record Order(string Id, DateTimeOffset Deadline, PaymentDecision Decision, bool RequiresAttention = false);
        public enum Destination { Accept, Decline, Review }

        [JsonSerializable(typeof(Order))]
        [JsonSerializable(typeof(PaymentDecision))]
        [JsonSerializable(typeof(Authorized))]
        [JsonSerializable(typeof(Declined))]
        [JsonSerializable(typeof(RequiresReview))]
        internal sealed partial class OrderJson : JsonSerializerContext;

        [Service("checkout"), IncludesWorkflow<Pay>]
        public static partial class Checkout
        {
            public static Pool Billing { get; } = new("billing");
            public static Job<string, PaymentDecision> Charge { get; } = new("charge", 1)
                { InputSchema = "payment.id.v1", ResultSchema = "payment.decision.v1", Pool = Billing, HandlerKey = "charge" };
        }

        [Workflow("pay", 1, "order.v1")]
        public sealed class Pay : Workflow<Order>
        {
            private static WorkflowPlan<Order> Process =>
            [
                Dispatch(Checkout.Charge, static order => order.Id, static order => order.Deadline,
                    static (order, decision) => order with { Decision = decision },
                    onReviewRequired: static (order, _) => order with { RequiresAttention = true }, ifFailed: Finish("failed")),
            ];

            public override WorkflowPlan<Order> Flow =>
            [
                ..Process,
                Branch("decision", Choose,
                [
                    When(Destination.Accept, "authorized", [Finish("approved")]),
                    When(Destination.Decline, "declined", [Finish("refused")]),
                    When(Destination.Review, "requires-review", [Finish("manual")]),
                ]),
            ];

            private static Destination Choose(Order order) =>
        #if NET11_0_OR_GREATER
                order.Decision switch
        #else
                order.Decision.Value switch
        #endif
                {
                    Authorized => Destination.Accept,
                    Declined => Destination.Decline,
                    RequiresReview => Destination.Review,
        #if NET11_0_OR_GREATER
                    null => (Destination)(-1),
        #else
                    _ => (Destination)(-1),
        #endif
                };
        }
        """;

    [Test]
    public async Task UnionPaymentConsumerPreservesCasesAcrossTargets()
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(root.FullName, "bifrost.slnx")))
        {
            root = root.Parent ?? throw new DirectoryNotFoundException("Cannot find the Bifrost solution.");
        }

        var temp = Directory.CreateTempSubdirectory("payment-workflow-");
        try
        {
            var project = Path.Combine(temp.FullName, "Probe.csproj");
            var program = Path.Combine(temp.FullName, "Program.cs");
            var sample = Path.Combine(root.FullName, "tests", "Bifrost.Contracts.Tests", "PaymentUnionTests.cs");
            var fixture = Path.Combine(root.FullName, "contracts", "tests", "payment-union.json");
            var configuration = (typeof(ServiceDeclarationTests).Assembly.GetCustomAttribute<AssemblyConfigurationAttribute>() ?? throw new InvalidOperationException("Expected non-null value.")).Configuration;
            var hasNet11Outputs = HasBuiltNet11ProductOutputs(root.FullName, configuration);
            var net11TargetLine = hasNet11Outputs
                ? "    <TargetFrameworks Condition=\"$([MSBuild]::VersionGreaterThanOrEquals('$(NETCoreSdkVersion)', '11.0.100'))\">net10.0;net11.0</TargetFrameworks>"
                : string.Empty;
            await File.WriteAllTextAsync(project, $$"""
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <OutputType>Exe</OutputType>
                    <TargetFrameworks>net10.0</TargetFrameworks>
                {{net11TargetLine}}
                    <LangVersion Condition="'$(TargetFramework)' == 'net10.0'">14</LangVersion>
                    <ImplicitUsings>enable</ImplicitUsings>
                    <Nullable>enable</Nullable>
                    <JsonSerializerIsReflectionEnabledByDefault>false</JsonSerializerIsReflectionEnabledByDefault>
                    <DefineConstants>$(DefineConstants);PAYMENT_SAMPLE</DefineConstants>
                    <BifrostServiceRole>Coordinator</BifrostServiceRole>
                  </PropertyGroup>
                  <ItemGroup>
                    <CompilerVisibleProperty Include="BifrostServiceRole" />
                    <Reference Include="$(Repo)/src/Bifrost/bin/$(Configuration)/$(TargetFramework)/Bifrost.dll" />
                    <Reference Include="$(Repo)/src/Bifrost.Contracts/bin/$(Configuration)/$(TargetFramework)/Bifrost.Contracts.dll" />
                    <Reference Include="$(Repo)/src/Bifrost.Platform.Contracts/bin/$(Configuration)/$(TargetFramework)/Bifrost.Platform.Contracts.dll" />
                    <Reference Include="$(RuntimeDepsDir)/BitFaster.Caching.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Cronos.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Hosting.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.DependencyInjection.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Logging.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Configuration.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Diagnostics.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.FileProviders.Abstractions.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Options.dll" />
                    <Reference Include="$(RuntimeDepsDir)/Microsoft.Extensions.Primitives.dll" />
                    <Analyzer Include="$(Repo)/src/Bifrost.Generators/bin/$(Configuration)/netstandard2.0/Bifrost.Generators.dll" />
                    <Analyzer Include="$(Repo)/src/Bifrost.Generators/bin/$(Configuration)/netstandard2.0/Cronos.dll"
                              Condition="Exists('$(Repo)/src/Bifrost.Generators/bin/$(Configuration)/netstandard2.0/Cronos.dll')" />
                  </ItemGroup>
                </Project>
                """);
            await File.WriteAllTextAsync(program, PaymentProgram);
            File.Copy(sample, Path.Combine(temp.FullName, "Cases.cs"));
            var repo = "-p:Repo=" + root.FullName;
            var runtimeDeps = "-p:RuntimeDepsDir=" + AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar);
            var artifacts = "-p:ArtifactsPath=" + Path.Combine(temp.FullName, "artifacts");
            var build = await RunPaymentProbe(root.FullName, "build", project, repo, runtimeDeps, artifacts, "-c", configuration, "--nologo");
            await Assert.That(build.Exit).IsEqualTo(0).Because(build.Text);
            string Binary(string target) => Path.Combine(
                temp.FullName, "artifacts", "bin", "Probe", configuration.ToLowerInvariant() + "_" + target, "Probe.dll");
            await VerifyPaymentReferences(Binary("net10.0"), ".NETCoreApp,Version=v10.0");
            var legacy = await RunPaymentProbe(root.FullName, Binary("net10.0"), fixture);
            await Assert.That(legacy.Exit).IsEqualTo(0).Because(legacy.Text);
            await Assert.That(legacy.Text).Contains(" approved ").And.Contains(" refused ").And.Contains(" manual ");
            var sdk = await RunPaymentProbe(root.FullName, "--version");
            await Assert.That(sdk.Exit).IsEqualTo(0).Because(sdk.Text);
            if (!hasNet11Outputs || sdk.Text.Trim().StartsWith("10.", StringComparison.Ordinal))
            {
                return;
            }

            await VerifyPaymentReferences(Binary("net11.0"), ".NETCoreApp,Version=v11.0");
            var checkpoints = Path.Combine(temp.FullName, "orders.txt");
            await File.WriteAllTextAsync(checkpoints, legacy.Text);
            var native = await RunPaymentProbe(root.FullName, Binary("net11.0"), fixture, checkpoints);
            await Assert.That(native.Exit).IsEqualTo(0).Because(native.Text);
            await Assert.That(native.Text).IsEqualTo(legacy.Text);
            await File.WriteAllTextAsync(checkpoints, native.Text);
            var replay = await RunPaymentProbe(root.FullName, Binary("net10.0"), fixture, checkpoints);
            await Assert.That(replay.Exit).IsEqualTo(0).Because(replay.Text);
            await Assert.That(replay.Text).IsEqualTo(native.Text);
            await File.AppendAllTextAsync(program, """

                public union FieldOnly(Authorized, Declined);
                public sealed record FieldReceipt
                {
                    [JsonInclude] public FieldOnly Decision;
                }

                public union Conditional(Authorized, Declined);
                public union DeepDecision(Authorized, Declined);
                public union SequenceDecision(Authorized, Declined);
                public union MemoryDecision(Authorized, Declined);
                public union NullableDecision(Authorized, Declined);
                public sealed class Expanding<T>
                {
                    public Expanding<List<T>>? More { get; init; }
                }
                public record Link<T>(T Value, Link<T>? Next);
                public union Unversioned(Authorized, Declined);
                public union InheritedDecision(Authorized, Declined);
                [JsonConverter(typeof(string))]
                public union InvalidConverter(Authorized, Declined);
                [JsonConverter(typeof(PaymentConverter))]
                public union WrongTarget(Authorized, Declined);
                public union IgnoredDecision(Authorized, Declined);

                public record BaseOrder
                {
                    public InheritedDecision Inherited { get; init; }
                }

                public sealed record DerivedOrder : BaseOrder;
                [Workflow("audit", 1, "audit.v1")]
                public sealed class Audit : Workflow<DerivedOrder>
                {
                    public override WorkflowPlan<DerivedOrder> Flow => [Delay("wait", TimeSpan.FromDays(1)), Finish("done")];
                }

                public sealed class Receipt
                {
                    public Unversioned Decision { get; init; }
                    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
                    public Conditional Optional { get; init; }
                    public Link<Dictionary<string, DeepDecision[]>>? Chain { get; init; }
                    public IEnumerable<SequenceDecision>? Decisions { get; init; }
                    public ReadOnlyMemory<MemoryDecision> Buffer { get; init; }
                    public NullableDecision? OptionalDecision { get; init; }
                    public Expanding<string>? Unsupported { get; init; }
                    [JsonIgnore, JsonInclude] public IgnoredDecision IgnoredField;
                    public InvalidConverter Invalid { get; init; }
                    public WrongTarget Other { get; init; }
                    [JsonIgnore] public IgnoredDecision Ignored { get; init; }
                    public Receipt? Previous { get; init; }
                }
                """);
            await File.WriteAllTextAsync(program, (await File.ReadAllTextAsync(program))
                .Replace("IncludesWorkflow<Pay>", "IncludesWorkflow<Pay>, IncludesWorkflow<Audit>", StringComparison.Ordinal)
                .Replace("public static Job<string, PaymentDecision> Charge", """
                    public static Job<FieldReceipt, string> Field { get; } = new("field", 1)
                        { Pool = Billing, InputSchema = "field", ResultSchema = "id", HandlerKey = "field" };
                    public static Job<string, Receipt> Bad { get; } = new("bad", 1)
                        { Pool = Billing, InputSchema = "id", ResultSchema = "bad", HandlerKey = "bad" };
                    public static Job<string, PaymentDecision> Charge
                    """, StringComparison.Ordinal));
            foreach (var role in new[] { "Coordinator", "Dispatcher", "Worker" })
            {
                var rejected = await RunPaymentProbe(root.FullName, "build", project, repo, runtimeDeps, artifacts, "-c", configuration,
                    "--no-restore", "-f", "net11.0", "-p:BifrostServiceRole=" + role);
                await Assert.That(rejected.Exit).IsNotEqualTo(0);
                await Assert.That(rejected.Text).Contains("BF119").Because(rejected.Text);
                var diagnostics = RejectedDiagnostics(rejected);
                var messages = string.Join("\n", diagnostics);
                await Assert.That(messages).Contains("'Unversioned'").And.Contains("'InheritedDecision'");
                await Assert.That(messages).Contains("'InvalidConverter'").And.Contains("'WrongTarget'");
                await Assert.That(messages).Contains("'FieldOnly'").And.Contains("'Conditional'").And.Contains("'DeepDecision'");
                await Assert.That(messages).Contains("'SequenceDecision'").And.Contains("'Expanding'");
                await Assert.That(messages).Contains("'MemoryDecision'").And.Contains("'NullableDecision'");
                await Assert.That(messages).DoesNotContain("'IgnoredDecision'");
            }
        }
        finally
        {
            temp.Delete(true);
        }

        static IEnumerable<string> RejectedDiagnostics((int Exit, string Text) rejected)
        {
            var diagnostics = rejected.Text.Split('\n').Where(line => line.Contains("BF119", StringComparison.Ordinal));

            return diagnostics;
        }
    }

    private static async Task VerifyPaymentReferences(string binary, string framework)
    {
        foreach (var name in new[] { "Bifrost", "Bifrost.Contracts", "Bifrost.Platform.Contracts" })
        {
            var path = Path.Combine(Path.GetDirectoryName(binary) ?? throw new InvalidOperationException("Expected non-null value."), name + ".dll");
            using var stream = File.OpenRead(path);
            using var image = new PEReader(stream);
            var metadata = image.GetMetadataReader();
            var attribute = metadata.GetAssemblyDefinition().GetCustomAttributes()
                .Select(metadata.GetCustomAttribute)
                .Single(item => item.Constructor.Kind == HandleKind.MemberReference
                    && metadata.GetMemberReference((MemberReferenceHandle)item.Constructor).Parent is { Kind: HandleKind.TypeReference } parent
                    && metadata.StringComparer.Equals(metadata.GetTypeReference((TypeReferenceHandle)parent).Name, nameof(TargetFrameworkAttribute)));
            var value = metadata.GetBlobReader(attribute.Value);
            await Assert.That(value.ReadUInt16()).IsEqualTo((ushort)1);
            await Assert.That(value.ReadSerializedString()).IsEqualTo(framework).Because(path);
        }
    }

    private static async Task<(int Exit, string Text)> RunPaymentProbe(string root, params string[] args)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = root,
        };
        foreach (var arg in args)
        {
            start.ArgumentList.Add(arg);
        }

        var (exitCode, stdout, stderr) = await Bifrost.Tests.Shared.AsyncResourceStack.RunProcessAsync(
            start,
            TimeSpan.FromMinutes(2));
        return (exitCode, stdout + stderr);
    }

    private static bool HasBuiltNet11ProductOutputs(string root, string configuration) =>
        File.Exists(Path.Combine(root, "src", "Bifrost", "bin", configuration, "net11.0", "Bifrost.dll"))
        && File.Exists(Path.Combine(root, "src", "Bifrost.Contracts", "bin", configuration, "net11.0", "Bifrost.Contracts.dll"))
        && File.Exists(Path.Combine(root, "src", "Bifrost.Platform.Contracts", "bin", configuration, "net11.0", "Bifrost.Platform.Contracts.dll"));
}
