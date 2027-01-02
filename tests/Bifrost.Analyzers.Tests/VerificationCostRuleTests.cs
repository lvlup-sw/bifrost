// =============================================================================
// <copyright file="VerificationCostRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Unit tests for BFI035 (U-24) and tightened BFI013 (WebApplication.StopAsync).</summary>
public sealed class VerificationCostRuleTests
{
    private static string VerificationScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi035,
        """
        "owners": ["Fixture.Verification.DeclaredOwner"],
        "entryPoint": "InMemoryCompilationHost or a declared verification owner"
        """);

    private static string DeterminismScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi013,
        """
        "owners": [],
        "entryPoint": "AsyncResourceStack"
        """);

    [Test]
    public async Task RejectsRawCSharpCompilationCreateOutsideInMemoryCompilationHostAndOwners()
    {
        const string source = """
            namespace Microsoft.CodeAnalysis.CSharp
            {
                public sealed class CSharpCompilation
                {
                    public static CSharpCompilation Create(string assemblyName) => new();
                    public static CSharpCompilation CreateScriptCompilation(string assemblyName) => new();
                }
            }

            namespace Bifrost.Tests.Shared
            {
                using Microsoft.CodeAnalysis.CSharp;

                internal static class InMemoryCompilationHost
                {
                    public static CSharpCompilation Seed() => CSharpCompilation.Create("Seed");
                }
            }

            namespace Fixture.Verification
            {
                using Microsoft.CodeAnalysis.CSharp;

                public sealed class DeclaredOwner
                {
                    public CSharpCompilation Build() => CSharpCompilation.Create("Owned");
                }

                public sealed class RogueTest
                {
                    public CSharpCompilation BadCreate() => CSharpCompilation.Create("Bad");

                    public CSharpCompilation BadScript() => CSharpCompilation.CreateScriptCompilation("BadScript");
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, VerificationScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi035, BfiCatalog.Bfi035]);
    }

    [Test]
    public async Task RejectsUnownedNestedDotnetBuildSubcommandsWhileAllowingDllExecAndDeclaredOwners()
    {
        const string source = """
            using System.Diagnostics;

            namespace Fixture.Verification
            {
                public static class Runner
                {
                    public static void Exec(string file, string args) { }
                    public static void ExecArray(string file, string[] args) { }
                }

                public sealed class DeclaredOwner
                {
                    public ProcessStartInfo OwnedBuild() => new("dotnet", "build Probe.csproj");

                    public void OwnedCli() => Runner.Exec("dotnet", "msbuild Probe.csproj");
                }

                public sealed class RogueTest
                {
                    public ProcessStartInfo BadCtor() => new("dotnet", "build Probe.csproj");

                    public ProcessStartInfo BadInitArgs() => new() { FileName = "dotnet", Arguments = "pack Foo.csproj" };

                    public ProcessStartInfo BadInitList() => new("dotnet") { ArgumentList = { "test", "Foo.csproj" } };

                    public void BadHelper() => Runner.Exec("dotnet", "publish App.csproj");

                    public void BadHelperArray() => Runner.ExecArray("dotnet", ["run", "--project", "App.csproj"]);

                    public ProcessStartInfo AllowedDll() => new("dotnet", "/tmp/Worker.dll --port 5000");

                    public void AllowedVersion() => Runner.Exec("dotnet", "--version");
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, VerificationScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi035,
            BfiCatalog.Bfi035,
            BfiCatalog.Bfi035,
            BfiCatalog.Bfi035,
            BfiCatalog.Bfi035,
        ]);
    }

    [Test]
    public async Task TightenedBfi013RejectsRawWebApplicationStopAsyncAndAllowsAsyncResourceStackAndGenericHost()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;

            namespace Microsoft.Extensions.Hosting
            {
                public interface IHost
                {
                    Task StopAsync(CancellationToken cancellationToken = default);
                }

                public static class HostingAbstractionsHostExtensions
                {
                    public static Task StopAsync(this IHost host, CancellationToken cancellationToken = default) => Task.CompletedTask;
                }
            }

            namespace Microsoft.AspNetCore.Builder
            {
                using Microsoft.Extensions.Hosting;

                public sealed class WebApplication : IHost
                {
                    public Task StopAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
                }
            }

            namespace Bifrost.Tests.Shared
            {
                using Microsoft.AspNetCore.Builder;

                internal sealed class AsyncResourceStack
                {
                    public static Task StopWebApplicationAsync(WebApplication app) => app.StopAsync();
                }
            }

            namespace Fixture.Tests
            {
                using Microsoft.AspNetCore.Builder;
                using Microsoft.Extensions.Hosting;

                public sealed class HostShutdownSamples
                {
                    public Task BadDirect(WebApplication app) => app.StopAsync();

                    public Task BadCastToInterface(WebApplication app) => ((IHost)app).StopAsync();

                    public Task AllowedGenericHost(IHost host) => host.StopAsync();
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DeterminismScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi013, BfiCatalog.Bfi013]);
    }
}
