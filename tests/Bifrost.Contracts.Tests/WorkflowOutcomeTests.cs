using System.Diagnostics;

namespace Bifrost.Contracts.Tests;

public sealed class WorkflowOutcomeTests
{
    private const string Consumer = """
        using Bifrost.Contracts;
        using Result = Bifrost.Contracts.WorkflowCompletion<int>;

        var receipt = new WorkflowStartReceipt("tenant", "scope", 5, "orders", "order", 2, "digest", "activation");
        var accepted = new ApplicationResult(new WorkflowStartResult.Accepted(receipt, true), "plugin");
        var rejected = new ApplicationResult(new WorkflowStartResult.Rejected(JobStartFailure.Conflict), "plugin");
        WorkflowStartResult legacy = new Plugin(accepted.Inner);
        if (legacy is not Plugin { Inner: WorkflowStartResult.Accepted(_, true) }
            || ReadPlugin(legacy) != "external")
            return 1;

        #if NET11_0_OR_GREATER
        try
        {
            Start(legacy);
            return 2;
        }
        catch (System.Runtime.CompilerServices.SwitchExpressionException error) when (ReferenceEquals(error.UnmatchedValue, legacy))
        {
        }
        #endif
        return Start(accepted.Inner) == "scope" && Start(rejected.Inner) == "Conflict"
            && End(new Result.Succeeded(1)) == 1
            && End(new Result.Failed(2, "timeout")) == 2
            && End(new Result.Cancelled(3)) == 3
            && End(new Result.Superseded(4)) == 4 ? 0 : 3;

        static string ReadPlugin(WorkflowStartResult result) => result switch
        {
            WorkflowStartResult.Accepted => "accepted",
            WorkflowStartResult.Rejected => "rejected",
            _ => "external",
        };

        static string Start(WorkflowStartResult result) => result switch
        {
            WorkflowStartResult.Accepted(var receipt, _) => receipt.Scope,
            WorkflowStartResult.Rejected(var reason) => reason.ToString(),
        #if NET10_0
            _ => throw new System.InvalidOperationException(),
        #endif
        };

        static int End(Result result) => result switch
        {
            Result.Succeeded(var state) => state,
            Result.Failed(var state, _) => state,
            Result.Cancelled(var state) => state,
            Result.Superseded(var state) => state,
        #if NET10_0
            _ => throw new System.InvalidOperationException(),
        #endif
        };

        public sealed record ApplicationResult(WorkflowStartResult Inner, string Origin);
        """;

    [Test]
    public async Task AdmissionPreservesReceiptAndRejectionDetails()
    {
        var receipt = new WorkflowStartReceipt("tenant", "scope", 5, "orders", "order", 2, "digest", "activation");
        var start = new WorkflowStartResult.Accepted(receipt, false);
        var replay = start with { Replayed = true };
        await Assert.That(replay.Receipt).IsEqualTo(receipt);
        await Assert.That(replay.Receipt.FirstInvocation).IsNull();
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(start.Replayed).IsFalse();
        foreach (var reason in Enum.GetValues<JobStartFailure>())
        {
            WorkflowStartResult refusal = new WorkflowStartResult.Rejected(reason);
            await Assert.That(refusal is WorkflowStartResult.Rejected(var reported) && reported == reason).IsTrue();
        }
    }

    [Test]
    public async Task TerminalCasesExposeOnlyCommittedStateAndAreSeparateFromAdmission()
    {
        await Assert.That(typeof(WorkflowStartResult).IsAssignableFrom(typeof(WorkflowCompletion<int>))).IsFalse();
        WorkflowCompletion<int>[] results =
        [
            new WorkflowCompletion<int>.Succeeded(1),
            new WorkflowCompletion<int>.Failed(2, "timeout"),
            new WorkflowCompletion<int>.Cancelled(3),
            new WorkflowCompletion<int>.Superseded(4),
        ];
        foreach (var result in results)
        {
            var expected = result switch
            {
                WorkflowCompletion<int>.Succeeded => 1,
                WorkflowCompletion<int>.Failed { Code: "timeout" } => 2,
                WorkflowCompletion<int>.Cancelled => 3,
                WorkflowCompletion<int>.Superseded => 4,
                _ => throw new InvalidOperationException("Unknown workflow completion."),
            };
            await Assert.That(result.State).IsEqualTo(expected);
        }
    }

    [Test]
    public async Task ReleasedPluginAndRecompiledConsumerRespectEachTargetOutcomeContract()
    {
        await VerifyConsumerAsync("net10.0");
        var sdk = await DotnetAsync("--version");
        await Assert.That(sdk.ExitCode).IsEqualTo(0).Because(sdk.Output);
        if (!sdk.Output.Trim().StartsWith("10.", StringComparison.Ordinal)
            || !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("CI"))
            || !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("BUILDKITE")))
        {
            await VerifyConsumerAsync("net11.0");
        }
    }

    private static async Task VerifyConsumerAsync(string target)
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-outcomes-");
        try
        {
            await BuildReleasedPluginAsync(directory, target);
            var app = directory.CreateSubdirectory("App");
            var project = Path.Combine(app.FullName, "Consumer.csproj");
            var source = Path.Combine(app.FullName, "Program.cs");
            await File.WriteAllTextAsync(project, $"""
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <OutputType>Exe</OutputType>
                    <TargetFramework>{target}</TargetFramework>
                    <Nullable>enable</Nullable>
                    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
                  </PropertyGroup>
                  <ItemGroup>
                    <ProjectReference Include="$(ContractsProject)" />
                    <Reference Include="Legacy" HintPath="../Legacy/bin/Debug/{target}/Legacy.dll" Condition="'$(Recompile)' != 'true'" />
                    <Compile Include="../Legacy/Plugin.cs" Condition="'$(Recompile)' == 'true'" />
                  </ItemGroup>
                </Project>
                """);
            string reference = "-p:ContractsProject=" + Path.Combine(RepositoryRoot(), "src", "Bifrost.Contracts", "Bifrost.Contracts.csproj");
            await File.WriteAllTextAsync(source, Consumer);
            var complete = await DotnetAsync("build", project, "-c", "Debug", "--configfile", Path.Combine(RepositoryRoot(), "nuget.config"), reference);
            await Assert.That(complete.ExitCode).IsEqualTo(0).Because(complete.Output);

            var run = await DotnetAsync(Path.Combine(app.FullName, "bin", "Debug", target, "Consumer.dll"));
            await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);

            await CheckCompilerAsync(target, project, source, reference);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task BuildReleasedPluginAsync(DirectoryInfo directory, string target)
    {
        const string plugin = """
            using Bifrost.Contracts;
            public sealed record Plugin : WorkflowStartResult
            {
                public Plugin(WorkflowStartResult inner) : base(inner) => Inner = inner;
                public WorkflowStartResult Inner { get; }
            }
            """;
        var legacy = directory.CreateSubdirectory("Legacy");
        var pluginProject = Path.Combine(legacy.FullName, "Legacy.csproj");
        await File.WriteAllTextAsync(pluginProject, $"""
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>{target}</TargetFramework>
                <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
              </PropertyGroup>
              <ItemGroup>
                <PackageReference Include="LevelUp.Bifrost.Contracts" Version="[0.23.0]" />
              </ItemGroup>
            </Project>
            """);
        await File.WriteAllTextAsync(Path.Combine(legacy.FullName, "Plugin.cs"), plugin);
        var old = await DotnetAsync("build", pluginProject, "-c", "Debug", "--configfile", Path.Combine(RepositoryRoot(), "nuget.config"));
        await Assert.That(old.ExitCode).IsEqualTo(0).Because(old.Output);
    }

    private static async Task CheckCompilerAsync(string target, string project, string source, string reference)
    {
        var rebuilt = await DotnetAsync("build", project, "-c", "Debug", "--no-restore", reference, "-p:Recompile=true");
        if (target == "net10.0")
        {
            await Assert.That(rebuilt.ExitCode).IsEqualTo(0).Because(rebuilt.Output);
        }
        else
        {
            await Assert.That(rebuilt.ExitCode).IsNotEqualTo(0);
            await Assert.That(rebuilt.Output).Contains("CS9382");
        }

        var incomplete = target == "net10.0"
            ? Consumer.Replace("_ => throw new System.InvalidOperationException(),", string.Empty, StringComparison.Ordinal)
            : Consumer
                .Replace("WorkflowStartResult.Rejected(var reason) => reason.ToString(),", string.Empty, StringComparison.Ordinal)
                .Replace("Result.Superseded(var state) => state,", string.Empty, StringComparison.Ordinal);
        await File.WriteAllTextAsync(source, incomplete);
        var missing = await DotnetAsync("build", project, "-c", "Debug", "--no-restore", reference);
        await Assert.That(missing.ExitCode).IsNotEqualTo(0);
        var diagnostics = missing.Output.Split('\n')
            .Where(line => line.Contains("CS8509", StringComparison.Ordinal)).Distinct().ToArray();
        await Assert.That(diagnostics.Length).IsEqualTo(2).Because(missing.Output);
        if (target == "net10.0")
        {
            return;
        }

        foreach (string omitted in new[] { "WorkflowStartResult.Rejected", "WorkflowCompletion<int>.Superseded" })
        {
            await Assert.That(diagnostics.Any(line => line.Contains(omitted, StringComparison.Ordinal)))
                .IsTrue().Because(missing.Output);
        }
    }

    private static string RepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new DirectoryNotFoundException("Could not locate bifrost.slnx.");
    }

    private static async Task<(int ExitCode, string Output)> DotnetAsync(params string[] arguments)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = RepositoryRoot(),
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        var output = process.StandardOutput.ReadToEndAsync();
        var errors = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        try
        {
            await process.WaitForExitAsync(timeout.Token);
            return (process.ExitCode, await output + await errors);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync();
            }
        }
    }
}
