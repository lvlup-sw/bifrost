using System.Diagnostics;
using TUnit.Core;

namespace Bifrost.Contracts.Tests;

public sealed class WorkflowOutcomeTests
{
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
    [RequiresCSharp15]
    public async Task CSharp15ConsumerMustCoverAdmissionAndTerminalCases()
    {
        const string consumer = """
            using Bifrost.Contracts;
            using Result = Bifrost.Contracts.WorkflowCompletion<int>;

            var receipt = new WorkflowStartReceipt("tenant", "scope", 5, "orders", "order", 2, "digest", "activation");
            return Start(new WorkflowStartResult.Accepted(receipt, true)) == "scope"
                && Start(new WorkflowStartResult.Rejected(JobStartFailure.Conflict)) == "Conflict"
                && End(new Result.Succeeded(1)) == 1
                && End(new Result.Failed(2, "timeout")) == 2
                && End(new Result.Cancelled(3)) == 3
                && End(new Result.Superseded(4)) == 4 ? 0 : 1;

            static string Start(WorkflowStartResult result) => result switch
            {
                WorkflowStartResult.Accepted(var receipt, _) => receipt.Scope,
                WorkflowStartResult.Rejected(var reason) => reason.ToString(),
            };

            static int End(Result result) => result switch
            {
                Result.Succeeded(var state) => state,
                Result.Failed(var state, _) => state,
                Result.Cancelled(var state) => state,
                Result.Superseded(var state) => state,
            };
            """;

        var directory = Directory.CreateTempSubdirectory("bifrost-outcomes-");
        try
        {
            var project = Path.Combine(directory.FullName, "Consumer.csproj");
            var source = Path.Combine(directory.FullName, "Program.cs");
            await File.WriteAllTextAsync(project, """
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <OutputType>Exe</OutputType>
                    <TargetFramework>net11.0</TargetFramework>
                    <LangVersion>15</LangVersion>
                    <Nullable>enable</Nullable>
                    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
                  </PropertyGroup>
                  <ItemGroup>
                    <ProjectReference Include="$(ContractsProject)" />
                  </ItemGroup>
                </Project>
                """);
            string reference = "-p:ContractsProject=" + Path.Combine(RepositoryRoot(), "contracts", "Bifrost.Contracts.csproj");
            await File.WriteAllTextAsync(source, consumer);
            var complete = await DotnetAsync("build", project, "--nologo", reference);
            await Assert.That(complete.ExitCode).IsEqualTo(0).Because(complete.Output);

            var run = await DotnetAsync(Path.Combine(directory.FullName, "bin", "Debug", "net11.0", "Consumer.dll"));
            await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);

            var incomplete = consumer
                .Replace("WorkflowStartResult.Rejected(var reason) => reason.ToString(),", string.Empty, StringComparison.Ordinal)
                .Replace("Result.Superseded(var state) => state,", string.Empty, StringComparison.Ordinal);
            await File.WriteAllTextAsync(source, incomplete);
            var missing = await DotnetAsync("build", project, "--no-restore", reference);
            await Assert.That(missing.ExitCode).IsNotEqualTo(0);
            foreach (string omitted in new[] { "WorkflowStartResult.Rejected", "WorkflowCompletion<int>.Superseded" })
            {
                await Assert.That(missing.Output.Split('\n').Any(line =>
                    line.Contains("CS8509", StringComparison.Ordinal) && line.Contains(omitted, StringComparison.Ordinal)))
                    .IsTrue().Because(missing.Output);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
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

        using var process = Process.Start(start)!;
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

    internal sealed class RequiresCSharp15Attribute() : SkipAttribute("The C# 15 consumer requires the .NET 11 SDK.")
    {
        public override async Task<bool> ShouldSkip(TestRegisteredContext context)
        {
            var sdk = await DotnetAsync("--version");
            if (sdk.ExitCode != 0)
            {
                throw new InvalidOperationException(sdk.Output);
            }

            return sdk.Output.Trim().StartsWith("10.", StringComparison.Ordinal);
        }
    }
}
