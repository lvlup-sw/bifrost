// =============================================================================
// <copyright file="SupervisorLauncherGuardTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Keeps every launcher call in the attempt supervisor behind its guard. The guard bounds the call by the launcher timeout and
/// turns a fault into an uncertain result, so a slow or failing provider can never stop the supervisor or let its leases lapse.
/// The guard hands the launcher to its callback as <c>guarded</c>; a launcher call on any other receiver bypasses it.
/// </summary>
public sealed class SupervisorLauncherGuardTests
{
    private const string SupervisorFile = "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs";

    private static readonly Regex LauncherCall = new(
        @"(?<receiver>[A-Za-z_][\w.]*)\s*\.\s*(?<member>LookupAsync|StartAsync|StopAsync|StopRetiredAsync)\s*\(",
        RegexOptions.CultureInvariant);

    /// <summary>Verifies the supervisor calls launchers only through the guarded callback.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AttemptSupervisorCallsLaunchersOnlyThroughTheGuard()
    {
        var text = File.ReadAllText(RepoTree.RequireFile(SupervisorFile));
        var calls = LauncherCall.Matches(text).ToList();
        var bypasses = calls
            .Where(call => call.Groups["receiver"].Value != "guarded")
            .Select(call => $"{call.Groups["receiver"].Value}.{call.Groups["member"].Value} at offset {call.Index}")
            .ToList();

        await Assert.That(calls.Count).IsGreaterThan(0)
            .Because($"{SupervisorFile} should call launchers through the guard; the scan found no launcher call at all.");
        await Assert.That(bypasses).IsEmpty()
            .Because($"Call launchers through CallLauncherAsync in {SupervisorFile}: [{string.Join(", ", bypasses)}].");
    }
}
