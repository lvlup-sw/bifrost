// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using BenchmarkDotNet.Running;

using Strategos.Benchmarks.Subsystems.Concurrency;
using Strategos.Benchmarks.Subsystems.Scheduling;

namespace Strategos.Benchmarks;

/// <summary>
/// Entry point for the benchmark runner.
/// </summary>
public static class Program
{
    /// <summary>
    /// Runs the benchmark switcher or the opt-in local scheduling probe.
    /// </summary>
    /// <param name="args">Command-line arguments for benchmark configuration.</param>
    public static async Task Main(string[] args)
    {
        if (args is [("--run-queue-stripe" or "--summarize-queue-stripe") and var stripe, var measurements])
        {
            try
            {
                await QueueStripeDiagnostic.RunAsync(measurements, stripe == "--run-queue-stripe", Console.Out).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or FormatException or System.ComponentModel.Win32Exception)
            {
                Console.Error.WriteLine(ex.Message);
                Environment.ExitCode = 1;
            }

            return;
        }

        if (args is ["--summarize-native-queue", var profileDirectory, .. var profiles])
        {
            try
            {
                NativeQueueProfile.Write(profileDirectory, profiles, Console.Out);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException
                or System.Text.Json.JsonException or FormatException or KeyNotFoundException)
            {
                Console.Error.WriteLine(ex.Message);
                Environment.ExitCode = 1;
            }

            return;
        }

        if (args is ["--run-queue-campaign", var campaign, var root, .. var modes])
        {
            try
            {
                await QueueCampaignRunner.RunAsync(campaign, root, modes, Console.Out).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or System.ComponentModel.Win32Exception)
            {
                Console.Error.WriteLine(ex.Message);
                Environment.ExitCode = 1;
            }

            return;
        }

        if (args is [("--summarize-cpq-paired" or "--summarize-queue-confirmation" or "--summarize-queue-targeted" or "--summarize-queue-residual") and var summary, var directory])
        {
            try
            {
                if (summary == "--summarize-cpq-paired")
                {
                    PairedQueueSummary.Write(directory, Console.Out);
                }
                else if (summary is "--summarize-queue-targeted" or "--summarize-queue-residual")
                {
                    QueueCampaignSummary.Write(directory, Console.Out, targeted: summary == "--summarize-queue-targeted");
                }
                else
                {
                    QueueConfirmationSummary.Write(directory, Console.Out);
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException
                or FormatException or OverflowException or KeyNotFoundException or Microsoft.VisualBasic.FileIO.MalformedLineException)
            {
                Console.Error.WriteLine(ex.Message);
                Environment.ExitCode = 1;
            }

            return;
        }

        if (args is ["--schedule-overhead"])
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
            await SchedulingOverheadProbe.WriteAsync(Console.Out, timeout.Token).ConfigureAwait(false);
            return;
        }

        BenchmarkSwitcher
            .FromAssembly(typeof(Program).Assembly)
            .Run(args, new BenchmarkConfig());
    }
}
