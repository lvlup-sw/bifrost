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
        try
        {
            switch (args)
            {
                case ["--analyze-queue-xeon", var campaign, var destination]:
                    new OctoberCampaign(campaign, destination).Write(Console.Out);
                    return;
                case ["--render-queue-xeon", var directory]:
                    new XeonCharts(directory).Write(Console.Out);
                    return;
                case ["--render-queue-soak", var directory]:
                    SoakCharts.Write(directory, Console.Out);
                    return;
                case ["--render-concurrency-background", var directory]:
                    BackgroundCharts.Write(directory, Console.Out);
                    return;
                case ["--capture-native-queue", var directory, var mode, .. var options]:
                    await NativeQueueCapture.CollectAsync(directory, mode, options, Console.Out).ConfigureAwait(false);
                    return;
                case [("--build-queue-jit" or "--build-unbuffered-queue") and var builder, var repository, var directory]:
                    await QueueDiagnosticBuild.BuildAsync(repository, directory, builder == "--build-unbuffered-queue", Console.Out).ConfigureAwait(false);
                    return;
                case [("--run-queue-stripe" or "--summarize-queue-stripe") and var stripe, var directory]:
                    await QueueStripeDiagnostic.RunAsync(directory, stripe == "--run-queue-stripe", Console.Out).ConfigureAwait(false);
                    return;
                case ["--summarize-native-queue", var directory, .. var profiles]:
                    NativeQueueProfile.Write(directory, profiles, Console.Out);
                    return;
                case ["--run-queue-campaign", var campaign, var directory, .. var modes]:
                    await QueueCampaignRunner.RunAsync(campaign, directory, modes, Console.Out).ConfigureAwait(false);
                    return;
                case ["--summarize-cpq-paired", var directory]:
                    PairedQueueSummary.Write(directory, Console.Out);
                    return;
                case [("--summarize-queue-targeted" or "--summarize-queue-residual") and var report, var directory]:
                    QueueCampaignSummary.Write(directory, Console.Out, targeted: report == "--summarize-queue-targeted");
                    return;
                case ["--summarize-queue-confirmation", var directory]:
                    QueueConfirmationSummary.Write(directory, Console.Out);
                    return;
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException
            or FormatException or OverflowException or KeyNotFoundException or Microsoft.VisualBasic.FileIO.MalformedLineException
            or System.Text.Json.JsonException or System.ComponentModel.Win32Exception)
        {
            Console.Error.WriteLine(ex.Message);
            Environment.ExitCode = 1;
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
