// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using Bifrost.Benchmarks.Subsystems.Concurrency;

namespace Bifrost.Benchmarks.Tests;

public sealed class PairedQueueSummaryTests
{
    [Test]
    public async Task UsesOneMedianPerProcessAndRefusesAnUnfinishedRun()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            string FileInRun(string name) => Path.Combine(directory.FullName, name);
            File.WriteAllText(FileInRun("host.txt"), "Starting\n");
            using var output = new StringWriter();
            await Assert.That(() => PairedQueueSummary.Write(directory.FullName, output)).Throws<InvalidDataException>();
            File.AppendAllText(FileInRun("host.txt"), "Finished: fixture\n");
            File.WriteAllText(FileInRun("order.csv"), "variant,file\n\"two, striped\",first.csv\n\"two, striped\",second.csv\n");
            const string Header = "scenario,workers,stripes,buffer,population,elapsed_ns,successes,failed,allocated_bytes\n";
            File.WriteAllText(FileInRun("first.csv"), Header + "pair,1,2,0,4,8,2,0,4\npair,1,2,0,4,12,2,0,2\npair,1,2,0,4,16,2,0,0\n");
            File.WriteAllText(FileInRun("second.csv"), Header + "pair,1,2,0,4,36,2,0,8\n");
            PairedQueueSummary.Write(directory.FullName, output);
            await Assert.That(output.ToString().Split('\n')[1]).IsEqualTo("pair,1,2,0,4,ns/pair,\"two, striped\",2,12.0000,6.0000,18.0000,4.000000");
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
