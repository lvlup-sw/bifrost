using System.Diagnostics;
using System.Globalization;
using System.Text.RegularExpressions;

using Microsoft.Data.Sqlite;

namespace Bifrost.ManagedWork;

internal static class ReplayVerification
{
    internal static async Task<int> RunAsync(string[] args)
    {
        var runtime = "both";
        var boundary = "both";
        double timeout = 360;
        for (var i = 0; i < args.Length; i += 2)
        {
            if (i + 1 >= args.Length)
            {
                return 2;
            }

            switch (args[i], args[i + 1])
            {
                case ("--runtime", "native" or "wolverine" or "both"):
                    runtime = args[i + 1];
                    break;
                case ("--boundary", "before" or "after" or "both"):
                    boundary = args[i + 1];
                    break;
                case ("--timeout", var value) when double.TryParse(value, CultureInfo.InvariantCulture, out timeout) && double.IsFinite(timeout) && timeout > 0:
                    break;
                default:
                    return 2;
            }
        }

        var root = Directory.CreateTempSubdirectory("bifrost-managed-replay-");
        Console.WriteLine($"Replay evidence: {root.FullName}");
        foreach (var carrier in runtime == "both" ? new[] { "native", "wolverine" } : [runtime])
        {
            foreach (var cut in boundary == "both" ? new[] { "before", "after" } : [boundary])
            {
                await VerifyCaseAsync(root.CreateSubdirectory($"{carrier}-{cut}"), carrier, cut, TimeSpan.FromSeconds(timeout));
            }

            if (carrier == "wolverine")
            {
                var run = root.CreateSubdirectory("wolverine-rollback");
                var database = Path.Combine(run.FullName, "sample.sqlite3");
                var log = await ExecuteAsync(run, "submit", 0, TimeSpan.FromSeconds(timeout), "wolverine", "submit", database, "rolled-back", "rollback");
                Require(log.Contains("transaction rolled back", StringComparison.Ordinal), "Rollback fault did not fire.");
                Require(Rows(database, "SELECT OperationId FROM Documents").SequenceEqual(["rollback-blocker"])
                    && Rows(database, "SELECT id FROM wolverine_incoming_envelopes").Count == 0
                    && Rows(database, "SELECT OperationId FROM Effects").Count == 0, "Rollback committed document or message.");
                Console.WriteLine("wolverine rollback verified");
            }
        }

        return 0;
    }

    private static async Task VerifyCaseAsync(DirectoryInfo run, string runtime, string boundary, TimeSpan timeout)
    {
        var operation = $"{runtime}-{boundary}-{Guid.NewGuid():N}";
        var database = Path.Combine(run.FullName, "sample.sqlite3");
        var input = "Document for " + operation;
        var expectedEffect = string.Join('\t', operation, input, "Indexed " + input);
        const string query = "SELECT OperationId, Input, Output FROM Effects";
        const string inbox = "SELECT id, status FROM wolverine_incoming_envelopes";
        var cut = await ExecuteAsync(run, "cut", 86, timeout, runtime, "submit", database, operation, boundary);
        var first = Attempt(cut, operation);
        Require(cut.Contains("process cut " + boundary, StringComparison.Ordinal), "Process missed its fault boundary.");
        Require(Rows(database, query).SequenceEqual(boundary == "before" ? [] : new[] { expectedEffect }), "Effect differs at fault boundary.");
        if (runtime == "native")
        {
            var replay = await ExecuteAsync(run, "replay", 0, timeout, runtime, "worker", database, operation);
            var next = Attempt(replay, operation);
            Require(first.Id != next.Id && first.Effect != Guid.Empty && first.Effect == next.Effect,
                "Recovery must issue a new attempt under the original effect identity.");
            Require(replay.Contains("completed " + operation, StringComparison.Ordinal), "The original workflow did not settle.");
        }
        else
        {
            Require(Rows(database, "SELECT OperationId, Text FROM Documents").SequenceEqual([operation + "\t" + input]), "Outbox message lost its document.");
            var pending = Rows(database, inbox).Single().Split('\t');
            Require(pending[1] == "Incoming", "Provider settled before the cut.");
            var replay = await RecoverOutboxAsync(run, database, operation, pending[0], timeout);
            Require(Attempt(replay, operation).Id != first.Id && replay.Contains("acknowledging " + operation, StringComparison.Ordinal),
                "Replay did not acknowledge a fresh receipt.");
        }

        Require(Rows(database, query).SequenceEqual([expectedEffect]), "Replay must preserve exactly one effect.");
        Console.WriteLine($"{runtime} {boundary}: new attempt, original operation, one effect, completed");
    }

    private static async Task<string> RecoverOutboxAsync(DirectoryInfo run, string database, string operation, string envelope, TimeSpan timeout)
    {
        var path = Path.Combine(run.FullName, "replay.log");
        using var worker = Start("wolverine", "worker", database, operation);
        await using var output = new StreamWriter(path);
        var copy = CopyAsync(worker, output);
        try
        {
            var deadline = Stopwatch.StartNew();
            while (true)
            {
                Require(!worker.HasExited, "Replay worker exited before settlement.");
                if (Rows(database, "SELECT id, status FROM wolverine_incoming_envelopes").SequenceEqual([envelope + "\tHandled"]))
                {
                    break;
                }

                Require(deadline.Elapsed < timeout, "Provider did not settle after restart.");
                await Task.Delay(500);
            }
        }
        finally
        {
            if (!worker.HasExited)
            {
                worker.Kill(entireProcessTree: true);
            }

            await worker.WaitForExitAsync();
            await copy;
        }

        return await File.ReadAllTextAsync(path);
    }

    private static List<string> Rows(string database, string sql)
    {
        using var connection = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = database, Mode = SqliteOpenMode.ReadOnly }.ToString());
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = cmd.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read())
        {
            rows.Add(string.Join('\t', Enumerable.Range(0, reader.FieldCount).Select(i => reader.GetString(i))));
        }

        return rows;
    }

    private static (Guid Id, Guid Effect) Attempt(string log, string operation)
    {
        var match = Regex.Matches(log, $"^admitted {Regex.Escape(operation)} ([a-f0-9]+)(?: effect ([a-f0-9]+))?\r?$",
            RegexOptions.Multiline).Single();
        return (Guid.ParseExact(match.Groups[1].Value, "N"),
            match.Groups[2].Success ? Guid.ParseExact(match.Groups[2].Value, "N") : Guid.Empty);
    }

    private static Process Start(params string[] args)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        start.ArgumentList.Add(typeof(ReplayVerification).Assembly.Location);
        foreach (var arg in args)
        {
            start.ArgumentList.Add(arg);
        }

        return Process.Start(start) ?? throw new InvalidOperationException("Could not start ManagedWork process.");
    }

    private static async Task<string> ExecuteAsync(DirectoryInfo dir, string label, int expected, TimeSpan limit, params string[] args)
    {
        using var child = Start(args);
        var path = Path.Combine(dir.FullName, label + ".log");
        await using var output = new StreamWriter(path);
        var copy = CopyAsync(child, output);
        using var timeout = new CancellationTokenSource(limit);
        try
        {
            await child.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
            }

            await copy;
        }

        Require(child.ExitCode == expected, $"{label} exited {child.ExitCode}. See {path}.");
        return await File.ReadAllTextAsync(path);
    }

    private static async Task CopyAsync(Process child, StreamWriter output)
    {
        var stdout = child.StandardOutput.ReadToEndAsync();
        var stderr = child.StandardError.ReadToEndAsync();
        await Task.WhenAll(stdout, stderr);
        await output.WriteAsync(await stdout);
        await output.WriteAsync(await stderr);
        await output.FlushAsync();
    }

    private static void Require(bool condition, string failure)
    {
        if (!condition)
        {
            throw new InvalidOperationException(failure);
        }
    }
}
