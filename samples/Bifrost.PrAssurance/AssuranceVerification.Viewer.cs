using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Strategos.Durable.Workflow;

namespace Strategos.PrAssurance;

internal static partial class AssuranceVerification
{
    // A separate OS process owns each HTTP listener and its database connection pool.
    private sealed class ViewerProof(string database, ReviewSnapshot snapshot, string workflow) : IAsyncDisposable
    {
        private readonly List<WorkflowHistoryEntry> observed = [];
        private readonly string password = Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
        private readonly string run = FormattableString.Invariant($"workflows/{snapshot.Pull}/{snapshot.Generation}/{workflow}");
        private Process? process;
        private HttpClient? client;
        private HttpResponseMessage? stream;
        private StreamReader? events;

        internal static async Task<ViewerProof> OpenAsync(string database, ReviewSnapshot snapshot, CancellationToken ct, string workflow = "repair-finding")
        {
            var proof = new ViewerProof(database, snapshot, workflow);
            try
            {
                await proof.StartAsync(ct);
                var client = proof.client!;
                var graph = await client.GetFromJsonAsync<JsonElement>(proof.run + "/graph", ct);
                Require(graph.GetProperty("nodes").EnumerateArray().Count(node => node.GetProperty("kind").GetString() == "Approval") == (workflow == "repair-finding" ? 2 : 0),
                    "The displayed gates must match the compiled workflow.");
                Require((await client.GetStringAsync(proof.run, ct)).Contains("/viewer.js", StringComparison.Ordinal),
                    "The run page must load the live viewer.");
                proof.stream = await client.GetAsync(proof.run + "/events", HttpCompletionOption.ResponseHeadersRead, ct);
                proof.stream.EnsureSuccessStatusCode();
                proof.events = new StreamReader(await proof.stream.Content.ReadAsStreamAsync(ct));
                return proof;
            }
            catch
            {
                await proof.DisposeAsync();
                throw;
            }
        }

        internal async Task ObserveAsync(string kind, string node, CancellationToken ct)
        {
            while (true)
            {
                string? data = await this.events!.ReadLineAsync(ct);
                if (data is null)
                {
                    throw new EndOfStreamException("The live workflow stream closed before the expected transition.");
                }

                if (!data.StartsWith("data: {", StringComparison.Ordinal))
                {
                    continue;
                }

                var entry = JsonSerializer.Deserialize<WorkflowHistoryEntry>(data.AsSpan(6), JsonSerializerOptions.Web)!;
                Require(entry.Sequence == this.observed.Count + 1, "The live stream skipped or duplicated a committed transition.");
                this.observed.Add(entry);
                if (entry.Kind == kind && entry.Node == node)
                {
                    return;
                }
            }
        }

        internal async Task VerifyTerminalAsync(string schema, bool hasWorker, CancellationToken ct)
        {
            var end = schema == AssuranceCaseHandler.Authorized ? "publication-authorized" : "closed-without-change";
            await this.ObserveAsync("TerminalEmitted", end, ct);
            Require(this.observed[^1].Detail == schema, "The live terminal emission must identify its actual message contract.");
            var decisions = this.observed.Where(entry => entry.Kind == "ApprovalDecided").Select(entry => entry.Node);
            Require(decisions.SequenceEqual(hasWorker ? ["authorize-repair", "approve-patch"] : new[] { "authorize-repair" }),
                "Both winning gate decisions must appear in causal order.");
            var reserved = this.observed.Where(entry => entry.Kind == "WorkerReserved").ToArray();
            var closed = this.observed.Where(entry => entry.Kind == "WorkerClosed").ToArray();
            Require(hasWorker
                ? reserved is [{ Node: "prepare-patch", Attempt: > 0 } attempt] &&
                    closed is [var finished] && finished.OccurrenceId == attempt.OccurrenceId && finished.Attempt == attempt.Attempt
                : reserved.Length == 0 && closed.Length == 0, "The worker attempt must retain its launch identity and ordinal.");

            await this.VerifyRestartAsync(schema, ct);
        }

        internal async Task VerifyReviewAsync(Guid launchId, CancellationToken ct)
        {
            await this.ObserveAsync("TerminalEmitted", "done", ct);
            Require(this.observed[^1].Detail == AssuranceCaseHandler.Assessed &&
                this.observed.Count(entry => entry.Kind == "WorkerReserved" && entry.OccurrenceId == launchId) == 1 &&
                this.observed.Count(entry => entry.Kind == "WorkerClosed" && entry.OccurrenceId == launchId) == 1,
                "The reviewed worker launch and terminal assessment must appear once in the live stream.");
            await this.VerifyRestartAsync(AssuranceCaseHandler.Assessed, ct);
        }

        private async Task VerifyRestartAsync(string schema, CancellationToken ct)
        {
            await this.DisposeAsync();
            await this.StartAsync(ct);
            var restored = await this.client!.GetFromJsonAsync<WorkflowHistoryPage>(this.run + "/history", ct);
            Require(restored is { HasMore: false } && restored.Entries.SequenceEqual(this.observed), "Restarted viewer history differs from its live stream.");
            var prior = this.observed[^2].Sequence;
            using var resume = new HttpRequestMessage(HttpMethod.Get, this.run + "/events");
            resume.Headers.Add("Last-Event-ID", prior.ToString(System.Globalization.CultureInfo.InvariantCulture));
            using var response = await this.client!.SendAsync(resume, HttpCompletionOption.ResponseHeadersRead, ct);
            response.EnsureSuccessStatusCode();
            using var resumed = new StreamReader(await response.Content.ReadAsStreamAsync(ct));
            Require(await resumed.ReadLineAsync(ct) == $"id: {this.observed[^1].Sequence}", "SSE reconnection must resume after the browser's last event.");
            Console.WriteLine($"Viewer live/restart verified {schema}: {this.observed.Count} identical entries.");
        }

        private async Task StartAsync(CancellationToken ct)
        {
            var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, UseShellExecute = false };
            start.ArgumentList.Add(typeof(AssuranceViewer).Assembly.Location);
            start.ArgumentList.Add("--viewer");
            start.Environment["STRATEGOS_ASSURANCE_POSTGRES"] = database;
            start.Environment["STRATEGOS_ASSURANCE_TENANT"] = snapshot.Tenant;
            start.Environment["STRATEGOS_ASSURANCE_INSTALLATION"] = snapshot.Installation.ToString(System.Globalization.CultureInfo.InvariantCulture);
            start.Environment["STRATEGOS_ASSURANCE_REPOSITORY"] = snapshot.Repository;
            start.Environment["STRATEGOS_ASSURANCE_VIEWER_PASSWORD"] = this.password;
            start.Environment["STRATEGOS_ASSURANCE_VIEWER_PORT"] = "0";
            this.process = Process.Start(start) ?? throw new InvalidOperationException("Could not start viewer.");
            const string prefix = "Workflow history listening at ";
            string? line;
            do
            {
                line = await this.process.StandardOutput.ReadLineAsync(ct);
                if (line is null) throw new EndOfStreamException("Viewer exited before binding its listener.");
            }
            while (!line.StartsWith(prefix, StringComparison.Ordinal));

            this.client = new HttpClient { BaseAddress = new Uri(line[prefix.Length..]) };
            using var challenge = await this.client.GetAsync(this.run + "/history", ct);
            Require(challenge.StatusCode == HttpStatusCode.Unauthorized, "Anonymous history access must be denied.");
            this.client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic",
                Convert.ToBase64String(Encoding.UTF8.GetBytes("viewer:" + this.password)));
            using var missing = await this.client.GetAsync($"workflows/{int.MaxValue}/1/repair-finding/events", ct);
            Require(missing.StatusCode == HttpStatusCode.NotFound, "An absent run must not expose a stream.");
        }

        public async ValueTask DisposeAsync()
        {
            this.events?.Dispose();
            this.stream?.Dispose();
            this.client?.Dispose();
            if (this.process is { } child)
            {
                if (!child.HasExited) child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
                child.Dispose();
                this.process = null;
            }
        }
    }
}
