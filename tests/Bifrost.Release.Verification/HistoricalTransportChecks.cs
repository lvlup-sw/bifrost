// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Net;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.PackageConsumers;

namespace Bifrost.Release.Verification;

/// <summary>Run the normal release client against recorded, ordered request/response pairs without a network socket.</summary>
internal static class HistoricalTransportChecks
{
    internal static void Run(string trace, string capture, string output)
    {
        var calls = JsonNode.Parse(File.ReadAllText(trace))!.AsArray();
        var handler = new Recorded(calls, Path.GetDirectoryName(trace)!);
        using var http = new HttpClient(handler);
        var waits = new List<int>();
        var client = new HistoricalReleaseTransport(http, "fixture-only", d => waits.Add((int)d.TotalSeconds), () => TimeSpan.FromSeconds(waits.Sum()));
        string? error = null;
        try
        {
            client.Capture(capture, output);
        }
        catch (InvalidDataException rejected)
        {
            error = rejected.Message;
        }

        if (handler.Count != calls.Count) throw new InvalidOperationException("Unused fixture responses.");
        Console.WriteLine(JsonSerializer.Serialize(new { error, waits, calls = handler.Count }));
    }

    internal static void Command(string schema, string source, string action, string trace, string envFile, string[] options)
    {
        var calls = JsonNode.Parse(File.ReadAllText(trace))!.AsArray();
        var env = JsonNode.Parse(File.ReadAllText(envFile))!.AsObject();
        var handler = new Recorded(calls, Path.GetDirectoryName(trace)!);
        using var http = new HttpClient(handler);
        var waits = new List<int>();
        string? error = null;
        try
        {
            HistoricalReleaseCommand.Run(schema, source, action, options, k => (string?)env[k], http,
                d => waits.Add((int)d.TotalSeconds), () => TimeSpan.FromSeconds(waits.Sum()));
        }
        catch (InvalidDataException rejected)
        {
            error = rejected.Message;
        }

        if (handler.Count != calls.Count) throw new InvalidOperationException("Unused fixture responses.");
        Console.Error.WriteLine(JsonSerializer.Serialize(new { error, waits, calls = handler.Count }));
    }

    private sealed class Recorded(JsonArray calls, string root) : HttpMessageHandler
    {
        internal int Count { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var row = calls[Count++]!;
            if (request.Method != HttpMethod.Get || request.RequestUri!.AbsoluteUri != (string?)row["url"] ||
                request.Headers.Authorization?.ToString() != ((bool?)row["auth"] == true ? "Bearer fixture-only" : null))
                throw new InvalidOperationException("Unexpected URL, method or credentials on request.");

            var reply = new HttpResponseMessage((HttpStatusCode)(int)row["status"]!);
            byte[] bytes = row["file"] == null ? [] : File.ReadAllBytes(Path.Combine(root, (string)row["file"]!));
            reply.Content = new ByteArrayContent(bytes);
            if (row["length"] != null) reply.Content.Headers.ContentLength = (long)row["length"]!;
            foreach (var (key, value) in row["headers"]!.AsObject()) reply.Headers.TryAddWithoutValidation(key, (string?)value);
            return reply;
        }
    }
}
