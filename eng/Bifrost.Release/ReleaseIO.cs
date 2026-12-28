// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Bifrost.Release;

internal class ReleaseIO
{
    private static readonly HttpClient Client = new(new HttpClientHandler { AllowAutoRedirect = false }) { Timeout = TimeSpan.FromSeconds(90) };
    internal virtual string Env(string key) => Environment.GetEnvironmentVariable(key) ?? throw new InvalidDataException("Missing " + key);
    internal virtual byte[]? Fetch(Uri uri, int limit, string? bearer = null, bool post = false, bool redirect = false, bool allowMissing = false)
    {
        for (var i = 0; i < 8; i++)
        {
            if (uri.Scheme != "https" || uri.UserInfo.Length != 0) throw new InvalidDataException("Expected secure package service.");
            using var request = new HttpRequestMessage(post ? HttpMethod.Post : HttpMethod.Get, uri);
            if (bearer is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearer);
            using var response = Client.Send(request, HttpCompletionOption.ResponseHeadersRead);
            if (response.StatusCode == HttpStatusCode.NotFound && allowMissing) return null;
            if (redirect && (int)response.StatusCode is 301 or 302 or 303 or 307 or 308 && response.Headers.Location is { } location)
            {
                UpdateBearer(ref uri, location, ref bearer);
                continue;
            }

            if (!response.IsSuccessStatusCode) throw new IOException("Package service returned HTTP " + (int)response.StatusCode);
            using var stream = response.Content.ReadAsStream();
            using var output = new MemoryStream();
            var buffer = new byte[81920];
            int read;
            while ((read = stream.Read(buffer)) != 0)
            {
                if (output.Length + read > limit) throw new InvalidDataException("Response exceeds limit.");
                output.Write(buffer, 0, read);
            }

            return output.ToArray();
        }

        throw new InvalidDataException("Too many package service redirects.");

        static void UpdateBearer(ref Uri uri, Uri location, ref string? bearer)
        {
            var next = new Uri(uri, location);
            if (next.Authority != uri.Authority) bearer = null;
            uri = next;
        }
    }

    internal virtual (int Code, string Output, string Error) Execute(string binary, string[] args, byte[]? input = null)
    {
        var start = new ProcessStartInfo(binary) { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true };
        foreach (var arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start) ?? throw new IOException("Could not start " + binary);
        var output = new StringBuilder();
        var error = new StringBuilder();
        process.OutputDataReceived += (_, data) => { if (data.Data is not null) output.AppendLine(data.Data); };
        process.ErrorDataReceived += (_, data) => { if (data.Data is not null) error.AppendLine(data.Data); };
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        if (input is not null) process.StandardInput.BaseStream.Write(input);
        process.StandardInput.Close();
        process.WaitForExit();
        return (process.ExitCode, output.ToString().Trim(), error.ToString());
    }

    internal string Run(string binary, params string[] args)
    {
        var result = Execute(binary, args);
        if (result.Code != 0) throw new IOException(binary + " failed with code " + result.Code);
        return result.Output;
    }

    internal static JsonNode Json(byte[] data)
    {
        using var document = JsonDocument.Parse(data, new JsonDocumentOptions { AllowDuplicateProperties = false });
        return JsonNode.Parse(document.RootElement.GetRawText()) ?? throw new InvalidDataException("Expected JSON.");
    }
}
