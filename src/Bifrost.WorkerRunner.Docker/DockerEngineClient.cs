using System.Formats.Tar;
using System.IO.Pipes;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>The state of one container as the Engine reports it.</summary>
internal sealed record DockerContainerState(string Id, string Status, int ExitCode, IReadOnlyDictionary<string, string> Labels);

/// <summary>The Engine call failed in a way that leaves the remote state unknown.</summary>
internal sealed class DockerEngineException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The Docker Engine HTTP endpoints that the isolation backend uses, over a Unix socket, a named pipe or TCP.</summary>
/// <remarks>
/// Each call has a time limit that covers the response body. A transport, decoding or time-limit failure becomes a
/// <see cref="DockerEngineException"/>. A cancellation by the caller stays an <see cref="OperationCanceledException"/>.
/// </remarks>
internal sealed class DockerEngineClient : IDisposable
{
    /// <summary>The time limit of one Engine call.</summary>
    internal static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(60);

    /// <summary>The time limit of one image pull.</summary>
    internal static readonly TimeSpan PullTimeout = TimeSpan.FromMinutes(10);

    private readonly HttpClient http;

    internal DockerEngineClient(Uri endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        if (!IsSupported(endpoint))
        {
            throw new ArgumentException($"The Docker endpoint '{endpoint}' is not supported.", nameof(endpoint));
        }

        this.http = EngineTransport.Open(endpoint);
    }

    public void Dispose() => this.http.Dispose();

    /// <summary>Returns whether the client can use the endpoint: an absolute <c>unix</c>, <c>npipe</c>, <c>tcp</c> or <c>http</c> URI.</summary>
    internal static bool IsSupported(Uri endpoint) =>
        endpoint.IsAbsoluteUri && endpoint.Scheme is "unix" or "npipe" or "tcp" or "http";

    internal Task<DockerContainerState?> InspectContainerAsync(string name, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, token => this.InspectContainerCoreAsync(name, token), cancellationToken);

    /// <summary>Returns the local image ID for a reference, or null when the Engine has no such image.</summary>
    internal Task<string?> InspectImageAsync(string reference, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, token => this.InspectImageCoreAsync(reference, token), cancellationToken);

    internal Task<bool> PullImageAsync(string reference, CancellationToken cancellationToken) =>
        this.CallAsync(PullTimeout, token => this.PullImageCoreAsync(reference, token), cancellationToken);

    /// <summary>Creates the named container. Returns false when a container with that name already exists.</summary>
    internal Task<bool> CreateContainerAsync(string name, JsonObject specification, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, token => this.CreateContainerCoreAsync(name, specification, token), cancellationToken);

    internal Task PutFilesAsync(string container, string directory, IReadOnlyDictionary<string, byte[]> files,
        IEnumerable<string> emptyDirectories, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, async token =>
        {
            await this.PutFilesCoreAsync(container, directory, files, emptyDirectories, token);
            return true;
        }, cancellationToken);

    /// <summary>Reads one regular file from the container, or null when the path is missing, is not a regular file or is larger than the limit.</summary>
    internal Task<byte[]?> GetFileAsync(string container, string path, long limit, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, token => this.GetFileCoreAsync(container, path, limit, token), cancellationToken);

    internal Task StartContainerAsync(string container, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, async token =>
        {
            await this.StartContainerCoreAsync(container, token);
            return true;
        }, cancellationToken);

    /// <summary>Kills and removes the container with its anonymous volumes. Returns normally when it is already gone.</summary>
    internal Task RemoveContainerAsync(string container, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, async token =>
        {
            await this.RemoveContainerCoreAsync(container, token);
            return true;
        }, cancellationToken);

    /// <summary>Sends a kill signal. Returns false when the container is gone or no longer runs, so no signal was sent.</summary>
    internal Task<bool> KillContainerAsync(string container, CancellationToken cancellationToken) =>
        this.CallAsync(RequestTimeout, token => this.KillContainerCoreAsync(container, token), cancellationToken);

    private static Dictionary<string, string> ExtractContainerLabels(JsonObject body)
    {
        var labels = new Dictionary<string, string>(StringComparer.Ordinal);
        if (body["Config"]?["Labels"] is not JsonObject labelObject)
        {
            return labels;
        }

        foreach (var (key, value) in labelObject)
        {
            if (value?.GetValueKind() == JsonValueKind.String)
            {
                labels[key] = value.GetValue<string>();
            }
        }

        return labels;
    }

    private static async Task<JsonObject?> ReadDescriptionAsync(HttpContent content, CancellationToken cancellationToken)
    {
        await using var stream = await BoundedStreamReader.OpenContentAsync(content, cancellationToken);
        return await JsonSerializer.DeserializeAsync<JsonObject>(stream, cancellationToken: cancellationToken);
    }

    private async Task<DockerContainerState?> InspectContainerCoreAsync(string name, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get, $"containers/{name}/json", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        var body = await ReadDescriptionAsync(response.Content, cancellationToken)
            ?? throw new DockerEngineException("The Engine returned an empty container description.");
        var state = body["State"] as JsonObject;
        var labels = ExtractContainerLabels(body);

        return new DockerContainerState(
            body["Id"]?.GetValue<string>() ?? throw new DockerEngineException("The container has no ID."),
            state?["Status"]?.GetValue<string>() ?? "unknown",
            state?["ExitCode"]?.GetValue<int>() ?? -1,
            labels);
    }

    private async Task<string?> InspectImageCoreAsync(string reference, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get, $"images/{reference}/json", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        var body = await ReadDescriptionAsync(response.Content, cancellationToken);
        return body?["Id"]?.GetValue<string>();
    }

    private async Task<bool> PullImageCoreAsync(string reference, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post,
            $"images/create?fromImage={Uri.EscapeDataString(reference)}", null, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            return false;
        }

        using var progress = await BoundedStreamReader.ReadToPooledWriterAsync(
            response.Content, BoundedStreamReader.DefaultMaxBytes, cancellationToken);
        return progress.WrittenSpan.IndexOf("\"error\""u8) < 0;
    }

    private async Task<bool> CreateContainerCoreAsync(string name, JsonObject specification, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post, $"containers/create?name={Uri.EscapeDataString(name)}",
            JsonContent.Create(specification), cancellationToken);
        if (response.StatusCode == HttpStatusCode.Conflict)
        {
            return false;
        }

        await EnsureAsync(response, cancellationToken);
        return true;
    }

    private async Task PutFilesCoreAsync(string container, string directory, IReadOnlyDictionary<string, byte[]> files,
        IEnumerable<string> emptyDirectories, CancellationToken cancellationToken)
    {
        using var archive = new MemoryStream();
        await using (var writer = new TarWriter(archive, TarEntryFormat.Pax, leaveOpen: true))
        {
            foreach (string empty in emptyDirectories)
            {
                await writer.WriteEntryAsync(new PaxTarEntry(TarEntryType.Directory, empty + "/")
                {
                    Mode = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
                        UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
                        UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute,
                }, cancellationToken);
            }

            foreach (var (path, bytes) in files)
            {
                using var data = new MemoryStream(bytes, writable: false);
                var entry = new PaxTarEntry(TarEntryType.RegularFile, path)
                {
                    DataStream = data,
                    Mode = UnixFileMode.UserRead | UnixFileMode.GroupRead | UnixFileMode.OtherRead,
                };
                await writer.WriteEntryAsync(entry, cancellationToken);
            }
        }

        archive.Position = 0;
        using var content = new StreamContent(archive);
        content.Headers.ContentType = new("application/x-tar");
        using var response = await this.SendAsync(HttpMethod.Put,
            $"containers/{container}/archive?path={Uri.EscapeDataString(directory)}", content, cancellationToken);
        await EnsureAsync(response, cancellationToken);
    }

    private async Task<byte[]?> GetFileCoreAsync(string container, string path, long limit, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get,
            $"containers/{container}/archive?path={Uri.EscapeDataString(path)}", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        const int archiveOverhead = 1024 * 1024;
        int envelope = (int)Math.Min(limit, Array.MaxLength - archiveOverhead) + archiveOverhead;
        await using var stream = await BoundedStreamReader.OpenContentAsync(response.Content, cancellationToken, envelope);
        using var reader = new TarReader(stream);
        if (await reader.GetNextEntryAsync(copyData: false, cancellationToken) is not { } entry ||
            entry.EntryType is not (TarEntryType.RegularFile or TarEntryType.V7RegularFile) || entry.DataStream is null ||
            entry.Name.TrimEnd('/') != Path.GetFileName(path) || entry.Length > limit)
        {
            return null;
        }

        return await BoundedStreamReader.ReadToByteArrayAsync(
            entry.DataStream, (int)Math.Min(limit, Array.MaxLength), cancellationToken: cancellationToken);
    }

    private async Task StartContainerCoreAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post, $"containers/{container}/start", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotModified)
        {
            return;
        }

        await EnsureAsync(response, cancellationToken);
    }

    private async Task RemoveContainerCoreAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Delete, $"containers/{container}?force=true&v=true", null,
            cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return;
        }

        await EnsureAsync(response, cancellationToken);
    }

    private async Task<bool> KillContainerCoreAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post, $"containers/{container}/kill", null, cancellationToken);
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.Conflict)
        {
            return false;
        }

        await EnsureAsync(response, cancellationToken);
        return true;
    }

    private async Task<T> CallAsync<T>(TimeSpan timeout, Func<CancellationToken, Task<T>> call, CancellationToken cancellationToken)
    {
        using var limit = DeadlineScope.Start(cancellationToken, timeout);
        try
        {
            return await call(limit.Token);
        }
        catch (OperationCanceledException error)
        {
            if (limit.IsDeadlineExpired)
            {
                throw limit.Translate(
                    error,
                    () => new DockerEngineException($"The Docker Engine did not answer within {timeout.TotalSeconds:0} seconds.", error));
            }

            if (!cancellationToken.IsCancellationRequested)
            {
                throw new DockerEngineException($"The Docker Engine did not answer within {timeout.TotalSeconds:0} seconds.", error);
            }

            throw;
        }
        catch (Exception error) when (error is HttpRequestException or IOException or SocketException or JsonException
            or InvalidDataException or InvalidOperationException or FormatException or NotSupportedException)
        {
            throw new DockerEngineException("The Docker Engine did not answer correctly.", error);
        }
    }

    private async Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, HttpContent? content,
        CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(method, path) { Content = content };
        return await this.http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
    }

    private static async Task EnsureAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        if (response.IsSuccessStatusCode)
        {
            return;
        }

        using var payload = await BoundedStreamReader.ReadToPooledWriterAsync(
            response.Content, BoundedStreamReader.DefaultMaxBytes, cancellationToken);
        string body = Encoding.UTF8.GetString(BoundedStreamReader.StripUtf8Bom(payload.WrittenSpan));
        throw new DockerEngineException(
            $"The Docker Engine returned {(int)response.StatusCode}: {(body.Length > 512 ? body[..512] : body)}");
    }

    /// <summary>Each successful open hands the transport to its caller. A failed open releases it here.</summary>
    [ResourcePrimitive]
    private static class EngineTransport
    {
        internal static HttpClient Open(Uri endpoint)
        {
            var handler = new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) };
            try
            {
                var address = ConfigureEndpoint(handler, endpoint);
                return new HttpClient(handler) { BaseAddress = address, Timeout = Timeout.InfiniteTimeSpan };
            }
            catch
            {
                handler.Dispose();
                throw;
            }
        }

        private static Uri ConfigureEndpoint(SocketsHttpHandler handler, Uri endpoint)
        {
            switch (endpoint.Scheme)
            {
                case "unix":
                    string path = endpoint.AbsolutePath;
                    handler.ConnectCallback = (_, ct) => ConnectUnixSocketAsync(path, ct);
                    return new Uri("http://docker.local/");

                case "npipe":
                    string pipe = endpoint.Segments[^1];
                    handler.ConnectCallback = (_, ct) => ConnectNamedPipeAsync(pipe, ct);
                    return new Uri("http://docker.local/");

                case "http" or "tcp":
                    return new UriBuilder(endpoint) { Scheme = "http" }.Uri;

                default:
                    throw new ArgumentException($"The Docker endpoint scheme '{endpoint.Scheme}' is not supported.", nameof(endpoint));
            }
        }

        private static async ValueTask<Stream> ConnectUnixSocketAsync(string path, CancellationToken cancellationToken)
        {
            var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            try
            {
                await socket.ConnectAsync(new UnixDomainSocketEndPoint(path), cancellationToken);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        private static async ValueTask<Stream> ConnectNamedPipeAsync(string pipe, CancellationToken cancellationToken)
        {
            var stream = new NamedPipeClientStream(".", pipe, PipeDirection.InOut, PipeOptions.Asynchronous);
            try
            {
                await stream.ConnectAsync(cancellationToken);
                return stream;
            }
            catch
            {
                await stream.DisposeAsync();
                throw;
            }
        }
    }
}
