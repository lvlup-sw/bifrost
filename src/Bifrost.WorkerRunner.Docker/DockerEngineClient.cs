using System.Formats.Tar;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>The state of one container as the Engine reports it.</summary>
internal sealed record DockerContainerState(string Id, string Status, int ExitCode, IReadOnlyDictionary<string, string> Labels);

/// <summary>The Engine call failed in a way that leaves the remote state unknown.</summary>
internal sealed class DockerEngineException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The Docker Engine HTTP endpoints that the isolation backend uses, over a Unix socket, a named pipe or TCP.</summary>
internal sealed class DockerEngineClient : IDisposable
{
    private readonly HttpClient http;

    internal DockerEngineClient(Uri endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        var handler = new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) };
        Uri baseAddress;
        if (endpoint.Scheme == "unix")
        {
            string path = endpoint.AbsolutePath;
            handler.ConnectCallback = async (_, ct) =>
            {
                var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
                try
                {
                    await socket.ConnectAsync(new UnixDomainSocketEndPoint(path), ct);
                    return new NetworkStream(socket, ownsSocket: true);
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }
            };
            baseAddress = new Uri("http://docker.local/");
        }
        else if (endpoint.Scheme == "npipe")
        {
            string pipe = endpoint.Segments[^1];
            handler.ConnectCallback = async (_, ct) =>
            {
                var stream = new System.IO.Pipes.NamedPipeClientStream(".", pipe, System.IO.Pipes.PipeDirection.InOut,
                    System.IO.Pipes.PipeOptions.Asynchronous);
                await stream.ConnectAsync(ct);
                return stream;
            };
            baseAddress = new Uri("http://docker.local/");
        }
        else if (endpoint.Scheme is "http" or "tcp")
        {
            baseAddress = new UriBuilder(endpoint) { Scheme = "http" }.Uri;
        }
        else
        {
            handler.Dispose();
            throw new ArgumentException($"The Docker endpoint scheme '{endpoint.Scheme}' is not supported.", nameof(endpoint));
        }

        this.http = new HttpClient(handler) { BaseAddress = baseAddress, Timeout = Timeout.InfiniteTimeSpan };
    }

    public void Dispose() => this.http.Dispose();

    internal async Task<DockerContainerState?> InspectContainerAsync(string name, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get, $"containers/{name}/json", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        var body = await response.Content.ReadFromJsonAsync<JsonObject>(cancellationToken)
            ?? throw new DockerEngineException("The Engine returned an empty container description.");
        var state = body["State"] as JsonObject;
        var labels = new Dictionary<string, string>(StringComparer.Ordinal);
        if (body["Config"]?["Labels"] is JsonObject labelObject)
        {
            foreach (var (key, value) in labelObject)
            {
                if (value?.GetValueKind() == JsonValueKind.String)
                {
                    labels[key] = value.GetValue<string>();
                }
            }
        }

        return new DockerContainerState(
            body["Id"]?.GetValue<string>() ?? throw new DockerEngineException("The container has no ID."),
            state?["Status"]?.GetValue<string>() ?? "unknown",
            state?["ExitCode"]?.GetValue<int>() ?? -1,
            labels);
    }

    /// <summary>Returns the local image ID for a reference, or null when the Engine has no such image.</summary>
    internal async Task<string?> InspectImageAsync(string reference, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get, $"images/{reference}/json", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        var body = await response.Content.ReadFromJsonAsync<JsonObject>(cancellationToken);
        return body?["Id"]?.GetValue<string>();
    }

    internal async Task<bool> PullImageAsync(string reference, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post,
            $"images/create?fromImage={Uri.EscapeDataString(reference)}", null, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            return false;
        }

        string progress = await response.Content.ReadAsStringAsync(cancellationToken);
        return !progress.Contains("\"error\"", StringComparison.Ordinal);
    }

    /// <summary>Creates the named container. Returns false when a container with that name already exists.</summary>
    internal async Task<bool> CreateContainerAsync(string name, JsonObject specification, CancellationToken cancellationToken)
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

    internal async Task PutFilesAsync(string container, string directory, IReadOnlyDictionary<string, byte[]> files,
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
                var entry = new PaxTarEntry(TarEntryType.RegularFile, path)
                {
                    DataStream = new MemoryStream(bytes, writable: false),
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

    /// <summary>Reads one regular file from the container, or null when the file does not exist or is larger than the limit.</summary>
    internal async Task<byte[]?> GetFileAsync(string container, string path, long limit, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Get,
            $"containers/{container}/archive?path={Uri.EscapeDataString(path)}", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureAsync(response, cancellationToken);
        await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        using var reader = new TarReader(stream);
        while (await reader.GetNextEntryAsync(copyData: false, cancellationToken) is { } entry)
        {
            if (entry.EntryType is not (TarEntryType.RegularFile or TarEntryType.V7RegularFile) || entry.DataStream is null)
            {
                continue;
            }

            if (entry.Length > limit)
            {
                return null;
            }

            using var buffer = new MemoryStream();
            await entry.DataStream.CopyToAsync(buffer, cancellationToken);
            return buffer.ToArray();
        }

        return null;
    }

    internal async Task StartContainerAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post, $"containers/{container}/start", null, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotModified)
        {
            return;
        }

        await EnsureAsync(response, cancellationToken);
    }

    /// <summary>Kills and removes the container with its anonymous volumes. Returns normally when it is already gone.</summary>
    internal async Task RemoveContainerAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Delete, $"containers/{container}?force=true&v=true", null,
            cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return;
        }

        await EnsureAsync(response, cancellationToken);
    }

    internal async Task KillContainerAsync(string container, CancellationToken cancellationToken)
    {
        using var response = await this.SendAsync(HttpMethod.Post, $"containers/{container}/kill", null, cancellationToken);
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.Conflict)
        {
            return;
        }

        await EnsureAsync(response, cancellationToken);
    }

    private async Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, HttpContent? content,
        CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(method, path) { Content = content };
        try
        {
            return await this.http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        }
        catch (Exception error) when (error is HttpRequestException or IOException or SocketException)
        {
            throw new DockerEngineException("The Docker Engine did not answer.", error);
        }
    }

    private static async Task EnsureAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        if (response.IsSuccessStatusCode)
        {
            return;
        }

        string body = await response.Content.ReadAsStringAsync(cancellationToken);
        throw new DockerEngineException(
            $"The Docker Engine returned {(int)response.StatusCode}: {(body.Length > 512 ? body[..512] : body)}");
    }
}
