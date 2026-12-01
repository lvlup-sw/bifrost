using System.Net;
using System.Text;
using System.Text.Json;

namespace Strategos.Ontology.Embeddings.Tests;

/// <summary>
/// Local HTTP listener that records embedding API requests and answers with a
/// fixed vector. Stands in for the remote embedding endpoint so a test can see
/// whether <see cref="OpenAiCompatibleEmbeddingProvider"/> opened a connection
/// and what body it wrote.
/// </summary>
internal sealed class LoopbackEmbeddingServer : IAsyncDisposable
{
    private readonly HttpListener _listener;
    private readonly List<string> _bodies = [];
    private readonly Task _loop;
    private int _requestCount;

    private LoopbackEmbeddingServer(HttpListener listener, int port)
    {
        _listener = listener;
        Endpoint = $"http://127.0.0.1:{port}";
        _loop = Task.Run(ListenAsync);
    }

    public string Endpoint { get; }

    public int RequestCount => Volatile.Read(ref _requestCount);

    public IReadOnlyList<string> Bodies
    {
        get
        {
            lock (_bodies)
            {
                return _bodies.ToArray();
            }
        }
    }

    public static LoopbackEmbeddingServer Start()
    {
        var port = FreePort();
        var listener = new HttpListener();
        listener.Prefixes.Add($"http://127.0.0.1:{port}/");
        listener.Start();
        return new LoopbackEmbeddingServer(listener, port);
    }

    public async ValueTask DisposeAsync()
    {
        _listener.Stop();
        _listener.Close();

        // The accept loop is the only work on this task, and Stop unblocks it.
#pragma warning disable VSTHRD003
        try
        {
            await _loop;
        }
        catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or IOException)
        {
        }
#pragma warning restore VSTHRD003
    }

    private async Task ListenAsync()
    {
        try
        {
            await AcceptLoopAsync();
        }
        catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or IOException)
        {
        }
    }

    private async Task AcceptLoopAsync()
    {
        while (_listener.IsListening)
        {
            HttpListenerContext context;
            try
            {
                context = await _listener.GetContextAsync();
            }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException)
            {
                break;
            }

            using var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8);
            var body = await reader.ReadToEndAsync();
            lock (_bodies)
            {
                _bodies.Add(body);
            }

            Interlocked.Increment(ref _requestCount);

            var count = 1;
            try
            {
                using var document = JsonDocument.Parse(body);
                count = document.RootElement.GetProperty("input").GetArrayLength();
            }
            catch (JsonException)
            {
                count = 1;
            }

            var data = Enumerable.Range(0, count)
                .Select(index => new { embedding = new[] { 1.0f, 0.0f }, index })
                .ToArray();
            var json = JsonSerializer.Serialize(new { data });
            var bytes = Encoding.UTF8.GetBytes(json);
            context.Response.StatusCode = (int)HttpStatusCode.OK;
            context.Response.ContentType = "application/json";
            context.Response.ContentLength64 = bytes.Length;
            await context.Response.OutputStream.WriteAsync(bytes);
            context.Response.Close();
        }
    }

    private static int FreePort()
    {
        var tcp = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        tcp.Start();
        var port = ((IPEndPoint)tcp.LocalEndpoint).Port;
        tcp.Stop();
        return port;
    }
}
