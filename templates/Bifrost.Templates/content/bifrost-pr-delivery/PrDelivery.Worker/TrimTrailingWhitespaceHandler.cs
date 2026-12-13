using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Microsoft.Extensions.DependencyInjection;
using PrDelivery.Catalog;

namespace PrDelivery.Worker;

/// <summary>
/// The placeholder patch handler: it removes trailing spaces and tabs from each line. Replace it with your agent. The
/// handler runs with no network and no credentials, and it returns edits only. The publisher writes them.
/// </summary>
public sealed class TrimTrailingWhitespaceHandler : IJobHandler<PatchRequest, Patch>
{
    /// <inheritdoc/>
    public ValueTask<Patch> HandleAsync(PatchRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edits = ImmutableArray.CreateBuilder<FileEdit>();
        foreach (var file in request.Files)
        {
            var lines = file.Content.Split('\n');
            var trimmed = string.Join('\n', lines.Select(line => line.EndsWith('\r')
                ? line[..^1].TrimEnd(' ', '\t') + "\r"
                : line.TrimEnd(' ', '\t')));
            if (trimmed != file.Content)
            {
                edits.Add(new FileEdit(file.Path, DeliveryIdentity.Sha256(file.Content), trimmed));
            }
        }

        return ValueTask.FromResult(new Patch(request.Revision, edits.ToImmutable()));
    }
}

/// <summary>
/// Runs one isolated assignment: it reads the request file, checks that the request belongs to its revision, runs the
/// handler and writes the result file. Every isolation backend uses the paths of <see cref="WorkerIsolationProtocol"/>.
/// </summary>
public static class PatchWorker
{
    /// <summary>Runs the assignment at the request path and writes the result path. Returns the process exit code.</summary>
    public static async Task<int> RunAsync(string requestPath, string resultPath, CancellationToken cancellationToken = default)
    {
        IsolatedWorkerRequest? request;
        try
        {
            await using var input = File.OpenRead(requestPath);
            request = await JsonSerializer.DeserializeAsync(input, WorkerIsolationProtocol.Request, cancellationToken);
        }
        catch (Exception error) when (error is IOException or JsonException or UnauthorizedAccessException)
        {
            await Console.Error.WriteLineAsync($"Cannot read the request: {error.Message}");
            return 2;
        }

        if (request is null || await RunAsync(request, cancellationToken) is not { } result)
        {
            await Console.Error.WriteLineAsync("The request does not match its revision, or the handler failed.");
            return 1;
        }

        Directory.CreateDirectory(Path.GetDirectoryName(resultPath)!);
        await File.WriteAllBytesAsync(resultPath, JsonSerializer.SerializeToUtf8Bytes(result), cancellationToken);
        return 0;
    }

    /// <summary>Runs one request through the scoped handler. Returns null when the request is incomplete or does not match its revision.</summary>
    public static async Task<JsonElement?> RunAsync(IsolatedWorkerRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Input.ValueKind is not JsonValueKind.Object || request.Address is null)
        {
            return null;
        }

        PatchRequest patchRequest;
        try
        {
            patchRequest = DeliveryJson.Read<PatchRequest>(request.Input);
        }
        catch (JsonException)
        {
            return null;
        }

        var revision = patchRequest.Revision;
        if (request.InputSchema != DeliveryCatalog.RequestSchema || revision is null ||
            request.Address.Scope != revision.Scope || request.Address.Generation != revision.Generation)
        {
            return null;
        }

        var activation = DeliveryCatalog.Activation(new()).Current.Manifest;
        var services = new ServiceCollection();
        services.AddScoped<TrimTrailingWhitespaceHandler>();
        services.AddBifrostDurableWorker(DeliveryCatalog.CompiledService.Worker, activation, activation.Workers, DeliveryJson.Options)
            .For(DeliveryCatalog.Jobs.PreparePatchV1).Use<TrimTrailingWhitespaceHandler>();
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        try
        {
            return await provider.GetRequiredService<DurableWorkerHandlers>().InvokeAsync(request, cancellationToken);
        }
        catch (Exception error) when (error is InvalidOperationException or ArgumentException or JsonException)
        {
            await Console.Error.WriteLineAsync($"The handler failed: {error.Message}");
            return null;
        }
    }
}
