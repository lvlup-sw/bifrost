using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Samples.OrderExport;

internal static class ExportWorkers
{
    internal static void Register(IServiceCollection services, WorkerManifest worker, ActivationManifest activation, ExportArtifacts artifacts)
    {
        services.AddSingleton(artifacts);
        services.AddScoped<PreviewOrdersHandler>();
        services.AddScoped<WriteCsvHandler>();

        var jobs = services.AddBifrostDurableWorker(worker, activation, activation.Workers, ExportJson.Default.Options);
        jobs.For(OrderExportDefinition.Jobs.PreviewOrdersV1).Use<PreviewOrdersHandler>();
        jobs.For(OrderExportDefinition.Jobs.WriteCsvV2).Use<WriteCsvHandler>();
    }
}

internal sealed record PreviewReport(string Batch, int RowCount, ImmutableArray<OrderRow> Sample);

internal sealed class PreviewOrdersHandler(ExportArtifacts artifacts) : IJobHandler<ExportRequest, ExportResult>
{
    public ValueTask<ExportResult> HandleAsync(ExportRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        var preview = new PreviewReport(request.Batch, request.Rows.Length, [.. request.Rows.Take(3)]);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(preview, ExportJson.Default.PreviewReport);
        return artifacts.RenderAsync(request, context, bytes, "application/json", "json", cancellationToken);
    }
}

internal sealed class WriteCsvHandler(ExportArtifacts artifacts) : IJobHandler<ExportRequest, ExportResult>
{
    public ValueTask<ExportResult> HandleAsync(ExportRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        var csv = new StringBuilder("order,quantity\n");
        foreach (var row in request.Rows.OrderBy(row => row.Order, StringComparer.Ordinal))
        {
            csv.Append(new OperationKey(row.Order).Value).Append(',').Append(row.Quantity.ToString(CultureInfo.InvariantCulture)).Append('\n');
        }

        return artifacts.RenderAsync(request, context, Encoding.UTF8.GetBytes(csv.ToString()), "text/csv", "csv", cancellationToken);
    }
}

// Handlers render private content. The launcher must still hold the generation fence to accept it as a candidate.
internal sealed class ExportArtifacts(string directory)
{
    internal async ValueTask<ExportResult> RenderAsync(ExportRequest request, JobAttemptContext context, byte[] bytes,
        string mediaType, string extension, CancellationToken ct)
    {
        if (!ExportSourceSnapshot.Matches(request.Source, request.Rows))
        {
            throw new InvalidOperationException("Order rows must match the pinned source snapshot.");
        }

        string digest = LocalExportWorker.Digest(bytes);
        await LocalExportWorker.StoreImmutableAsync(Path.Combine(directory, digest), bytes, ct);
        var location = $"{new OperationKey(context.Tenant).Value}/{context.AttemptId:N}.{extension}";
        return new(new ArtifactRefV1(1, location, digest, mediaType, bytes.LongLength), context.EffectId, request.Rows.Length, request.Source);
    }

    internal async Task<byte[]> ReadAsync(ArtifactRefV1 artifact, CancellationToken ct)
    {
        var bytes = await File.ReadAllBytesAsync(LocalExportWorker.FilePath(directory, artifact.Sha256), ct);
        if (bytes.LongLength != artifact.Length || LocalExportWorker.Digest(bytes) != artifact.Sha256)
        {
            throw new InvalidDataException("The rendered bytes differ from the handler receipt.");
        }

        return bytes;
    }
}
