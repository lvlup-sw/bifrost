using System.Collections.Frozen;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using CommunityToolkit.HighPerformance.Buffers;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Committed JSON and provenance for one named End occurrence.</summary>
public sealed record WorkflowEmissionReceipt(Guid Id, CompletionReceipt Completion, string Schema, int MessageVersion,
    string CodecDigest, string PayloadDigest, string Payload)
{
    /// <summary>Computes the stable receipt key for a committed terminal run revision.</summary>
    public static Guid Key(WorkflowRunIdentity run, long revision, string end)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(run.ActivationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(end);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(revision);
        var identity = FormattableString.Invariant($"bifrost:end:v1:{WorkflowRunDocument.Key(run):N}:{run.ActivationId}:{revision}:{end}");
        using var utf8 = SpanOwner<byte>.Allocate(Encoding.UTF8.GetByteCount(identity));
        Encoding.UTF8.GetBytes(identity, utf8.Span);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(utf8.Span, hash);
        return new Guid(hash[..16]);
    }

    /// <summary>Verifies a received envelope against committed bytes and locks its generation until the handler commits.</summary>
    public static async Task<WorkflowEmissionReceipt?> ReadCurrentAsync(WorkflowTransactionContext context,
        Guid emissionId, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        var receipt = await SqlDeliveryAndEmissionStore.LoadEmissionAsync(context, emissionId, cancellationToken);
        Span<byte> bodyDigest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(body.Span, bodyDigest);
        bool payloadMatches = false;
        if (receipt is not null &&
            receipt.Completion.EmissionId == emissionId &&
            receipt.PayloadDigest == Convert.ToHexStringLower(bodyDigest))
        {
            int expectedByteCount = Encoding.UTF8.GetByteCount(receipt.Payload);
            if (body.Span.Length == expectedByteCount)
            {
                using var expectedBytes = SpanOwner<byte>.Allocate(expectedByteCount);
                Encoding.UTF8.GetBytes(receipt.Payload, expectedBytes.Span);
                payloadMatches = body.Span.SequenceEqual(expectedBytes.Span);
            }
        }

        if (!payloadMatches)
        {
            throw new InvalidDataException("The terminal delivery must match its committed receipt.");
        }

        var run = receipt!.Completion;
        var current = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, cancellationToken);
        return current == run.Generation ? receipt : null;
    }
}

/// <summary>Connects a pinned terminal schema reader to a concrete Wolverine message.</summary>
public static class TerminalMessageRegistration
{
    /// <summary>Registers the version, reader digest and JSON codec for a deployed message contract.</summary>
    public static IServiceCollection AddWorkflowTerminalMessage<T>(this IServiceCollection services,
        string schema, int version, string readerDigest, JsonTypeInfo<T> codec) where T : class, IWorkflowTerminalMessage
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(version);
        ArgumentNullException.ThrowIfNull(codec);
        if (readerDigest is not { Length: 64 } || readerDigest.Any(c => !char.IsAsciiHexDigitLower(c)))
        {
            throw new ArgumentException("A lowercase SHA-256 reader digest is required.", nameof(readerDigest));
        }

        DurableSchemaPreflight.Register(services, "workflow");
        return services.AddSingleton(new TerminalMessageCodec(StringPool.Shared.GetOrAdd(schema), version, readerDigest, codec));
    }
}

internal sealed record TerminalMessageCodec(string Schema, int Version, string Digest, JsonTypeInfo Json);

internal sealed class DurableTerminalMessages(IEnumerable<TerminalMessageCodec> codecs, ITerminalOutboxEmitter outboxEmitter)
{
    private readonly FrozenDictionary<(string, int, string), TerminalMessageCodec> catalog =
        codecs.ToFrozenDictionary(codec => (codec.Schema, codec.Version, codec.Digest));

    internal void Validate(WorkflowActivation activation)
    {
        foreach (var emission in activation.Coordinator.Workflows.SelectMany(flow => flow.Nodes).Select(node => node.Emit).OfType<TerminalEmission>())
        {
            _ = this.Resolve(activation, emission);
        }
    }

    internal async Task StageAsync(WorkflowTransactionContext context, WorkflowActivation activation, IContinuationBindings bindings, TerminalEmission emission,
        WorkflowTerminalArrival arrival, CancellationToken cancellationToken)
    {
        var (codec, destination, receipt, message, payloadBytes) = this.ProjectEmission(activation, bindings, emission, arrival);
        await SqlDeliveryAndEmissionStore.InsertEmissionAsync(context, receipt, cancellationToken);
        if (context.RecordHistory)
        {
            var at = await DurableCoordinator.DatabaseNowAsync(context, cancellationToken);
            context.Record(arrival.Run.Run, "TerminalEmitted", arrival.End, at, receipt.Id, detail: codec.Schema);
        }

        await context.ObserveWriteAsync("terminal-receipt", cancellationToken);
        if (outboxEmitter is LegacyWolverineTerminalOutboxEmitter)
        {
            await outboxEmitter.StageInContextAsync(context, message, destination, payloadBytes, cancellationToken);
            return;
        }

        var handle = await outboxEmitter.StageInTransactionAsync(
            context.Transaction,
            message,
            destination,
            payloadBytes,
            () => context.ObserveWriteAsync("terminal-envelope", cancellationToken),
            cancellationToken);
        WorkflowTransactions.RegisterPostCommitFlushHandle(context, handle);
    }

    internal async Task<IOutboxFlushHandle> StageKernelAsync(
        NpgsqlTransaction transaction,
        string serviceSchema,
        bool recordHistory,
        WorkflowActivation activation,
        IContinuationBindings bindings,
        TerminalEmission emission,
        WorkflowTerminalArrival arrival,
        Func<string, ValueTask>? observeWrite,
        CancellationToken cancellationToken)
    {
        var (codec, destination, receipt, message, payloadBytes) = this.ProjectEmission(activation, bindings, emission, arrival);
        await SqlDeliveryAndEmissionStore.InsertEmissionAsync(transaction.Connection!, transaction, serviceSchema, receipt, cancellationToken);
        if (recordHistory)
        {
            await using var clockCmd = new NpgsqlCommand("SELECT clock_timestamp()", transaction.Connection, transaction);
            var at = new DateTimeOffset((DateTime)(await clockCmd.ExecuteScalarAsync(cancellationToken))!);
            await EmbeddedWorkflowKernelStore.AppendKernelHistoryInTxAsync(
                transaction.Connection!,
                transaction,
                serviceSchema,
                arrival.Run.Id,
                arrival.Run.Run.Tenant,
                arrival.Run.Run.Scope,
                arrival.Run.Run.Generation,
                "TerminalEmitted",
                arrival.End,
                at,
                receipt.Id,
                attempt: null,
                detail: codec.Schema,
                cancellationToken);
        }

        if (observeWrite is not null)
        {
            await observeWrite("terminal-receipt");
        }

        return await outboxEmitter.StageInTransactionAsync(
            transaction,
            message,
            destination,
            payloadBytes,
            observeWrite is null ? null : () => observeWrite("terminal-envelope"),
            cancellationToken);
    }

    private (TerminalMessageCodec Codec, Uri Destination, WorkflowEmissionReceipt Receipt, IWorkflowTerminalMessage Message, byte[] PayloadUtf8) ProjectEmission(
        WorkflowActivation activation,
        IContinuationBindings bindings,
        TerminalEmission emission,
        WorkflowTerminalArrival arrival)
    {
        var (codec, destination) = this.Resolve(activation, emission);
        var run = arrival.Run;
        var id = WorkflowEmissionReceipt.Key(run.Run, run.Revision, arrival.End);
        var ticket = arrival.Approval;
        var approval = ticket is null ? null : new TerminalApproval(ticket.Id, ticket.Node, arrival.Grant!, ticket.DecisionId!.Value,
            ticket.Outcome!.Value.ToString(), ticket.Actor, ticket.DecidedAt!.Value);
        var completion = new CompletionReceipt(id, run.Id, run.Run.Tenant, run.Run.Scope, run.Run.Generation, run.Run.Workflow,
            run.Run.GraphDigest, activation.Manifest.Identity, arrival.End, run.Revision, approval, arrival.Dispatch?.Address.InvocationId,
            arrival.Dispatch?.WorkId, arrival.Dispatch?.Revision, arrival.ChildCall);
        var projected = bindings.Invoke(emission.Projection,
            [run.State, JsonSerializer.SerializeToElement(completion, DurableWebJsonContext.Default.CompletionReceipt)]);
        if (projected.Deserialize(codec.Json) is not IWorkflowTerminalMessage message || message.GetType() != codec.Json.Type || message.EmissionId != id)
        {
            throw new InvalidDataException("A terminal projection must preserve its emission identity.");
        }

        using var buffer = new ArrayPoolBufferWriter<byte>();
        var serializerOptions = codec.Json.Options;
        using (var json = new Utf8JsonWriter(buffer, new JsonWriterOptions
        {
            Encoder = serializerOptions.Encoder,
            Indented = serializerOptions.WriteIndented,
            IndentCharacter = serializerOptions.IndentCharacter,
            IndentSize = serializerOptions.IndentSize,
            NewLine = serializerOptions.NewLine,
        }))
        {
            JsonSerializer.Serialize(json, message, codec.Json);
        }

        var writtenBytes = buffer.WrittenSpan.ToArray();
        Span<byte> payloadDigest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(writtenBytes, payloadDigest);
        var receipt = new WorkflowEmissionReceipt(id, completion, codec.Schema, codec.Version, codec.Digest,
            Convert.ToHexStringLower(payloadDigest), Encoding.UTF8.GetString(writtenBytes));
        return (codec, destination, receipt, message, writtenBytes);
    }

    private (TerminalMessageCodec Codec, Uri Destination) Resolve(WorkflowActivation activation, TerminalEmission emission)
    {
        var schema = StringPool.Shared.GetOrAdd(emission.Projection.OutputSchema);
        var digest = activation.Manifest.CoordinatorReaders.Single(reader => reader.Name == schema).Digest;
        if (!this.catalog.TryGetValue((schema, emission.MessageVersion, digest), out var codec))
        {
            throw new InvalidOperationException($"Missing terminal codec for {schema} version {emission.MessageVersion} and reader {digest}.");
        }

        var destination = outboxEmitter.ValidateRoute(codec.Json.Type, schema);
        return (codec, destination);
    }
}

internal sealed record TerminalCoordinatorRole(string GraphDigest, int SchemaVersion);

internal sealed class TerminalMessagePreflight(IServiceProvider services, IEnumerable<TerminalCoordinatorRole> roles) : IHostedLifecycleService
{
    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        var catalog = services.GetService<WorkflowActivationCatalog>();
        var emitting = catalog?.Activations.Where(a => a.Coordinator.Header.RoleSchemaVersion == 2).ToArray() ?? [];
        if (roles.Any(role => role.SchemaVersion == 2 && !emitting.Any(a => a.Manifest.GraphDigest == role.GraphDigest)))
        {
            throw new InvalidOperationException("The emitting coordinator requires its pinned workflow activation.");
        }

        if (emitting.Length == 0)
        {
            return;
        }

        var documents = services.GetRequiredService<IDocumentStore>();
        _ = await SqlDeliveryAndEmissionStore.CountEmissionsAsync(documents, cancellationToken);
        var messages = services.GetRequiredService<DurableTerminalMessages>();
        var emitter = services.GetRequiredService<ITerminalOutboxEmitter>();
        await emitter.ConfigureTransportAsync(cancellationToken);
        foreach (var activation in emitting)
        {
            messages.Validate(activation);
        }
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
