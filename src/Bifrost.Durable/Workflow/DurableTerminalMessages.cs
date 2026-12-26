using System.Collections.Frozen;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using CommunityToolkit.HighPerformance.Buffers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed record WorkflowTerminalArrival(
    WorkflowRunDocument Run, string End, WorkflowApprovalDocument? Approval, string? Grant,
    OutcomeNotification? Dispatch, Guid? ChildCall, string? Arm = null);

/// <summary>Committed JSON and provenance for one named End occurrence.</summary>
public sealed record WorkflowEmissionReceipt(Guid Id, CompletionReceipt Completion, string Schema, int MessageVersion,
    string CodecDigest, string PayloadDigest, string Payload)
{
    [System.Text.Json.Serialization.JsonInclude]
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    internal string? Arm { get; init; }

    /// <summary>Computes the stable receipt key for a committed terminal run revision.</summary>
    public static Guid Key(WorkflowRunIdentity run, long revision, string end) =>
        Key(run, revision, end, arm: null);

    internal static Guid Key(WorkflowRunIdentity run, long revision, string end, string? arm)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(run.ActivationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(end);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(revision);
        var identity = string.IsNullOrEmpty(arm)
            ? FormattableString.Invariant($"bifrost:end:v1:{WorkflowRunDocument.Key(run):N}:{run.ActivationId}:{revision}:{end}")
            : FormattableString.Invariant($"bifrost:end:v1:{WorkflowRunDocument.Key(run):N}:{run.ActivationId}:{revision}:{end}:{arm}");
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

/// <summary>Projects terminal messages into receipts and relays the committed receipts to the configured emitter.</summary>
/// <remarks>
/// A transition that ends with a message commits only its receipt, with <c>relay_state = 0</c>. No envelope is staged in
/// that transaction. After the commit, <see cref="TerminalMessageRelay"/> sends the message with the emission id as its
/// identity and marks the receipt as sent.
/// </remarks>
internal sealed class DurableTerminalMessages : IAsyncDisposable
{
    private readonly FrozenDictionary<(string, int, string), TerminalMessageCodec> catalog;
    private readonly ITerminalOutboxEmitter outboxEmitter;
    private readonly Lazy<TerminalMessageRelay> relay;

    /// <summary>Initializes the catalog and a relay that starts at the first wake or at coordinator startup.</summary>
    public DurableTerminalMessages(IEnumerable<TerminalMessageCodec> codecs, ITerminalOutboxEmitter outboxEmitter, IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(codecs);
        ArgumentNullException.ThrowIfNull(outboxEmitter);
        ArgumentNullException.ThrowIfNull(services);
        this.catalog = codecs.ToFrozenDictionary(codec => (codec.Schema, codec.Version, codec.Digest));
        this.outboxEmitter = outboxEmitter;
        this.relay = new Lazy<TerminalMessageRelay>(() => new TerminalMessageRelay(
            this,
            outboxEmitter,
            DurableWorkflowRegistration.DataSource(services),
            SqlDeliveryAndEmissionStore.SchemaOf(services.GetRequiredService<DurableRecordStore>()),
            services.GetService<TimeProvider>() ?? TimeProvider.System,
            (services.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance).CreateLogger<TerminalMessageRelay>()));
    }

    /// <summary>Gets the relay of this host.</summary>
    internal TerminalMessageRelay Relay => this.relay.Value;

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (this.relay.IsValueCreated)
        {
            await this.relay.Value.DisposeAsync();
        }
    }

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
        var (codec, receipt) = this.ProjectEmission(activation, bindings, emission, arrival);
        await SqlDeliveryAndEmissionStore.InsertEmissionAsync(context, receipt, cancellationToken);
        if (context.RecordHistory)
        {
            var at = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, cancellationToken);
            context.Record(arrival.Run.Run, "TerminalEmitted", arrival.End, at, receipt.Id, detail: codec.Schema);
        }

        await context.ObserveWriteAsync("terminal-receipt", cancellationToken);
        WorkflowTransactions.RegisterPostCommitFlushHandle(context, this.Relay.WakeHandle);
    }

    /// <summary>
    /// Projects the terminal message of a kernel run before its transition is sent, and gives it as the side record that
    /// commits with the terminal state. No transaction is open while the projection runs (DR-8).
    /// </summary>
    /// <returns>The side record, the emission id, the message schema, and the handle that wakes the relay after the commit.</returns>
    internal (Kernel.WorkflowKernel.KernelSideRecord Record, Guid EmissionId, string Schema, IOutboxFlushHandle Wake) ProjectKernelMessage(
        WorkflowActivation activation,
        IContinuationBindings bindings,
        TerminalEmission emission,
        WorkflowTerminalArrival arrival)
    {
        var (codec, receipt) = this.ProjectEmission(activation, bindings, emission, arrival);
        var record = Kernel.WorkflowKernel.KernelSideRecord.TerminalMessage(
            receipt.Id,
            receipt.MessageVersion,
            arrival.End,
            receipt.Schema,
            receipt.CodecDigest,
            receipt.PayloadDigest,
            JsonSerializer.Serialize(receipt, DurableWebJsonContext.Default.WorkflowEmissionReceipt));
        return (record, receipt.Id, codec.Schema, this.Relay.WakeHandle);
    }

    /// <summary>Turns a committed receipt back into its message, its route and its exact bytes for the relay.</summary>
    /// <remarks>
    /// The bytes are the committed payload. The payload digest, the message type, the codec of the receipt and the emission
    /// id are checked again, so the relay sends only the bytes that the transition committed.
    /// </remarks>
    internal (IWorkflowTerminalMessage Message, Uri Destination, byte[] Body) PrepareRelay(WorkflowEmissionReceipt receipt)
    {
        ArgumentNullException.ThrowIfNull(receipt);
        if (!this.catalog.TryGetValue((receipt.Schema, receipt.MessageVersion, receipt.CodecDigest), out var codec))
        {
            throw new InvalidOperationException(
                $"Missing terminal codec for {receipt.Schema} version {receipt.MessageVersion} and reader {receipt.CodecDigest}.");
        }

        var body = Encoding.UTF8.GetBytes(receipt.Payload);
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(body, digest);
        if (!string.Equals(Convert.ToHexStringLower(digest), receipt.PayloadDigest, StringComparison.Ordinal))
        {
            throw new InvalidDataException("A relayed terminal payload must match its committed digest.");
        }

        if (JsonSerializer.Deserialize(body, codec.Json) is not IWorkflowTerminalMessage message ||
            message.GetType() != codec.Json.Type || message.EmissionId != receipt.Id)
        {
            throw new InvalidDataException("A relayed terminal message must keep its emission identity.");
        }

        return (message, this.outboxEmitter.ValidateRoute(codec.Json.Type, codec.Schema), body);
    }

    private (TerminalMessageCodec Codec, WorkflowEmissionReceipt Receipt) ProjectEmission(
        WorkflowActivation activation,
        IContinuationBindings bindings,
        TerminalEmission emission,
        WorkflowTerminalArrival arrival)
    {
        var (codec, _) = this.Resolve(activation, emission);
        var run = arrival.Run;
        var id = WorkflowEmissionReceipt.Key(run.Run, run.Revision, arrival.End, arrival.Arm);
        var ticket = arrival.Approval;
        var decidedAt = ticket?.DecidedAt is { } rawDecidedAt && bindings is Execution.Portable.PortableFunctions
            ? new DateTimeOffset(rawDecidedAt.UtcTicks - (rawDecidedAt.UtcTicks % TimeSpan.TicksPerMillisecond), TimeSpan.Zero)
            : ticket?.DecidedAt;
        var approval = ticket is null ? null : new TerminalApproval(ticket.Id, ticket.Node, arrival.Grant!, ticket.DecisionId!.Value,
            ticket.Outcome!.Value.ToString(), ticket.Actor, decidedAt!.Value);
        var completion = new CompletionReceipt(id, run.Id, run.Run.Tenant, run.Run.Scope, run.Run.Generation, run.Run.Workflow,
            run.Run.GraphDigest, activation.Manifest.Identity, arrival.End, run.Revision, approval, arrival.Dispatch?.Address.InvocationId,
            arrival.Dispatch?.WorkId, arrival.Dispatch?.Revision, arrival.ChildCall);
        var receiptArgument = bindings is Execution.Portable.PortableFunctions
            ? Execution.Portable.PortableInputs.Receipt(completion)
            : JsonSerializer.SerializeToElement(completion, DurableWebJsonContext.Default.CompletionReceipt);
        var projected = bindings.Invoke(emission.Projection, [run.State, receiptArgument]);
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
            Convert.ToHexStringLower(payloadDigest), Encoding.UTF8.GetString(writtenBytes))
        {
            Arm = arrival.Arm,
        };
        return (codec, receipt);
    }

    private (TerminalMessageCodec Codec, Uri Destination) Resolve(WorkflowActivation activation, TerminalEmission emission)
    {
        var schema = StringPool.Shared.GetOrAdd(emission.Projection.OutputSchema);
        var digest = activation.Manifest.CoordinatorReaders.Single(reader => reader.Name == schema).Digest;
        if (!this.catalog.TryGetValue((schema, emission.MessageVersion, digest), out var codec))
        {
            throw new InvalidOperationException($"Missing terminal codec for {schema} version {emission.MessageVersion} and reader {digest}.");
        }

        var destination = this.outboxEmitter.ValidateRoute(codec.Json.Type, schema);
        return (codec, destination);
    }
}

internal sealed record TerminalCoordinatorRole(string GraphDigest, int SchemaVersion);

/// <summary>Checks the terminal codecs of an emitting coordinator, then starts its relay with one recovery pass.</summary>
/// <remarks>
/// The recovery pass at startup finds the receipts that an earlier process committed and did not relay. It runs only on a
/// coordinator with an emitting activation, so other hosts send no relay statement.
/// </remarks>
internal sealed class TerminalMessagePreflight(IServiceProvider services, IEnumerable<TerminalCoordinatorRole> roles) : IHostedLifecycleService
{
    private DurableTerminalMessages? relaying;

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

        var documents = services.GetRequiredService<DurableRecordStore>();
        _ = await SqlDeliveryAndEmissionStore.CountEmissionsAsync(documents, cancellationToken);
        var messages = services.GetRequiredService<DurableTerminalMessages>();
        var emitter = services.GetRequiredService<ITerminalOutboxEmitter>();
        await emitter.ConfigureTransportAsync(cancellationToken);
        foreach (var activation in emitting)
        {
            messages.Validate(activation);
        }

        this.relaying = messages;
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken)
    {
        this.relaying?.Relay.StartRecovery();
        return Task.CompletedTask;
    }

    public Task StoppingAsync(CancellationToken cancellationToken) =>
        this.relaying is { } active ? active.Relay.StopAsync().WaitAsync(cancellationToken) : Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
