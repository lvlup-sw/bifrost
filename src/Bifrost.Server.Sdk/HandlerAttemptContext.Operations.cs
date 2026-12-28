using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Contracts.Generated;
using Bifrost.Conventions;

namespace Bifrost.Server.Sdk;

/// <summary>A logical supplier declared by the metered job. The server selects its physical resource.</summary>
public sealed record HandlerOperationDependency
{
    /// <summary>References the declared supplier by name.</summary>
    public HandlerOperationDependency(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        this.Name = name;
    }

    /// <summary>Gets the declared supplier name.</summary>
    public string Name { get; }
}

public sealed partial class HandlerAttemptContext
{
    private static readonly AsyncLocal<bool> SendingOperation = new();
    private readonly MeteredOperations? operations;
    private readonly CancellationToken streamCancellation;

    /// <summary>Executes one supplier send under a committed operation grant or returns the previously recorded result.</summary>
    /// <remarks>Keep transport retries outside the callback. A wait yields the handler and resumes it from the beginning.</remarks>
    public async ValueTask<T> RunAsync<T>(string stepKey, HandlerOperationDependency dependency, JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action, string schemaId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);
        ArgumentNullException.ThrowIfNull(dependency);
        ArgumentNullException.ThrowIfNull(typeInfo);
        ArgumentNullException.ThrowIfNull(action);
        if (this.operations is not { } state || this.serverClient is null || this.serverBaseUri is null || SendingOperation.Value)
            throw new InvalidOperationException("A metered operation requires a remote operation policy and cannot be nested.");

        using var linked = DeadlineScope.Link(cancellationToken, this.streamCancellation);
        var token = linked.Token;
        using var operation = state.Enter(stepKey);
        using var gate = await operation.Steps.AcquireAsync(stepKey, token);
        var request = new OperationCallbackRequestV1
        {
            Tenant = this.Tenant,
            InvocationId = this.InvocationId,
            WorkId = this.WorkId,
            EffectScope = this.EffectScope,
            LeaseToken = this.LeaseToken,
            StepKey = stepKey,
            SchemaId = schemaId,
            Dependency = dependency.Name,
            Transition = "acquire",
        };
        var acquired = await this.AdvanceOperationAsync(request, token);
        if (acquired.Disposition == "deferred" && acquired.Reason is "operation-rate" or "operation-capacity" &&
            DateTimeOffset.TryParse(acquired.RecheckAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var retry))
            throw state.Defer(new HandlerYieldException(retry, acquired.Reason));

        if (acquired.Disposition == "replay") return Read(acquired);
        if (acquired.Disposition != "reserved" || !Guid.TryParseExact(acquired.GrantId, "N", out var grant) || grant == Guid.Empty)
            throw new InvalidOperationException("The server did not reserve an operation.");

        request = request with { GrantId = acquired.GrantId, Transition = "dispatch" };
        var dispatched = await this.AdvanceOperationAsync(request, token);
        if (dispatched.GrantId != acquired.GrantId) throw new InvalidOperationException("Mismatched operation grant.");
        if (dispatched.Disposition == "replay") return Read(dispatched);
        if (dispatched.Disposition != "dispatched") throw new InvalidOperationException("The operation was not authorized.");

        token.ThrowIfCancellationRequested();
        SendingOperation.Value = true;
        var result = await action(token);
        var completed = await this.AdvanceOperationAsync(request with
        {
            Transition = "complete",
            ResultJson = JsonSerializer.Serialize(result, typeInfo),
        }, token);
        if (completed.GrantId != acquired.GrantId || completed.Disposition != "replay")
            throw new InvalidOperationException("The server did not confirm operation completion.");
        return Read(completed);

        T Read(OperationCallbackResponseV1 reply) =>
            JsonSerializer.Deserialize(reply.ResultJson ?? throw new InvalidOperationException("Missing operation result."), typeInfo)!;
    }

    private async Task<OperationCallbackResponseV1> AdvanceOperationAsync(OperationCallbackRequestV1 request, CancellationToken token)
    {
        using var activity = BifrostHandlerSdkTelemetry.Source.StartActivity("bifrost.sdk.operation");
        activity?.SetTag("bifrost.operation.transition", request.Transition);
        activity?.SetTag("bifrost.operation.grant", request.GrantId);
        if (this.serverBaseUri is not { } baseUri || this.serverClient is not { } client)
        {
            throw new InvalidOperationException("Operation callback channel is not initialized.");
        }

        var uri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(baseUri, this.serverApiPrefix, "operations:advance");
        using var message = new HttpRequestMessage(HttpMethod.Post, uri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(JsonSerializer.SerializeToUtf8Bytes(request, WireOptions)),
        };
        message.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        BifrostHandlerSdkTelemetry.InjectTraceContext(message, activity);
        using var response = await client.SendAsync(message, HttpCompletionOption.ResponseHeadersRead, token);
        if (response.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            throw new BifrostLeaseLostException(response.StatusCode, "The server rejected this operation callback.");
        response.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(response.Content, token);
        return await JsonSerializer.DeserializeAsync<OperationCallbackResponseV1>(stream, WireOptions, token) is { ProtocolVersion: "1.0" } result
            ? result : throw new InvalidOperationException("Unsupported operation callback response.");
    }

    internal ValueTask DrainOperationsAsync() => this.operations?.DrainAsync() ?? ValueTask.CompletedTask;

    internal void ThrowIfDeferred()
    {
        if (this.operations?.Deferred is { } wait) throw wait;
    }

    private sealed class MeteredOperations
    {
        private readonly Lock gate = new();
        private readonly Dictionary<string, bool> bindings = new(StringComparer.Ordinal);
        private KeyedAsyncMutex<string>? steps;
        private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool closed;
        private int active;

        internal MeteredOperations(IReadOnlyList<HandlerMemoEntryV1>? entries)
        {
            if (entries is null) return;
            foreach (var entry in entries) this.Bind(entry.StepKey, entry.Metered == true);
        }

        internal void Bind(string step, bool metered)
        {
            lock (this.gate)
            {
                ObjectDisposedException.ThrowIf(this.closed, this);
                if (!this.bindings.TryAdd(step, metered) && this.bindings[step] != metered)
                    throw new InvalidOperationException("Ordinary and metered operations require distinct step keys.");
            }
        }

        internal HandlerYieldException? Deferred { get; private set; }

        internal HandlerYieldException Defer(HandlerYieldException wait)
        {
            lock (this.gate)
            {
                if (this.Deferred is null || this.Deferred.RecheckAtUtc > wait.RecheckAtUtc) this.Deferred = wait;
                return this.Deferred;
            }
        }

        internal ActiveOperation Enter(string step)
        {
            lock (this.gate)
            {
                this.Bind(step, metered: true);
                return new ActiveOperation(this);
            }
        }

        private void Leave()
        {
            lock (this.gate)
            {
                if (--this.active != 0) return;
                var steps = this.steps ?? throw new InvalidOperationException("An active operation must own a step map.");
                steps.Dispose();
                this.steps = null;
                if (this.closed) this.drained.TrySetResult();
            }
        }

        /// <summary>
        /// Retains the step map while a callback is queued or running. The last release also
        /// covers contexts constructed by callers without an enclosing server attempt.
        /// </summary>
        [ResourcePrimitive]
        internal readonly struct ActiveOperation : IDisposable
        {
            private readonly MeteredOperations owner;

            internal ActiveOperation(MeteredOperations owner)
            {
                this.owner = owner;
                this.Steps = owner.steps ?? new KeyedAsyncMutex<string>(StringComparer.Ordinal);
                owner.steps = this.Steps;
                ++owner.active;
            }

            internal KeyedAsyncMutex<string> Steps { get; }

            public void Dispose()
            {
                SendingOperation.Value = false;
                this.owner.Leave();
            }
        }

        internal ValueTask DrainAsync()
        {
            lock (this.gate)
            {
                this.closed = true;
                if (this.active == 0) this.drained.TrySetResult();
                return new(this.drained.Task);
            }
        }
    }
}
