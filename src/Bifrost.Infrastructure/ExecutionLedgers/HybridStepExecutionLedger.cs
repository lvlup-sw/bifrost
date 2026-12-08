// =============================================================================
// <copyright file="HybridStepExecutionLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using CommunityToolkit.HighPerformance.Buffers;

using Microsoft.Extensions.Caching.Hybrid;

namespace Bifrost.Infrastructure.ExecutionLedgers;

/// <summary>
/// <see cref="HybridCache"/>-backed implementation of <see cref="IStepExecutionLedger"/> for
/// distributed L1/L2 step memoization (for example, backed by FusionCache and Redis).
/// </summary>
public sealed class HybridStepExecutionLedger : IStepExecutionLedger
{
    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    /// <summary>
    /// Cap on a memoized result's L1 lifetime. Results are content-addressed by step and input hash,
    /// so L2 keeps them for the full expiration while each node holds only recently used ones in memory.
    /// </summary>
    private static readonly TimeSpan LocalExpiration = TimeSpan.FromMinutes(5);

    private readonly HybridCache _hybridCache;
    private readonly ILogger<HybridStepExecutionLedger> _logger;
    private readonly TimeSpan? _defaultExpiration;

    /// <summary>
    /// Initializes a new instance of the <see cref="HybridStepExecutionLedger"/> class.
    /// </summary>
    /// <param name="hybridCache">The hybrid cache instance.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="options">Optional step execution ledger configuration.</param>
    public HybridStepExecutionLedger(
        HybridCache hybridCache,
        ILogger<HybridStepExecutionLedger> logger,
        IOptions<StepExecutionLedgerOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(hybridCache);
        ArgumentNullException.ThrowIfNull(logger);

        _hybridCache = hybridCache;
        _logger = logger;
        _defaultExpiration = (options?.Value ?? new StepExecutionLedgerOptions()).ExpireAfterWrite;
    }

    /// <inheritdoc/>
    public ValueTask<TResult?> TryGetCachedResultAsync<TResult>(
        string stepName,
        string inputHash,
        CancellationToken cancellationToken)
        where TResult : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepName, nameof(stepName));
        ArgumentException.ThrowIfNullOrWhiteSpace(inputHash, nameof(inputHash));
        cancellationToken.ThrowIfCancellationRequested();

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug("Probing HybridCache for step {StepName} with hash {InputHash}", stepName, inputHash);
        }

        return _hybridCache.GetOrCreateAsync<TResult?>(
            FormatKey(stepName, inputHash),
            static _ => ValueTask.FromResult<TResult?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);
    }

    /// <inheritdoc/>
    public Task CacheResultAsync<TResult>(
        string stepName,
        string inputHash,
        TResult result,
        TimeSpan? ttl,
        CancellationToken cancellationToken)
        where TResult : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepName, nameof(stepName));
        ArgumentException.ThrowIfNullOrWhiteSpace(inputHash, nameof(inputHash));
        ArgumentNullException.ThrowIfNull(result, nameof(result));
        cancellationToken.ThrowIfCancellationRequested();

        if (ttl is { } explicitTtl && explicitTtl <= TimeSpan.Zero)
        {
            return Task.CompletedTask;
        }

        var effectiveTtl = ttl ?? _defaultExpiration;
        HybridCacheEntryOptions? entryOptions = effectiveTtl is { } duration && duration > TimeSpan.Zero
            ? new HybridCacheEntryOptions
            {
                Expiration = duration,
                LocalCacheExpiration = duration < LocalExpiration ? duration : LocalExpiration,
            }
            : null;

        return _hybridCache.SetAsync(
            FormatKey(stepName, inputHash),
            result,
            entryOptions,
            cancellationToken: cancellationToken).AsTask();
    }

    /// <inheritdoc/>
    public string ComputeInputHash<TInput>(TInput input)
        where TInput : class
    {
        ArgumentNullException.ThrowIfNull(input, nameof(input));

        using var bufferWriter = new ArrayPoolBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(bufferWriter))
        {
            JsonSerializer.Serialize(writer, input);
        }

        Span<byte> hashBytes = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(bufferWriter.WrittenSpan, hashBytes);

        return Convert.ToHexStringLower(hashBytes);
    }

    private static string FormatKey(string stepName, string inputHash) =>
        $"step-json:v1:{stepName.Length}:{stepName}:{inputHash}";
}
