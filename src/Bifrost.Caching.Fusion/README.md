# Bifrost.Caching.Fusion

Default distributed `HybridCache` implementation for Bifrost, powered by `ZiggyCreatures.FusionCache` via `.AsHybridCache()`.

## Features

- L1 in-memory cache (`IMemoryCache`) + optional L2 `StackExchange.Redis`
- Single-flight stampede protection across concurrent misses
- Fail-safe stale-on-error fallback with configurable max duration and throttle cooldown
- Soft and hard factory / distributed cache timeouts
- Jittered TTLs to avoid synchronized cache-expiry avalanches
- Optional Redis pub/sub backplane for multi-node L1 invalidation, with auto-recovery
- One shared `IConnectionMultiplexer` per registration for L2, backplane and the opt-in distributed locker
- Tested against Redis 8, Valkey 8 and Dragonfly 2.1 (RESP3 by default, RESP2 via `Protocol`)

> Redis is strictly an ephemeral L2 cache and backplane invalidation layer. PostgreSQL + Marten + Wolverine remain the sole system of record for workflow durability (Invariant U-1).

## Usage

<!-- snippet: fusion-cache -->
```csharp
services.AddBifrostFusionCache(options =>
{
    options.DefaultDuration = TimeSpan.FromMinutes(15);
    options.JitterMaxDuration = TimeSpan.FromSeconds(5);
    options.EnableFailSafe = true;
    options.ServiceName = "orders";
    options.RedisConnectionString = configuration.GetConnectionString("Redis");
});
```

## Defaults

| Option | Default |
|---|---|
| `DistributedCacheSoftTimeout` / `DistributedCacheHardTimeout` | 100 ms / 1 s |
| `AllowBackgroundDistributedCacheOperations` / `AllowBackgroundBackplaneOperations` | `true` |
| `EnableAutoRecovery` / `WaitForInitialBackplaneSubscribe` | `true` |
| `BackplaneChannelPrefix` | `bifrost:{ServiceName}` (entry assembly name when `ServiceName` is unset) |
| `Protocol` | StackExchange.Redis default (RESP3) |
| `EnableDistributedLocker` / `DistributedLockTimeout` | `false` / 2 s |

The `configure` delegate runs once and its validated result is registered as `IOptions<BifrostFusionCacheOptions>`.
The connection string's own `abortConnect`, `connectRetry`, `name` and `protocol` settings win over the package defaults.
See the [caching guide](https://lvlup-sw.github.io/bifrost/guide/caching/) for the Dragonfly operator profile and when to use the locker.
