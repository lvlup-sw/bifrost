# Bifrost.Caching.Fusion

Default distributed `HybridCache` implementation for Bifrost, powered by `ZiggyCreatures.FusionCache` via `.AsHybridCache()`.

## Features

- L1 in-memory cache (`IMemoryCache`) + optional L2 `StackExchange.Redis`
- Single-flight stampede protection across concurrent misses
- Fail-safe stale-on-error fallback with configurable max duration and throttle cooldown
- Soft and hard factory / distributed cache timeouts
- Jittered TTLs to avoid synchronized cache-expiry avalanches
- Optional Redis pub/sub backplane for multi-node L1 invalidation

> Redis is strictly an ephemeral L2 cache and backplane invalidation layer. PostgreSQL + Marten + Wolverine remain the sole system of record for workflow durability (Invariant U-1).

## Usage

```csharp
services.AddBifrostFusionCache(options =>
{
    options.DefaultDuration = TimeSpan.FromMinutes(15);
    options.JitterMaxDuration = TimeSpan.FromSeconds(5);
    options.EnableFailSafe = true;
    options.RedisConnectionString = configuration.GetConnectionString("Redis");
});
```
