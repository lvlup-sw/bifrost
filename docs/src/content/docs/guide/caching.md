---
title: Caching and RESP backends
---

`LevelUp.Bifrost.Caching.Fusion` registers FusionCache as the host's `HybridCache`. Each node keeps an in-memory L1. Add a Redis-protocol (RESP) server and the nodes also share an L2 cache, and a backplane invalidates every other node's L1 when one node writes. The cache only ever holds copies. PostgreSQL stays the system of record (invariant U-1), so losing the cache server loses no state. It costs cache misses until the server comes back.

```csharp
services.AddBifrostFusionCache(options =>
{
    options.ServiceName = "orders";
    options.RedisConnectionString = configuration.GetConnectionString("Cache");
});
```

## What a registration opens

One registration opens one `IConnectionMultiplexer`, and the L2 cache, the backplane and the optional distributed locker all share it. The connection uses `abortConnect=false` and `connectRetry=3`, and its client name is `bifrost:{service}:cache`, so `CLIENT LIST` shows which service owns it. A setting in the connection string wins over each of these defaults. If you pass `ConnectionMultiplexerFactory`, it is called once and the package never disposes what it returns. `BackplaneRedisConnectionString` gives the backplane a connection of its own, named `bifrost:{service}:backplane`. To authenticate that connection with a token or certificate, pass `BackplaneConnectionMultiplexerFactory` instead. Like the main factory, it is called once and never disposed.

If you turn on RedisCache's `Microsoft.AspNetCore.Caching.StackExchangeRedis.UseForceReconnect` switch before the registration runs, RedisCache must be able to replace a stuck connection. With a connection string, RedisCache then gets a connection of its own, which it closes and reopens. With `ConnectionMultiplexerFactory`, each reconnect calls your factory again, so it can return a new multiplexer. The package still never closes or disposes yours. The backplane and the locker keep the shared connection.

The `configure` delegate runs once. The validated result is what `IOptions<BifrostFusionCacheOptions>` resolves to, so a later `services.Configure` call for this type has no effect.

## Defaults

| Setting | Default | Why |
| --- | --- | --- |
| `MemoryCacheSizeLimit` / `MemoryCacheCompactionPercentage` | `10_000` / `0.10` | Bounds L1 residency while trimming 10% instead of 25% to cut compaction latency spikes. |
| `CacheKeyPrefix` / `RedisInstanceName` | `null` / `bifrost:` | Avoids double `"bifrost:bifrost:"` prefixing and string concatenation; `StackExchangeRedisCache` writes `RedisInstanceName` directly to the socket buffer. |
| `DistributedCacheSoftTimeout` / `HardTimeout` | 100 ms / 1 s | Measured L2 p99 is at or below 5 ms. A slow L2 call falls back to a fail-safe value and does not hold up the request. |
| `DistributedCacheCircuitBreakerDuration` / `BackplaneCircuitBreakerDuration` | 2 s / 2 s | Fails fast during Redis outages instead of waiting on timeouts for every miss. |
| `AllowBackgroundDistributedCacheOperations` / `AllowBackgroundBackplaneOperations` | on | A write returns once L1 holds the value. |
| `EnableAutoRecovery` / `AutoRecoveryMaxItems` / `AutoRecoveryDelay` | on / `10_000` / 2.5 s | Bounds queued recovery items during prolonged outages and drains them once nodes reconnect. |
| `WaitForInitialBackplaneSubscribe` | on | A node does not serve until it receives invalidations. |
| `DisableTagging` | off | Opt-in switch to skip tag checks on reads when a host never calls `RemoveByTagAsync` or `Clear`. |
| `BackplaneChannelPrefix` | `bifrost:{service}` | Services sharing one server do not receive each other's invalidations. Give services the same prefix only when they deliberately share entries. |
| `Protocol` | the StackExchange.Redis default (RESP3) | Set `RedisProtocol.Resp2`, or `protocol=resp2` in the string, behind a proxy that rejects `HELLO 3`. |
| `EnableDistributedLocker` | off | See below. |

The package wires a three-lane pooled `IBufferFusionCacheSerializer` (`0x01` raw binary/UTF-8 for `ImmutableCacheBytes`, `byte[]`, and `string`; `0x02` `MemoryPack`; `0x03` `System.Text.Json`) over `IBufferDistributedCache`, and routes key prefixes via `DefaultEntryOptionsProvider`: `imm:`, `emb:`, `step-json:`, and `step-mp:` skip backplane notifications; `ptr:` disables fail-safe with a 250 ms L2 hard timeout; and `qry:` disables fail-safe and L2 writes with a 10 s L1 TTL and 500 ms jitter.

### The distributed locker

`EnableDistributedLocker` means one node runs the factory on a miss while the other nodes wait for it, up to `DistributedLockTimeout` (2 s), and then read its result. This pays off for expensive factories such as memoized model calls. It does not pay off for cheap ones like embeddings, because every miss gets a lock round trip, and under contention the measured cost was about 380 ms. Single-flight is best effort. When a waiting node's `DistributedLockTimeout` expires while the winner is still running, the waiting node runs the factory too. Turning `AllowBackgroundDistributedCacheOperations` off narrows the other gap, because the winner's L2 write lands before it releases the lock, but it does not close the timeout path. The lock is a lease with no fencing token. It removes duplicate work. It does not make a read, modify and write sequence atomic, so do not use it to guard counters.

## Supported servers

CI runs the package against Redis 8, Valkey 8 and Dragonfly 2.1. The checks cover the RESP3 handshake, hash TTLs, backplane invalidation between two nodes, locker single-flight, and recovery after the server drops every connection. The L2 stores each entry as a hash with `data`, `sldexp` and `absexp` fields and runs no Lua scripts. With fail-safe on, an entry physically lives for `FailSafeMaxDuration` so it can be served stale, and it is logically expired after its duration.

### Dragonfly

Dragonfly is a supported RESP backend. We make no claim that it is faster for this workload: one multiplexer reached about 200k L2 operations per second on all three servers, far above what an L1-fronted node sends. A cache-only profile:

```bash
dragonfly --proactor_threads=<cores> --maxmemory=<about 80% of the container> --cache_mode=true --dbfilename=
```

- `--cache_mode=true` evicts under memory pressure instead of refusing writes, which is what a cache wants. The empty `--dbfilename=` turns snapshots off.
- Add `--requirepass` or TLS (`--tls`, `--tls_cert_file`, `--tls_key_file`) when the server is reachable beyond the host.
- `--default_lua_flags` is not needed, because the package runs no scripts. `--cluster_mode` is not needed either, because one node serves the cache.

## What not to keep in the cache

The cache can evict or expire anything, so keep only data you can recompute in it. Embeddings and memoized step results are content-addressed, which makes them a good fit. Embeddings keep a 7-day L2 expiration and step results keep the ledger's expiration. Both cap the cache's own L1 copy. Thompson-sampling beliefs are state, not cache. Use `AddPostgresBeliefStore` for them, as described in [Agents](../agents/).
