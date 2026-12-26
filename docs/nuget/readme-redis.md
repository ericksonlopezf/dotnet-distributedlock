# EricksonLopez.DistributedLock.Redis

Redis distributed mutex and mutual exclusion provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.Redis?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Redis)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.Redis?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Redis)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Partial_AOT-yellow?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.Redis** provides high-throughput distributed mutual exclusion backed by Redis key-value storage via `StackExchange.Redis`. Engineered with atomic `SET NX PX` acquisitions, atomic Lua release scripts, automated background lease renewals, and cooperative cancellation tokens.

Features zero-exception Result patterns, configurable key prefixes, jittered exponential backoff, and full OpenTelemetry instrumentation.

---

## Key Features

- **Atomic Redis Mutex**: Employs `SET resource_key owner_guid NX PX expiry_ms` for single-roundtrip atomic acquisition.
- **Safe Lua Atomic Release**: Releases locks strictly via Lua script (`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`), guaranteeing that a node never inadvertently releases another worker's lock.
- **Automatic Lease Renewal**: Built-in background timer periodically renews the TTL via Lua (`PEXPIRE`) while processing continues, protecting long-running operations.
- **Fail-Fast Lost Token**: Signals `IDistributedLockHandle.HandleLostToken` upon Redis connection drops or unrecoverable network partitions.
- **Namespace Isolation**: Configurable `KeyPrefix` (default `"lock:"`) ensures lock keys remain separated from application cache data.
- **Zero-Allocation Result Pattern**: Strongly typed domain error models (`DistributedLockErrors.LockAlreadyHeld`, `Timeout`, `LockLost`, `Canceled`).

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.Redis
```

---

## Dependency Injection Setup

Register the provider in `Program.cs` by providing an `IConnectionMultiplexer` instance or resolving one from DI:

```csharp
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// Option A: Pass existing connection multiplexer
var multiplexer = ConnectionMultiplexer.Connect(builder.Configuration.GetConnectionString("Redis")!);
builder.Services.AddRedisDistributedLock(
    multiplexer,
    options =>
    {
        options.DefaultExpiry = TimeSpan.FromSeconds(30);   // Lease duration
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);// Lease renewal cadence
        options.KeyPrefix = "app-locks:";                   // Redis key prefix
    });

// Option B: Resolve IConnectionMultiplexer automatically from service provider
builder.Services.AddSingleton<IConnectionMultiplexer>(multiplexer);
builder.Services.AddRedisDistributedLock(options =>
{
    options.DefaultExpiry = TimeSpan.FromSeconds(30);
});
```

### Configuration Options (`RedisLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `DefaultExpiry` | `TimeSpan` | `30s` | Default lease duration (TTL) for acquired locks. |
| `KeyPrefix` | `string` | `"lock:"` | Key prefix prepended to all resource identifiers in Redis. |
| `KeepaliveCadence` | `TimeSpan?` | `10s` | Cadence for automatic lease renewal (`null` to disable). |
| `RetryInterval` | `TimeSpan` | `50ms` | Base polling retry interval for contested requests. |
| `BackoffJitter` | `bool` | `true` | Enables randomized jitter during retries. |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class CacheRefresher(IDistributedLockProvider lockProvider)
{
    public async Task RefreshCacheAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("cache:warmup", cancellationToken);
        if (result.IsFailure)
        {
            // Another instance is already warming up the cache
            return;
        }

        await using (result.Value)
        {
            await RunWarmupBatchAsync(cancellationToken);
        }
    }
}
```

### 2. Bounded Timeout with Jittered Backoff

```csharp
var result = await lockProvider.TryAcquireAsync(
    "invoices:generate:customer-42",
    timeout: TimeSpan.FromSeconds(10),
    cancellationToken);

if (result.IsFailure)
{
    return Results.Conflict(new { error = result.Error.Description });
}

await using (result.Value)
{
    await GenerateCustomerInvoiceAsync();
    return Results.Ok();
}
```

### 3. Cooperative Cancellation with `HandleLostToken`

```csharp
var handleResult = await lockProvider.TryAcquireHandleAsync("feed:reindex-search", cancellationToken);
if (handleResult.IsFailure) return;

await using var handle = handleResult.Value;
using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
    cancellationToken,
    handle.HandleLostToken);

// If the Redis connection drops, linkedCts is signaled immediately
await ReindexSearchFeedAsync(linkedCts.Token);
```

### 4. High-Level Ergonomic Scope (`ExecuteWithLockAsync`)

```csharp
var executionResult = await lockProvider.ExecuteWithLockAsync<int>(
    "reports:daily-financial-summary",
    TimeSpan.FromSeconds(15),
    async (ct) =>
    {
        return await ProcessDailyReportAsync(ct);
    },
    cancellationToken);
```

---

## Redis Prerequisites & Operational Notes

1. **Supported Redis Versions**: Redis 2.6.12+ (supports `SET ... NX PX`), Redis 6.x, Redis 7.x, Redis 8.x, Azure Cache for Redis, AWS ElastiCache, and Valkey.
2. **TTL Expiration & Stop-the-World GC Pauses**:
   - Redis locks rely on TTL expiration. If an application process experiences an extended Full GC pause (Stop-the-World) exceeding `DefaultExpiry`, Redis will automatically expire the key, allowing another replica to claim ownership while the original worker is still executing.
   - **Mitigation**: Ensure `KeepaliveCadence` is configured for automatic lease renewal, keep critical sections brief, and link long-running background tasks to `handle.HandleLostToken`.
3. **Primary Routing (`CommandFlags.DemandMaster`) & Async Replication Caveat**: All `SET NX PX`, `RenewLua`, and `ReleaseLua` commands enforce `CommandFlags.DemandMaster`. Note that single-primary Redis failover to an asynchronous replica remains subject to the fundamental CAP/Kleppmann failover window if a primary crashes before replicating an acquired lock; protect downstream storage writes with monotonic fencing where strict linearizability across failovers is required.
4. **Native AOT Status**: Marked as **Partial AOT** due to internal reflection paths within `StackExchange.Redis`. Fully supported in standard JIT and trimmed deployments.

---

## Observability

Diagnostic metrics are published via `System.Diagnostics.Metrics` (`Meter: EricksonLopez.DistributedLock`):
- `distributed_lock.acquisitions`: Total acquisition attempts categorized by `provider`, `lock_type`, and `status`.
- `distributed_lock.wait_duration`: Acquisition wait latency histogram (`ms`).
- `distributed_lock.hold_duration`: Lock hold duration histogram (`ms`).
- `distributed_lock.lost`: Unexpected lease renewal loss counter.

---

## Documentation & Links

- [Official Documentation Hub](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/docs)
- [Quick Start Guide](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/docs/quick-start.md)
- [Interactive Showcase](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/samples/EricksonLopez.DistributedLock.Showcase)
- [GitHub Repository](https://github.com/ericksonlopezf/dotnet-distributedlock)
- [License (MIT)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
