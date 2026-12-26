# EricksonLopez.DistributedLock.PostgreSql

High-performance PostgreSQL advisory lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.PostgreSql?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.PostgreSql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.PostgreSql?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.PostgreSql)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.PostgreSql** provides distributed locking powered by native PostgreSQL Advisory Locks (`pg_try_advisory_lock`, `pg_advisory_unlock`, and `pg_advisory_xact_lock`). It allows clustered .NET applications to coordinate mutual exclusion directly through an existing PostgreSQL database without deploying external coordinator clusters such as Consul or ZooKeeper.

Featuring 100% Native AOT compatibility, active heartbeat liveness monitoring (`PeriodicTimer`), jittered exponential backoff, and transaction-bound locking extensions, it provides zero-exception synchronization for microservices and background job processors.

---

## Key Features

- **Native Advisory Locks**: Zero table storage overhead and zero row locks; operates entirely in PostgreSQL shared memory.
- **Session & Transaction Scopes**: Connection-isolated session locks for background jobs, and transaction-scoped locks (`pg_advisory_xact_lock`) that auto-release on commit or rollback.
- **Active Keepalive Heartbeat**: Periodically pings held session connections and automatically signals cooperative cancellation via `HandleLostToken` if the TCP socket disconnects.
- **Jittered Exponential Backoff**: Mitigates thundering herd storms on PostgreSQL connection pools under high contention.
- **Deadlock Victim Handling**: Automatically detects PostgreSQL error code `40P01` (deadlock_detected) and maps to `DistributedLockErrors.DeadlockVictim`.
- **100% Native AOT & Trimming Compliant**: Pure ADO.NET using `DbConnection` (`NpgsqlConnection`) with zero runtime reflection.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.PostgreSql
dotnet add package Npgsql # Required driver package (PostgreSql provider depends only on System.Data.Common)
```

---

## Dependency Injection Setup

Register the provider in `Program.cs` using a connection factory delegate to ensure locks use dedicated connections:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPostgresDistributedLock(
    sp => new NpgsqlConnection(builder.Configuration.GetConnectionString("Database")),
    options =>
    {
        options.KeepaliveCadence = TimeSpan.FromSeconds(30);            // Liveness check interval
        options.InitialPollingInterval = TimeSpan.FromMilliseconds(25); // Initial backoff interval
        options.MaxPollingInterval = TimeSpan.FromMilliseconds(250);    // Max backoff ceiling
        options.JitterRatio = 0.25;                                     // 25% randomized jitter
        options.CommandTimeoutSeconds = null;                           // Indefinite advisory query
    });
```

### Configuration Options (`PostgresLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `KeepaliveCadence` | `TimeSpan` | `30s` | Cadence for background keepalive ping queries. Set to `TimeSpan.Zero` to disable. |
| `InitialPollingInterval` | `TimeSpan` | `25ms` | Initial delay between polling attempts during contention. |
| `MaxPollingInterval` | `TimeSpan` | `250ms` | Maximum backoff interval ceiling during exponential retries. |
| `JitterRatio` | `double` | `0.25` | Randomized jitter factor applied to backoff delays (0.0 to 1.0). |
| `CommandTimeoutSeconds` | `int?` | `null` | Command timeout for database advisory queries (`null` for no timeout). |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class CleanupWorker(IDistributedLockProvider lockProvider)
{
    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("tasks:database-cleanup", cancellationToken);
        if (result.IsFailure)
        {
            // Another node is already executing the cleanup; skip
            return;
        }

        await using (result.Value)
        {
            await RunCleanupTasksAsync(cancellationToken);
        }
    }
}
```

### 2. Transaction-Bound Advisory Locking (`TryAcquireInTransactionAsync`)

Attach advisory locks directly to an active database transaction. PostgreSQL automatically releases the lock upon `CommitAsync` or `RollbackAsync`:

```csharp
using EricksonLopez.DistributedLock.PostgreSql;
using Npgsql;

await using var connection = new NpgsqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

// Scoped to the transaction lifecycle via pg_advisory_xact_lock
var lockResult = await transaction.TryAcquireInTransactionAsync(
    "inventory:reserve:item-902",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    await transaction.RollbackAsync(cancellationToken);
    return;
}

await UpdateInventoryQuantitiesAsync(transaction);
await transaction.CommitAsync(cancellationToken); // Lock releases automatically!
```

### 3. Fail-Fast Network Disconnect Detection (`HandleLostToken`)

```csharp
var handleResult = await lockProvider.TryAcquireHandleAsync("ledger:batch-reconciliation", cancellationToken);
if (handleResult.IsFailure) return;

await using var handle = handleResult.Value;
using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
    cancellationToken,
    handle.HandleLostToken);

// If the database connection drops, HandleLostToken cancels linkedCts immediately
await RunLedgerReconciliationAsync(linkedCts.Token);
```

---

## PostgreSQL Prerequisites & Operational Notes

1. **PostgreSQL Versions**: Supported on PostgreSQL 9.6 through PostgreSQL 17+.
2. **Permissions**: Any valid PostgreSQL user role can acquire advisory locks; superuser privileges are NOT required.
3. **64-bit Integer Mapping**: String resource keys are hashed deterministically into signed 64-bit integers (`bigint`) via SHA-256 for collision-resistant advisory lock IDs.
4. **PgBouncer & Connection Pooling Modes**:
   - **Session Pooling or Direct Connections**: Fully supports both session-level locks (`TryAcquireAsync`) and transaction-level locks.
   - **Transaction Pooling (`pool_mode = transaction`)**: Do NOT use session-level locks (`TryAcquireAsync`) with transaction-mode pooling, because the underlying physical connection is returned to the pool after each query. Always use `TryAcquireInTransactionAsync` with `pg_advisory_xact_lock` when operating behind transaction poolers.
5. **Connection Isolation**: Always supply a dedicated connection factory in `AddPostgresDistributedLock` so that long-lived locks do not exhaust your web application's HTTP connection pool.

---

## Observability

Instruments are published via `System.Diagnostics.Metrics` (`Meter: EricksonLopez.DistributedLock`):
- `distributed_lock.acquisitions`: Counter tracking total attempts, categorized by `provider`, `lock_type`, and `status` (`acquired`, `already_held`, `timeout`, `canceled`, `deadlock_victim`, `error`).
- `distributed_lock.wait_duration`: Histogram tracking acquisition wait latency (`ms`).
- `distributed_lock.hold_duration`: Histogram tracking lock hold duration (`ms`).
- `distributed_lock.lost`: Counter tracking unexpected session keepalive drops.

---

## Documentation & Links

- [Official Documentation Hub](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/docs)
- [Quick Start Guide](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/docs/quick-start.md)
- [Interactive Showcase](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/samples/EricksonLopez.DistributedLock.Showcase)
- [GitHub Repository](https://github.com/ericksonlopezf/dotnet-distributedlock)
- [License (MIT)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
