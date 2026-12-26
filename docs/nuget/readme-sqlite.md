# EricksonLopez.DistributedLock.Sqlite

SQLite cross-process distributed lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.Sqlite?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Sqlite)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.Sqlite?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Sqlite)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.Sqlite** provides cross-process distributed locking backed by a SQLite database file using `Microsoft.Data.Sqlite`. Engineered for local multi-process coordination, desktop applications, edge computing devices, and automated integration testing.

Features automatic table provisioning, monotonic fencing tokens (`FencingToken`), TTL lease reclamation, and 100% Native AOT compatibility.

---

## Key Features

- **Zero-Configuration Auto-Provisioning**: Automatically creates the coordination table `__distributed_locks` and sequence table `__distributed_lock_sequence` upon first acquisition.
- **Monotonic Fencing Tokens**: Emits strictly increasing 64-bit integer fencing tokens (`handle.FencingToken`) via SQLite `AUTOINCREMENT` to protect storage against stale split-brain writes.
- **TTL Lease Reclamation**: Configurable `LockTtl` ensures orphaned locks from crashed processes are automatically reclaimed after lease expiration.
- **Automated Lease Renewal**: Built-in background heartbeat timer periodically extends active leases before expiration.
- **SQLite Busy Retries**: Handled resilience for `SQLITE_BUSY` (code 5) during concurrent multi-process coordination.
- **100% Native AOT & Trimming Compliant**: Pure, lightweight ADO.NET using `Microsoft.Data.Sqlite`.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.Sqlite
```

---

## Dependency Injection Setup

Register the provider in `Program.cs`:

```csharp
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSqliteDistributedLock(
    "Data Source=locks.db;Cache=Shared;",
    options =>
    {
        options.LockTtl = TimeSpan.FromSeconds(60);         // Lease duration
        options.KeepaliveCadence = TimeSpan.FromSeconds(20);// Renewal heartbeat
        options.CommandTimeoutSeconds = 30;                 // Command timeout
    });
```

### Configuration Options (`SqliteLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `CommandTimeoutSeconds` | `int` | `30` | Command timeout in seconds for lock queries. |
| `RetryInterval` | `TimeSpan` | `50ms` | Base polling retry interval for contested requests. |
| `BackoffJitter` | `bool` | `true` | Enables randomized jitter during retries. |
| `LockTtl` | `TimeSpan` | `60s` | Lease duration after which unrenewed locks are reclaimed. |
| `KeepaliveCadence` | `TimeSpan?` | `20s` | Cadence for background lease renewals (defaults to `LockTtl / 3`). |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class LocalSyncService(IDistributedLockProvider lockProvider)
{
    public async Task SynchronizeAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("local:sync-files", cancellationToken);
        if (result.IsFailure)
        {
            return;
        }

        await using (result.Value)
        {
            await RunFileSynchronizationAsync(cancellationToken);
        }
    }
}
```

### 2. Monotonic Fencing Token Validation

```csharp
var handleResult = await lockProvider.TryAcquireHandleAsync("storage:partition-1", cancellationToken);
if (handleResult.IsFailure) return;

await using var handle = handleResult.Value;

// Pass the monotonic fencing token to downstream storage
long? fencingToken = handle.FencingToken;
await WriteToPartitionWithFencingAsync(partitionId: 1, data, fencingToken, cancellationToken);
```

### 3. Transaction-Scoped Lock (`TryAcquireInTransactionAsync`)

```csharp
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Data.Sqlite;

await using var connection = new SqliteConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = connection.BeginTransaction();

var lockResult = await transaction.TryAcquireInTransactionAsync(
    "orders:local-aggregate:42",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    transaction.Rollback();
    return;
}

await SaveOrderChangesAsync(transaction);
transaction.Commit();
```

---

## SQLite Prerequisites & Operational Notes

1. **Local POSIX / Windows Storage Only (Do Not Use Network File Shares)**: SQLite relies on OS-level file and shared-memory (`-wal` / `-shm`) locking. **Never** place the SQLite lock database on NFS, SMB, CIFS, or network file shares, where broken advisory lock implementations can cause silent mutual-exclusion failure or database corruption. Use SQLite distributed locks strictly across processes on the **same physical host/kernel**.
2. **System Wall-Clock Monotonicity**: Lease expiration (`expires_at`) uses SQLite UTC timestamps (`strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`). Ensure host NTP uses slew mode rather than backward clock jumps exceeding `LockTtl`, and always validate `handle.FencingToken` at downstream storage boundaries.
3. **Recommended PRAGMA Settings**: The provider automatically configures `PRAGMA busy_timeout = 1000;` and retries transient `SQLITE_BUSY` / `SQLITE_LOCKED` contention. For high multi-process concurrency, enable Write-Ahead Logging (WAL) on the database file:
   ```sql
   PRAGMA journal_mode=WAL;
   ```
4. **Table Auto-Provisioning**: The provider automatically provisions `__distributed_locks` and `__distributed_lock_sequence` upon initial acquisition and prunes expired rows opportunistically.
5. **Transaction Lock Fixed Lease TTL (60 Seconds)**: `SqliteTransactionLockExtensions.TryAcquireInTransactionAsync` / `AcquireInTransactionAsync` allocate transactional leases with a fixed `60.000 seconds` TTL (`+60.000 seconds`) because those extension overloads do not accept `SqliteLockOptions`. Keep transaction execution well under 60 seconds, and still release/dispose the returned handle (`await using`).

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
