# EricksonLopez.DistributedLock.MariaDb

MariaDB user-level distributed lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.MariaDb?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MariaDb)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.MariaDb?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MariaDb)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.MariaDb** provides distributed locking backed by MariaDB user-level lock functions (`GET_LOCK` and `RELEASE_LOCK`) powered by `MySqlConnector`. Tailored specifically for MariaDB's locking behavior and multi-lock concurrency models.

Features 100% Native AOT compatibility, database catalog scoping, active keepalive heartbeats, and zero-exception Result patterns.

---

## Key Features

- **MariaDB User Locks**: Native `GET_LOCK` and `RELEASE_LOCK` coordination without database tables.
- **Single-Lock-Per-Session Safety Guard**: Unlike MySQL 5.7+, MariaDB `GET_LOCK` implicitly releases any previously held user lock on the same session when a second `GET_LOCK` is executed. Dedicated session-factory mode (`Func<DbConnection>`) isolates each lock on its own connection (supporting `AcquireAllAsync` safely), while ambient/transaction mode enforces a strict single-active-lock guard per shared `IDbConnection`.
- **Catalog Namespace Isolation**: `ScopeToDatabase = true` isolates locks to the active database catalog, preventing collisions across logical databases on the same MariaDB instance.
- **Active Keepalive Heartbeat**: Periodically pings held session connections, signaling cooperative cancellation via `HandleLostToken` on network disconnects.
- **Hang Prevention**: `MaxAcquisitionTimeoutSeconds` bounds long acquisition waits to protect connection pool threads.
- **100% Native AOT & Trimming Compliant**: Pure ADO.NET using `MySqlConnector`.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.MariaDb
```

---

## Dependency Injection Setup

Register the provider in `Program.cs`:

```csharp
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddMariaDbDistributedLock(
    builder.Configuration.GetConnectionString("MariaDb")!,
    options =>
    {
        options.ScopeToDatabase = true;                     // Scope locks to database catalog
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);// Heartbeat interval
        options.MaxAcquisitionTimeoutSeconds = 300;         // Acquisition timeout ceiling
    });
```

### Configuration Options (`MariaDbLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `CommandTimeoutSeconds` | `int` | `30` | Command timeout in seconds for lock maintenance queries. |
| `KeepaliveCadence` | `TimeSpan?` | `10s` | Heartbeat interval for session connections (`null` to disable). |
| `ScopeToDatabase` | `bool` | `false` | Prepends the connection's database name to isolate locks within the catalog. |
| `DatabaseScope` | `string?` | `null` | Explicit namespace or tenant prefix prepended to resource identifiers. |
| `MaxAcquisitionTimeoutSeconds` | `int` | `300` | Acquisition timeout chunk in seconds to prevent permanent metadata lock hangs. |
| `RetryInterval` | `TimeSpan` | `50ms` | Base polling retry interval for contested requests. |
| `BackoffJitter` | `bool` | `true` | Enables randomized jitter during retries. |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class InventoryJob(IDistributedLockProvider lockProvider)
{
    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("jobs:recalculate-stock", cancellationToken);
        if (result.IsFailure)
        {
            return;
        }

        await using (result.Value)
        {
            await RecalculateStockAsync(cancellationToken);
        }
    }
}
```

### 2. Transaction-Scoped User Lock (`TryAcquireInTransactionAsync`)

```csharp
using EricksonLopez.DistributedLock.MariaDb;
using MySqlConnector;

await using var connection = new MySqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

var lockResult = await transaction.TryAcquireInTransactionAsync(
    "orders:process:order-102",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    await transaction.RollbackAsync(cancellationToken);
    return;
}

// IMPORTANT: MariaDB GET_LOCK is session-scoped (COMMIT/ROLLBACK does not release it).
// Disposing lockResult.Value deterministically invokes RELEASE_LOCK after the critical section.
await using (lockResult.Value)
{
    await ProcessOrderAsync(transaction);
    await transaction.CommitAsync(cancellationToken);
}
```

---

## MariaDB Prerequisites & Operational Notes

1. **Supported Versions**: MariaDB 10.2 through MariaDB 11.x+.
2. **Lock Name Length**: MariaDB enforces a maximum length of 64 characters for lock identifiers. Longer keys are deterministically hashed via SHA-256.
3. **Instance Namespace & Case Folding**: User locks in MariaDB are global to the entire server instance and case-insensitive (`ToLowerInvariant()` is applied before hashing keys longer than 64 characters). Enable `ScopeToDatabase = true` or set `DatabaseScope` in shared database environments.
4. **Galera Cluster Limitation**: MariaDB `GET_LOCK` / `RELEASE_LOCK` are local to the single MariaDB node and are **not** replicated across MariaDB Galera Cluster nodes. For multi-writer cluster topologies, route lock sessions to a single designated coordinator node or use Redis/PostgreSQL primary locking.

---

## Observability

Diagnostic metrics are published via `System.Diagnostics.Metrics` (`Meter: EricksonLopez.DistributedLock`):
- `distributed_lock.acquisitions`: Total acquisition attempts categorized by `provider`, `lock_type`, and `status`.
- `distributed_lock.wait_duration`: Acquisition wait latency histogram (`ms`).
- `distributed_lock.hold_duration`: Lock hold duration histogram (`ms`).
- `distributed_lock.lost`: Unexpected session keepalive loss counter.

---

## Documentation & Links

- [Official Documentation Hub](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/docs)
- [Quick Start Guide](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/docs/quick-start.md)
- [Interactive Showcase](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/samples/EricksonLopez.DistributedLock.Showcase)
- [GitHub Repository](https://github.com/ericksonlopezf/dotnet-distributedlock)
- [License (MIT)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
