# EricksonLopez.DistributedLock.MySql

High-performance MySQL user-level lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.MySql?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MySql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.MySql?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MySql)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.MySql** provides distributed mutual exclusion backed by MySQL user-level lock functions (`GET_LOCK` and `RELEASE_LOCK`) powered by `MySqlConnector`. It delivers table-free, lightweight distributed coordination across clustered .NET applications.

Featuring 100% Native AOT compatibility, database catalog namespace isolation, active keepalive heartbeats, and transaction-bound locking extensions.

---

## Key Features

- **Native User Locks**: Employs `SELECT GET_LOCK(str, timeout)` and `SELECT RELEASE_LOCK(str)` for table-free distributed coordination.
- **Simultaneous Multi-Locking**: Supports holding multiple distinct locks simultaneously on the same session connection (MySQL 5.7+).
- **Database Catalog Scoping**: Configurable `ScopeToDatabase = true` isolates locks to the specific database schema, avoiding namespace collisions on shared MySQL server instances.
- **Hang Prevention**: `MaxAcquisitionTimeoutSeconds` prevents permanent thread blocking on MySQL metadata lock queues.
- **Active Keepalive Heartbeat**: Periodically validates session connection liveness, signaling `HandleLostToken` on socket dropouts.
- **100% Native AOT & Trimming Compliant**: Pure ADO.NET using `MySqlConnector`.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.MySql
```

---

## Dependency Injection Setup

Register the provider in `Program.cs`:

```csharp
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;

var builder = WebApplication.CreateBuilder(args);

// Register using connection string
builder.Services.AddMySqlDistributedLock(
    builder.Configuration.GetConnectionString("MySql")!,
    options =>
    {
        options.ScopeToDatabase = true;                     // Scope locks to database catalog
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);// Heartbeat ping cadence
        options.MaxAcquisitionTimeoutSeconds = 300;         // 5-minute acquisition ceiling
    });
```

### Configuration Options (`MySqlLockOptions`)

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

public sealed class CatalogSyncWorker(IDistributedLockProvider lockProvider)
{
    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("catalog:sync-products", cancellationToken);
        if (result.IsFailure)
        {
            return;
        }

        await using (result.Value)
        {
            await SynchronizeCatalogAsync(cancellationToken);
        }
    }
}
```

### 2. Transaction-Scoped User Lock (`TryAcquireInTransactionAsync`)

```csharp
using EricksonLopez.DistributedLock.MySql;
using MySqlConnector;

await using var connection = new MySqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

var lockResult = await transaction.TryAcquireInTransactionAsync(
    "orders:process:order-88",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    await transaction.RollbackAsync(cancellationToken);
    return;
}

// IMPORTANT: MySQL GET_LOCK is session-scoped (COMMIT/ROLLBACK does not release it).
// Disposing lockResult.Value deterministically invokes RELEASE_LOCK after the critical section.
await using (lockResult.Value)
{
    await UpdateOrderDataAsync(transaction);
    await transaction.CommitAsync(cancellationToken);
}
```

---

## MySQL Prerequisites & Operational Notes

1. **Supported Versions**: MySQL 5.7.5+ and MySQL 8.0+. (MySQL 5.7.5 introduced support for multiple concurrent user locks per session).
2. **Lock Name Length Limit**: MySQL enforces a maximum length of 64 characters for user lock names. Overlong keys are automatically hashed with SHA-256 to guarantee compliance.
3. **Instance-Wide Namespace**: In MySQL, `GET_LOCK` operates in an instance-global namespace across all databases. In multi-tenant environments or shared instances, enable `ScopeToDatabase = true` to avoid accidental lock conflicts between different applications.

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
