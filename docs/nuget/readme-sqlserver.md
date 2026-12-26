# EricksonLopez.DistributedLock.SqlServer

Microsoft SQL Server application lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.SqlServer?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.SqlServer)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.SqlServer?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.SqlServer)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.SqlServer** provides distributed locking backed by Microsoft SQL Server Application Locks (`sys.sp_getapplock` and `sys.sp_releaseapplock`). It coordinates mutual exclusion directly through the SQL Server Lock Manager without requiring database tables, schema migrations, or auxiliary infrastructure.

Engineered with 100% Native AOT compatibility, active heartbeat monitoring, case-insensitive collation normalization, and transaction-bound locking extensions.

---

## Key Features

- **Native SQL Server Lock Manager**: Harnesses `sys.sp_getapplock` in `Exclusive` lock mode with zero table overhead and zero dead rows.
- **Session & Transaction Scopes**: Connection-isolated session locks (`LockOwner = 'Session'`) for background services and transaction locks (`LockOwner = 'Transaction'`) bound to active `DbTransaction` scopes.
- **Collation Invariant Normalization**: Optional `NormalizeCase = true` prevents subtle lock mismatches across case-insensitive SQL Server collations.
- **Deadlock Victim Handling**: Detects SQL Server error 1205 and return code `-3`, cleanly mapping them to `DistributedLockErrors.DeadlockVictim`.
- **Heartbeat Keepalive**: Actively monitors held session connections, signaling cooperative cancellation via `HandleLostToken` if connection liveness is lost.
- **100% Native AOT & Trimming Compliant**: Pure ADO.NET using `Microsoft.Data.SqlClient`.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.SqlServer
```

---

## Dependency Injection Setup

Register the provider in `Program.cs` using a connection string or dedicated connection factory:

```csharp
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

// Register using connection string
builder.Services.AddSqlServerDistributedLock(
    builder.Configuration.GetConnectionString("SqlServer")!,
    options =>
    {
        options.CommandTimeoutSeconds = 30;                 // Lock query timeout
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);// Heartbeat cadence
        options.NormalizeCase = false;                      // Exact key matching
    });
```

### Configuration Options (`SqlServerLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `CommandTimeoutSeconds` | `int` | `30` | Command timeout in seconds for lock queries. |
| `KeepaliveCadence` | `TimeSpan?` | `10s` | Cadence for keepalive queries over held connections (`null` to disable). |
| `NormalizeCase` | `bool` | `false` | Normalizes resource keys to uppercase invariant to guarantee exact matching under CI collations. |
| `RetryInterval` | `TimeSpan` | `50ms` | Polling retry interval for bounded waits. |
| `BackoffJitter` | `bool` | `true` | Enables randomized jitter during retry intervals. |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class InvoiceBatchWorker(IDistributedLockProvider lockProvider)
{
    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("jobs:invoice-generation", cancellationToken);
        if (result.IsFailure)
        {
            // Another worker instance holds the lock
            return;
        }

        await using (result.Value)
        {
            await ProcessInvoicesAsync(cancellationToken);
        }
    }
}
```

### 2. Transaction-Bound Application Lock (`TryAcquireInTransactionAsync`)

```csharp
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Data.SqlClient;

await using var connection = new SqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = connection.BeginTransaction();

var lockResult = await transaction.TryAcquireInTransactionAsync(
    "orders:reserve:order-501",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    transaction.Rollback();
    return;
}

await ProcessOrderInTransactionAsync(transaction);
transaction.Commit(); // Lock releases automatically upon commit/rollback!
```

### 3. Long-Running Work with Lost Token Detection

```csharp
var handleResult = await lockProvider.TryAcquireHandleAsync("reports:annual-audit", cancellationToken);
if (handleResult.IsFailure) return;

await using var handle = handleResult.Value;
using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
    cancellationToken,
    handle.HandleLostToken);

await GenerateHeavyReportAsync(linkedCts.Token);
```

---

## SQL Server Prerequisites & Operational Notes

1. **Supported Versions**: SQL Server 2012 through SQL Server 2022+, Azure SQL Database, Azure SQL Managed Instance.
2. **Permissions**: The database user requires `EXECUTE` permissions on `sys.sp_getapplock` and `sys.sp_releaseapplock` (granted to `public` by default in SQL Server).
3. **Resource Key Limits**: Keys up to 255 characters are used directly. Keys exceeding 255 characters are deterministically hashed to SHA-256 hexadecimal strings.
4. **Deadlock Resolution**: If the SQL Server Lock Manager chooses your lock request as a deadlock victim (error 1205 or return code -3), the provider returns `DistributedLockErrors.DeadlockVictim` without throwing an unhandled exception.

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
