# EricksonLopez.DistributedLock.Oracle

Oracle Database distributed lock provider implementing IDistributedLockProvider for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.Oracle?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Oracle)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.Oracle?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Oracle)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.Oracle** provides distributed locking backed by Oracle Database's native `DBMS_LOCK` package via `Oracle.ManagedDataAccess.Core`. It coordinates distributed mutual exclusion directly through the Oracle database engine without table locks or auxiliary coordination services.

Features 100% Native AOT compatibility, active heartbeat keepalive monitoring, and transaction-bound locking extensions.

---

## Key Features

- **Autonomous `DBMS_LOCK` Integration**: Allocates unique lock handles via `DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS` (preserving caller transaction boundaries without implicit `COMMIT`!) and manages locks via `DBMS_LOCK.REQUEST` (mode 6: exclusive) and `DBMS_LOCK.RELEASE`.
- **Session & Transaction Scopes**: Connection-isolated session locks for background workers and transaction-bound locks (`release_on_commit = TRUE`) that auto-release on transaction completion.
- **Return Code Mapping**: Translates `DBMS_LOCK.REQUEST` status codes (0/4: acquired, 1: already held / timeout, 2: `DeadlockVictim`) into strongly typed `DistributedLockErrors`, and surfaces internal parameter/handle corruption (3/5) as explicit `InvalidOperationException`.
- **Active Keepalive Heartbeat**: Periodically validates session connection liveness, signaling `HandleLostToken` on Oracle connection aborts.
- **100% Native AOT & Trimming Compliant**: Pure ADO.NET using `Oracle.ManagedDataAccess.Core`.

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.Oracle
```

---

## Dependency Injection Setup

Register the provider in `Program.cs`:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Oracle.ManagedDataAccess.Client;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOracleDistributedLock(
    builder.Configuration.GetConnectionString("Oracle")!,
    options =>
    {
        options.CommandTimeoutSeconds = 30;                 // Lock query timeout
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);// Heartbeat cadence
    });
```

### Configuration Options (`OracleLockOptions`)

| Property | Type | Default | Description |
|---|---|---|---|
| `CommandTimeoutSeconds` | `int` | `30` | Command timeout in seconds for lock maintenance commands. |
| `KeepaliveCadence` | `TimeSpan?` | `10s` | Cadence for keepalive queries over held connections (`null` to disable). |
| `RetryInterval` | `TimeSpan` | `50ms` | Polling retry interval for contested requests. |
| `BackoffJitter` | `bool` | `true` | Enables randomized jitter during retries. |

---

## Usage Examples

### 1. Basic Non-Blocking Acquisition

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class PayrollWorker(IDistributedLockProvider lockProvider)
{
    public async Task ExecuteAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("payroll:process-monthly", cancellationToken);
        if (result.IsFailure)
        {
            return;
        }

        await using (result.Value)
        {
            await ProcessMonthlyPayrollAsync(cancellationToken);
        }
    }
}
```

### 2. Transaction-Scoped Oracle Lock (`TryAcquireInTransactionAsync`)

```csharp
using EricksonLopez.DistributedLock.Oracle;
using Oracle.ManagedDataAccess.Client;

await using var connection = new OracleConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = connection.BeginTransaction();

var lockResult = await transaction.TryAcquireInTransactionAsync(
    "ledger:settle:batch-301",
    logger,
    cancellationToken);

if (lockResult.IsFailure)
{
    transaction.Rollback();
    return;
}

await SettleBatchInTransactionAsync(transaction);
transaction.Commit(); // Lock releases automatically upon commit/rollback!
```

---

## Oracle Prerequisites & Operational Notes

1. **Supported Versions**: Oracle Database 11g, 12c, 18c, 19c, 21c, and 23ai.
2. **Mandatory Database Privilege**: By default, `DBMS_LOCK` is not accessible by standard Oracle database users. A database administrator must grant execute privileges to your application schema:
   ```sql
   GRANT EXECUTE ON SYS.DBMS_LOCK TO <your_application_user>;
   ```
   (On Oracle Database 19c+, `GRANT EXECUTE ON DBMS_LOCK TO <your_application_user>;` is also supported).
3. **`SYS.DBMS_LOCK_ALLOCATED` Catalog Hygiene**: `DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS` persists lock name mappings in `SYS.DBMS_LOCK_ALLOCATED` (default expiration: 10 days). Prefer bounded or coarse-grained lock resource names where possible, and schedule periodic DBA cleanup (`DBMS_LOCK.ALLOCATE_UNIQUE` expiration pruning) if generating millions of ephemeral lock names. Names exceeding 128 UTF-8 bytes or starting with reserved `ORA$` are deterministically hashed via SHA-256.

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
