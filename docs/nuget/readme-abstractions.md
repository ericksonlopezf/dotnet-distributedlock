# EricksonLopez.DistributedLock.Abstractions

Tier 0 pure contracts, provider abstractions, and Result-based distributed mutual exclusion models for modern .NET.

[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.DistributedLock.Abstractions?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Abstractions)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.DistributedLock.Abstractions?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Abstractions)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

## Overview

**EricksonLopez.DistributedLock.Abstractions** provides the pure, Tier 0 interfaces, error types, and ergonomic extension methods for coordinating distributed locks across microservices, background workers, and clustered replicas on .NET 10 LTS (`net10.0`).

Designed specifically for Domain, Application, and Shared Core layers in Clean Architecture or Modular Monolith solutions, this package contains **zero concrete database driver dependencies** and avoids runtime exception overhead through Railway-Oriented Programming via `EricksonLopez.Result`.

---

## Key Features

- **Decoupled Tier 0 Contracts**: Define distributed synchronization dependencies through pure interfaces (`IDistributedLockProvider`, `IDistributedLockHandle`).
- **Zero-Exception Railway Pattern**: Returns strongly typed `Result<IAsyncDisposable>` and `Result<IDistributedLockHandle>` structures, completely eliminating slow control-flow exceptions.
- **Fail-Fast Socket Severance Token**: `IDistributedLockHandle.HandleLostToken` signals cooperative cancellation immediately when underlying database sessions or network sockets drop.
- **Monotonic Fencing Tokens**: Optional `IDistributedLockHandle.FencingToken` supports Kleppmann-style storage invalidation against stale split-brain writes.
- **Deterministic Multi-Resource Ordering**: `AcquireAllAsync` sorts lock identifiers lexicographically (breaking Coffman Condition 4) to prevent distributed deadlocks.
- **Declarative Synchronization**: `[DistributedLock]` attribute enables declarative metadata serialization for `EricksonLopez.Mediator` or custom pipeline behaviors.
- **Native OpenTelemetry Instrumentation**: Diagnostic instruments published through `System.Diagnostics.Metrics` (`Meter: EricksonLopez.DistributedLock`).

---

## Installation

```bash
dotnet add package EricksonLopez.DistributedLock.Abstractions
```

---

## Core Interfaces

### `IDistributedLockProvider`

```csharp
public interface IDistributedLockProvider
{
    Task<Result<IAsyncDisposable>> TryAcquireAsync(string resourceId, CancellationToken cancellationToken = default);
    Task<Result<IAsyncDisposable>> TryAcquireAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default);
    Task<Result<IAsyncDisposable>> AcquireAsync(string resourceId, CancellationToken cancellationToken = default);
    Task<Result<IAsyncDisposable>> AcquireAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default);
    Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(string resourceId, CancellationToken cancellationToken = default);
    Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default);
    Task<Result<IDistributedLockHandle>> AcquireHandleAsync(string resourceId, CancellationToken cancellationToken = default);
    Task<Result<IDistributedLockHandle>> AcquireHandleAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default);
}
```

### `IDistributedLockHandle`

```csharp
public interface IDistributedLockHandle : IAsyncDisposable
{
    string ResourceId { get; }
    long LockId { get; }
    CancellationToken HandleLostToken { get; }
    long? FencingToken { get; }
}
```

---

## Usage Examples

### 1. Non-Blocking Immediate Acquisition (`TryAcquireAsync`)

```csharp
using EricksonLopez.DistributedLock.Abstractions;

public sealed class BillingJob(IDistributedLockProvider lockProvider)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireAsync("jobs:monthly-billing", cancellationToken);
        if (result.IsFailure)
        {
            // Another cluster replica is already executing the batch; exit cleanly
            return;
        }

        await using (result.Value)
        {
            await ProcessBillingBatchAsync(cancellationToken);
        }
    }
}
```

### 2. Bounded Timeout with Railway Error Handling

```csharp
var result = await lockProvider.TryAcquireAsync(
    "orders:process:1001",
    timeout: TimeSpan.FromSeconds(5),
    cancellationToken);

if (result.IsFailure)
{
    if (result.Error == DistributedLockErrors.Timeout)
    {
        // Contention timeout exceeded
    }
    return;
}

await using (result.Value)
{
    await FinalizeOrderAsync(1001);
}
```

### 3. Cooperative Cancellation with `HandleLostToken`

```csharp
var handleResult = await lockProvider.TryAcquireHandleAsync("reconciliation:daily-ledger", cancellationToken);
if (handleResult.IsFailure) return;

await using var handle = handleResult.Value;
using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
    cancellationToken,
    handle.HandleLostToken);

// Aborts execution immediately if the underlying connection terminates
await ExecuteLongRunningBatchAsync(linkedCts.Token);
```

### 4. High-Level Ergonomic Scope (`ExecuteWithLockAsync`)

```csharp
var executionResult = await lockProvider.ExecuteWithLockAsync<int>(
    "reports:daily-financial-summary",
    TimeSpan.FromSeconds(15),
    async (ct) =>
    {
        return await GenerateDailyFinancialReportAsync(ct);
    },
    cancellationToken);
```

### 5. Multi-Resource Deadlock-Free Locking (`AcquireAllAsync`)

```csharp
string[] accounts = ["accounts:savings:402", "accounts:checking:105"];

// Automatically orders accounts deterministically to prevent deadlocks
var multiResult = await lockProvider.AcquireAllAsync(accounts, TimeSpan.FromSeconds(10), cancellationToken);
if (multiResult.IsFailure) return;

await using (multiResult.Value)
{
    await TransferFundsAsync(402, 105, 500m);
}
```

---

## Concrete Dialect Implementations

Pair this package with one of the infrastructure dialect providers:

| Dialect Package | Storage Primitive | Native AOT |
|---|---|:---:|
| [`EricksonLopez.DistributedLock.PostgreSql`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.PostgreSql) | PostgreSQL Advisory Locks (`pg_advisory_lock`) | Compatible |
| [`EricksonLopez.DistributedLock.SqlServer`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.SqlServer) | SQL Server Application Locks (`sp_getapplock`) | Compatible |
| [`EricksonLopez.DistributedLock.MySql`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MySql) | MySQL User Locks (`GET_LOCK`) | Compatible |
| [`EricksonLopez.DistributedLock.MariaDb`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.MariaDb) | MariaDB User Locks (`GET_LOCK`) | Compatible |
| [`EricksonLopez.DistributedLock.Oracle`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Oracle) | Oracle Database Locks (`DBMS_LOCK`) | Compatible |
| [`EricksonLopez.DistributedLock.Sqlite`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Sqlite) | SQLite Coordination Table & Fencing | Compatible |
| [`EricksonLopez.DistributedLock.Redis`](https://www.nuget.org/packages/EricksonLopez.DistributedLock.Redis) | Redis Mutex (`SET NX PX` & Lua) | Partial AOT |

---

## Documentation & Links

- [Official Documentation Hub](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/docs)
- [Quick Start Guide](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/docs/quick-start.md)
- [Interactive Showcase](https://github.com/ericksonlopezf/dotnet-distributedlock/tree/main/samples/EricksonLopez.DistributedLock.Showcase)
- [GitHub Repository](https://github.com/ericksonlopezf/dotnet-distributedlock)
- [License (MIT)](https://github.com/ericksonlopezf/dotnet-distributedlock/blob/main/LICENSE)
