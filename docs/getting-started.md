# Getting Started — EricksonLopez.DistributedLock

> **End-to-End Architectural Onboarding for Distributed Mutual Exclusion in .NET**  
> **Version**: 2.0.0 | **Ecosystem**: `EricksonLopez.*` | **Target Runtime**: .NET 10.0 LTS (`net10.0`)

---

## 1. Architectural Overview

`EricksonLopez.DistributedLock` provides a unified, Native AOT-compatible, allocation-conscious contract for distributed mutual exclusion across 7 relational and key-value backends:

| Engine | Package | Native Primitive | Lease / Session Semantics |
|---|---|---|---|
| **PostgreSQL** | `EricksonLopez.DistributedLock.PostgreSql` | `pg_advisory_lock` / `pg_try_advisory_xact_lock` | Session-bound (`DbConnection` factory) or transaction-bound (`IDbTransaction`) |
| **SQL Server** | `EricksonLopez.DistributedLock.SqlServer` | `sys.sp_getapplock` / `sys.sp_releaseapplock` | Session-bound (`LockOwner = 'Session'`) or transaction-bound (`LockOwner = 'Transaction'`) |
| **MySQL** | `EricksonLopez.DistributedLock.MySql` | `GET_LOCK` / `RELEASE_LOCK` | Dedicated `MySqlConnection` session lock with SHA-256 key normalization (>64 chars) |
| **MariaDB** | `EricksonLopez.DistributedLock.MariaDb` | `GET_LOCK` / `RELEASE_LOCK` | Dedicated `MySqlConnection` session lock with SHA-256 key normalization (>64 chars) |
| **Oracle** | `EricksonLopez.DistributedLock.Oracle` | `DBMS_LOCK.REQUEST` / `DBMS_LOCK.RELEASE` | Dedicated `OracleConnection` session lock (`release_on_commit = FALSE`) |
| **SQLite** | `EricksonLopez.DistributedLock.Sqlite` | `__distributed_locks` table + fencing token | Monotonic `fencing_token` row lease with background keepalive renewal |
| **Redis** | `EricksonLopez.DistributedLock.Redis` | `SET key token NX PX ttl` + Lua release | Atomic token-verified lease with background keepalive renewal |

All providers implement `IDistributedLockProvider` and return functional `Result<T>` outcomes (`EricksonLopez.Result`) rather than throwing exceptions for expected contention or timeouts.

```mermaid
flowchart LR
    Consumer["Application Service / Worker"] --> Port["IDistributedLockProvider"]
    Port --> Ext["DistributedLockExtensions (ExecuteWithLockAsync / AcquireAllAsync)"]
    Port --> PG["PostgresDistributedLockProvider"]
    Port --> SQL["SqlServerDistributedLockProvider"]
    Port --> MY["MySqlDistributedLockProvider"]
    Port --> MA["MariaDbDistributedLockProvider"]
    Port --> OR["OracleDistributedLockProvider"]
    Port --> SQ["SqliteDistributedLockProvider"]
    Port --> RD["RedisDistributedLockProvider"]
```

---

## 2. Prerequisites & Installation

Ensure your project targets **.NET 10.0** (`net10.0`) and explicitly disables implicit global usings (`<ImplicitUsings>disable</ImplicitUsings>`) if following the `EricksonLopez.*` build standards.

Install the abstractions package in your Application / Domain layer, and the concrete provider package in your Infrastructure / Composition Root layer:

```bash
# Application layer
dotnet add package EricksonLopez.DistributedLock.Abstractions

# Infrastructure / Host layer (select your backing store)
dotnet add package EricksonLopez.DistributedLock.PostgreSql
dotnet add package EricksonLopez.DistributedLock.SqlServer
dotnet add package EricksonLopez.DistributedLock.MySql
dotnet add package EricksonLopez.DistributedLock.MariaDb
dotnet add package EricksonLopez.DistributedLock.Oracle
dotnet add package EricksonLopez.DistributedLock.Sqlite
dotnet add package EricksonLopez.DistributedLock.Redis
```

---

## 3. Step-by-Step Registration in `IServiceCollection`

Register your chosen provider in your application startup (`Program.cs`):

### 3.1 PostgreSQL Registration

```csharp
using System;
using System.Data.Common;
using EricksonLopez.DistributedLock.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

services.AddPostgresDistributedLock(
    connectionFactory: _ => (DbConnection)new NpgsqlConnection("Host=localhost;Database=app;Username=postgres;Password=secret"),
    configure: options =>
    {
        options.KeepaliveCadence = TimeSpan.FromSeconds(30);
        options.InitialPollingInterval = TimeSpan.FromMilliseconds(25);
        options.MaxPollingInterval = TimeSpan.FromMilliseconds(250);
        options.JitterRatio = 0.25;
        options.CommandTimeoutSeconds = 15;
    });
```

### 3.2 SQL Server Registration

```csharp
using System;
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Extensions.DependencyInjection;

services.AddSqlServerDistributedLock(
    connectionString: "Server=localhost;Database=AppDb;Trusted_Connection=True;TrustServerCertificate=True;",
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.KeepaliveCadence = TimeSpan.FromSeconds(15);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });
```

### 3.3 MySQL & MariaDB Registration

```csharp
using System;
using EricksonLopez.DistributedLock.MariaDb;
using EricksonLopez.DistributedLock.MySql;
using Microsoft.Extensions.DependencyInjection;

// MySQL
services.AddMySqlDistributedLock(
    connectionString: "Server=localhost;Database=app;Uid=root;Pwd=secret;",
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.KeepaliveCadence = TimeSpan.FromSeconds(15);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });

// MariaDB
services.AddMariaDbDistributedLock(
    connectionString: "Server=localhost;Database=app;Uid=root;Pwd=secret;",
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.KeepaliveCadence = TimeSpan.FromSeconds(15);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });
```

### 3.4 Oracle Registration

```csharp
using System;
using EricksonLopez.DistributedLock.Oracle;
using Microsoft.Extensions.DependencyInjection;

services.AddOracleDistributedLock(
    connectionString: "Data Source=localhost:1521/XEPDB1;User Id=system;Password=secret;",
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.KeepaliveCadence = TimeSpan.FromSeconds(15);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });
```

### 3.5 SQLite Registration

```csharp
using System;
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Extensions.DependencyInjection;

services.AddSqliteDistributedLock(
    connectionString: "Data Source=distributed_locks.db;",
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.LockTtl = TimeSpan.FromSeconds(60);
        options.KeepaliveCadence = TimeSpan.FromSeconds(20);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });
```

### 3.6 Redis Registration

```csharp
using System;
using EricksonLopez.DistributedLock.Redis;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

var multiplexer = await ConnectionMultiplexer.ConnectAsync("localhost:6379");

services.AddRedisDistributedLock(
    multiplexer: multiplexer,
    configure: options =>
    {
        options.KeyPrefix = "prod:locks:";
        options.DefaultExpiry = TimeSpan.FromSeconds(30);
        options.KeepaliveCadence = TimeSpan.FromSeconds(10);
        options.RetryInterval = TimeSpan.FromMilliseconds(50);
        options.BackoffJitter = true;
    });
```

---

## 4. Choosing the Right Acquisition Method

`IDistributedLockProvider` and `DistributedLockExtensions` expose four primary acquisition models:

1. **`ExecuteWithLockAsync` (Recommended Scope Guard)**  
   Acquires a typed `IDistributedLockHandle`, links the caller's `CancellationToken` with `handle.HandleLostToken`, executes your asynchronous delegate, and guarantees deterministic disposal of the lock handle.
2. **`TryAcquireHandleAsync` / `TryAcquireAsync` (Non-Blocking or Bounded Polling)**  
   - Without `timeout`: Attempts immediate acquisition and returns `DistributedLockErrors.LockAlreadyHeld` if another process holds the resource.
   - With `TimeSpan timeout`: Polls with jittered backoff until the lock is acquired or returns `DistributedLockErrors.Timeout`.
3. **`AcquireHandleAsync` / `AcquireAsync` (Blocking Acquisition)**  
   Blocks until the lock is granted, the optional `timeout` expires, or `cancellationToken` is triggered.
4. **`AcquireAllAsync` (Canonical Multi-Resource Locking)**  
   Acquires multiple resource locks in deterministic `StringComparer.Ordinal` order to break circular wait conditions (Coffman Condition 4) and prevent distributed deadlocks, rolling back already-acquired handles automatically if any acquisition fails.

---

## 5. Complete End-to-End Example

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public sealed class OrderSettlementCoordinator
{
    private readonly IDistributedLockProvider _lockProvider;

    public OrderSettlementCoordinator(IDistributedLockProvider lockProvider)
    {
        _lockProvider = lockProvider ?? throw new ArgumentNullException(nameof(lockProvider));
    }

    public async Task<Result<string>> SettleTransferAsync(
        string sourceAccountId,
        string destinationAccountId,
        CancellationToken cancellationToken)
    {
        // 1. Canonical multi-resource lock acquisition prevents A->B vs B->A deadlocks
        var resources = new[]
        {
            $"accounts:lock:{sourceAccountId}",
            $"accounts:lock:{destinationAccountId}"
        };

        var lockResult = await _lockProvider.AcquireAllAsync(
            resources,
            TimeSpan.FromSeconds(5),
            cancellationToken);

        if (lockResult.IsFailure)
        {
            return Result<string>.Failure(lockResult.Error);
        }

        await using var compositeHandle = lockResult.Value;

        // 2. Link CancellationToken with HandleLostToken to abort immediately if connection drops
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            compositeHandle.HandleLostToken);

        await Task.Delay(25, linkedCts.Token);
        return Result<string>.Success($"Settled transfer under lock '{compositeHandle.ResourceId}'.");
    }
}
```

---

## 6. Observability & OpenTelemetry

`EricksonLopez.DistributedLock` emits metrics via `System.Diagnostics.Metrics.Meter` under the meter name `EricksonLopez.DistributedLock` (`DistributedLockMetrics.MeterName`):

- `distributed_lock.acquisitions` (`Counter<long>`): Tagged with `provider`, `lock_type`, and `status` (`acquired`, `already_held`, `timeout`, `canceled`, `deadlock_victim`, `error`; `resource_id` emitted only when `IncludeHighCardinalityTags = true`).
- `distributed_lock.wait_duration` (`Histogram<double>`, `ms`): Duration spent waiting to acquire a lock.
- `distributed_lock.hold_duration` (`Histogram<double>`, `ms`): Duration a session lock handle remained held until disposal.
- `distributed_lock.lost` (`Counter<long>`): Number of active session locks lost mid-execution due to connection severance or lease expiration.
