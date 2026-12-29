# Migration Guide — EricksonLopez.DistributedLock

> **Transitioning from Legacy Locking Libraries, Raw SQL Advisory Locks, and Exception-Driven Mutexes**  
> **Version**: 2.0.0 | **Ecosystem**: `EricksonLopez.*` | **Target Runtime**: .NET 10.0 LTS (`net10.0`)

---

## 1. Migrating from Raw Database Advisory Lock Queries

Many codebases start with ad-hoc SQL queries (such as `SELECT pg_try_advisory_lock(...)` or `EXEC sp_getapplock ...`) executed directly on scoped application connections.

### Legacy Pattern (Error-Prone)

```csharp
// ❌ Anti-pattern: Using a pooled connection without dedicated lifecycle management
// or deterministic 64-bit hashing, risking connection pool lock leakage.
await using var cmd = connection.CreateCommand();
cmd.CommandText = $"SELECT pg_try_advisory_lock({ resourceId.GetHashCode() });"; // 32-bit collision risk!
var acquired = (bool)(await cmd.ExecuteScalarAsync())!;
if (!acquired)
{
    throw new InvalidOperationException("Could not acquire lock.");
}
```

### `EricksonLopez.DistributedLock` Pattern

```csharp
using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;

// 1. Register dedicated connection factory in DI
services.AddPostgresDistributedLock(
    connectionFactory: _ => (DbConnection)CreateDedicatedConnection(),
    configure: options =>
    {
        options.KeepaliveCadence = TimeSpan.FromSeconds(20);
        options.JitterRatio = 0.25;
    });

// 2. Consume via IDistributedLockProvider
public async Task<Result<bool>> ExecuteCriticalWorkAsync(
    IDistributedLockProvider lockProvider,
    string resourceId,
    CancellationToken ct)
{
    return await lockProvider.ExecuteWithLockAsync(
        resourceId,
        async linkedToken =>
        {
            await PerformWorkAsync(linkedToken);
        },
        ct);
}
```

**Key Improvements**:
- Replaces non-deterministic 32-bit `string.GetHashCode()` with collision-resistant 64-bit SHA-256 hashing (`PostgresDistributedLockProvider.GenerateLockId`).
- Isolates each session lock onto its own dedicated `DbConnection` and disposes it deterministically when the handle is disposed.
- Monitors connection health via `KeepaliveCadence` and signals `IDistributedLockHandle.HandleLostToken` if the backend session drops.

---

## 2. Migrating from Exception-Driven Distributed Lock Libraries

Traditional .NET distributed lock libraries throw `TimeoutException` or return `null` handles on contention.

| Operation | Exception / Nullable Library | `EricksonLopez.DistributedLock` |
|---|---|---|
| Immediate non-blocking attempt | `var handle = await lock.TryAcquireAsync(); if (handle == null) ...` | `var result = await provider.TryAcquireHandleAsync(id, ct); if (result.IsFailure) ...` |
| Bounded timeout wait | `try { await lock.AcquireAsync(timeout); } catch (TimeoutException) { ... }` | `var result = await provider.TryAcquireHandleAsync(id, timeout, ct);` (returns `DistributedLockErrors.Timeout`) |
| Indefinite blocking wait | `await lock.AcquireAsync(Timeout.InfiniteTimeSpan, ct);` | `var result = await provider.AcquireHandleAsync(id, ct);` |
| Multi-lock acquisition | Manual loop (prone to AB-BA deadlocks) | `var result = await provider.AcquireAllAsync(ids, timeout, ct);` |
| Lock loss detection | Custom event handler | `handle.HandleLostToken` (standard `CancellationToken`) |

### Before (Exception-Based Legacy Pattern)

```csharp
try
{
    // Legacy pattern (no longer exists in v2.0.0): throwing AcquireLockAsync
    await using var handle = await legacyProvider.AcquireLockAsync("orders:100", TimeSpan.FromSeconds(5), ct);
    await ProcessOrderAsync(ct);
}
catch (TimeoutException)
{
    logger.LogWarning("Timed out waiting for order lock.");
}
```

### After (Result-Oriented)

```csharp
var outcome = await provider.ExecuteWithLockAsync(
    "orders:100",
    TimeSpan.FromSeconds(5),
    async linkedCt =>
    {
        await ProcessOrderAsync(linkedCt);
    },
    ct);

if (outcome.IsFailure)
{
    if (outcome.Error.Code == DistributedLockErrors.Timeout.Code)
    {
        logger.LogWarning("Timed out waiting for order lock: {Description}", outcome.Error.Description);
    }
}
```

---

## 3. Migrating Between Storage Engines

Because application and domain services depend strictly on `EricksonLopez.DistributedLock.Abstractions` (`IDistributedLockProvider`, `IDistributedLockHandle`, `DistributedLockExtensions`), switching from SQLite or Redis to PostgreSQL, SQL Server, MySQL, MariaDB, or Oracle requires **zero changes** to consuming classes.

### Step 1: Swap the DI Registration in Composition Root

```csharp
// Previously: Redis
// services.AddRedisDistributedLock(options => options.KeyPrefix = "app:locks:");

// Now: SQL Server
services.AddSqlServerDistributedLock(
    connectionString: configuration.GetConnectionString("SqlServer")!,
    configure: options =>
    {
        options.CommandTimeoutSeconds = 30;
        options.KeepaliveCadence = TimeSpan.FromSeconds(15);
        options.BackoffJitter = true;
    });
```

### Step 2: Review Engine-Specific Capabilities

When migrating between engines, verify the following behavioral differences:

1. **Transaction-Scoped Locks (`IDbTransaction`)**:  
   Supported by PostgreSQL (`PostgresTransactionLockExtensions`), SQL Server (`SqlServerTransactionLockExtensions`), MySQL (`MySqlTransactionLockExtensions`), MariaDB (`MariaDbTransactionLockExtensions`), and Oracle (`OracleTransactionLockExtensions`). Oracle transaction locks invoke `DBMS_LOCK.REQUEST(..., release_on_commit => TRUE)` and release automatically on `COMMIT` or `ROLLBACK` (just like PostgreSQL and SQL Server). By contrast, MySQL and MariaDB `GET_LOCK` primitives remain session-scoped under the hood and require explicit disposal of the returned handle.
2. **Fencing Tokens (`IDistributedLockHandle.FencingToken`)**:  
   Populated automatically by `SqliteDistributedLockProvider` (`long?`). Relational advisory locks and Redis return `null` unless wrapped by a custom fencing provider.
3. **Connection Pooling**:  
   Ensure connection strings passed to session-level providers have sufficient `Max Pool Size` to accommodate peak concurrent held locks plus regular application queries.
