# Distributed Locking Cookbook — EricksonLopez.DistributedLock

> **Production-Hardened Recipes for Distributed Mutual Exclusion, Fencing & Resilience**  
> **Target Framework**: .NET 10.0 LTS (`net10.0`) | **Invariants**: `EricksonLopez.Result`, `<ImplicitUsings>disable</ImplicitUsings>`, Native AOT Friendly

---

## Recipe 1: Non-Blocking Immediate Lock Acquisition for Scheduled Workers

### Problem
In multi-replica Kubernetes deployments or serverless cron schedules, multiple worker instances trigger the same periodic maintenance routine simultaneously. Using blocking waits causes replicas to queue up and run the maintenance job back-to-back, multiplying database load.

### Solution
Invoke `IDistributedLockProvider.TryAcquireAsync(string, CancellationToken)` without a timeout so only the first replica enters the critical section while competing replicas receive `DistributedLockErrors.LockAlreadyHeld` immediately and exit without exception overhead.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class OpportunisticCleanupWorker(
    IDistributedLockProvider lockProvider,
    ILogger<OpportunisticCleanupWorker> logger)
{
    public async Task RunMaintenanceCycleAsync(CancellationToken cancellationToken)
    {
        const string lockKey = "jobs:cleanup:audit-logs";

        Result<IAsyncDisposable> lockResult = await lockProvider.TryAcquireAsync(lockKey, cancellationToken);
        if (lockResult.IsFailure)
        {
            if (lockResult.Error == DistributedLockErrors.LockAlreadyHeld)
            {
                logger.LogDebug("Lock '{LockKey}' is held by another replica; skipping cycle.", lockKey);
                return;
            }

            logger.LogWarning("Lock acquisition aborted for '{LockKey}': {Code}", lockKey, lockResult.Error.Code);
            return;
        }

        await using (lockResult.Value)
        {
            await Task.Delay(50, cancellationToken);
        }
    }
}
```

### Explanation
1. `TryAcquireAsync(lockKey, cancellationToken)` performs a single non-blocking probe against the backing store.
2. When contended, `lockResult.IsFailure` is `true` with `DistributedLockErrors.LockAlreadyHeld`, avoiding stack unwinding and zero heap allocation on error paths.
3. `await using (lockResult.Value)` guarantees deterministic `DisposeAsync()` release when the critical section completes or throws.

### Best Practices
- Use granular keys (for example `jobs:cleanup:tenant-42`) rather than a global lock whenever work can be partitioned safely across tenants.
- Keep critical sections short; move read-only pre-computation outside the `await using` scope.

### Common Pitfalls
- Calling `AcquireAsync(lockKey)` in a periodic timer causes queued replicas to execute redundantly one after another instead of skipping contested cycles.
- Ignoring `lockResult.IsFailure` and accessing `lockResult.Value` directly violates `Result<T>` safety invariants.

---

## Recipe 2: Bounded Wait Acquisition with Jittered Exponential Backoff

### Problem
High-throughput HTTP endpoints (such as checkout or invoice issuance) occasionally collide on the same resource for 20–100 ms. Rejecting immediately degrades user experience, while fixed-interval polling causes thundering herd database saturation.

### Solution
Use `IDistributedLockProvider.TryAcquireAsync(string, TimeSpan, CancellationToken)` paired with provider jitter options (`BackoffJitter = true` or `PostgresLockOptions.JitterRatio = 0.25`) so contenders wait up to a bounded deadline with randomized exponential backoff.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class InvoiceIssuanceService(IDistributedLockProvider lockProvider)
{
    public async Task<Result<string>> IssueInvoiceAsync(string accountId, CancellationToken cancellationToken)
    {
        var lockKey = $"invoices:issue:{accountId}";
        var result = await lockProvider.TryAcquireAsync(lockKey, TimeSpan.FromSeconds(3), cancellationToken);

        if (result.IsFailure)
        {
            return Result<string>.Failure(result.Error);
        }

        await using (result.Value)
        {
            await Task.Delay(25, cancellationToken);
            return Result<string>.Success($"INV-{accountId}");
        }
    }
}
```

### Explanation
1. `TryAcquireAsync(lockKey, timeout, cancellationToken)` enters an exponential polling loop (or native bounded engine wait on SQL Server/MySQL/Oracle) capped by `timeout`.
2. When the deadline expires without acquisition, `DistributedLockErrors.Timeout` is returned cleanly through `Result<string>.Failure`.
3. Randomized jitter spreads retry wakeups across distinct millisecond intervals, preventing synchronized retry storms.

### Best Practices
- Bound `timeout` strictly below the upstream HTTP request timeout so callers fail fast with `408 Request Timeout` or `409 Conflict` instead of exhausting thread pools.
- Enable `BackoffJitter = true` (default) in production configurations.

### Common Pitfalls
- Passing `Timeout.InfiniteTimeSpan` to HTTP request handlers can hang request threads indefinitely during downstream lock contention.
- Passing negative `TimeSpan` values other than `Timeout.InfiniteTimeSpan` triggers `ArgumentOutOfRangeException` from `DistributedLockExtensions.ValidateTimeout`.

---

## Recipe 3: Declarative Scoped Execution with Automatic Token Linking

### Problem
Manually creating `CancellationTokenSource.CreateLinkedTokenSource(ct, handle.HandleLostToken)` and `await using` scopes around every critical section introduces boilerplate and risks omitting socket-loss cancellation linking.

### Solution
Use `DistributedLockExtensions.ExecuteWithLockAsync<T>` to acquire `IDistributedLockHandle`, link the caller `CancellationToken` with `handle.HandleLostToken`, execute the delegate, and dispose the handle deterministically in one atomic helper.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed record InventoryAllocation(string Sku, int Quantity);

public sealed class StockAllocationService(IDistributedLockProvider lockProvider)
{
    public Task<Result<InventoryAllocation>> AllocateStockAsync(
        string sku,
        int quantity,
        CancellationToken cancellationToken)
    {
        return lockProvider.ExecuteWithLockAsync(
            $"inventory:sku:{sku}",
            TimeSpan.FromSeconds(5),
            async linkedToken =>
            {
                await Task.Delay(20, linkedToken);
                return new InventoryAllocation(sku, quantity);
            },
            cancellationToken);
    }
}
```

### Explanation
1. `ExecuteWithLockAsync<T>` invokes `TryAcquireHandleAsync` with the supplied `TimeSpan` timeout.
2. Once acquired, it links `cancellationToken` and `handle.HandleLostToken`, passing the combined token into the delegate (`linkedToken`).
3. If `HandleLostToken` fires mid-execution while `cancellationToken` is not canceled, `ExecuteWithLockAsync<T>` maps `OperationCanceledException` to `DistributedLockErrors.LockLost`.

### Best Practices
- Always forward the delegate's `linkedToken` parameter to all async database and I/O calls inside the critical section.
- Prefer `ExecuteWithLockAsync` whenever your critical section fits cleanly inside a `Func<CancellationToken, Task>` or `Func<CancellationToken, Task<T>>`.

### Common Pitfalls
- Capturing the outer `cancellationToken` inside the lambda instead of using the `linkedToken` argument bypasses `HandleLostToken` protection.
- Executing slow external HTTP webhooks inside the lock delegate inflates hold duration and starves competing workers.

---

## Recipe 4: Transaction-Bound Advisory Locking for PgBouncer & ACID Boundaries

### Problem
When running PostgreSQL behind PgBouncer in `pool_mode = transaction`, session-level advisory locks (`pg_advisory_lock`) leak or become un-releasable because queries multiplex across different physical `backend_pid` sessions. Additionally, locks must release atomically with `COMMIT` or `ROLLBACK`.

### Solution
Use `PostgresTransactionLockExtensions.TryAcquireInTransactionAsync` or `PostgresAdvisoryTransactionLock.TryAcquireHandleAsync` on an active `IDbTransaction` / `DbTransaction` so `pg_try_advisory_xact_lock` binds strictly to the transaction lifecycle.

### Complete Code
```csharp
using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class TransactionalSettlementService(ILogger<TransactionalSettlementService> logger)
{
    public async Task<Result<bool>> SettleBatchAsync(
        DbConnection connection,
        string batchId,
        CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        var resourceKey = $"settlement:batch:{batchId}";
        var lockResult = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(
            transaction,
            resourceKey,
            logger,
            cancellationToken);

        if (lockResult.IsFailure)
        {
            await transaction.RollbackAsync(cancellationToken);
            return Result<bool>.Failure(lockResult.Error);
        }

        await using (lockResult.Value)
        {
            await Task.Delay(20, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return Result<bool>.Success(true);
        }
    }
}
```

### Explanation
1. `PostgresAdvisoryTransactionLock.TryAcquireHandleAsync` hashes `resourceKey` via `ComputeLockKey` (matching `PostgresDistributedLockProvider.GenerateLockId` bit-for-bit) and executes `pg_try_advisory_xact_lock(@LockId)`.
2. If contended, `DistributedLockErrors.LockAlreadyHeld` is returned and the transaction rolls back cleanly.
3. Upon `CommitAsync` or `RollbackAsync`, PostgreSQL releases the transaction advisory lock automatically; `NoOpAsyncDisposable.DisposeAsync()` completes with zero allocations.

### Best Practices
- Always begin an explicit `DbTransaction` before calling `TryAcquireInTransactionAsync`; autocommit mode throws `InvalidOperationException`.
- On MySQL and MariaDB, always wrap `MySqlTransactionLockExtensions` / `MariaDbTransactionLockExtensions` handles in `await using` because `GET_LOCK` is session-scoped in the server and requires explicit `RELEASE_LOCK`.

### Common Pitfalls
- Passing a null or closed `IDbTransaction.Connection` raises `InvalidOperationException`.
- Using `PostgresAdvisoryTransactionLock.TryAcquireAsync` (`Result<bool>`) without checking `result.IsSuccess && result.Value` allows unguarded execution because contention returns `Result.Success(false)`.

---

## Recipe 5: Proactive Lock Loss Detection in Long-Running Background Workers

### Problem
If a worker holds a session-level or lease-backed distributed lock and experiences a silent TCP socket drop or lease expiration, continuing to mutate external state causes split-brain corruption because another node can now acquire the lock.

### Solution
Acquire an `IDistributedLockHandle` via `TryAcquireHandleAsync`, link the worker's `CancellationToken` with `handle.HandleLostToken`, and abort processing immediately when `HandleLostToken` is signaled.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class ResilientBatchWorker(
    IDistributedLockProvider lockProvider,
    ILogger<ResilientBatchWorker> logger)
{
    public async Task<Result<bool>> ProcessPayrollBatchAsync(string periodId, CancellationToken stoppingToken)
    {
        var handleResult = await lockProvider.TryAcquireHandleAsync($"payroll:batch:{periodId}", stoppingToken);
        if (handleResult.IsFailure)
        {
            return Result<bool>.Failure(handleResult.Error);
        }

        await using var handle = handleResult.Value;
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, handle.HandleLostToken);

        try
        {
            for (var chunk = 0; chunk < 10; chunk++)
            {
                linkedCts.Token.ThrowIfCancellationRequested();
                await Task.Delay(25, linkedCts.Token);
            }

            return Result<bool>.Success(true);
        }
        catch (OperationCanceledException) when (handle.HandleLostToken.IsCancellationRequested && !stoppingToken.IsCancellationRequested)
        {
            logger.LogWarning("Aborted payroll batch '{PeriodId}' due to lock ownership loss.", periodId);
            return Result<bool>.Failure(DistributedLockErrors.LockLost);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return Result<bool>.Failure(DistributedLockErrors.Canceled);
        }
    }
}
```

### Explanation
1. Keepalive loops (`PeriodicTimer`) inside `PostgresAdvisoryLockHandle`, `SqlServerDistributedLockHandle`, `MySqlDistributedLockHandle`, `MariaDbDistributedLockHandle`, `OracleDistributedLockHandle`, `SqliteDistributedLockHandle`, and `RedisDistributedLockHandle` detect connection drops or failed lease renewals and invoke `SafeCancelHandleLost()`.
2. `linkedCts.Token` cancels immediately when either `stoppingToken` or `handle.HandleLostToken` triggers.
3. Inspecting `handle.HandleLostToken` after `DisposeAsync()` never throws `ObjectDisposedException`.

### Best Practices
- Configure `KeepaliveCadence` strictly lower than `LockTtl` (SQLite) or `DefaultExpiry` (Redis) so renewals complete before lease expiry.
- Check `handle.HandleLostToken.IsCancellationRequested` before committing final side effects.

### Common Pitfalls
- Disabling keepalive (`KeepaliveCadence = null` or `TimeSpan.Zero`) prevents socket-drop detection during long-running jobs.
- Swallowing `OperationCanceledException` inside loops defeats cooperative cancellation.

---

## Recipe 6: Monotonic Fencing Token Validation Against Stale Writers

### Problem
Even with keepalive heartbeats, a Stop-The-World GC pause or VM freeze exceeding a lease TTL can freeze a worker mid-write. When it resumes, its lock has expired and a second worker holds a newer lock, risking out-of-order writes.

### Solution
Inspect `IDistributedLockHandle.FencingToken` (emitted monotonically by `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions`) and pass it to storage write predicates (`WHERE last_fencing_token < @FencingToken`) so stale writers are rejected atomically.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public interface IFencedAccountStore
{
    Task<bool> TryCommitBalanceAsync(string accountId, decimal newBalance, long fencingToken, CancellationToken ct);
}

public sealed class FencedLedgerUpdater(
    IDistributedLockProvider lockProvider,
    IFencedAccountStore store)
{
    public async Task<Result<bool>> UpdateBalanceAsync(
        string accountId,
        decimal newBalance,
        CancellationToken cancellationToken)
    {
        var result = await lockProvider.TryAcquireHandleAsync($"ledger:account:{accountId}", TimeSpan.FromSeconds(2), cancellationToken);
        if (result.IsFailure)
        {
            return Result<bool>.Failure(result.Error);
        }

        await using var handle = result.Value;
        if (handle.FencingToken is not { } token)
        {
            return Result<bool>.Failure(Error.Failure("FencingToken.Unsupported", "Configured provider does not emit monotonic fencing tokens."));
        }

        var committed = await store.TryCommitBalanceAsync(accountId, newBalance, token, cancellationToken);
        return committed
            ? Result<bool>.Success(true)
            : Result<bool>.Failure(DistributedLockErrors.LockLost);
    }
}
```

### Explanation
1. `SqliteDistributedLockProvider` allocates a strictly increasing `long` token from `__distributed_lock_sequence` inside `BEGIN IMMEDIATE`.
2. Downstream storage atomically checks `fencingToken > currentHighestToken` during the `UPDATE` statement.
3. Any zombie process waking from a GC pause carries an older `FencingToken` and gets 0 rows affected.

### Best Practices
- Only rely on `handle.FencingToken` with providers that emit native monotonic sequences (`Sqlite`), or source a sequence from your primary ACID database when using advisory locks (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`) or `Redis`.
- Never substitute wall-clock timestamps (`DateTimeOffset.UtcNow`) for fencing tokens because clock skew breaks monotonicity.

### Common Pitfalls
- Assuming `handle.FencingToken` is non-null across all providers causes `InvalidOperationException` on advisory-lock RDBMS engines where `FencingToken` is `null`.

---

## Recipe 7: Bounded-Cardinality OpenTelemetry Metrics Instrumentation

### Problem
Monitoring lock contention, wait latency, hold duration, and lost locks in Prometheus or OpenTelemetry collectors can cause OOM cardinality explosions if dynamic per-entity `resource_id` strings are attached to every metric measurement by default.

### Solution
Subscribe to the `"EricksonLopez.DistributedLock"` meter (`DistributedLockMetrics.MeterName`), keeping `DistributedLockMetrics.IncludeHighCardinalityTags` at its `false` default in production (`O(1)` dimensions: `provider`, `lock_type`, `status`) and enabling it only in controlled diagnostic sessions.

### Complete Code
```csharp
using System;
using System.Diagnostics.Metrics;
using EricksonLopez.DistributedLock.Abstractions;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public static class LockTelemetryHarness
{
    public static MeterListener CreateMetricsListener(Action<string, object?> onMeasurement)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            }
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
            onMeasurement(instrument.Name, measurement));

        listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
            onMeasurement(instrument.Name, measurement));

        listener.Start();
        return listener;
    }

    public static void EmitBoundedSample()
    {
        DistributedLockMetrics.IncludeHighCardinalityTags = false;
        DistributedLockMetrics.RecordAcquisition("orders:42", DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, "postgresql");
        DistributedLockMetrics.RecordWaitDuration("orders:42", DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, 4.2, "postgresql");
        DistributedLockMetrics.RecordHoldDuration("orders:42", DistributedLockMetrics.LockTypeSession, 18.5, "postgresql");
    }
}
```

### Explanation
1. `DistributedLockMetrics` registers four instruments on `Meter("EricksonLopez.DistributedLock", "1.0.0")`: `distributed_lock.acquisitions`, `distributed_lock.wait_duration`, `distributed_lock.hold_duration`, and `distributed_lock.lost`.
2. With `IncludeHighCardinalityTags == false`, tags are strictly bounded to `provider`, `lock_type`, and `status`.
3. Setting `IncludeHighCardinalityTags = true` attaches `resource_id` and `lock_id` for temporary local troubleshooting.

### Best Practices
- Use the canonical constants on `DistributedLockMetrics` (`LockTypeSession`, `LockTypeAmbient`, `LockTypeTransaction`, `StatusAcquired`, `StatusAlreadyHeld`, `StatusTimeout`, `StatusCanceled`, `StatusDeadlockVictim`, `StatusError`) when filtering metrics or emitting custom provider telemetry.
- Alert on increases in `distributed_lock.lost` to detect unstable DB network links or undersized `LockTtl` values.

### Common Pitfalls
- Leaving `DistributedLockMetrics.IncludeHighCardinalityTags = true` in high-throughput production clusters with millions of unique `resource_id` keys exhausts Prometheus/OTLP time-series memory.

---

## Recipe 8: Multi-Database Dialect Switching Behind `IDistributedLockProvider`

### Problem
Enterprise deployments often use SQLite for single-node local development or integration tests and PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, or Redis in production environments without changing domain or application services.

### Solution
Depend exclusively on `IDistributedLockProvider` in Application services and register the environment-specific provider via `Add*DistributedLock(...)` at the Composition Root.

### Complete Code
```csharp
using System;
using System.Data.Common;
using EricksonLopez.DistributedLock.Abstractions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public static class LockCompositionExtensions
{
    public static IServiceCollection AddConfiguredLockProvider(
        this IServiceCollection services,
        string engine,
        string connectionString)
    {
        return engine.ToLowerInvariant() switch
        {
            "postgresql" => services.AddPostgresDistributedLock(
                _ => (DbConnection)new SqliteConnection(connectionString), // Replace with NpgsqlConnection in production
                o => o.CommandTimeoutSeconds = 15),
            "sqlserver" => services.AddSqlServerDistributedLock(
                connectionString,
                o => o.NormalizeCase = true),
            "mysql" => services.AddMySqlDistributedLock(
                connectionString,
                o => o.ScopeToDatabase = true),
            "mariadb" => services.AddMariaDbDistributedLock(
                connectionString,
                o => o.ScopeToDatabase = true),
            "oracle" => services.AddOracleDistributedLock(
                connectionString,
                o => o.CommandTimeoutSeconds = 30),
            _ => services.AddSqliteDistributedLock(
                connectionString,
                o => o.LockTtl = TimeSpan.FromSeconds(60))
        };
    }
}
```

### Explanation
1. Every dialect extension method validates `*LockOptions` eagerly via `.Validate()` during startup.
2. Application services inject `IDistributedLockProvider` and remain 100% decoupled from concrete driver packages (`Abstractions` only).
3. Switching dialects requires changes only in the Composition Root.

### Best Practices
- Supply a `Func<IServiceProvider, DbConnection>` or `Func<DbConnection>` producing a fresh dedicated connection per session lock rather than sharing an EF Core request `DbConnection`.
- Enable `SqlServerLockOptions.NormalizeCase = true` on case-insensitive SQL Server collations and `ScopeToDatabase = true` on shared MySQL/MariaDB servers.

### Common Pitfalls
- Mixing `PostgresDistributedLockProvider` session locks with a shared connection factory that returns a singleton `DbConnection` causes cross-lock interference and premature unlocks.

---

## Recipe 9: Declarative Command Locking with `[DistributedLock]` & AOT-Safe Dispatch

### Problem
Decorating CQRS commands with `[DistributedLock("payouts:{PayoutId}")]` improves readability, but scanning properties via `System.Reflection` at runtime breaks Native AOT trimming (`IL2075`/`IL2090`) and allocates on every command dispatch.

### Solution
Pair `[DistributedLock]` metadata with an explicit static interface (`ILockableCommand`) so pipeline behaviors resolve resource keys without runtime reflection while honoring `TimeoutSeconds` and `Blocking` semantics.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public interface ILockableCommand
{
    string ResolveLockKey();
    int TimeoutSeconds { get; }
    bool Blocking { get; }
}

[DistributedLock("payouts:{PayoutId}", TimeoutSeconds = 5, Blocking = true)]
public sealed record ProcessPayoutCommand(string PayoutId, decimal Amount) : ILockableCommand
{
    public string ResolveLockKey() => $"payouts:{PayoutId}";
    public int TimeoutSeconds => 5;
    public bool Blocking => true;
}

public sealed class AotCommandLockDispatcher(IDistributedLockProvider lockProvider)
{
    public async Task<Result<bool>> ExecuteAsync<TCommand>(
        TCommand command,
        Func<TCommand, CancellationToken, Task> handler,
        CancellationToken cancellationToken)
        where TCommand : ILockableCommand
    {
        var key = command.ResolveLockKey();
        var timeout = TimeSpan.FromSeconds(command.TimeoutSeconds);

        return await lockProvider.ExecuteWithLockAsync(
            key,
            timeout,
            ct => handler(command, ct),
            cancellationToken);
    }
}
```

### Explanation
1. `[DistributedLock("payouts:{PayoutId}", TimeoutSeconds = 5, Blocking = true)]` documents the exclusion policy on the command type and validates non-empty pattern + non-negative `TimeoutSeconds`.
2. `ILockableCommand.ResolveLockKey()` resolves the interpolated resource key statically with zero reflection and full Native AOT safety.
3. `ExecuteWithLockAsync` enforces the timeout, links `HandleLostToken`, and disposes the handle cleanly.

### Best Practices
- Prefer static interfaces or compile-time source generation over `PropertyInfo.GetValue` reflection in Native AOT services.
- Keep `TimeoutSeconds >= 0`; setting a negative value throws `ArgumentOutOfRangeException`.

### Common Pitfalls
- Applying `[DistributedLock]` alone without a pipeline behavior or dispatcher has no runtime effect because `DistributedLockAttribute` is a pure metadata contract.

---

## Recipe 10: Graceful Cancellation & Host Shutdown Handling (`SIGTERM`)

### Problem
When a containerized .NET service receives `SIGTERM` during rolling deployments, workers blocked waiting for a lock must abort promptly instead of delaying shutdown until the container grace period expires and triggers `SIGKILL`.

### Solution
Propagate the host's `stoppingToken` (`CancellationToken`) to all `TryAcquireAsync` / `AcquireAsync` / `ExecuteWithLockAsync` calls and match `DistributedLockErrors.Canceled` explicitly.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class ShutdownAwareWorker(
    IDistributedLockProvider lockProvider,
    ILogger<ShutdownAwareWorker> logger)
{
    public async Task<Result<bool>> RunWithShutdownAsync(string jobKey, CancellationToken stoppingToken)
    {
        var result = await lockProvider.TryAcquireAsync(jobKey, TimeSpan.FromSeconds(30), stoppingToken);
        if (result.IsFailure)
        {
            if (result.Error == DistributedLockErrors.Canceled)
            {
                logger.LogInformation("Lock wait for '{JobKey}' aborted gracefully on shutdown.", jobKey);
            }

            return Result<bool>.Failure(result.Error);
        }

        await using (result.Value)
        {
            await Task.Delay(25, stoppingToken);
            return Result<bool>.Success(true);
        }
    }
}
```

### Explanation
1. When `stoppingToken` cancels while waiting in polling backoff or database blocking wait, providers catch `OperationCanceledException` (when `stoppingToken.IsCancellationRequested`) and return `DistributedLockErrors.Canceled`.
2. Any partially acquired connection during cancellation is disposed immediately in `finally` blocks without leaking pooled connections.

### Best Practices
- Always pass the request or host `CancellationToken` to every lock acquisition overload; never hardcode `CancellationToken.None` in `TryAcquireAsync` calls.

### Common Pitfalls
- Omitting `cancellationToken` leaves `AcquireAsync(resourceId)` waiting indefinitely on contended locks during container shutdown.

---

## Recipe 11: Blocking Acquisition Overloads (`AcquireAsync` & `AcquireHandleAsync`)

### Problem
Batch coordinators sometimes require strict sequential serialization where waiting callers must block until the lock becomes available (or until a bounded ceiling expires) using native database wait queues where supported.

### Solution
Use `AcquireAsync(resourceId, ct)` / `AcquireHandleAsync(resourceId, ct)` for unbounded waits or `AcquireAsync(resourceId, timeout, ct)` / `AcquireHandleAsync(resourceId, timeout, ct)` for bounded blocking waits.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class SequentialBatchCoordinator(IDistributedLockProvider lockProvider)
{
    public async Task<Result<long>> RunBlockingAsync(string batchKey, CancellationToken cancellationToken)
    {
        var handleResult = await lockProvider.AcquireHandleAsync(
            batchKey,
            TimeSpan.FromSeconds(10),
            cancellationToken);

        if (handleResult.IsFailure)
        {
            return Result<long>.Failure(handleResult.Error);
        }

        await using var handle = handleResult.Value;
        await Task.Delay(20, cancellationToken);
        return Result<long>.Success(handle.LockId);
    }
}
```

### Explanation
1. `PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, and `Oracle` override `AcquireAsync` / `AcquireHandleAsync` to use native blocking primitives (`pg_advisory_lock`, `sp_getapplock @LockTimeout = -1`, `GET_LOCK`, `DBMS_LOCK.REQUEST`) or chunked server waits.
2. `Sqlite` and `Redis` implement `AcquireHandleAsync` via jittered exponential polling up to `Timeout.InfiniteTimeSpan` or the specified `timeout`.

### Best Practices
- Prefer the bounded `(string, TimeSpan, CancellationToken)` overloads in web/API paths and reserve unbounded `AcquireHandleAsync(resourceId, ct)` for dedicated background workers with active `stoppingToken`.

### Common Pitfalls
- Calling unbounded `AcquireAsync(resourceId)` inside a PostgreSQL transaction without a `statement_timeout` or `CancellationToken` can stall the database connection until a deadlock or manual termination occurs.

---

## Recipe 12: Deadlock-Free Multi-Resource Acquisition (`AcquireAllAsync`)

### Problem
When transferring funds between Account A and Account B, Worker 1 locking `A` then `B` while Worker 2 locks `B` then `A` creates a distributed circular wait deadlock (Coffman Condition 4).

### Solution
Use `DistributedLockExtensions.AcquireAllAsync(IDistributedLockProvider, IEnumerable<string>, TimeSpan, CancellationToken)` which deduplicates, sorts keys lexicographically (`StringComparer.Ordinal`), enforces a shared `Stopwatch` budget, and wraps all locks in a `CompositeDistributedLockHandle` with LIFO rollback on partial failure.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

namespace EricksonLopez.Cookbooks.DistributedLockPatterns;

public sealed class MultiAccountTransferService(IDistributedLockProvider lockProvider)
{
    public async Task<Result<string>> TransferAsync(
        string fromAccountId,
        string toAccountId,
        CancellationToken cancellationToken)
    {
        var resources = new[]
        {
            $"accounts:transfer:{fromAccountId}",
            $"accounts:transfer:{toAccountId}"
        };

        Result<IDistributedLockHandle> compositeResult = await lockProvider.AcquireAllAsync(
            resources,
            TimeSpan.FromSeconds(5),
            cancellationToken);

        if (compositeResult.IsFailure)
        {
            return Result<string>.Failure(compositeResult.Error);
        }

        await using IDistributedLockHandle compositeHandle = compositeResult.Value;
        await Task.Delay(15, cancellationToken);
        return Result<string>.Success(compositeHandle.ResourceId);
    }
}
```

### Explanation
1. `AcquireAllAsync` normalizes and sorts `resources` using `StringComparer.Ordinal`, guaranteeing every node acquires `ACC-100` before `ACC-200` regardless of caller parameter order.
2. If acquiring the second lock fails or exceeds the shared `Stopwatch` budget, previously acquired handles are disposed in reverse (LIFO) order before returning `Result.Failure`.
3. Disposing `CompositeDistributedLockHandle` releases all child handles in reverse order and links all child `HandleLostToken` instances.

### Best Practices
- On MariaDB, always register `MariaDbDistributedLockProvider` with a `Func<DbConnection>` factory when calling `AcquireAllAsync`, because MariaDB allows only one active user lock per physical session.

### Common Pitfalls
- Acquiring multiple locks manually in arbitrary caller order reintroduces distributed deadlocks (`DistributedLockErrors.DeadlockVictim`).
- Passing an empty collection or whitespace resource IDs to `AcquireAllAsync` throws `ArgumentException`.
