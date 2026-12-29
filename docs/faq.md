# Frequently Asked Questions (FAQ) — EricksonLopez.DistributedLock

> **Architectural Rationale, Engine Semantics, and Operational Answers**  
> **Version**: 2.0.0 | **Ecosystem**: `EricksonLopez.*` | **Target Runtime**: .NET 10.0 LTS (`net10.0`)

---

## 1. General & Design Philosophy

### Why does `EricksonLopez.DistributedLock` return `Result<T>` instead of throwing exceptions or returning `null`?
In distributed systems, lock contention (`DistributedLock.AlreadyHeld`), bounded wait expiration (`DistributedLock.Timeout`), cancellation (`DistributedLock.Canceled`), and database deadlock eviction (`DistributedLock.DeadlockVictim`) are expected operational outcomes, not exceptional runtime faults. Returning `Result<IAsyncDisposable>` or `Result<IDistributedLockHandle>` enforces explicit handling at compile time without paying stack-unwinding costs. Unexpected infrastructure failures (such as authentication failure or network socket refusal during initial connection) still propagate as exceptions.

### What is the difference between `TryAcquireAsync` and `TryAcquireHandleAsync`?
- `TryAcquireAsync` returns `Result<IAsyncDisposable>`, which is minimal and sufficient when you only need to hold and release the lock scope (`await using (result.Value)`).
- `TryAcquireHandleAsync` returns `Result<IDistributedLockHandle>`, which additionally exposes:
  - `ResourceId`: The logical identifier of the locked resource.
  - `LockId`: The provider-generated numeric identifier (`long`).
  - `FencingToken`: A monotonically increasing `long?` token (supported by `SqliteDistributedLockProvider` and custom fencing providers) to guard downstream storage against stale writes.
  - `HandleLostToken`: A `CancellationToken` that triggers automatically if the underlying database session or Redis lease is lost while the lock is held.

### When should I use `ExecuteWithLockAsync` vs manual handle acquisition?
Prefer `ExecuteWithLockAsync` whenever the critical section fits cleanly inside a `Func<CancellationToken, Task>` or `Func<CancellationToken, Task<T>>` delegate. `ExecuteWithLockAsync` automatically creates a linked `CancellationTokenSource` combining your caller token with `IDistributedLockHandle.HandleLostToken` and disposes the handle deterministically when the delegate finishes.

---

## 2. Database Engine & Multiplexer Semantics

### Can I use PostgreSQL session-level advisory locks behind PgBouncer?
Only if PgBouncer is configured in `pool_mode = session`. PostgreSQL session-level advisory locks (`pg_advisory_lock`) are bound to the backend PostgreSQL server process (`backend_pid`). In `pool_mode = transaction` or `pool_mode = statement`, PgBouncer multiplexes queries across different backend processes, which can orphan locks or fail to unlock them. When operating behind transaction-pooled PgBouncer, always use transaction-scoped locks via `PostgresTransactionLockExtensions.TryAcquireInTransactionAsync` or `AcquireInTransactionAsync`.

### How does `PostgresDistributedLockProvider.GenerateLockId(string resourceId)` map strings to 64-bit integers?
PostgreSQL advisory lock functions require a 64-bit `bigint` key. `PostgresDistributedLockProvider.GenerateLockId` computes the SHA-256 digest of the UTF-8 encoded `resourceId` (using zero-allocation `stackalloc` buffers for keys up to 256 bytes) and reads the first 8 bytes as a signed 64-bit integer in **little-endian** byte order (`BinaryPrimitives.ReadInt64LittleEndian`). Any external system interoperating with the same PostgreSQL advisory locks must apply the identical SHA-256 + little-endian `int64` derivation.

### Why do MySQL and MariaDB normalize lock names longer than 64 characters?
MySQL and MariaDB enforce a strict 64-character limit on `GET_LOCK(str, timeout)` lock names. Both `MySqlDistributedLockProvider` and `MariaDbDistributedLockProvider` pass lock names with `resourceId.Length <= 64` verbatim (`if (resourceId.Length <= 64) return resourceId;`), and case-fold then deterministically hash keys strictly longer than 64 characters into a 64-character uppercase hexadecimal SHA-256 digest (`Convert.ToHexString`).

### Does Oracle require special privileges for `EricksonLopez.DistributedLock.Oracle`?
Yes. The Oracle database user executing `OracleDistributedLockProvider` or `OracleTransactionLockExtensions` must be granted `EXECUTE` privilege on the `SYS.DBMS_LOCK` package (`GRANT EXECUTE ON SYS.DBMS_LOCK TO <app_user>;`).

### Does `SqliteDistributedLockProvider` provide monotonically increasing `FencingToken` values?
Yes. Both `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions` maintain a monotonic counter in the `__distributed_lock_sequence` table alongside the active leases in `__distributed_locks`. Every successful acquisition increments and returns a strictly increasing `FencingToken` (`long?`) on the resulting `IDistributedLockHandle`. Relational advisory lock providers (PostgreSQL, SQL Server, MySQL, MariaDB, Oracle) and single-primary Redis locks return `null` for `FencingToken` because their native primitives do not maintain persistent monotonic counters across releases.

---

## 3. Concurrency, Deadlocks, and Resilience

### How do I acquire multiple locks without risking a distributed deadlock?
Use `provider.AcquireAllAsync(resourceIds, timeout, cancellationToken)`. It deduplicates and sorts all resource identifiers using `StringComparer.Ordinal` before acquiring each handle sequentially. By enforcing a global canonical acquisition order across all services, circular wait conditions (Coffman Condition 4) are eliminated. If any lock in the sequence fails to acquire, `AcquireAllAsync` automatically disposes all previously acquired handles in reverse order.

### What happens if my worker container crashes (`SIGKILL` / OOM) while holding a lock?
- **Transaction-scoped locks** (`TryAcquireInTransactionAsync` / `AcquireInTransactionAsync`): Released automatically by the database engine as soon as the uncommitted transaction rolls back.
- **Session-scoped relational locks** (PostgreSQL, SQL Server, MySQL, MariaDB, Oracle): Bound to the dedicated `DbConnection`. When the container terminates or the keepalive heartbeat (`KeepaliveCadence`) detects a severed connection, the database server terminates the session and releases the lock.
- **Lease-based locks** (SQLite, Redis): Automatically expire after `LockTtl` (SQLite, default 60s) or `DefaultExpiry` (Redis, default 30s) if the background keepalive timer stops renewing the lease.
