# Performance & Allocation Profile — EricksonLopez.DistributedLock

Allocation profile, zero-allocation contention paths, SHA-256 key derivation design, and Native AOT guarantees for `EricksonLopez.DistributedLock`.

> **Benchmark Status:** This repository does not ship a `BenchmarkDotNet` project or committed `BenchmarkDotNet.Artifacts/results/` baseline. The characteristics below are derived directly from the compiled `src/` implementation.

---

## 1. Allocation Profile & Hot-Path Mechanics

| Operation | Allocation & Algorithmic Characteristic |
|---|---|
| `TryAcquireAsync` — contention failure path | **0 B domain error allocation** — returns cached static `DistributedLockErrors.LockAlreadyHeld` / `Timeout` / `Canceled` / `DeadlockVictim` inside `Result<T>`. |
| `TryAcquireInTransactionAsync` — contention path | **0 B domain error allocation** — returns cached static `DistributedLockErrors` without exception stack unwinding. |
| `IDistributedLockHandle.DisposeAsync` (transaction-bound) | **0 B** — transaction advisory locks release automatically on `COMMIT`/`ROLLBACK` and return `ValueTask.CompletedTask` directly (MySQL/MariaDB `GET_LOCK` explicitly invokes `RELEASE_LOCK`). |
| `TryAcquireAsync` — session lock acquisition | Allocates a dedicated `DbConnection` (isolated from HTTP request pools), sealed lock handle instance, linked `CancellationTokenSource` instances, and a background `PeriodicTimer` keepalive task. |
| SHA-256 Key Derivation (`GenerateLockId` / `ComputeDeterministicLockId`) | Stack-allocated `Span<byte>` (`stackalloc byte[32]` + `stackalloc byte[256]`) for resource keys `<= 256` UTF-8 bytes; rents from `ArrayPool<byte>.Shared` for larger keys up to `MaxResourceIdByteLength` (`16,384` UTF-8 bytes). |
| OpenTelemetry Metrics (`DistributedLockMetrics`) | Bounded `O(1)` tag cardinality by default (`IncludeHighCardinalityTags = false`) using `ReadOnlySpan<KeyValuePair<string, object?>>` and direct `KeyValuePair` overloads on `System.Diagnostics.Metrics.Meter`. |

---

## 2. Fencing Token Generation & Verification

To prevent split-brain writes caused by stop-the-world garbage collection pauses, clock skew, or network partitions exceeding lease TTLs:
- **Monotonic Fencing Tokens**: `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions` issue strictly monotonic `long` fencing tokens via the atomic `__distributed_lock_sequence` counter inside `BEGIN IMMEDIATE` transactions.
- **Storage Guard**: Downstream persistence must validate monotonicity explicitly (`WHERE last_fencing_token IS NULL OR last_fencing_token < @CurrentToken`).
- **Scope Honesty**: `RedisDistributedLockHandle` exposes an optional `fencingToken` constructor parameter (`null` by default on `RedisDistributedLockProvider` because single-key `SET NX PX` does not synthesize a monotonic server counter), and relational advisory/application lock engines (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`) return `null` because mutual exclusion is bound to active database sessions or transactions rather than TTL leases.

---

## 3. Native AOT & Trimming Guarantees

- All concrete lock providers, options, and handles are `sealed` for compiler devirtualization and compile with `<IsAotCompatible>true</IsAotCompatible>` and `<EnableTrimAnalyzer>true</EnableTrimAnalyzer>`.
- `Abstractions` and all six relational providers (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`, `Sqlite`) use pure ADO.NET with zero dynamic reflection and are **100% Native AOT and trimming compatible**, verified by `tests/EricksonLopez.DistributedLock.AotSmokeTest`.
- `EricksonLopez.DistributedLock.Redis` is classified as **Partial AOT** subject to upstream `StackExchange.Redis` trimming/AOT constraints.
