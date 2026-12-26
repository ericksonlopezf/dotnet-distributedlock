# ADR-009: Forensic Hardening, Cross-Scope Protocol Parity, and Bounded Telemetry

- **Status**: Accepted
- **Date**: 2026-12-08
- **Deciders**: Core Architecture & Forensic Audit Engineering Team
- **Technical Domain**: Distributed Systems Safety, Database Internals, Multi-Tenancy & Observability

---

## 1. Context and Problem Statement

A comprehensive forensic, adversarial, and distributed-systems audit across all eight packages (`Abstractions`, `PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`, `Sqlite`, `Redis`) identified subtle protocol divergences and operational hazards under high contention, multi-tenancy, and failure conditions:

1. **Cross-Scope Key Derivation Divergence (PostgreSQL)**: `PostgresDistributedLockProvider` derived `bigint` advisory keys via SHA-256 little-endian 64-bit truncation, whereas `PostgresAdvisoryTransactionLock` used FNV-1a with `.Trim()`, allowing session-scoped and transaction-scoped locks on the same `resourceId` to target distinct PostgreSQL lock slots.
2. **Implicit Transaction Commit on Oracle Lock Allocation**: `SYS.DBMS_LOCK.ALLOCATE_UNIQUE` executes an implicit `COMMIT` in Oracle Database, breaking atomicity when invoked inside an active `IDbTransaction`.
3. **Post-Commit Disposal Failure in MySQL & MariaDB Transaction Handles**: Attaching a completed `DbTransaction` (`Transaction.Connection == null`) to the `SELECT RELEASE_LOCK(@Resource)` command during `await using` teardown caused `MySqlConnector` to throw `InvalidOperationException`, silently leaking session-scoped user locks back to the connection pool.
4. **MariaDB Single-Lock-Per-Session Semantics**: Unlike MySQL 5.7+, MariaDB `GET_LOCK` implicitly releases any prior user lock held on the same physical connection.
5. **SQLite Sub-Second TTL & Atomic Fencing**: `datetime('now')` lacked sub-second resolution and non-transactional `INSERT` + sequence allocation risked unlinked fencing tokens under crash or contention.
6. **Unbounded OpenTelemetry Tag Cardinality**: Emitting raw `resource_id` and `lock_id` tags on every metric measurement risked time-series cardinality explosion (`OOM`) in Prometheus/OTLP collectors when locking millions of entity keys.

---

## 2. Decision Drivers

- **Explicit Major Reconciliation (`1.0.0` → `2.0.0`)**: Hardens runtime safety invariants (`PostgresDistributedLockProvider` dedicated-connection / transaction constructors, monotonic fencing tokens in `RedisDistributedLockHandle`, and `EricksonLopez.Result` `4.0.0`), formalized as a `MAJOR` increment over NuGet `1.0.0` in `docs/migration-v2.md`.
- **Mathematical Cross-Scope Parity**: Session and transaction locks for an identical `resourceId` must target the exact same underlying engine lock identifier.
- **Connection Pool Poisoning Prevention**: Unlock failures on pooled session connections must evict or clean the physical connection rather than returning a lock-contaminated session to the pool.
- **Bounded Default Observability**: Telemetry instruments must operate in $O(1)$ tag cardinality by default, with explicit opt-in for high-cardinality entity debugging.
- **Native AOT & Zero-Warning Discipline**: All changes must remain 100% trim-safe and Native AOT compatible for the six relational providers (`Partial AOT` for `Redis` due to `StackExchange.Redis`).

---

## 3. Decisions

### 3.1. Canonical Deterministic 64-Bit LockId (`SHA-256` Little-Endian)
- Centralized `DistributedLockExtensions.ComputeDeterministicLockId(string resourceId)` (`stackalloc byte[256]` + `ArrayPool<byte>.Shared` fallback + `SHA256.HashData` + `BinaryPrimitives.ReadInt64LittleEndian`) across all providers and unified `PostgresAdvisoryTransactionLock.ComputeLockKey` to call it directly without whitespace trimming.
- Standardized input bounds (`MaxResourceIdByteLength = 16_384` UTF-8 bytes) across every provider entry point.

### 3.2. Engine-Specific Protocol Hardening
- **Oracle**: Switched all lock handle allocations to `DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS` (`PRAGMA AUTONOMOUS_TRANSACTION`), eliminated `ORA$` reserved prefix and multi-byte UTF-8 (>128 byte) failures, capped individual `DBMS_LOCK.REQUEST` waits at `DBMS_LOCK.MAXWAIT` (`32767s`) with chunking, added `IDbTransaction` constructor (`release_on_commit => TRUE`), switched bare `IDbConnection` to `release_on_commit => FALSE` with explicit `DBMS_LOCK.RELEASE`, mapped status `2` to `DistributedLockErrors.DeadlockVictim` and `3`/`5` to `InvalidOperationException`, and invoked `OracleConnection.ClearPool` on unlock failure.
- **MySQL & MariaDB**: Detached completed transactions (`_transaction?.Connection is not null`) prior to executing `SELECT RELEASE_LOCK(@Resource)`, verified scalar `RELEASE_LOCK == 1` (calling `MySqlConnection.ClearPoolAsync` on failure), applied bijective backslash-escaped `DatabaseScope` framing and `ToLowerInvariant()` prior to `>64`-char SHA-256 hashing across both session and transaction APIs, mapped `GET_LOCK == NULL` to `InvalidOperationException` and MySQL error `3058`/`1213` to `DeadlockVictim`, and added a `ConditionalWeakTable<IDbConnection, StrongBox<int>>` guard in `MariaDb` rejecting concurrent multi-lock acquisition on a shared ambient/transaction session.
- **SQL Server**: Added `IDbTransaction` constructor (`@LockOwner = 'Transaction'`), switched bare `IDbConnection` to `@LockOwner = 'Session'` with explicit `sp_releaseapplock`, mapped `-2` to `Canceled` and `-999` to `InvalidOperationException`, chunked waits exceeding `int.MaxValue` milliseconds, and invoked `SqlConnection.ClearPool` on negative `sp_releaseapplock` return codes or exceptions.
- **SQLite**: Upgraded lease timestamps to millisecond ISO-8601 UTC (`strftime('%Y-%m-%dT%H:%M:%fZ', ...)`), unified schema initialization with per-database tracking and idempotent `ALTER TABLE` migration, wrapped lock upsert + monotonic `__distributed_lock_sequence` token generation + opportunistic expired-row pruning inside `BEGIN IMMEDIATE ... COMMIT` with jittered `SQLITE_BUSY`/`SQLITE_LOCKED` retries, and emitted monotonic `FencingToken` across both session and transaction APIs.
- **Redis**: Enforced `CommandFlags.DemandMaster` on `SET NX PX`, `RenewLua`, and `ReleaseLua`, and eliminated per-poll-tick metric inflation and warning log spam during bounded/blocking retries.

### 3.3. Composite Multi-Lock & Guarded Execution Hardening
- `AcquireAllAsync` rejects null/whitespace elements with `ArgumentException` and enforces a single shared `Stopwatch` deadline across all canonical sorted acquisitions instead of multiplying `N * timeout`.
- `CompositeDistributedLockHandle` backslash-escapes `\` and `+` in composite `ResourceId` values and disposes child `CancellationTokenRegistration` instances deterministically without disposing `_handleLostCts`.
- `ExecuteWithLockAsync` maps `HandleLostToken`-induced `OperationCanceledException` to `DistributedLockErrors.LockLost` and caller cancellation to `DistributedLockErrors.Canceled`.

### 3.4. Bounded OpenTelemetry Metrics Cardinality
- `DistributedLockMetrics` now defaults `IncludeHighCardinalityTags = false`, emitting bounded dimensions (`provider`, `lock_type`, `status`) across all four instruments (`acquisitions`, `wait_duration`, `hold_duration`, `lost`), with `.Enabled` fast-exit checks and opt-in `IncludeHighCardinalityTags = true` for diagnostic harnesses.

---

## 4. Consequences

- **Positive**: Eliminates cross-scope lock bypasses, transaction corruption on Oracle, post-commit pool leaks on MySQL/MariaDB, silent lock overwrite on MariaDB shared connections, sub-second truncation on SQLite, replica-read anomalies on Redis, and OTel memory exhaustion.
- **Trade-offs**: Consumers inspecting `resource_id` or `lock_id` metric tags in unit/diagnostic harnesses must explicitly enable `DistributedLockMetrics.IncludeHighCardinalityTags = true`. Existing persistent SQLite lock tables with second-precision timestamps remain compatible via ISO-8601 lexicographical ordering and idempotent column migration.
