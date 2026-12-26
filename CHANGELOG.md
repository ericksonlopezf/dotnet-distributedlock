# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.0.0] - 2026-12-26
### Breaking Changes

- **BC-001: Unified Lock Key Hashing & Removal of `IsAllHex64` Heuristic (`DL-002`)**
  - **Component**: `PostgresDistributedLockProvider.GenerateLockId` (`src/EricksonLopez.DistributedLock.PostgreSql/PostgresDistributedLockProvider.cs:573-577`), `SqlServerDistributedLockProvider.NormalizeResourceKey`, `MySqlDistributedLockProvider.NormalizeResourceKey`, `MariaDbDistributedLockProvider.NormalizeResourceKey`, `OracleDistributedLockProvider.NormalizeResourceKey`, `PostgresTransactionLockExtensions`
  - **Previous State**: Relational providers and their `*TransactionLockExtensions` included an `IsAllHex64` heuristic that bypassed SHA-256 hashing when a 64-character hexadecimal resource string was supplied, causing session and transaction lock paths to diverge when normalizing pre-hashed vs. raw 64-character strings.
  - **Current State**: Removed the `IsAllHex64` heuristic across SQL Server, MySQL, MariaDB, and Oracle (`NormalizeResourceKey` hashes inputs exceeding the provider threshold uniformly with SHA-256), and unified `PostgresDistributedLockProvider.GenerateLockId` and `PostgresTransactionLockExtensions` to compute `BinaryPrimitives.ReadInt64LittleEndian(SHA256.HashData(...))`.
  - **Impact**: Callers passing 64-character hexadecimal resource strings to relational providers will now map to the canonical SHA-256-derived lock identifier rather than bypassing hashing via `IsAllHex64`.
  - **Migration**: Ensure all nodes sharing a distributed lock cluster upgrade together so 64-character hex resource keys hash identically across session and transaction lock paths.
    ```csharp
    using System;
    using System.Threading;
    using EricksonLopez.DistributedLock.Abstractions;

    // Before: 64-character hex strings bypassed SHA-256 hashing in relational providers
    string hex64Resource = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    await provider.AcquireAsync(hex64Resource, TimeSpan.FromSeconds(5), CancellationToken.None);

    // After: Canonical SHA-256 derivation is applied uniformly across session and transaction paths
    await provider.AcquireHandleAsync(hex64Resource, TimeSpan.FromSeconds(5), CancellationToken.None);
    ```

- **BC-002: Mandatory Explicit `IDbTransaction` Precondition on PostgreSQL Transaction-Bound Advisory Locks (`DL-009`)**
  - **Component**: `PostgresDistributedLockProvider` (`src/EricksonLopez.DistributedLock.PostgreSql/PostgresDistributedLockProvider.cs:579-592`), `PostgresTransactionLockExtensions` (`src/EricksonLopez.DistributedLock.PostgreSql/PostgresTransactionLockExtensions.cs:40-58`)
  - **Previous State**: Invoking `pg_advisory_xact_lock` or `pg_try_advisory_xact_lock` when no explicit `IDbTransaction` was attached executed in PostgreSQL autocommit mode, causing the advisory lock to release immediately at the end of the `SELECT` statement while returning a seemingly active lock handle.
  - **Current State**: Transaction-bound lock acquisition strictly validates that an active `_transaction` (and non-null `_transaction.Connection`) is present and throws `InvalidOperationException`.
  - **Impact**: Callers invoking transaction-scoped PostgreSQL advisory locks without passing an active `IDbTransaction` fail fast with `InvalidOperationException` instead of silently running unprotected.
  - **Migration**: Always begin an explicit database transaction and pass the active `IDbTransaction`, or provide a `Func<DbConnection>` factory for session-level advisory locks.
    ```csharp
    using System;
    using System.Threading;
    using EricksonLopez.DistributedLock.PostgreSql;
    using Npgsql;

    // Before: Transaction-scoped locks without active transaction executed in autocommit mode
    // var lockProvider = new PostgresDistributedLockProvider(connection, transaction: null, logger);

    // After: Begin an explicit transaction and pass the active IDbTransaction
    await using var connection = new NpgsqlConnection(connectionString);
    await connection.OpenAsync(CancellationToken.None);
    await using var transaction = await connection.BeginTransactionAsync(CancellationToken.None);
    var result = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(transaction, "order-42", logger, CancellationToken.None);
    ```

- **BC-003: Database-Catalog Lock Scoping (`ScopeToDatabase` / `DatabaseScope`) and Bounded `MaxAcquisitionTimeoutSeconds` on MySQL and MariaDB (`DL-012`, `DL-019`)**
  - **Component**: `MySqlLockOptions` (`src/EricksonLopez.DistributedLock.MySql/MySqlLockOptions.cs:34-52`), `MariaDbLockOptions` (`src/EricksonLopez.DistributedLock.MariaDb/MariaDbLockOptions.cs:34-52`), `MySqlDistributedLockProvider`, `MariaDbDistributedLockProvider`
  - **Previous State**: MySQL and MariaDB `GET_LOCK(str, timeout)` are server-global across the entire instance with no built-in database-catalog scoping option, and `AcquireAsync` passed `int.MaxValue` as the `GET_LOCK` timeout, leaving orphaned server locks if a client disconnected mid-wait.
  - **Current State**: Added `ScopeToDatabase` and `DatabaseScope` to `MySqlLockOptions` and `MariaDbLockOptions` (prefixing `{database}:{resourceId}`), and bounded blocking `GET_LOCK` waits via `MaxAcquisitionTimeoutSeconds = 300` (with 5-second server wait slices in `TryAcquireAsync`).
  - **Impact**: Callers enabling `ScopeToDatabase = true` or `DatabaseScope` map lock names to `{database}:{resourceId}`, and indefinite `AcquireAsync` calls on MySQL/MariaDB are now bounded by `MaxAcquisitionTimeoutSeconds` (default 300 seconds) per acquisition cycle instead of `int.MaxValue`.
  - **Migration**: Configure `options.ScopeToDatabase = true` (or explicit `options.DatabaseScope`) to isolate multi-tenant schemas on shared MySQL/MariaDB instances, and adjust `options.MaxAcquisitionTimeoutSeconds` if blocking acquisitions require waits longer than 300 seconds.
    ```csharp
    using EricksonLopez.DistributedLock.MySql;
    using Microsoft.Extensions.DependencyInjection;

    // Before: Global server-level locks without catalog isolation or bounded timeout chunks
    services.AddMySqlDistributedLock(connectionString);

    // After: Catalog-scoped locks with bounded acquisition timeout options
    services.AddMySqlDistributedLock(connectionString, options =>
    {
        options.ScopeToDatabase = true;
        options.MaxAcquisitionTimeoutSeconds = 300;
    });
    ```

- **BC-004: Database Deadlock Termination Mapped to `DistributedLockErrors.DeadlockVictim` Across Relational Providers (`DL-016`, `DL-017`, `DL-018`)**
  - **Component**: `DistributedLockErrors.DeadlockVictim` (`src/EricksonLopez.DistributedLock.Abstractions/DistributedLockErrors.cs:40-45`), `PostgresDistributedLockProvider` (`src/EricksonLopez.DistributedLock.PostgreSql/PostgresDistributedLockProvider.cs:215-225`), `MySqlDistributedLockProvider`, `MariaDbDistributedLockProvider`, `SqlServerDistributedLockProvider`, `OracleDistributedLockProvider`
  - **Previous State**: When the database engine terminated a waiting lock acquisition as a deadlock victim, providers either threw an unhandled `DbException` or misclassified the result as a generic timeout (`DistributedLock.Timeout`) or `LockAlreadyHeld`.
  - **Current State**: All relational providers intercept deadlock victim states (`40P01`, `1213`, `1205`/`-3`, `ORA-00060`) and return `DistributedLockErrors.DeadlockVictim` with error code `"DistributedLock.DeadlockVictim"` (`ErrorType.Conflict`).
  - **Impact**: Callers catching raw `DbException` on deadlocks or matching exclusively on `"DistributedLock.Timeout"` now receive a `Result` failure with code `"DistributedLock.DeadlockVictim"`.
  - **Migration**: Inspect `result.Error == DistributedLockErrors.DeadlockVictim` (or `result.Error.Code == "DistributedLock.DeadlockVictim"`) to handle or retry deadlock victim outcomes.
    ```csharp
    using System;
    using System.Threading;
    using EricksonLopez.DistributedLock.Abstractions;

    // Before: Generic timeout or unhandled DbException caught on deadlock
    var legacyResult = await provider.TryAcquireHandleAsync("resource", TimeSpan.FromSeconds(5), CancellationToken.None);
    if (legacyResult.IsFailure && legacyResult.Error.Code == "DistributedLock.Timeout") { /* ... */ }

    // After: Handle specific DeadlockVictim error explicitly
    var result = await provider.TryAcquireHandleAsync("resource", TimeSpan.FromSeconds(5), CancellationToken.None);
    if (result.IsFailure && result.Error == DistributedLockErrors.DeadlockVictim)
    {
        // Retry with jittered backoff or abort transaction
    }
    ```

- **BC-005: SQLite Distributed Lock Schema Upgraded with `expires_at` Lease Column and `__distributed_lock_sequence` Table (`DL-004`, `DL-006`)**
  - **Component**: `SqliteDistributedLockProvider` (`src/EricksonLopez.DistributedLock.Sqlite/SqliteDistributedLockProvider.cs:40-60`), `SqliteTransactionLockExtensions` (`src/EricksonLopez.DistributedLock.Sqlite/SqliteTransactionLockExtensions.cs:200-270`)
  - **Previous State**: The SQLite `__distributed_locks` table lacked an `expires_at` lease expiration column in `SqliteTransactionLockExtensions` and generated non-monotonic fencing tokens from wall-clock ticks (`DateTimeOffset.UtcNow.UtcTicks`).
  - **Current State**: Both `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions` enforce `expires_at TEXT NOT NULL` (millisecond ISO-8601 UTC `strftime('%Y-%m-%dT%H:%M:%fZ', ...)`) on `__distributed_locks` with `owner_id TEXT NOT NULL` and `fencing_token INTEGER NOT NULL DEFAULT 0`, and allocate strictly monotonic integer fencing tokens inside an atomic `BEGIN IMMEDIATE` transaction via `__distributed_lock_sequence`.
  - **Impact**: Persistent SQLite lock database files created prior to the schema unification must include the `expires_at` column on `__distributed_locks` and `__distributed_lock_sequence`.
  - **Migration**: Allow the provider to run its schema initialization/migration on startup or recreate stale local `__distributed_locks` tables so `expires_at` and `__distributed_lock_sequence` are present.
    ```csharp
    using System;
    using System.Threading;
    using EricksonLopez.DistributedLock.Sqlite;

    // Before: Unindexed table without lease expiry column or monotonic sequence
    // CREATE TABLE __distributed_locks (resource_id TEXT PRIMARY KEY, owner_id TEXT NOT NULL, acquired_at TEXT NOT NULL);

    // After: Provider creates unified expires_at, fencing_token, and __distributed_lock_sequence table
    var handleResult = await sqliteProvider.TryAcquireHandleAsync("job-1", TimeSpan.FromSeconds(5), CancellationToken.None);
    long? monotonicFence = handleResult.IsSuccess ? handleResult.Value.FencingToken : null;
    ```

- **BC-006: Non-Disposing `_handleLostCts` Lifecycle & Race-Safe `SafeCancelHandleLost()` on Lock Handle Disposal (`DL-007`)**
  - **Component**: `RedisDistributedLockHandle` (`src/EricksonLopez.DistributedLock.Redis/RedisDistributedLockHandle.cs:144-160`), `PostgresAdvisoryLockHandle`, `SqlServerDistributedLockHandle`, `MySqlDistributedLockHandle`, `MariaDbDistributedLockHandle`, `OracleDistributedLockHandle`, `SqliteDistributedLockHandle`
  - **Previous State**: Disposing a lock handle disposed `_handleLostCts` during teardown while background keepalive tasks could still be completing, causing post-disposal inspection of `handle.HandleLostToken` or concurrent keepalive failure callbacks to throw `ObjectDisposedException`.
  - **Current State**: `SafeCancelHandleLost()` guards `_handleLostCts.Cancel()` with an atomic disposal check and `DisposeAsync` only disposes `_disposalCts` after awaiting `_keepaliveTask`, leaving `HandleLostToken` safe to inspect after disposal without throwing `ObjectDisposedException`.
  - **Impact**: Callers and background callbacks inspecting `handle.HandleLostToken` concurrently with or after `DisposeAsync()` no longer encounter `ObjectDisposedException`, and `HandleLostToken` only transitions to cancelled on genuine lease loss prior to disposal.
  - **Migration**: Remove any workaround `catch (ObjectDisposedException)` blocks around `handle.HandleLostToken` inspection.
    ```csharp
    using EricksonLopez.DistributedLock.Abstractions;

    // Before: Catching ObjectDisposedException when checking HandleLostToken after disposal
    try
    {
        if (handle.HandleLostToken.IsCancellationRequested) { /* lost */ }
    }
    catch (System.ObjectDisposedException) { /* Handle was disposed */ }

    // After: Safe token inspection without ObjectDisposedException
    if (handle.HandleLostToken.IsCancellationRequested)
    {
        // Genuine lease loss occurred prior to disposal
    }
    ```

- **BC-007: Bounded Default OpenTelemetry Tag Cardinality (`ADR-009`)**
  - **Component**: `DistributedLockMetrics.IncludeHighCardinalityTags` (`src/EricksonLopez.DistributedLock.Abstractions/DistributedLockMetrics.cs:95-100`)
  - **Previous State**: Defaulted to emitting unbounded `resource_id` and `lock_id` tags on every metric observation.
  - **Current State**: `IncludeHighCardinalityTags` defaults to `false`, emitting bounded $O(1)$ dimensions (`provider`, `lock_type`, `status`); diagnostic callers must opt in explicitly.
  - **Impact**: Observability dashboards, alerts, and metric queries filtering on `resource_id` or `lock_id` dimensions no longer receive high-cardinality per-lock tags by default.
  - **Migration**: Aggregate dashboards on `provider`, `lock_type`, and `status`, or explicitly opt in via `DistributedLockMetrics.IncludeHighCardinalityTags = true` in bounded diagnostic environments.
    ```csharp
    using EricksonLopez.DistributedLock.Abstractions;

    // Before: resource_id and lock_id tags were emitted on every metric point by default
    // Meter: EricksonLopez.DistributedLock (unbounded cardinality)

    // After: Default O(1) dimensions; explicitly opt in only for controlled diagnostic runs
    DistributedLockMetrics.IncludeHighCardinalityTags = true;
    ```

- **BC-008: Major Dependency Upgrade to `EricksonLopez.Result` `4.0.0` & CVE Transitively Pinned `System.Security.Cryptography.Pkcs` `10.0.16`**
  - **Component**: All 8 `EricksonLopez.DistributedLock.*` packages (`Directory.Packages.props:9-13`)
  - **Previous State**: `1.0.0` depended on `EricksonLopez.Result` `2.0.0` (and `SqlServer` `1.0.0` resolved `System.Security.Cryptography.Pkcs` `9.0.22`).
  - **Current State**: Upgraded to `EricksonLopez.Result` `4.0.0` with updated analyzers (`RESULT012`, explicit `Result<T>` initialization invariants, removal of `Result.Ok`/`Result.Fail` aliases) and pinned `System.Security.Cryptography.Pkcs` `10.0.16` to eliminate `GHSA-2fmv-rv2c-59x7` / `GHSA-846f-f764-76mx`.
  - **Impact**: Downstream projects must align with `EricksonLopez.Result` `4.0.0` contracts (and updated `RESULT012` analyzer invariants) and resolve `System.Security.Cryptography.Pkcs >= 10.0.16`.
  - **Migration**: Upgrade direct `EricksonLopez.Result` references to `4.0.0`, replace legacy `Result.Ok`/`Result.Fail` calls with `Result.Success`/`Result.Failure`, and resolve `System.Security.Cryptography.Pkcs >= 10.0.16`.
    ```csharp
    using EricksonLopez.Result;

    // Before: EricksonLopez.Result 2.x/3.x factory aliases or default(Result<T>)
    // var ok = Result<string>.Ok("acquired");

    // After: EricksonLopez.Result 4.0.0 canonical factory methods
    var ok = Result<string>.Success("acquired");
    ```

- **BC-009: Pure `.NET 10 LTS` (`net10.0`) Runtime Target Floor (Dropped `net8.0` and `net9.0`)**
  - **Component**: All 8 `EricksonLopez.DistributedLock.*` packages (`Directory.Build.props:5-14`)
  - **Previous State**: `1.0.0` multi-targeted `net8.0;net9.0;net10.0`.
  - **Current State**: Consolidated exclusively on `.NET 10 LTS` (`net10.0`, `LangVersion 14.0`, `AnalysisLevel 10.0-recommended`), removing `net8.0` and `net9.0` target frameworks.
  - **Impact**: Applications targeting EOL `net8.0` or `net9.0` cannot consume `2.0.0` packages.
  - **Migration**: Upgrade consuming applications to `net10.0` (`.NET 10 LTS`) before upgrading `EricksonLopez.DistributedLock.*` to `2.0.0`.
    ```xml
    <!-- Before: Multi-targeted legacy frameworks -->
    <TargetFrameworks>net8.0;net9.0;net10.0</TargetFrameworks>

    <!-- After: Pure .NET 10 LTS target framework -->
    <TargetFramework>net10.0</TargetFramework>
    ```

- **BC-010: Fail-Fast Guard Validation on `DistributedLockAttribute.TimeoutSeconds`, `ValidateResourceId`, and Provider `*LockOptions.Validate()`**
  - **Component**: `DistributedLockAttribute.TimeoutSeconds` (`src/EricksonLopez.DistributedLock.Abstractions/DistributedLockAttribute.cs:29-46`), `DistributedLockExtensions.ValidateResourceId` (`src/EricksonLopez.DistributedLock.Abstractions/DistributedLockExtensions.cs:25-60`), all 7 provider `*LockOptions.Validate()` methods
  - **Previous State**: `DistributedLockAttribute.TimeoutSeconds` accepted negative integers silently, resource identifiers had no shared 16 KiB UTF-8 ceiling, and provider option properties were not validated on provider instantiation.
  - **Current State**: `DistributedLockAttribute.TimeoutSeconds` throws `ArgumentOutOfRangeException` on negative values; `DistributedLockExtensions.ValidateResourceId` enforces `MaxResourceIdByteLength = 16_384` UTF-8 bytes; and all provider constructors / DI registrations invoke `options.Validate()`, throwing `ArgumentOutOfRangeException` on negative timeouts or invalid `KeepaliveCadence >= LockTtl`.
  - **Impact**: Invalid attribute timeouts, oversized resource identifiers (`> 16_384` UTF-8 bytes), or misconfigured provider options now fail fast with `ArgumentOutOfRangeException` at startup or invocation.
  - **Migration**: Ensure `[DistributedLock]` `TimeoutSeconds >= 0`, keep resource IDs within `16,384` UTF-8 bytes, and ensure `KeepaliveCadence < LockTtl` on lease-backed options.
    ```csharp
    using System;
    using EricksonLopez.DistributedLock.Abstractions;
    using EricksonLopez.DistributedLock.Redis;

    // Before: Negative TimeoutSeconds or KeepaliveCadence >= LockTtl were not validated upfront
    // var attr = new DistributedLockAttribute("orders") { TimeoutSeconds = -1 };

    // After: Configure valid non-negative timeouts and KeepaliveCadence < LockTtl
    var attr = new DistributedLockAttribute("orders") { TimeoutSeconds = 5 };
    var options = new RedisLockOptions { LockTtl = TimeSpan.FromSeconds(30), KeepaliveCadence = TimeSpan.FromSeconds(10) };
    options.Validate();
    ```

### Added
- `PostgresAdvisoryTransactionLock` static API (`ComputeLockKey`, `TryAcquireAsync`, `TryAcquireHandleAsync`) for connection-pool-safe `pg_try_advisory_xact_lock` under PgBouncer `pool_mode = transaction` (`ADR-049`).
- Multi-resource deadlock-free batch acquisition (`AcquireAllAsync` with canonical `StringComparer.Ordinal` sorting and `CompositeDistributedLockHandle`, `DL-015`).
- Monotonic `FencingToken` on `IDistributedLockHandle` (`DL-006`; emitted by `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions`, optional on `RedisDistributedLockHandle`, `null` on advisory-lock RDBMS engines).
- Atomic Lua compare-and-renew (`PEXPIRE`) and compare-and-delete (`DEL`) ownership scripts with `CommandFlags.DemandMaster` in Redis (`DL-020`).
- Formal 5-facet invariant contracts and ADR-061 segregation documentation (`EricksonLopez.DistributedLock` pessimistic locks vs `EricksonLopez.Concurrency` optimistic concurrency) in XML docs and [docs/migration-v2.md](docs/migration-v2.md).

### Changed
- Upgraded Redis and SQLite lease owner identifiers to RFC 9562 `Guid.CreateVersion7()`, and replaced `NetArchTest.Rules` with zero-dependency BCL `System.Reflection` architectural fitness verification.
- Verified `ApiCompat` parity across all 8 packages (`CP0001`/`CP0002` = `0` public type or member removals against `1.0.0`).
- Standardized SDK (`global.json` `10.0.100`), `LangVersion` `14.0`, `AnalysisLevel` `10.0-recommended`, `ImplicitUsings` disabled, zero prohibited `<NoWarn>` suppressions, and Roy Osherove `Method_Scenario_Result` test naming across all test suites.
- Expanded live Docker Testcontainers integration coverage across PostgreSQL (including PgBouncer transaction pooling), Redis, SQL Server, MySQL, MariaDB, and Oracle with `Task.WhenAll` concurrency stress suites.

### Fixed
- Dynamic `CommandTimeout` scaling across relational providers (`DL-001`).
- Transaction assignment on lock release (`DL-003`).
- Connection pool leak prevention across relational providers (`DL-010`).
- Bounded polling on MySQL/MariaDB `GET_LOCK` (`DL-019`).
- Oracle `DBMS_LOCK.RELEASE` return code verification (`DL-014`).
- `Timeout.InfiniteTimeSpan` and overflow clamping across providers (`DL-022`, `DL-023`).

## [1.0.0] - 2026-09-21

### Added
- **`EricksonLopez.DistributedLock.Abstractions`**:
  - `IDistributedLockProvider` contract with non-blocking (`TryAcquireAsync`), polling with jittered exponential backoff, and blocking (`AcquireAsync`) overloads.
  - `IDistributedLockHandle` interface exposing `HandleLostToken`, `ResourceId`, `LockId`, and `FencingToken`.
  - `AsyncDisposableHandleAdapter` providing backward-compatible handle adaptation for generic `IAsyncDisposable` implementations.
  - Strongly-typed `DistributedLockErrors` (`LockAlreadyHeld`, `Timeout`, `LockLost`, `Canceled`) based on `EricksonLopez.Result`.
  - Declarative `[DistributedLock]` attribute for integration with `EricksonLopez.Mediator` pipeline behaviors.
  - Safe execution extensions `ExecuteWithLockAsync` and `ExecuteWithLockAsync<T>` with automatic `HandleLostToken` linking and explicit timeout support (`TimeSpan timeout`).
- **Relational & Cache Dialect Providers**:
  - `EricksonLopez.DistributedLock.PostgreSql`: High-throughput advisory locks (`pg_try_advisory_lock`, `pg_advisory_lock`, `pg_try_advisory_xact_lock`), background `PeriodicTimer` keepalive heartbeats, and OpenTelemetry instrumentation.
  - `EricksonLopez.DistributedLock.SqlServer`: Application locks via `sp_getapplock` / `sp_releaseapplock` with full session and transaction lifecycles.
  - `EricksonLopez.DistributedLock.MySql`: MySQL user-level locks via `GET_LOCK` and `RELEASE_LOCK` with MySqlConnector.
  - `EricksonLopez.DistributedLock.MariaDb`: MariaDB user-level locks via `GET_LOCK` and `RELEASE_LOCK` with MySqlConnector.
  - `EricksonLopez.DistributedLock.Oracle`: Oracle Database locks via `DBMS_LOCK` with Oracle.ManagedDataAccess.Core.
  - `EricksonLopez.DistributedLock.Sqlite`: SQLite database-enforced concurrency locks via `Microsoft.Data.Sqlite`.
  - `EricksonLopez.DistributedLock.Redis`: Redis distributed mutual exclusion via StackExchange.Redis with Lua scripts for atomic release and lease renewal.
- **Showcase & Cookbook**:
  - Living reference sample project with 11 progressive learning levels and 12 production-ready recipes demonstrating all provider configurations, blocking overloads, and transactional extensions.
- **Testing, Governance & Quality**:
  - 1:1 dedicated test project symmetry for each production package.
  - Comprehensive architectural enforcement suite (`NetArchTest.Rules`) validating Native AOT readiness, dialect decoupling, and zero obsolete APIs.
  - Integration test suite running against real database engines via Testcontainers.
  - Native AOT smoke test executable (`AotSmokeTest`) verifying trim-safety and zero dynamic reflection warnings.
  - Standardized technical documentation in `/docs/` with normalized kebab-case naming, portable links, and ADR-008 quality thresholds.
  - Complete community health governance with `SUPPORT.md`, `CODEOWNERS`, and GitHub issue/PR templates.
- **Build & Packaging**:
  - Automated conditional Strong-Name Signing support in `Directory.Build.props` when `EricksonLopez.snk` is detected.
  - Hardened GitHub Actions CI/CD workflows (`ci.yml`, `publish.yml`, `mutation-testing.yml`, `aot-smoke-test.yml`) with immutable commit SHA pinning.

[Unreleased]: https://github.com/ericksonlopezf/dotnet-distributedlock/compare/v2.0.0...HEAD
[2.0.0]: https://github.com/ericksonlopezf/dotnet-distributedlock/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/ericksonlopezf/dotnet-distributedlock/releases/tag/v1.0.0
