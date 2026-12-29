# Architecture Guide — EricksonLopez.DistributedLock

> **Architectural Specification, Component Topology, Distributed Invariants, and State Models**  
> **Version**: 2.0.0 | **Ecosystem**: `EricksonLopez.*` | **Target Runtime**: .NET 10.0 LTS (`net10.0`) | **Invariants**: Native AOT Friendly, Zero-Allocation Result Pattern, Zero `[Obsolete]` Policy

---

## 1. System Overview

`EricksonLopez.DistributedLock` is a high-performance, Tier 0 distributed mutual exclusion and cluster coordination framework engineered for modern cloud-native .NET 10 systems. It coordinates mission-critical background jobs, transactional workflows, event-driven message consumers, and batch processing across distributed replicas without requiring external coordination clusters (such as Apache ZooKeeper or HashiCorp Consul).

### Core Architectural Principles

1. **Pure Tier 0 Abstraction**: Zero coupling between domain/application code and underlying storage engines. Core contracts (`IDistributedLockProvider`, `IDistributedLockHandle`, `CompositeDistributedLockHandle`, `DistributedLockErrors`) reside in `EricksonLopez.DistributedLock.Abstractions` with zero concrete database driver dependencies.
2. **Railway-Oriented Result Pattern**: Lock contention, timeouts, cancellations, and deadlock victim aborts return strongly typed `Result<IAsyncDisposable>` or `Result<IDistributedLockHandle>` structures powered by `EricksonLopez.Result`. Control flow never throws exceptions on expected contention.
3. **Native Engine Storage Primitives**: Leverages native database and cache primitives:
   - **PostgreSQL**: Session and transaction advisory locks (`pg_try_advisory_lock`, `pg_advisory_xact_lock`, `PostgresAdvisoryTransactionLock`).
   - **SQL Server**: Distributed application locks (`sys.sp_getapplock`, `sys.sp_releaseapplock`).
   - **MySQL & MariaDB**: User-level locks (`GET_LOCK`, `RELEASE_LOCK`) via `MySqlConnector` with optional catalog scoping (`ScopeToDatabase` / `DatabaseScope`).
   - **Oracle**: Named application locks (`DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS`, `DBMS_LOCK.REQUEST`, `DBMS_LOCK.RELEASE`).
   - **SQLite**: Atomic coordination table (`__distributed_locks`) with millisecond TTL expiration and monotonic `__distributed_lock_sequence` fencing tokens.
   - **Redis**: Atomic primary mutex (`SET NX PX` with `CommandFlags.DemandMaster`), Lua compare-and-renew (`PEXPIRE`), and Lua compare-and-delete (`DEL`).
4. **Active Keepalive & Socket Drop Detection**: Session locks run background heartbeat monitors (`PeriodicTimer`) that detect network partitions or socket severance, proactively signaling cooperative task aborts via `IDistributedLockHandle.HandleLostToken`.
5. **Native AOT & Trimming Compliance**: All 6 relational providers plus `Abstractions` use pure ADO.NET with zero runtime reflection and `sealed` concrete types (`IsAotCompatible=true`). `EricksonLopez.DistributedLock.Redis` is Partial AOT subject to upstream `StackExchange.Redis`.

---

## 2. Package Topology & Clean Architecture Layering

The system strictly enforces the Dependency Inversion Principle. Application and domain layers reference only `EricksonLopez.DistributedLock.Abstractions`, while concrete infrastructure dialect packages implement `IDistributedLockProvider`.

```mermaid
flowchart TD
    subgraph Consumers["Application & Domain Layers"]
        Worker["Background Workers / Cron Jobs"]
        Api["Minimal APIs / Web Endpoints"]
        Mediator["Command Pipeline (EricksonLopez.Mediator)"]
    end

    subgraph Core["Tier 0 Abstractions (EricksonLopez.DistributedLock.Abstractions)"]
        Contract["IDistributedLockProvider"]
        HandleContract["IDistributedLockHandle & CompositeDistributedLockHandle"]
        ResultPattern["Result&lt;T&gt; & DistributedLockErrors"]
        Attr["DistributedLockAttribute"]
        Metrics["DistributedLockMetrics (System.Diagnostics.Metrics)"]
    end

    subgraph Adapters["Infrastructure Provider Adapters"]
        Postgres["EricksonLopez.DistributedLock.PostgreSql (Advisory Locks)"]
        SqlServer["EricksonLopez.DistributedLock.SqlServer (sp_getapplock)"]
        MySQL["EricksonLopez.DistributedLock.MySql (GET_LOCK)"]
        MariaDB["EricksonLopez.DistributedLock.MariaDb (GET_LOCK)"]
        Oracle["EricksonLopez.DistributedLock.Oracle (DBMS_LOCK)"]
        Sqlite["EricksonLopez.DistributedLock.Sqlite (Table Lease & Fencing)"]
        Redis["EricksonLopez.DistributedLock.Redis (SET NX PX & Lua)"]
    end

    subgraph StorageEngines["Underlying Storage Substrates"]
        PgEngine[("PostgreSQL 14+")]
        MsSqlEngine[("SQL Server 2019+")]
        MySqlEngine[("MySQL 8.0+")]
        MariaDbEngine[("MariaDB 10.6+")]
        OracleEngine[("Oracle 19c+ / 23ai")]
        SqliteEngine[("SQLite Local File / In-Memory")]
        RedisEngine[("Redis 7.0+ / Valkey Primary")]
    end

    Consumers --> Core
    Adapters --> Core
    Postgres --> PgEngine
    SqlServer --> MsSqlEngine
    MySQL --> MySqlEngine
    MariaDB --> MariaDbEngine
    Oracle --> OracleEngine
    Sqlite --> SqliteEngine
    Redis --> RedisEngine
```

---

## 3. Internal Dependency Graph

All provider packages depend strictly on `EricksonLopez.DistributedLock.Abstractions` (`2.0.0`), which builds on `EricksonLopez.Result` (`4.0.0`). No circular references or cross-provider dependencies exist. Driver dependencies per provider `.csproj`:

| Package | Driver / External Dependencies |
|---|---|
| `Abstractions` | `EricksonLopez.Result` (`4.0.0`) only *(zero driver dependencies)* |
| `PostgreSql` | Pure `System.Data.Common` (`DbConnection`) + `Microsoft.Extensions.*` *(consumer brings `Npgsql`)* |
| `SqlServer` | `Microsoft.Data.SqlClient` (`7.1.0`) + `System.Security.Cryptography.Pkcs` (`10.0.16` CVE pin) + `Microsoft.Extensions.*` |
| `MySql` / `MariaDb` | `MySqlConnector` (`3.1.0`) + `Microsoft.Extensions.*` (`10.0.16`) |
| `Oracle` | `Oracle.ManagedDataAccess.Core` (`23.26.401`) + `Microsoft.Extensions.*` (`10.0.16`) |
| `Sqlite` | `Microsoft.Data.Sqlite` (`10.0.16`) + `Microsoft.Extensions.*` (`10.0.16`) |
| `Redis` | `StackExchange.Redis` (`3.6.0`, Partial AOT) + `Microsoft.Extensions.*` (`10.0.16`) |

```mermaid
flowchart LR
    Abstractions["EricksonLopez.DistributedLock.Abstractions (v2.0.0)"] --> Result["EricksonLopez.Result (v4.0.0)"]
    Postgres["EricksonLopez.DistributedLock.PostgreSql"] --> Abstractions
    SqlServer["EricksonLopez.DistributedLock.SqlServer"] --> Abstractions
    MySql["EricksonLopez.DistributedLock.MySql"] --> Abstractions
    MariaDb["EricksonLopez.DistributedLock.MariaDb"] --> Abstractions
    Oracle["EricksonLopez.DistributedLock.Oracle"] --> Abstractions
    Sqlite["EricksonLopez.DistributedLock.Sqlite"] --> Abstractions
    Redis["EricksonLopez.DistributedLock.Redis"] --> Abstractions
```

---

## 4. Dual Acquisition Modes & Jittered Polling Flow

The framework provides three acquisition paradigms plus canonical multi-resource locking:
1. **Immediate Non-Blocking Attempt (`TryAcquireAsync` / `TryAcquireHandleAsync`)**: Executes a single non-blocking check returning `DistributedLockErrors.LockAlreadyHeld` on contention.
2. **Bounded Polling with Jittered Exponential Backoff (`TryAcquireAsync(key, timeout)`)**: Repeatedly checks for lock availability while applying randomized exponential backoff to eliminate thundering herd spikes.
3. **Database-Level Blocking (`AcquireAsync` / `AcquireHandleAsync`)**: Delegates waiting directly to native database engine queues where supported (`pg_advisory_lock`, `sp_getapplock`, `GET_LOCK`, `DBMS_LOCK.REQUEST`) or jittered polling in SQLite/Redis.
4. **Canonical Multi-Resource Locking (`AcquireAllAsync`)**: Deduplicates and sorts keys using `StringComparer.Ordinal`, acquires sequentially within a shared `Stopwatch` budget, and wraps handles in `CompositeDistributedLockHandle` (with LIFO rollback on partial failure).

```mermaid
sequenceDiagram
    autonumber
    actor Client as "Client Application (.NET 10)"
    participant Provider as "IDistributedLockProvider"
    participant Engine as "Storage Substrate (RDBMS / Redis)"

    Client->>Provider: "TryAcquireAsync(resourceId, timeout, ct)"
    Provider->>Engine: "Initial Acquisition Attempt"
    alt "Lock Is Free"
        Engine-->>Provider: "Acquired = true"
        Provider-->>Client: "Result.Success(IDistributedLockHandle)"
    else "Lock Is Contended"
        Engine-->>Provider: "Acquired = false"
        loop "Polling with Jittered Exponential Backoff until Timeout"
            Provider->>Provider: "Task.Delay(jitteredDelay, attemptToken)"
            Provider->>Engine: "Retry Acquisition Attempt"
            alt "Acquired on Retry"
                Engine-->>Provider: "Acquired = true"
                Provider-->>Client: "Result.Success(IDistributedLockHandle)"
            end
        end
        Provider-->>Client: "Result.Failure(DistributedLockErrors.Timeout)"
    end
```

---

## 5. Lock Handle Lifecycle and State Machine

Lock handles implement `IDistributedLockHandle` and `IAsyncDisposable`. While held, session/lease handles maintain connection liveness or lease renewals via `PeriodicTimer` and immediately cancel `HandleLostToken` upon socket termination or lease loss (safe to inspect after `DisposeAsync()` without `ObjectDisposedException`).

```mermaid
stateDiagram-v2
    [*] --> Unacquired
    Unacquired --> Acquired : "TryAcquireAsync() / AcquireAsync() == Success"
    Unacquired --> Failed : "LockAlreadyHeld / Timeout / Canceled / DeadlockVictim"

    state Acquired {
        [*] --> ActiveHolding
        ActiveHolding --> HeartbeatVerification : "KeepaliveCadence elapsed"
        HeartbeatVerification --> ActiveHolding : "Ping / Renewal succeeded"
        HeartbeatVerification --> Lost : "Socket severed / lease lost"
    }

    ActiveHolding --> Disposed : "DisposeAsync() / Scope Exit"
    Lost --> Disposed : "DisposeAsync()"
    Failed --> [*]
    Disposed --> [*]
```

---

## 6. Transactional vs. Session-Scoped Locks (PgBouncer Invariant)

PostgreSQL advisory locks illustrate the distinction between connection scopes:

- **Session-Level Locks (`pg_advisory_lock`)**: Bound to the physical PostgreSQL backend server process (`backend_pid`).
- **Transaction-Level Locks (`pg_advisory_xact_lock`)**: Bound to the active database transaction, automatically freed on `COMMIT` or `ROLLBACK`.

> [!WARNING]
> **PgBouncer / Connection Pooler Incompatibility**: When running behind PgBouncer with `pool_mode = transaction` or `pool_mode = statement`, session-level locks must **NEVER** be used on pooled connections. Either use `PostgresTransactionLockExtensions` / `PostgresAdvisoryTransactionLock` (`pool_mode = transaction` safe) or route session locks to a dedicated `pool_mode = session` endpoint.

```mermaid
sequenceDiagram
    autonumber
    actor App as "Application Service"
    participant Tx as "IDbTransaction"
    participant Engine as "PostgreSQL Server"

    App->>Tx: "BeginTransactionAsync()"
    App->>Tx: "TryAcquireInTransactionAsync(resourceId, logger, ct)"
    Tx->>Engine: "SELECT pg_try_advisory_xact_lock(@LockId)"
    Engine-->>Tx: "True (Lock Acquired)"
    App->>Tx: "Execute Business Writes (INSERT / UPDATE)"
    alt "Commit Transaction"
        App->>Tx: "CommitAsync()"
        Engine-->>Engine: "Advisory lock released automatically on commit"
    else "Rollback Transaction"
        App->>Tx: "RollbackAsync()"
        Engine-->>Engine: "Advisory lock released automatically on rollback"
    end
```

---

## 7. Monotonic Fencing Tokens & Decision Flow

In distributed systems, Stop-The-World GC pauses or network partitions can cause a worker to stall past its lease TTL. `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions` emit strictly monotonic `IDistributedLockHandle.FencingToken` values (`__distributed_lock_sequence`) for downstream storage validation.

```mermaid
flowchart TD
    Entry["Caller Requests Lock"] --> Validate["ValidateResourceId & ValidateTimeout"]
    Validate --> Acquire["Provider Acquire Attempt"]
    Acquire --> Outcome{"Outcome?"}
    Outcome -- "Granted" --> CheckLost["Link HandleLostToken & Validate FencingToken"]
    CheckLost --> Release["DisposeAsync() / Commit / Rollback"]
    Outcome -- "Contended (0s)" --> ErrHeld["DistributedLockErrors.LockAlreadyHeld"]
    Outcome -- "Deadline Expired" --> ErrTimeout["DistributedLockErrors.Timeout"]
    Outcome -- "Deadlock Aborted" --> ErrDeadlock["DistributedLockErrors.DeadlockVictim"]
    Outcome -- "Token Canceled" --> ErrCanceled["DistributedLockErrors.Canceled"]
```

---

## 8. Native Observability Architecture (OpenTelemetry)

`DistributedLockMetrics` emits zero-allocation BCL metrics via `System.Diagnostics.Metrics.Meter` (`MeterName: "EricksonLopez.DistributedLock"`, `MeterVersion: "1.0.0"`). By default, `DistributedLockMetrics.IncludeHighCardinalityTags` is `false`, emitting strictly bounded `O(1)` dimensions (`provider`, `lock_type`, `status`).

| Metric Instrument | Type | Unit | Default Bounded Tags | Opt-In High-Cardinality Tags | Description |
|---|---|---|---|---|---|
| `distributed_lock.acquisitions` | `Counter<long>` | `{acquisition}` | `provider`, `lock_type`, `status` | `resource_id` | Total acquisition attempts categorized by outcome |
| `distributed_lock.wait_duration` | `Histogram<double>` | `ms` | `provider`, `lock_type`, `status` | `resource_id` | Milliseconds spent waiting to acquire the lock |
| `distributed_lock.hold_duration` | `Histogram<double>` | `ms` | `provider`, `lock_type` | `resource_id` | Milliseconds the acquired lock was held prior to disposal |
| `distributed_lock.lost` | `Counter<long>` | `{lock}` | `provider` | `resource_id`, `lock_id` | Unexpected lock ownership losses detected by keepalive/renewal loops |

---

## 9. Native AOT & Trimming Invariants

- `<IsAotCompatible>true</IsAotCompatible>` and `<EnableTrimAnalyzer>true</EnableTrimAnalyzer>` enabled in `Directory.Build.props` for all `src/` projects.
- `<ImplicitUsings>disable</ImplicitUsings>` and `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` enforced repository-wide.
- Zero runtime reflection or dynamic IL emission on relational acquisition/release paths; all concrete lock providers and handles are `sealed`.
- Dedicated Native AOT smoke test (`tests/EricksonLopez.DistributedLock.AotSmokeTest`) validates `/p:PublishAot=true` compilation.
