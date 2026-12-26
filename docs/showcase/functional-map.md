# Functional Map & Invariant Specification — EricksonLopez.DistributedLock

> **Architectural Archetype**: Archetype II — Mediation, Cross-Cutting State, Security, Resilience & Data
> **Target Runtime**: .NET 10.0 LTS (`net10.0`) | **Contract Basis**: `docs/showcase/api-inventory.md`

---

## 1. End-to-End Archetype II Transition Flow

`EricksonLopez.DistributedLock` coordinates distributed pessimistic mutual exclusion across 6 deterministic stages from caller entry to handle release:

```mermaid
flowchart LR
    S1["1. Application Entry & Provider Resolution"] --> S2["2. Precondition Guard & Key Normalization"]
    S2 --> S3["3. Native Lock / Lease Acquisition"]
    S3 --> S4["4. Critical Section & Keepalive Liveness"]
    S4 --> S5["5. Telemetry & Result&lt;T&gt; Wrapping"]
    S5 --> S6["6. Deterministic Release & LIFO Rollback"]
```

---

## 2. Five Formal Invariant Axes

### Axis 1: Caller Preconditions
- **Resource Identifier (`resourceId`)**: Must be non-null, non-empty, non-white-space, and at most `DistributedLockExtensions.MaxResourceIdByteLength` (`16,384` UTF-8 bytes), validated by `DistributedLockExtensions.ValidateResourceId(string)`.
- **Wait Timeout (`timeout`)**: Must be `TimeSpan.Zero`, strictly positive, or `Timeout.InfiniteTimeSpan`, validated by `DistributedLockExtensions.ValidateTimeout(TimeSpan)`.
- **Options Invariants**: All seven `*LockOptions` classes enforce bounds via `.Validate()` eagerly during DI registration (`Add*DistributedLock`) and provider construction (`CommandTimeoutSeconds >= 0`, `RetryInterval` / `InitialPollingInterval` bounds, `JitterRatio` in `[0.0, 1.0]`, `LockTtl` / `DefaultExpiry >= 1ms`, `KeepaliveCadence < TTL` when explicitly configured).
- **Transaction / Connection Preconditions**:
  - Transaction-scoped advisory locks (`PostgresDistributedLockProvider(IDbTransaction, ...)`, `PostgresTransactionLockExtensions`, `PostgresAdvisoryTransactionLock`) require an active `IDbTransaction` with a non-null open `Connection` (`InvalidOperationException` otherwise).
  - MariaDB shared ambient connections/transactions enforce at most one active user lock per physical session (`InvalidOperationException` on concurrent second lock).

### Axis 2: Atomicity & Consistency Boundary (ADR-061 Segregation)
- **Pessimistic Mutual Exclusion Boundary**: Ownership is enforced strictly within the connected storage substrate's single-authority lock domain:
  - **PostgreSQL / SQL Server / Oracle**: Primary database lock manager (not replicated to read replicas; PgBouncer requires `pool_mode = session` for session locks or transaction locks for `pool_mode = transaction`).
  - **MySQL / MariaDB**: Single server instance metadata `GET_LOCK` namespace (never replicated across Galera Cluster nodes; optional `ScopeToDatabase` / `DatabaseScope` prevents cross-schema collisions).
  - **SQLite**: Local filesystem OS locks (`fcntl` / `LockFileEx`, incompatible with NFS/SMB) plus atomic `BEGIN IMMEDIATE` upsert over `__distributed_locks` and monotonic `__distributed_lock_sequence`.
  - **Redis**: Single primary master (`CommandFlags.DemandMaster`) via `SET key token NX PX` and atomic Lua compare-and-renew / compare-and-delete scripts.
- **Separation from Optimistic Concurrency (`EricksonLopez.Concurrency`)**: Distributed locks serialize concurrent actors around workflows and side effects; they do not replace storage-level CAS / `RowVersion` / fencing-token checks on durable business state.

### Axis 3: Failure Model (`Result<T>` vs. Guard Exceptions)
- **Expected Operational Outcomes (`EricksonLopez.Result.Result<T>`)**: Never throw exceptions for expected distributed coordination outcomes; surface pre-allocated `DistributedLockErrors`:
  - `DistributedLockErrors.LockAlreadyHeld` (`Error.Conflict`, `"DistributedLock.AlreadyHeld"`)
  - `DistributedLockErrors.Timeout` (`Error.Failure`, `"DistributedLock.Timeout"`)
  - `DistributedLockErrors.LockLost` (`Error.Failure`, `"DistributedLock.Lost"`)
  - `DistributedLockErrors.Canceled` (`Error.Failure`, `"DistributedLock.Canceled"`)
  - `DistributedLockErrors.DeadlockVictim` (`Error.Conflict`, `"DistributedLock.DeadlockVictim"` — PostgreSQL `40P01`, SQL Server `-3`/`1205`, MySQL/MariaDB `1213`, Oracle status `2`/`ORA-00060`)
- **Exception Boundary**: Programmer precondition violations (`ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException`, `InvalidOperationException` for closed/missing transaction or MariaDB multi-lock-on-shared-session) and unhandled infrastructure/auth outages propagate as exceptions.

### Axis 4: Temporal Semantics (TTLs, Keepalives, Backoff & Fencing)
- **Session & Transaction Locks** (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`): No server-side TTL. Transaction locks release atomically upon `COMMIT`/`ROLLBACK` (except MySQL/MariaDB `GET_LOCK`, which explicitly invokes `RELEASE_LOCK` in `DisposeAsync()`). Session locks persist until `DisposeAsync()` or socket disconnect; `PeriodicTimer` keepalive probes (`SELECT 1` / `SELECT 1 FROM DUAL`) detect half-open TCP drops and cancel `HandleLostToken` without throwing `ObjectDisposedException` on teardown.
- **Lease-Backed Locks** (`Sqlite`, `Redis`): Bounded TTL (`SqliteLockOptions.LockTtl` default 60s, `RedisLockOptions.DefaultExpiry` default 30s) renewed via `PeriodicTimer` at `KeepaliveCadence`. Stop-the-world GC pauses or clock jumps exceeding TTL expire the lease and trigger `HandleLostToken` on the next renewal failure.
- **Thundering Herd Mitigation**: Bounded wait polling uses exponential backoff with randomized jitter (`BackoffJitter` or `JitterRatio`).
- **Monotonic Fencing Tokens**: `SqliteDistributedLockProvider` and `SqliteTransactionLockExtensions` issue strictly monotonic `long` tokens via `__distributed_lock_sequence`. Downstream storage validates `WHERE last_fencing_token < @FencingToken`.

### Axis 5: Safety & Liveness Guarantees Under Concurrency
- **Mutual Exclusion Safety**: At most one active owner holds a given `resourceId` within the backend's consistency boundary.
- **Deadlock Prevention (`AcquireAllAsync`)**: Deduplicates and sorts requested keys using `StringComparer.Ordinal` prior to sequential acquisition under a shared `Stopwatch` budget, rolling back acquired handles in LIFO order on any failure or cancellation.
- **Fail-Fast Worker Abortion**: `ExecuteWithLockAsync` links caller `CancellationToken` with `IDistributedLockHandle.HandleLostToken`, returning `DistributedLockErrors.LockLost` if ownership drops mid-execution.

---

## 3. Per-Transition Contracts

| Stage | Input Contract | Responsible Component | Observable Mutation / Effect | Output Contract |
|---|---|---|---|---|
| **1. Entry & DI Resolution** | `IServiceCollection` + connection factory / string / `IConnectionMultiplexer` + `Action<*LockOptions>?` | `*DistributedLockExtensions.Add*DistributedLock`, `*LockOptions` | Eagerly runs `options.Validate()`, registers singleton `IDistributedLockProvider` | `IDistributedLockProvider` |
| **2. Precondition & Key Normalization** | `string resourceId`, `TimeSpan timeout`, `CancellationToken` | `DistributedLockExtensions`, provider key normalizers (`ComputeDeterministicLockId`, `NormalizeResourceKey`, `GetScopedResourceId`) | Validates UTF-8 length `<= 16,384` B, validates timeout, computes SHA-256 64-bit little-endian key or scoped prefix | Validated normalized key / `long lockId` |
| **3. Acquisition & Backoff Negotiation** | Validated key + `timeout` + `cancellationToken` | Concrete `*DistributedLockProvider` / `*TransactionLockExtensions` / `PostgresAdvisoryTransactionLock` | Opens dedicated `DbConnection` (if session factory), executes native acquire primitive with jittered backoff until granted, timed out, canceled, or deadlock-evicted | `Result<IDistributedLockHandle>` or `Result<IAsyncDisposable>` or `Result<bool>` |
| **4. Critical Section & Liveness** | `IDistributedLockHandle` + `Func<CancellationToken, Task<T>>` | `DistributedLockExtensions.ExecuteWithLockAsync`, `CompositeDistributedLockHandle`, `*DistributedLockHandle` | Creates linked CTS (`callerToken` + `HandleLostToken`); background `PeriodicTimer` probes socket or renews lease | `Result<T>` / canceled `HandleLostToken` |
| **5. Telemetry & Result Mapping** | Outcome status, elapsed `Stopwatch` ms, `provider` tag | `DistributedLockMetrics`, `DistributedLockErrors` | Emits `distributed_lock.acquisitions`, `wait_duration`, `hold_duration`, `lost` with bounded `O(1)` tags (unless `IncludeHighCardinalityTags = true`) | Structured `Result<T>` / OpenTelemetry measurements |
| **6. Deterministic Release & Rollback** | `IDistributedLockHandle` / `CompositeDistributedLockHandle` | `DisposeAsync()`, `RollbackHandlesAsync()` | Cancels keepalive CTS, executes unlock (`pg_advisory_unlock`, `sp_releaseapplock`, `RELEASE_LOCK`, `DBMS_LOCK.RELEASE`, SQLite `DELETE`, Redis Lua `DEL`), evicts poisoned pool if needed, disposes dedicated connection | Completed `ValueTask` (idempotent) |

---

## 4. Runtime Sequence & State Diagrams (Mermaid 12)

### 4.1 Multi-Resource Canonical Acquisition & LIFO Rollback (`AcquireAllAsync`)

```mermaid
sequenceDiagram
    participant Caller as "Application Caller"
    participant Ext as "DistributedLockExtensions.AcquireAllAsync()"
    participant Provider as "IDistributedLockProvider"
    participant Composite as "CompositeDistributedLockHandle"

    Caller->>Ext: "AcquireAllAsync(resourceIds, timeout, ct)"
    Ext->>Ext: "Deduplicate & Sort (StringComparer.Ordinal)"
    loop "For each canonical resourceId within Stopwatch budget"
        Ext->>Provider: "AcquireHandleAsync(resourceId, remaining, ct)"
        alt "Acquired"
            Provider-->>Ext: "Result.Success(handle_i)"
        else "Contention / Timeout / Deadlock / Canceled"
            Provider-->>Ext: "Result.Failure(error)"
            Ext->>Ext: "RollbackHandlesAsync() in LIFO order"
            Ext-->>Caller: "Result.Failure(error)"
        end
    end
    Ext->>Composite: "new CompositeDistributedLockHandle(canonical, handles)"
    Ext-->>Caller: "Result.Success(compositeHandle)"
```

### 4.2 Guarded Execution & Handle Lifecycle (`stateDiagram-v2`)

```mermaid
stateDiagram-v2
    [*] --> Unacquired : "Entry"
    Unacquired --> Polling : "TryAcquireAsync(resourceId, timeout)"
    Polling --> Unacquired : "Timeout / Canceled / DeadlockVictim"
    Unacquired --> Contended : "TryAcquireAsync(resourceId) held"
    Contended --> [*] : "DistributedLockErrors.LockAlreadyHeld"
    Unacquired --> Held : "Lock Granted"
    Polling --> Held : "Lock Granted on Retry"

    state Held {
        [*] --> Active
        Active --> KeepaliveProbe : "PeriodicTimer Tick"
        KeepaliveProbe --> Active : "Probe / Lease Renewed"
        KeepaliveProbe --> OwnershipLost : "Socket Drop / 0 Rows / Lua 0"
        OwnershipLost --> [*] : "Cancel HandleLostToken + RecordLockLost"
    }

    Held --> Released : "DisposeAsync() (Idempotent)"
    Released --> [*] : "RecordHoldDuration + Close Connection"
```
