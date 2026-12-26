# Product Strategy: EricksonLopez.DistributedLock

> **Version**: 2.0.0 (Candidate) | **Ecosystem**: `EricksonLopez.*` | **Runtime**: .NET 10.0 LTS (`net10.0`)  
> **Document Status**: Approved Strategy | **Target Audience**: Architects, Core Engineering, Ecosystem Integrators

---

## 1. Product Vision

**EricksonLopez.DistributedLock** is designed to be the foundational distributed locking infrastructure for modern, high-throughput .NET applications. Its primary design philosophy is:

> **Deliver zero-allocation, exception-free distributed mutual exclusion utilizing enterprise database primitives already present in customer infrastructure.**

By eliminating external coordination clusters (such as Consul or ZooKeeper) and leveraging existing databases (PostgreSQL, SQL Server, MySQL, MariaDB, Oracle, SQLite, Redis), teams achieve exact-once execution semantics with zero operational overhead.

---

## 2. Market Positioning & Competitive Advantages

### 1. Modern C# / .NET 10 Alignment
While legacy libraries were architected around .NET Framework 4.5 and throw exceptions upon lock contention, `EricksonLopez.DistributedLock` is built from the ground up for modern .NET 10 LTS (`net10.0`):
- **Railway-Oriented Programming (`Result<T>`)**: Avoids costly thread suspension and stack traces during expected contention scenarios.
- **Native AOT & Trimming**: **Full AOT** across `Abstractions` and all 6 relational providers (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`, `Sqlite`); **Partial AOT** on `Redis` (`StackExchange.Redis`). Validated via `EricksonLopez.DistributedLock.AotSmokeTest` (`PublishAot=true` with `<WarningsNotAsErrors>$(WarningsNotAsErrors);IL2104;IL3000;IL3053</WarningsNotAsErrors>`).
- **`IAsyncDisposable` & `ValueTask`**: Zero allocation during resource release.

### 2. Multi-Dialect Parity
Unlike single-engine libraries (e.g. RedLock.net for Redis only), `EricksonLopez.DistributedLock` provides a unified `IDistributedLockProvider` contract backed by 7 storage engines:
1. **PostgreSQL**: Native session and transaction advisory locks (`pg_advisory_lock`).
2. **SQL Server**: Distributed application locks (`sp_getapplock`).
3. **MySQL & MariaDB**: User-level locks (`GET_LOCK` / `RELEASE_LOCK`).
4. **Oracle**: Database-level named locks (`DBMS_LOCK`).
5. **SQLite**: File-based distributed mutual exclusion (`__distributed_locks`).
6. **Redis**: In-memory distributed lock with atomic Lua release scripts.

### 3. Native Observability
Out-of-the-box OpenTelemetry instrumentation (`System.Diagnostics.Metrics.Meter`) exposing latency histograms and acquisition counters without external SDK coupling.

---

## 3. Architectural Boundaries

- **No Business Logic**: `DistributedLock` remains purely an infrastructure-level mutual exclusion primitive.
- **No Direct Persistence Coupling**: Abstractions remain 100% pure without referencing specific database drivers.
- **Clean Architecture Integration**: Idiomatic integration with `EricksonLopez.Transaction` and `EricksonLopez.Mediator` via explicit `IDistributedLockProvider` injection in handlers and transactional workflows.
