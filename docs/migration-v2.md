# Migration Guide: `1.0.0` to `2.0.0` (`EricksonLopez.DistributedLock`)

This guide covers every source, binary, behavioral, and dependency change between the published `1.0.0` NuGet baseline and `2.0.0` across all eight `EricksonLopez.DistributedLock.*` packages.

---

## 1. Summary of Breaking Changes (`1.0.0` -> `2.0.0`)

`ApiCompat` validation against the published `1.0.0` NuGet contract baseline reports **0** binary/source API removals (`CP0001`/`CP0002` = `0` errors across all 8 packages; all public API surface deltas are strictly additive). The `2.0.0` major bump is driven by dependency major alignment (`EricksonLopez.Result` `2.0.0` -> `4.0.0`) and behavioral, schema, configuration, and safety-invariant hardening:

| ID | Package(s) | Dimension | Change Summary | Action Required |
|---|---|---|---|---|
| `BC-001` | All 8 packages | Dependency & TFM Baseline (Dimension 4) | Upgraded `EricksonLopez.Result` dependency from `2.0.0` to `4.0.0` (plus `System.Security.Cryptography.Pkcs` `>= 10.0.16` on `SqlServer`/`Oracle`) and standardized target framework exclusively on `.NET 10.0 LTS` (`net10.0`). | Target `net10.0` and upgrade application `EricksonLopez.Result` references to `>= 4.0.0`. |
| `BC-002` | `Abstractions` | Behavioral (Dimension 3) | `DistributedLockMetrics.IncludeHighCardinalityTags` now defaults to `false`. | Set `DistributedLockMetrics.IncludeHighCardinalityTags = true` only in diagnostic harnesses requiring per-resource tags. |
| `BC-003` | `PostgreSql` | Behavioral (Dimension 3) | Transaction-bound advisory locks enforce an active `IDbTransaction` (`InvalidOperationException` if absent) and unify `GenerateLockId` hashing. | Always pass an explicit active `IDbTransaction` (or use `Func<DbConnection>` for session locks). |
| `BC-004` | Relational providers | Behavioral (Dimension 3) | Removed `IsAllHex64` bypass in `NormalizeResourceKey`; deadlocks map to `DistributedLockErrors.DeadlockVictim`. | Upgrade cluster nodes together; inspect `DistributedLockErrors.DeadlockVictim` in addition to `Timeout`. |
| `BC-005` | `MySql`, `MariaDb` | Behavioral / Config (Dimension 3) | `MaxAcquisitionTimeoutSeconds` defaults to `300`; `ScopeToDatabase` / `DatabaseScope` opt-in scoping; MariaDB enforces one active lock per shared session. | Use `Func<DbConnection>` for concurrent `AcquireAllAsync` on MariaDB; configure `MaxAcquisitionTimeoutSeconds` if longer waits are needed. |
| `BC-006` | `Sqlite` | Schema (Dimension 3) | Unified `__distributed_locks` (`expires_at`, `fencing_token`) and `__distributed_lock_sequence` under `BEGIN IMMEDIATE`. | Automatic `ALTER TABLE` migration runs for legacy files; ensure local filesystem (never NFS/SMB). |
| `BC-007` | All providers | Lifecycle (Dimension 3) | `HandleLostToken` no longer throws `ObjectDisposedException` after `DisposeAsync()`. | Remove `catch (ObjectDisposedException)` workarounds around `HandleLostToken`. |

---

## 2. Detailed Migration Steps

### 2.1. PostgreSQL Explicit `IDbTransaction` & PgBouncer Safety (`BC-003`)

Session advisory locks (`pg_advisory_lock`) attach to the PostgreSQL `backend_pid` and require `Func<DbConnection>` (dedicated physical connections). Transaction-bound advisory locks (`pg_try_advisory_xact_lock`) strictly require an active `IDbTransaction` and fail fast with `InvalidOperationException` instead of silently releasing in autocommit mode:

```csharp
// Session locks (dedicated physical connection per session lock)
var sessionProvider = new PostgresDistributedLockProvider(() => new NpgsqlConnection(connectionString), logger);

// PgBouncer transaction-pool safe transaction lock
await using var tx = await connection.BeginTransactionAsync(ct);
var lockResult = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx, "orders:42", logger, ct);
```

### 2.2. `EricksonLopez.Result` `4.0.0` Dependency Upgrade (`BC-001`)

All `EricksonLopez.DistributedLock.*` packages now depend on `EricksonLopez.Result` `4.0.0`. Remove any pinned `EricksonLopez.Result` `2.x`/`3.x` version constraints and ensure custom `Result<T>` helpers never return `default(Result<T>)` (`RESULT012`).

### 2.3. OpenTelemetry High-Cardinality Metric Tags (`BC-002`)

To prevent OOM / cardinality explosion in Prometheus and OTLP collectors, `DistributedLockMetrics.IncludeHighCardinalityTags` defaults to `false` (`O(1)` dimensions: `provider`, `lock_type`, `status`). Re-enable explicitly only for controlled local diagnostics:

```csharp
DistributedLockMetrics.IncludeHighCardinalityTags = true;
```

### 2.4. Deadlock Error Handling (`BC-004`)

Relational providers (`PostgreSql` `40P01`, `SqlServer` `1205` / `-3`, `MySql`/`MariaDb` `1213`, `Oracle` status `2` / `ORA-00060`) now surface engine deadlocks as `DistributedLockErrors.DeadlockVictim` (`"DistributedLock.DeadlockVictim"`):

```csharp
var result = await provider.TryAcquireHandleAsync("ledger:batch-1", TimeSpan.FromSeconds(10), ct);
if (result.IsFailure && result.Error == DistributedLockErrors.DeadlockVictim)
{
    // Back off and retry with jitter
}
```
