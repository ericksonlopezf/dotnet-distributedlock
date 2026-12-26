# Official Showcase & Reference Implementation — EricksonLopez.DistributedLock

> **Living Documentation, Executable Reference Architecture, and Progressive Scenarios**  
> **Location**: [`samples/EricksonLopez.DistributedLock.Showcase`](../samples/EricksonLopez.DistributedLock.Showcase) | **Target Runtime**: .NET 10.0 LTS (`net10.0`)

---

## 1. Overview

The **Showcase project** (`samples/EricksonLopez.DistributedLock.Showcase`) serves as the official, executable source of truth for the `EricksonLopez.DistributedLock` ecosystem. It demonstrates real production contracts and behaviors without relying on artificial test doubles or mocks.

The application contains two structured learning tracks:
1. **12 Progressive Scenarios (Levels 00 to 11)**: Covering fundamental concurrency concepts, DI configuration, Native AOT serialization, multi-dialect support, fencing tokens, Clean Architecture pipeline integration, and 100% public API coverage.
2. **12 Production Recipes (Cookbook)**: Standalone executable examples of common enterprise architectural patterns.

> See also: [`docs/showcase/api-inventory.md`](./showcase/api-inventory.md) and [`docs/showcase/functional-map.md`](./showcase/functional-map.md).

---

## 2. How to Run the Showcase

The Showcase application supports interactive console menu execution as well as headless automated batch runs for CI/CD smoke testing.

### Automated Full Suite Execution (Smoke Test Mode)

Run the entire showcase suite on `.NET 10.0 LTS`:

```bash
# Execute on .NET 10.0
dotnet run --project samples/EricksonLopez.DistributedLock.Showcase --framework net10.0 -- --all
```

### Running a Specific Progressive Level

```bash
# Run Level 3 (Real-World Use Cases: Banking Deduplication & Webhooks)
dotnet run --project samples/EricksonLopez.DistributedLock.Showcase --framework net10.0 -- --level 3
```

### Running a Specific Recipe

```bash
# Run Recipe 4 (Database Transaction-Bound Advisory Locks)
dotnet run --project samples/EricksonLopez.DistributedLock.Showcase --framework net10.0 -- --recipe 4
```

### Interactive Console Mode

Launch without arguments to navigate scenarios interactively via console prompts:

```bash
dotnet run --project samples/EricksonLopez.DistributedLock.Showcase --framework net10.0
```

---

## 3. Progressive Learning Curriculum (Levels 00 – 11)

| Level | Name | Source File | Core Architectural Concepts Demonstrated |
|:---:|---|---|---|
| **00** | Conceptual Foundations | [`Level00_Conceptual.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level00_Conceptual.cs) | Cluster concurrency anomalies, why `lock` / `Monitor` fails across processes, relational advisory locks vs. Redis TTL leases. |
| **01** | Quick Start & DI | [`Level01_QuickStart.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level01_QuickStart.cs) | Service collection registration (`AddSqliteDistributedLock`), `TryAcquireAsync`, deterministic `await using` scope release. |
| **02** | Full Configuration & AOT | [`Level02_FullConfiguration.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level02_FullConfiguration.cs) | All 7 dialect options with `.Validate()`, `DistributedLockMetrics`, and Native AOT `JsonSerializerContext`. |
| **03** | Real-World Use Cases | [`Level03_RealWorldUseCases.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level03_RealWorldUseCases.cs) | Double-spending prevention in banking ledger systems (`ExecuteWithLockAsync<T>`), webhook deduplication, and `AcquireAllAsync`. |
| **04** | Transactional Integration | [`Level04_TransactionalIntegration.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level04_TransactionalIntegration.cs) | ADO.NET `IDbTransaction` scoped locking (`TryAcquireInTransactionAsync`), `PostgresAdvisoryTransactionLock`, PgBouncer safety. |
| **05** | High Concurrency Contention | [`Level05_ConcurrentProcessing.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level05_ConcurrentProcessing.cs) | 10 concurrent tasks competing for a single lock key, bounded timeouts, jittered backoff, and strict mutual exclusion verification. |
| **06** | Railway Error Handling | [`Level06_ErrorHandling.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level06_ErrorHandling.cs) | Exhaustive classification of `DistributedLockErrors` (`LockAlreadyHeld`, `Timeout`, `Canceled`, `LockLost`, `DeadlockVictim`). |
| **07** | Socket Severance & Hashing | [`Level07_HandleLostToken.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level07_HandleLostToken.cs) | Long-running worker cooperative abort via `HandleLostToken`, `AcquireHandleAsync`, validation helpers, and `ComputeDeterministicLockId`. |
| **08** | Fencing & Custom Decoration | [`Level08_FencingTokensAndCustomization.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level08_FencingTokensAndCustomization.cs) | Kleppmann fencing tokens (`IDistributedLockHandle.FencingToken`), custom provider implementation, and DI seam replacement. |
| **09** | Multi-Engine Dialect Matrix | [`Level09_MultiEngineShowcase.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level09_MultiEngineShowcase.cs) | Total API parity: Consuming `IDistributedLockProvider` identically across all 8 packages. |
| **10** | Enterprise Clean Architecture | [`Level10_EnterpriseArchitecture.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level10_EnterpriseArchitecture.cs) | AOT-safe static lock dispatch alongside `[DistributedLock]` attribute contracts. |
| **11** | Comprehensive API Gate | [`Level11_ComprehensiveApiCoverage.cs`](../samples/EricksonLopez.DistributedLock.Showcase/Levels/Level11_ComprehensiveApiCoverage.cs) | 100% AST and semantic verification of all constructors, overloads, handles, extensions, and options. |

---

## 4. Executable Production Recipes (Cookbook)

1. **Recipe 01**: [Immediate Non-Blocking Attempt](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe01_NonBlockingAttempt.cs) — Skipping contested maintenance runs without thread suspension.
2. **Recipe 02**: [Bounded Timeout with Jittered Backoff](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe02_BoundedTimeoutRetry.cs) — Tolerating short contention windows while preventing thundering herds.
3. **Recipe 03**: [Safe Declarative Scope Guard](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe03_SafeScopeGuard.cs) — Atomic execution with `ExecuteWithLockAsync<T>`.
4. **Recipe 04**: [Transactional Advisory Lock](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe04_TransactionalAdvisoryLock.cs) — Binding locks directly to the lifecycle of an active `DbTransaction`.
5. **Recipe 05**: [Worker Loss Detection](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe05_WorkerLossDetection.cs) — Linking `CancellationTokenSource` with `HandleLostToken` for fail-fast aborts.
6. **Recipe 06**: [Fencing Token Storage Invalidation](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe06_FencingTokenValidation.cs) — Rejecting stale writes in downstream databases.
7. **Recipe 07**: [OpenTelemetry Metrics Observability](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe07_OpenTelemetryIntegration.cs) — Capturing counters and histograms with `MeterListener`.
8. **Recipe 08**: [Multi-Database Dialect Switching](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe08_MultiDbDialectSwitching.cs) — Switching between SQLite and relational database engines.
9. **Recipe 09**: [Declarative Pipeline Attribute Processor](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe09_DeclarativeAttributeProcessor.cs) — Automating locking via `DistributedLockAttribute`.
10. **Recipe 10**: [Graceful Host Shutdown Handling](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe10_HandlingCancellationAndShutdown.cs) — Cleanly aborting pending acquisitions on SIGTERM.
11. **Recipe 11**: [Blocking Acquire Overloads](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe11_BlockingAcquireOverloads.cs) — All five `AcquireAsync` / `AcquireHandleAsync` / `ExecuteWithLockAsync(timeout)` blocking overloads demonstrated.
12. **Recipe 12**: [Transaction Lock Blocking Overloads](../samples/EricksonLopez.DistributedLock.Showcase/Cookbook/Recipe12_TransactionLockBlockingOverloads.cs) — All `SqliteTransactionLockExtensions` overloads: `IDbTransaction`, `DbTransaction`, `TryAcquire`, and `Acquire` (blocking).
