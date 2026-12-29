# API Reference — EricksonLopez.DistributedLock

> **Microsoft Learn Style Specification** across all 8 packages (`net10.0`, C# 14, `EricksonLopez.Result 4.0.0`).
> **Authority**: Derived strictly from `src/` AST and XML documentation (`docs/showcase/api-inventory.md`).

---

## `EricksonLopez.DistributedLock.Abstractions.IDistributedLockProvider.TryAcquireAsync`

### 1. Signature
```csharp
Task<Result<IAsyncDisposable>> TryAcquireAsync(
    string resourceId,
    CancellationToken cancellationToken = default);

Task<Result<IAsyncDisposable>> TryAcquireAsync(
    string resourceId,
    TimeSpan timeout,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceId` | `string` | Unique identifier of the resource to lock. | Non-null (`ArgumentNullException`), non-empty/whitespace (`ArgumentException`), `<= 16,384` UTF-8 bytes (`ArgumentOutOfRangeException`). | None (Required) |
| `timeout` | `TimeSpan` | Maximum duration to wait for lock grant. | Must be `>= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan` (`ArgumentOutOfRangeException`). | `TimeSpan.Zero` *(non-blocking overload)* |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Cancels acquisition returning `DistributedLockErrors.Canceled`. | `default` |

### 3. Returns
`Task<Result<IAsyncDisposable>>` resolving to a disposable handle on success, or a `Result` failure (`DistributedLockErrors.LockAlreadyHeld`, `DistributedLockErrors.Timeout`, `DistributedLockErrors.Canceled`, `DistributedLockErrors.DeadlockVictim`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` (`resourceId` is `null`), `ArgumentException` (`resourceId` empty/whitespace), `ArgumentOutOfRangeException` (`resourceId` > 16 KiB UTF-8 or invalid `timeout`), `ObjectDisposedException` (disposed `SqliteDistributedLockProvider`).
- **Expected `Error` Failures**: Contention (`DistributedLockErrors.LockAlreadyHeld`), timeout (`DistributedLockErrors.Timeout`), cancellation (`DistributedLockErrors.Canceled`), deadlock victim (`DistributedLockErrors.DeadlockVictim`).

### 5. Remarks
Immediate non-blocking probe when `timeout` is omitted; jittered exponential backoff polling (or native engine bounded wait) when `timeout` is supplied. Thread-safe across concurrent callers; resolve via singleton `IDistributedLockProvider` in DI.

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task RunImmediateAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var result = await provider.TryAcquireAsync("jobs:nightly:cleanup", ct);
    if (result.IsSuccess)
    {
        await using (result.Value)
        {
            await Task.Delay(10, ct);
        }
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static async Task<Result<bool>> RunBoundedAsync(IDistributedLockProvider provider, string orderId, CancellationToken ct)
{
    var result = await provider.TryAcquireAsync($"orders:settle:{orderId}", TimeSpan.FromSeconds(5), ct);
    if (result.IsFailure)
    {
        return Result<bool>.Failure(result.Error);
    }

    await using (result.Value)
    {
        await Task.Delay(25, ct);
        return Result<bool>.Success(true);
    }
}
```

### 8. Best Practices
- Always wrap `result.Value` in `await using` so dedicated connections and locks release deterministically even on exceptions.

### 9. Performance Profile
Zero heap allocation on contention/timeout error paths (cached static `Error` values). Success path allocates only the provider handle and underlying connection/CTS if session-scoped.

### 10. Common Errors
- Accessing `result.Value` without checking `result.IsSuccess` throws `InvalidOperationException` from `EricksonLopez.Result`.

### 11. When to Use
Use when you only need scope-based mutual exclusion (`await using`) without inspecting `HandleLostToken` or `FencingToken`.

### 12. When NOT to Use
Do not use when long-running critical sections need `HandleLostToken` cancellation or storage `FencingToken` validation; use `TryAcquireHandleAsync` or `ExecuteWithLockAsync` instead.

---

## `EricksonLopez.DistributedLock.Abstractions.IDistributedLockProvider.AcquireAsync`

### 1. Signature
```csharp
Task<Result<IAsyncDisposable>> AcquireAsync(
    string resourceId,
    CancellationToken cancellationToken = default);

Task<Result<IAsyncDisposable>> AcquireAsync(
    string resourceId,
    TimeSpan timeout,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceId` | `string` | Unique identifier of the resource to lock. | Non-null, non-empty/whitespace, `<= 16,384` UTF-8 bytes. | None (Required) |
| `timeout` | `TimeSpan` | Maximum wait duration before returning `Timeout`. | Must be `>= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan`. | `Timeout.InfiniteTimeSpan` *(1-arg/ct overload)* |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Cancels waiting returning `DistributedLockErrors.Canceled`. | `default` |

### 3. Returns
`Task<Result<IAsyncDisposable>>` holding the acquired lock handle, or `Canceled` / `Timeout` / `DeadlockVictim`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException`.
- **Expected `Error` Failures**: `DistributedLockErrors.Timeout`, `DistributedLockErrors.Canceled`, `DistributedLockErrors.DeadlockVictim`.

### 5. Remarks
Concrete database providers override `AcquireAsync` to invoke native engine blocking queues (`pg_advisory_lock`, `sp_getapplock @LockTimeout = -1`, `GET_LOCK`, `DBMS_LOCK.REQUEST`), whereas `Sqlite` and `Redis` poll with jittered backoff.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task RunBlockingAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var result = await provider.AcquireAsync("reports:monthly:close", ct);
    if (result.IsSuccess)
    {
        await using (result.Value)
        {
            await Task.Delay(10, ct);
        }
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task<bool> RunBoundedBlockingAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var result = await provider.AcquireAsync("reports:monthly:close", TimeSpan.FromSeconds(10), ct);
    if (result.IsFailure)
    {
        return false;
    }

    await using (result.Value)
    {
        await Task.Delay(20, ct);
        return true;
    }
}
```

### 8. Best Practices
- Always pass a non-default `CancellationToken` tied to host shutdown or request lifetime when calling unbounded `AcquireAsync`.

### 9. Performance Profile
Native engine waits avoid polling CPU overhead on PostgreSQL/SQL Server/MySQL/MariaDB/Oracle; SQLite/Redis sleep asynchronously via `Task.Delay` between exponential backoff attempts.

### 10. Common Errors
- Passing `CancellationToken.None` to unbounded `AcquireAsync` can block container shutdown on contended locks.

### 11. When to Use
Use in sequential background coordinators that must wait until a resource becomes free.

### 12. When NOT to Use
Do not use in HTTP request endpoints where immediate rejection (`TryAcquireAsync`) or short bounded waits are required.

---

## `EricksonLopez.DistributedLock.Abstractions.IDistributedLockProvider.TryAcquireHandleAsync`

### 1. Signature
```csharp
Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
    string resourceId,
    CancellationToken cancellationToken = default);

Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
    string resourceId,
    TimeSpan timeout,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceId` | `string` | Unique identifier of the resource to lock. | Non-null, non-empty/whitespace, `<= 16,384` UTF-8 bytes. | None (Required) |
| `timeout` | `TimeSpan` | Maximum duration to wait for handle acquisition. | Must be `>= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan`. | `TimeSpan.Zero` *(ct-only overload)* |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Cancels waiting returning `DistributedLockErrors.Canceled`. | `default` |

### 3. Returns
`Task<Result<IDistributedLockHandle>>` exposing `ResourceId`, `LockId`, `HandleLostToken`, and `FencingToken`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException`.
- **Expected `Error` Failures**: `LockAlreadyHeld`, `Timeout`, `Canceled`, `DeadlockVictim`.

### 5. Remarks
Default interface implementation adapts `IAsyncDisposable` via internal `AsyncDisposableHandleAdapter` when a custom provider only overrides `TryAcquireAsync`; all 7 built-in providers return native `IDistributedLockHandle` instances directly.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task AcquireTypedHandleAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var result = await provider.TryAcquireHandleAsync("etl:sync", ct);
    if (result.IsSuccess)
    {
        await using var handle = result.Value;
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, handle.HandleLostToken);
        await Task.Delay(10, linked.Token);
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static async Task<Result<long?>> InspectFencingAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var result = await provider.TryAcquireHandleAsync("ledger:batch", TimeSpan.FromSeconds(3), ct);
    if (result.IsFailure)
    {
        return Result<long?>.Failure(result.Error);
    }

    await using var handle = result.Value;
    return Result<long?>.Success(handle.FencingToken);
}
```

### 8. Best Practices
- Link `handle.HandleLostToken` with your caller `CancellationToken` for any work exceeding a few hundred milliseconds.

### 9. Performance Profile
Identical allocation profile to `TryAcquireAsync` on built-in providers (zero wrapper allocation).

### 10. Common Errors
- Assuming `handle.FencingToken` is non-null across RDBMS advisory-lock engines (it is `null` except on SQLite or custom fencing providers).

### 11. When to Use
Use whenever you need `HandleLostToken`, `FencingToken`, `LockId`, or `ResourceId`.

### 12. When NOT to Use
If your critical section is a simple async lambda, prefer `ExecuteWithLockAsync`, which links `HandleLostToken` automatically.

---

## `EricksonLopez.DistributedLock.Abstractions.IDistributedLockProvider.AcquireHandleAsync`

### 1. Signature
```csharp
Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
    string resourceId,
    CancellationToken cancellationToken = default);

Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
    string resourceId,
    TimeSpan timeout,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceId` | `string` | Unique identifier of the resource to lock. | Non-null, non-empty/whitespace, `<= 16,384` UTF-8 bytes. | None (Required) |
| `timeout` | `TimeSpan` | Maximum duration to wait for handle acquisition. | Must be `>= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan`. | `Timeout.InfiniteTimeSpan` *(ct-only overload)* |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Cancels waiting returning `DistributedLockErrors.Canceled`. | `default` |

### 3. Returns
`Task<Result<IDistributedLockHandle>>` on grant, or `Timeout` / `Canceled` / `DeadlockVictim`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException`.
- **Expected `Error` Failures**: `Timeout`, `Canceled`, `DeadlockVictim`.

### 5. Remarks
Combines native blocking semantics with full `IDistributedLockHandle` metadata and `HandleLostToken` liveness monitoring.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task WaitForHandleAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var res = await provider.AcquireHandleAsync("jobs:billing", ct);
    if (res.IsSuccess)
    {
        await using var handle = res.Value;
        await Task.Delay(10, handle.HandleLostToken);
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static async Task<Result<long>> WaitBoundedHandleAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var res = await provider.AcquireHandleAsync("jobs:billing", TimeSpan.FromSeconds(5), ct);
    if (res.IsFailure)
    {
        return Result<long>.Failure(res.Error);
    }

    await using var handle = res.Value;
    return Result<long>.Success(handle.LockId);
}
```

### 8. Best Practices
- Always dispose handles in `await using` and observe `HandleLostToken`.

### 9. Performance Profile
Zero wrapper allocation on built-in providers; connection/keepalive overhead applies only while held.

### 10. Common Errors
- Omitting `timeout` and `cancellationToken` in latency-sensitive request handlers.

### 11. When to Use
Use for long-running background jobs that must wait for lock grant and monitor socket health.

### 12. When NOT to Use
Avoid unbounded waits in interactive web APIs.

---

## `EricksonLopez.DistributedLock.Abstractions.IDistributedLockHandle`

### 1. Signature
```csharp
public interface IDistributedLockHandle : IAsyncDisposable
{
    CancellationToken HandleLostToken { get; }
    string ResourceId { get; }
    long LockId { get; }
    long? FencingToken => null;
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| *(None)* | `—` | Interface properties and `DisposeAsync()` take no parameters. | `DisposeAsync()` is idempotent; `HandleLostToken` remains inspectable post-disposal (`BC-006`). | N/A |

### 3. Returns
`HandleLostToken` (`CancellationToken`), `ResourceId` (`string`), `LockId` (`long`), `FencingToken` (`long?`, default `null`), and `ValueTask` from `DisposeAsync()`.

### 4. Exceptions & Failure Contracts
Implementations make `DisposeAsync()` idempotent and non-throwing across already-released or disconnected locks. All 8 handles intentionally retain `_handleLostCts` without calling `.Dispose()` during `DisposeAsync()` (`BC-006`) so callers inspecting `HandleLostToken` during or after disposal never hit `ObjectDisposedException`.

### 5. Remarks
`LockId` is derived deterministically from `ResourceId` via SHA-256 (`0` sentinel on fallback adapters). `FencingToken` is monotonic only on engines that generate persistent sequence tokens (`Sqlite`).

### 6. Basic Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task InspectHandleAsync(IDistributedLockHandle handle)
{
    await using (handle)
    {
        Console.WriteLine($"{handle.ResourceId} -> {handle.LockId}");
    }
}
```

### 7. Advanced Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task GuardLoopAsync(IDistributedLockHandle handle, CancellationToken appToken)
{
    await using (handle)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(appToken, handle.HandleLostToken);
        await Task.Delay(20, linked.Token);
    }
}
```

### 8. Best Practices
- Treat `LockId` as a correlation/hash key and `FencingToken` (never `LockId`) as the monotonic write guard.

### 9. Performance Profile
Transaction-bound `NoOpAsyncDisposable.DisposeAsync()` returns `ValueTask.CompletedTask` (0 B allocation).

### 10. Common Errors
- Confusing `LockId` (64-bit hash) with `FencingToken` (monotonic sequence).

### 11. When to Use
Use whenever handling an acquired distributed lock returned by `TryAcquireHandleAsync`, `AcquireHandleAsync`, or `AcquireAllAsync`.

### 12. When NOT to Use
Do not manually instantiate internal/implementation handles directly when `IDistributedLockProvider` can produce them.

---

## `EricksonLopez.DistributedLock.Abstractions.CompositeDistributedLockHandle`

### 1. Signature
```csharp
public sealed class CompositeDistributedLockHandle : IDistributedLockHandle
{
    public CompositeDistributedLockHandle(
        IReadOnlyList<string> canonicalResourceIds,
        IReadOnlyList<IDistributedLockHandle> handles);

    public string ResourceId { get; }
    public long LockId { get; }
    public CancellationToken HandleLostToken { get; }
    public long? FencingToken { get; }
    public ValueTask DisposeAsync();
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `canonicalResourceIds` | `IReadOnlyList<string>` | Canonicalized (sorted/deduplicated) resource identifiers. | Non-null (`ArgumentNullException`). | None (Required) |
| `handles` | `IReadOnlyList<IDistributedLockHandle>` | Acquired child handles wrapped by the composite handle. | Non-null (`ArgumentNullException`); disposed in LIFO reverse order. | None (Required) |

### 3. Returns
A composite `IDistributedLockHandle` with escaped `+`-delimited `ResourceId`, deterministic `LockId`, linked `HandleLostToken`, and max child `FencingToken`.

### 4. Exceptions & Failure Contracts
Throws `ArgumentNullException` if `canonicalResourceIds` or `handles` is `null`. `DisposeAsync()` is idempotent and suppresses individual child unwind exceptions so all remaining handles release in LIFO order.

### 5. Remarks
Returned by `DistributedLockExtensions.AcquireAllAsync`. Native AOT safe with zero reflection.

### 6. Basic Example
```csharp
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task WrapHandlesAsync(IDistributedLockHandle first, IDistributedLockHandle second)
{
    await using var composite = new CompositeDistributedLockHandle([first.ResourceId, second.ResourceId], [first, second]);
    _ = composite.ResourceId;
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static async Task MultiLockAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var res = await provider.AcquireAllAsync(["acct:b", "acct:a"], TimeSpan.FromSeconds(3), ct);
    if (res.IsSuccess)
    {
        await using var composite = res.Value;
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, composite.HandleLostToken);
        await Task.Delay(10, linked.Token);
    }
}
```

### 8. Best Practices
- Prefer `AcquireAllAsync` over constructing `CompositeDistributedLockHandle` manually so canonical sorting and LIFO rollback on partial failure are guaranteed.

### 9. Performance Profile
Links only cancelable child `HandleLostToken` values; allocates zero `CancellationTokenSource` when no child token can cancel.

### 10. Common Errors
- Disposing child handles individually after wrapping them in `CompositeDistributedLockHandle` (let the composite handle own disposal).

### 11. When to Use
When coordinating multi-resource operations atomically under a single `await using` scope.

### 12. When NOT to Use
For single-resource locks, use `TryAcquireHandleAsync` or `ExecuteWithLockAsync`.

---

## `EricksonLopez.DistributedLock.Abstractions.DistributedLockErrors`

### 1. Signature
```csharp
public static class DistributedLockErrors
{
    public static readonly Error LockAlreadyHeld;
    public static readonly Error Timeout;
    public static readonly Error LockLost;
    public static readonly Error Canceled;
    public static readonly Error DeadlockVictim;
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| *(None)* | `—` | Static readonly `Error` fields (`LockAlreadyHeld`, `Timeout`, `LockLost`, `Canceled`, `DeadlockVictim`). | Immutable pre-allocated instances; zero control-flow exceptions. | N/A |

### 3. Returns
Pre-allocated `EricksonLopez.Result.Error` values (`"DistributedLock.AlreadyHeld"`, `"DistributedLock.Timeout"`, `"DistributedLock.Lost"`, `"DistributedLock.Canceled"`, `"DistributedLock.DeadlockVictim"`).

### 4. Exceptions & Failure Contracts
Never throws; represents expected coordination outcomes in `Result<T>` without exception unwinding.

### 5. Remarks
`LockAlreadyHeld` and `DeadlockVictim` are `Error.Conflict`; `Timeout`, `LockLost`, and `Canceled` are `Error.Failure`.

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static int MapHttpStatus(Error error) =>
    error == DistributedLockErrors.LockAlreadyHeld || error == DistributedLockErrors.DeadlockVictim ? 409 :
    error == DistributedLockErrors.Timeout ? 408 : 500;
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static async Task<Result<bool>> RetryOnDeadlockAsync(IDistributedLockProvider provider, string key, CancellationToken ct)
{
    var first = await provider.TryAcquireAsync(key, TimeSpan.FromSeconds(1), ct);
    if (first.IsFailure && first.Error == DistributedLockErrors.DeadlockVictim)
    {
        return await provider.ExecuteWithLockAsync(key, TimeSpan.FromSeconds(2), _ => Task.CompletedTask, ct);
    }

    if (first.IsFailure)
    {
        return Result<bool>.Failure(first.Error);
    }

    await using (first.Value)
    {
        return Result<bool>.Success(true);
    }
}
```

### 8. Best Practices
- Match using equality (`result.Error == DistributedLockErrors.Timeout`) or `.Code`.

### 9. Performance Profile
Zero allocations (static pre-allocated instances).

### 10. Common Errors
- Handling only `Timeout` and forgetting `DeadlockVictim` when waiting on concurrent relational transactions.

### 11. When to Use
Use in every `Result` failure handler around `IDistributedLockProvider`.

### 12. When NOT to Use
Do not throw these as exceptions; return them directly via `Result<T>.Failure(...)`.

---

## `EricksonLopez.DistributedLock.Abstractions.DistributedLockAttribute`

### 1. Signature
```csharp
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class DistributedLockAttribute : Attribute
{
    public DistributedLockAttribute(string resourceKeyPattern);
    public string ResourceKeyPattern { get; }
    public int TimeoutSeconds { get; set; }
    public bool Blocking { get; set; }
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceKeyPattern` | `string` | Lock key literal or template pattern associated with the command or method. | Non-null, non-whitespace (`ArgumentException`). | None (Required) |
| `TimeoutSeconds` *(property)* | `int` | Optional lock acquisition timeout in seconds (`0` = non-blocking try). | Must be `>= 0` (`ArgumentOutOfRangeException`). | `0` |
| `Blocking` *(property)* | `bool` | Indicates whether dispatch should block indefinitely vs fail fast. | Passive metadata read by consumer Mediator/dispatcher behaviors. | `false` |

### 3. Returns
Constructs attribute metadata describing declarative exclusion behavior (`TimeoutSeconds >= 0`, default `0`; `Blocking`, default `false`).

### 4. Exceptions & Failure Contracts
- `ArgumentException` if `resourceKeyPattern` is null/empty/whitespace.
- `ArgumentOutOfRangeException` if `TimeoutSeconds` is set to a negative integer.

### 5. Remarks
Pure metadata contract in `Abstractions`. Enforced by `EricksonLopez.Mediator` pipeline behaviors or static/source-generated dispatchers.

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.Abstractions;

[DistributedLock("orders:{OrderId}", TimeoutSeconds = 5, Blocking = true)]
public sealed record ConfirmOrderCommand(string OrderId);
```

### 7. Advanced Example
```csharp
using System;
using EricksonLopez.DistributedLock.Abstractions;

public static void InspectAttribute()
{
    var attr = new DistributedLockAttribute("payouts:{PayoutId}") { TimeoutSeconds = 10, Blocking = true };
    Console.WriteLine($"{attr.ResourceKeyPattern} ({attr.TimeoutSeconds}s, blocking={attr.Blocking})");
}
```

### 8. Best Practices
- Pair with static key-resolution interfaces or Roslyn source generators in Native AOT services to avoid runtime reflection.

### 9. Performance Profile
Zero runtime cost when paired with compile-time source generation or static interfaces.

### 10. Common Errors
- Assuming `[DistributedLock]` automatically locks a method without a pipeline interceptor or behavior.

### 11. When to Use
Use on CQRS commands or handlers in `EricksonLopez.Mediator` pipelines.

### 12. When NOT to Use
Do not use when lock keys depend on conditional mid-method runtime state; call `IDistributedLockProvider` directly instead.

---

## `EricksonLopez.DistributedLock.Abstractions.DistributedLockExtensions`

### 1. Signature
```csharp
public static class DistributedLockExtensions
{
    public const int MaxResourceIdByteLength = 16_384;
    public static void ValidateResourceId(string resourceId);
    public static void ValidateTimeout(TimeSpan timeout);
    public static long ComputeDeterministicLockId(string resourceId);

    public static Task<Result<bool>> ExecuteWithLockAsync(
        this IDistributedLockProvider provider,
        string resourceId,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default);

    public static Task<Result<T>> ExecuteWithLockAsync<T>(
        this IDistributedLockProvider provider,
        string resourceId,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken = default);

    public static Task<Result<bool>> ExecuteWithLockAsync(
        this IDistributedLockProvider provider,
        string resourceId,
        TimeSpan timeout,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default);

    public static Task<Result<T>> ExecuteWithLockAsync<T>(
        this IDistributedLockProvider provider,
        string resourceId,
        TimeSpan timeout,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken = default);

    public static Task<Result<IDistributedLockHandle>> AcquireAllAsync(
        this IDistributedLockProvider provider,
        IEnumerable<string> resourceIds,
        CancellationToken cancellationToken = default);

    public static Task<Result<IDistributedLockHandle>> AcquireAllAsync(
        this IDistributedLockProvider provider,
        IEnumerable<string> resourceIds,
        TimeSpan timeout,
        CancellationToken cancellationToken = default);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `provider` | `IDistributedLockProvider` | Distributed lock provider used to coordinate execution. | Non-null (`ArgumentNullException`). | None (Required) |
| `resourceId` | `string` | Resource identifier to validate, hash, or acquire. | Non-null, non-empty/whitespace, `<= 16,384` UTF-8 bytes. | None (Required) |
| `resourceIds` | `IEnumerable<string>` | Collection of resource identifiers acquired atomically in ordinal order. | Non-null, non-empty; every element must satisfy `ValidateResourceId`. | None (Required) |
| `timeout` | `TimeSpan` | Shared total acquisition deadline for `ExecuteWithLockAsync` / `AcquireAllAsync`. | Must be `>= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan`. | `Timeout.InfiniteTimeSpan` *(when omitted)* |
| `action` | `Func<CancellationToken, Task>` / `Func<CancellationToken, Task<T>>` | Critical section delegate receiving a token linked with `HandleLostToken`. | Non-null (`ArgumentNullException`). | None (Required) |
| `cancellationToken` | `CancellationToken` | Cooperative caller cancellation token. | Linked with `HandleLostToken` inside `ExecuteWithLockAsync`. | `default` |

### 3. Returns
`Validate*` returns `void`; `ComputeDeterministicLockId` returns signed 64-bit `long`; `ExecuteWithLockAsync` returns `Task<Result<bool>>` or `Task<Result<T>>`; `AcquireAllAsync` returns `Task<Result<IDistributedLockHandle>>` (`CompositeDistributedLockHandle`).

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`, `ArgumentException` (empty/whitespace key or empty `resourceIds`), `ArgumentOutOfRangeException` (> 16 KiB UTF-8 or negative timeout).
- `ExecuteWithLockAsync` returns `DistributedLockErrors.LockLost` if `HandleLostToken` cancels while caller token is active.
- `AcquireAllAsync` rolls back acquired handles LIFO on any failure or timeout budget expiry.

### 5. Remarks
`ComputeDeterministicLockId` uses `stackalloc` (`256` bytes) + `SHA256.HashData` + `BinaryPrimitives.ReadInt64LittleEndian`, falling back to `ArrayPool<byte>.Shared` for larger keys.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;

public static Task RunSafeAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    DistributedLockExtensions.ValidateResourceId("orders:101");
    return provider.ExecuteWithLockAsync("orders:101", async token => await Task.Delay(10, token), ct);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;

public static async Task<Result<string>> TransferCanonicalAsync(IDistributedLockProvider provider, CancellationToken ct)
{
    var res = await provider.AcquireAllAsync(["acct:200", "acct:100"], TimeSpan.FromSeconds(3), ct);
    if (res.IsFailure) return Result<string>.Failure(res.Error);

    await using var handle = res.Value;
    return Result<string>.Success(handle.ResourceId);
}
```

### 8. Best Practices
- Always pass `AcquireAllAsync` a bounded `TimeSpan` in web paths so partial lock queues cannot stall indefinitely.

### 9. Performance Profile
`ComputeDeterministicLockId` allocates `0 B` on heap for keys `<= 256` UTF-8 bytes; `AcquireAllAsync` uses `StringComparer.Ordinal` sorting.

### 10. Common Errors
- Passing duplicate or empty strings inside `resourceIds` without sanitizing (empty/whitespace throws `ArgumentException`; duplicates are automatically deduplicated).

### 11. When to Use
Use `ExecuteWithLockAsync` as the default high-level guard and `AcquireAllAsync` whenever locking 2+ resources.

### 12. When NOT to Use
Do not use `ExecuteWithLockAsync` when the lock scope spans multiple independent `using` blocks across caller methods.

---

## `EricksonLopez.DistributedLock.Abstractions.DistributedLockMetrics`

### 1. Signature
```csharp
public static class DistributedLockMetrics
{
    public const string MeterName = "EricksonLopez.DistributedLock";
    public const string MeterVersion = "1.0.0";
    public const string LockTypeSession = "session";
    public const string LockTypeAmbient = "ambient";
    public const string LockTypeTransaction = "transaction";
    public const string StatusAcquired = "acquired";
    public const string StatusAlreadyHeld = "already_held";
    public const string StatusTimeout = "timeout";
    public const string StatusCanceled = "canceled";
    public const string StatusError = "error";
    public const string StatusDeadlockVictim = "deadlock_victim";

    public static bool IncludeHighCardinalityTags { get; set; }

    public static void RecordAcquisition(string resourceId, string lockType, string status);
    public static void RecordAcquisition(string resourceId, string lockType, string status, string provider);
    public static void RecordWaitDuration(string resourceId, string lockType, string status, double durationMs);
    public static void RecordWaitDuration(string resourceId, string lockType, string status, double durationMs, string provider);
    public static void RecordHoldDuration(string resourceId, string lockType, double durationMs);
    public static void RecordHoldDuration(string resourceId, string lockType, double durationMs, string provider);
    public static void RecordLockLost(string resourceId, long lockId);
    public static void RecordLockLost(string resourceId, long lockId, string provider);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resourceId` | `string` | Resource identifier being tracked. | Emitted as tag only when `IncludeHighCardinalityTags == true`. | None (Required) |
| `lockType` | `string` | Canonical scope (`LockTypeSession`, `LockTypeAmbient`, `LockTypeTransaction`). | Bounded cardinality tag (`lock_type`). | None (Required) |
| `status` | `string` | Canonical outcome (`StatusAcquired`, `StatusAlreadyHeld`, `StatusTimeout`, `StatusCanceled`, `StatusError`, `StatusDeadlockVictim`). | Bounded cardinality tag (`status`). | None (Required) |
| `durationMs` | `double` | Elapsed wait or hold duration in milliseconds. | Recorded on `distributed_lock.wait_duration` / `hold_duration`. | None (Required) |
| `lockId` | `long` | 64-bit numeric lock identifier. | Emitted on `distributed_lock.lost` only when `IncludeHighCardinalityTags == true`. | None (Required) |
| `provider` | `string` | Low-cardinality storage engine identifier (`"postgresql"`, `"sqlite"`, `"redis"`, etc.). | Bounded cardinality tag (`provider`). | `"unspecified"` *(on overloads without `provider`)* |

### 3. Returns
`void` (emits measurements to `System.Diagnostics.Metrics.Meter` if listeners are enabled).

### 4. Exceptions & Failure Contracts
Never throws when no `MeterListener` is attached; guards measurements with `.Enabled` checks.

### 5. Remarks
`IncludeHighCardinalityTags` defaults to `false` to maintain `O(1)` time-series cardinality in OpenTelemetry/Prometheus. `MeterVersion` remains `"1.0.0"` intentionally to preserve telemetry schema stability across 1.x/2.0-candidate builds.

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.Abstractions;

DistributedLockMetrics.RecordAcquisition(
    "orders:101",
    DistributedLockMetrics.LockTypeSession,
    DistributedLockMetrics.StatusAcquired,
    "sqlite");
```

### 7. Advanced Example
```csharp
using EricksonLopez.DistributedLock.Abstractions;

DistributedLockMetrics.IncludeHighCardinalityTags = false;
DistributedLockMetrics.RecordWaitDuration("orders:101", DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusTimeout, 100.5, "postgresql");
DistributedLockMetrics.RecordHoldDuration("orders:101", DistributedLockMetrics.LockTypeTransaction, 12.2, "postgresql");
DistributedLockMetrics.RecordLockLost("orders:101", 987654L, "postgresql");
```

### 8. Best Practices
- Register `.AddMeter(DistributedLockMetrics.MeterName)` in OpenTelemetry configuration and keep `IncludeHighCardinalityTags = false` in production.

### 9. Performance Profile
Zero allocations when no listener is subscribed (`.Enabled` fast-path).

### 10. Common Errors
- Enabling `IncludeHighCardinalityTags = true` in high-cardinality multi-tenant production clusters.

### 11. When to Use
Use in custom `IDistributedLockProvider` implementations and OpenTelemetry metric pipelines.

### 12. When NOT to Use
Do not call manually for built-in providers; they emit metrics automatically.

---

## `EricksonLopez.DistributedLock.PostgreSql` (Provider, Options, Transaction Locks & DI)

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.PostgreSql;

public sealed class PostgresLockOptions
{
    public TimeSpan KeepaliveCadence { get; set; }
    public TimeSpan InitialPollingInterval { get; set; }
    public TimeSpan MaxPollingInterval { get; set; }
    public double JitterRatio { get; set; }
    public int? CommandTimeoutSeconds { get; set; }
    public void Validate();
}

public sealed class PostgresDistributedLockProvider : IDistributedLockProvider
{
    public PostgresDistributedLockProvider(IDbTransaction transaction, ILogger<PostgresDistributedLockProvider> logger, PostgresLockOptions? options = null);
    public PostgresDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<PostgresDistributedLockProvider> logger, PostgresLockOptions? options = null);
    public PostgresDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<PostgresDistributedLockProvider> logger, IOptions<PostgresLockOptions> options);
    public static long GenerateLockId(string resourceId);
}

public sealed class PostgresAdvisoryLockHandle : IDistributedLockHandle
{
    public PostgresAdvisoryLockHandle(DbConnection connection, long lockId, string resourceId, ILogger logger, TimeSpan keepaliveCadence = default, int? commandTimeoutSeconds = null);
    public CancellationToken HandleLostToken { get; }
    public string ResourceId { get; }
    public long LockId { get; }
    public ValueTask DisposeAsync();
}

public sealed class NoOpAsyncDisposable(string resourceId = "", long lockId = 0) : IDistributedLockHandle
{
    public CancellationToken HandleLostToken { get; }
    public string ResourceId { get; }
    public long LockId { get; }
    public ValueTask DisposeAsync();
}

public static class PostgresAdvisoryTransactionLock
{
    public static long ComputeLockKey(string resourceKey);
    public static Task<Result<bool>> TryAcquireAsync(DbConnection connection, DbTransaction transaction, string resourceKey, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(DbTransaction transaction, string resourceKey, ILogger? logger = null, CancellationToken cancellationToken = default);
}

public static class PostgresTransactionLockExtensions
{
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class PostgresDistributedLockExtensions
{
    public static IServiceCollection AddPostgresDistributedLock(this IServiceCollection services, Func<IServiceProvider, DbConnection> connectionFactory, Action<PostgresLockOptions>? configure = null);
    public static IServiceCollection AddPostgresDistributedLock(this IServiceCollection services, Func<IServiceProvider, IDbConnection> connectionFactory, Action<PostgresLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `connectionFactory` | `Func<IServiceProvider, DbConnection>` / `Func<IServiceProvider, IDbConnection>` / `Func<DbConnection>` | Factory returning a dedicated physical `DbConnection` per session lock. | Non-null (`ArgumentNullException`); `IDbConnection` overload throws `InvalidOperationException` at acquisition if non-`DbConnection` returned. | None (Required) |
| `transaction` | `IDbTransaction` / `DbTransaction` | Active open database transaction for `_xact_` locks. | Non-null with non-null `Connection` (`InvalidOperationException`). | None (Required) |
| `resourceId` / `resourceKey` | `string` | Logical resource identifier hashed via SHA-256 into 64-bit `lockId`. | Non-null, non-empty/whitespace, `<= 16,384` UTF-8 bytes (`""` default on `NoOpAsyncDisposable`). | None (Required) |
| `keepaliveCadence` / `commandTimeoutSeconds` | `TimeSpan` / `int?` | Session keepalive (`SELECT 1;`) interval and SQL command timeout in seconds. | `commandTimeoutSeconds >= 0` when specified (`ArgumentOutOfRangeException`). | `30s` / `null` (`NoOp`: `0`) |
| `configure` | `Action<PostgresLockOptions>?` | Optional options callback validated eagerly on DI registration. | Invokes `PostgresLockOptions.Validate()`. | `null` |

### 3. Returns
`AddPostgresDistributedLock` returns `IServiceCollection`; `GenerateLockId`/`ComputeLockKey` return `long`; acquisition methods return `Task<Result<IDistributedLockHandle>>`, `Task<Result<IAsyncDisposable>>`, or `Task<Result<bool>>` (`PostgresAdvisoryTransactionLock.TryAcquireAsync`).

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`, `ArgumentOutOfRangeException` (`PostgresLockOptions.Validate()`), `InvalidOperationException` (missing/closed transaction or non-`DbConnection` from `IDbConnection` factory).
- Deadlock `SQLSTATE 40P01` maps to `DistributedLockErrors.DeadlockVictim`.

### 5. Remarks
`PostgresAdvisoryLockHandle` executes `SELECT 1;` keepalives and `pg_advisory_unlock(@LockId)` on disposal (`pg_advisory_unlock_all()` fallback on error). Transaction locks return `NoOpAsyncDisposable` and release on `COMMIT`/`ROLLBACK` (PgBouncer `pool_mode = transaction` safe). `FencingToken` is `null`.

### 6. Basic Example
```csharp
using System;
using System.Data.Common;
using EricksonLopez.DistributedLock.PostgreSql;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterPg(IServiceCollection services, Func<DbConnection> factory)
{
    services.AddPostgresDistributedLock(_ => factory(), opts =>
    {
        opts.KeepaliveCadence = TimeSpan.FromSeconds(30);
        opts.JitterRatio = 0.25;
        opts.Validate();
    });
}
```

### 7. Advanced Example
```csharp
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.PostgreSql;
using Microsoft.Extensions.Logging;

public static async Task UsePgTransactionLockAsync(DbConnection conn, ILogger logger, CancellationToken ct)
{
    await using var tx = await conn.BeginTransactionAsync(ct);
    var res = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx, "outbox:shard-1", logger, ct);
    if (res.IsSuccess)
    {
        await using (res.Value)
        {
            await tx.CommitAsync(ct);
        }
    }
}
```

### 8. Best Practices
- Behind PgBouncer `pool_mode = transaction`, use `PostgresTransactionLockExtensions` or `PostgresAdvisoryTransactionLock` exclusively.

### 9. Performance Profile
Pure ADO.NET + zero-alloc `ComputeDeterministicLockId` hashing; 100% Native AOT compatible.

### 10. Common Errors
- Using `PostgresAdvisoryTransactionLock.TryAcquireAsync` (`Result<bool>`) and checking `result.IsSuccess` without checking `result.Value` (contention returns `Result.Success(false)`).

### 11. When to Use
Canonical choice when PostgreSQL is your primary ACID datastore.

### 12. When NOT to Use
Do not use when native monotonic `FencingToken` generation is mandatory without an external sequence table (use `Sqlite` or pair with a DB sequence).

---

## `EricksonLopez.DistributedLock.SqlServer` (Provider, Options, Transaction Locks & DI)

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.SqlServer;

public sealed class SqlServerLockOptions
{
    public int CommandTimeoutSeconds { get; set; }
    public TimeSpan? KeepaliveCadence { get; set; }
    public bool NormalizeCase { get; set; }
    public TimeSpan RetryInterval { get; set; }
    public bool BackoffJitter { get; set; }
    public void Validate();
}

public sealed class SqlServerDistributedLockProvider : IDistributedLockProvider
{
    public SqlServerDistributedLockProvider(IDbTransaction transaction, ILogger<SqlServerDistributedLockProvider> logger, SqlServerLockOptions? options = null);
    public SqlServerDistributedLockProvider(IDbConnection connection, ILogger<SqlServerDistributedLockProvider> logger, SqlServerLockOptions? options = null);
    public SqlServerDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<SqlServerDistributedLockProvider> logger, SqlServerLockOptions? options = null);
    public SqlServerDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<SqlServerDistributedLockProvider> logger, IOptions<SqlServerLockOptions> options);
}

public sealed class SqlServerDistributedLockHandle : IDistributedLockHandle
{
    public SqlServerDistributedLockHandle(DbConnection connection, string lockResource, string resourceId, string lockOwner, ILogger logger, TimeSpan? keepaliveCadence = null, int commandTimeoutSeconds = 30);
}

public static class SqlServerTransactionLockExtensions
{
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, SqlServerLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, SqlServerLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, SqlServerLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, SqlServerLockOptions? options, CancellationToken cancellationToken = default);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class SqlServerDistributedLockExtensions
{
    public static IServiceCollection AddSqlServerDistributedLock(this IServiceCollection services, Func<DbConnection> connectionFactory, Action<SqlServerLockOptions>? configure = null);
    public static IServiceCollection AddSqlServerDistributedLock(this IServiceCollection services, string connectionString, Action<SqlServerLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `connectionFactory` / `connectionString` | `Func<DbConnection>` / `string` | Dedicated connection factory or SQL Server connection string. | Non-null factory / non-whitespace connection string (`ArgumentException`). | None (Required) |
| `transaction` / `connection` | `IDbTransaction` / `DbTransaction` / `IDbConnection` | Active SQL Server transaction or ambient session connection. | Must have open/available underlying connection (`InvalidOperationException`). | None (Required) |
| `resourceId` | `string` | Application lock key (`sp_getapplock`). | Validated `<= 16,384` UTF-8 bytes; hashed/truncated if `> 255` chars (use `NormalizeCase` on CI collations). | None (Required) |
| `options` / `configure` | `SqlServerLockOptions?` / `Action<SqlServerLockOptions>?` | Configuration for `NormalizeCase`, `CommandTimeoutSeconds`, `KeepaliveCadence`. | Validated via `SqlServerLockOptions.Validate()`. | `null` |

### 3. Returns
`IServiceCollection` from DI registration; `Task<Result<IDistributedLockHandle>>` / `Task<Result<IAsyncDisposable>>` from acquisition methods.

### 4. Exceptions & Failure Contracts
- Guard exceptions: `ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`.
- `sp_getapplock` return `-1` -> `Timeout` / `LockAlreadyHeld`; `-2` -> `Canceled`; `-3` or SQL Error `1205` -> `DeadlockVictim`.

### 5. Remarks
Uses SQLOS native `@LockTimeout` inside `sys.sp_getapplock` (`@DbPrincipal = 'public'`). Enable `NormalizeCase = true` for keys > 255 characters on case-insensitive database collations. `FencingToken` is `null`.

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterSqlServer(IServiceCollection services, string connStr)
{
    services.AddSqlServerDistributedLock(connStr, opts => opts.NormalizeCase = true);
}
```

### 7. Advanced Example
```csharp
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Extensions.Logging;

public static async Task AcquireInSqlTxAsync(DbTransaction tx, ILogger logger, CancellationToken ct)
{
    var opts = new SqlServerLockOptions { NormalizeCase = true, CommandTimeoutSeconds = 15 };
    var res = await tx.TryAcquireInTransactionAsync("invoice:1001", logger, opts, ct);
    if (res.IsSuccess)
    {
        await using (res.Value)
        {
            await tx.CommitAsync(ct);
        }
    }
}
```

### 8. Best Practices
- Pass matching `SqlServerLockOptions` (`NormalizeCase`) to both `AddSqlServerDistributedLock` and `SqlServerTransactionLockExtensions` so session and transaction keys match.

### 9. Performance Profile
Native SQLOS lock waiting (`@LockTimeout`) avoids client polling loops; 100% Native AOT compatible.

### 10. Common Errors
- Leaving `NormalizeCase = false` on CI collations with >255-char keys differing only in case.

### 11. When to Use
Canonical choice when Microsoft SQL Server is your primary relational store.

### 12. When NOT to Use
Do not use `SqlServer` when you require native storage-emitted monotonic `FencingToken` values (`Sqlite`).

---

## `EricksonLopez.DistributedLock.MySql` & `EricksonLopez.DistributedLock.MariaDb`

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.MySql; // Identical topology in EricksonLopez.DistributedLock.MariaDb

public sealed class MySqlLockOptions // & MariaDbLockOptions
{
    public int CommandTimeoutSeconds { get; set; }
    public TimeSpan? KeepaliveCadence { get; set; }
    public bool ScopeToDatabase { get; set; }
    public string? DatabaseScope { get; set; }
    public int MaxAcquisitionTimeoutSeconds { get; set; }
    public TimeSpan RetryInterval { get; set; }
    public bool BackoffJitter { get; set; }
    public void Validate();
}

public sealed class MySqlDistributedLockProvider : IDistributedLockProvider // & MariaDbDistributedLockProvider
{
    public MySqlDistributedLockProvider(IDbConnection connection, ILogger<MySqlDistributedLockProvider> logger, MySqlLockOptions? options = null);
    public MySqlDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<MySqlDistributedLockProvider> logger, MySqlLockOptions? options = null);
    public MySqlDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<MySqlDistributedLockProvider> logger, IOptions<MySqlLockOptions> options);
}

public sealed class MySqlDistributedLockHandle : IDistributedLockHandle // & MariaDbDistributedLockHandle
{
    public MySqlDistributedLockHandle(DbConnection connection, string lockResource, string resourceId, ILogger logger, TimeSpan? keepaliveCadence = null, int commandTimeoutSeconds = 30);
    public CancellationToken HandleLostToken { get; }
    public string ResourceId { get; }
    public long LockId { get; }
    public ValueTask DisposeAsync();
}

public static class MySqlTransactionLockExtensions // Identical 8 overloads on MariaDbTransactionLockExtensions
{
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, MySqlLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, MySqlLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, MySqlLockOptions? options, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, MySqlLockOptions? options, CancellationToken cancellationToken = default);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class MySqlDistributedLockExtensions // & MariaDbDistributedLockExtensions
{
    public static IServiceCollection AddMySqlDistributedLock(this IServiceCollection services, Func<DbConnection> connectionFactory, Action<MySqlLockOptions>? configure = null);
    public static IServiceCollection AddMySqlDistributedLock(this IServiceCollection services, string connectionString, Action<MySqlLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `connectionFactory` / `connectionString` | `Func<DbConnection>` / `string` | Dedicated connection factory or MySQL/MariaDB connection string. | Non-null factory / non-whitespace connection string (`ArgumentException`). | None (Required) |
| `transaction` / `connection` | `IDbTransaction` / `DbTransaction` / `IDbConnection` | Active transaction (`*TransactionLockExtensions`) or ambient connection (`Provider`). | MariaDB forbids acquiring a 2nd concurrent lock on the same shared ambient connection (`InvalidOperationException`). | None (Required) |
| `resourceId` | `string` | User lock key (`GET_LOCK` / `RELEASE_LOCK`). | Keys `> 64` chars (`resourceId.Length > 64`) are case-folded and deterministically hashed via SHA-256; keys `<= 64` chars are passed verbatim (`MySqlLockOptions.Validate()`). | None (Required) |
| `options` / `configure` | `MySqlLockOptions?` / `MariaDbLockOptions?` | Options controlling `ScopeToDatabase`, `DatabaseScope`, and timeouts. | `MaxAcquisitionTimeoutSeconds` must be `> 0`. | `null` (`MaxAcquisitionTimeoutSeconds = 300`) |

### 3. Returns
`IServiceCollection` from DI registration; `Task<Result<IDistributedLockHandle>>` / `Task<Result<IAsyncDisposable>>` from providers and `*TransactionLockExtensions`.

### 4. Exceptions & Failure Contracts
- Guard exceptions: `ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`.
- MariaDB throws `InvalidOperationException` if a second concurrent lock is requested on a shared ambient `IDbConnection` or `IDbTransaction`.
- MySQL/MariaDB deadlock error `1213` maps to `DistributedLockErrors.DeadlockVictim`.

### 5. Remarks
`GET_LOCK` / `RELEASE_LOCK` locks are session-scoped on the server (never released on `COMMIT`/`ROLLBACK`); `*TransactionLockExtensions` explicitly run `RELEASE_LOCK` in `DisposeAsync()` even after `CommitAsync()`. Keys `> 64` chars (`resourceId.Length > 64`) are case-folded and hashed via SHA-256. Galera Cluster does not replicate `GET_LOCK`.

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.MySql;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterMySql(IServiceCollection services, string connStr)
{
    services.AddMySqlDistributedLock(connStr, opts => opts.ScopeToDatabase = true);
}
```

### 7. Advanced Example
```csharp
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.MariaDb;
using Microsoft.Extensions.Logging;

public static async Task AcquireMariaDbTxAsync(DbTransaction tx, ILogger logger, CancellationToken ct)
{
    var opts = new MariaDbLockOptions { DatabaseScope = "tenant_a", MaxAcquisitionTimeoutSeconds = 120 };
    var res = await tx.TryAcquireInTransactionAsync("billing:run", logger, opts, ct);
    if (res.IsSuccess)
    {
        await using (res.Value)
        {
            await tx.CommitAsync(ct);
        }
    }
}
```

### 8. Best Practices
- Always use `Func<DbConnection>` (not a shared `IDbConnection`) on MariaDB when invoking `AcquireAllAsync`.
- Always `await using` handles returned by `MySqlTransactionLockExtensions` and `MariaDbTransactionLockExtensions`.

### 9. Performance Profile
Native server-side `GET_LOCK(str, timeout)` wait slices; 100% Native AOT compatible via `MySqlConnector`.

### 10. Common Errors
- Expecting `COMMIT` to release a `GET_LOCK` without disposing the handle.
- Using MariaDB `GET_LOCK` across multi-writer Galera Cluster nodes (route lock requests to a single writer node).

### 11. When to Use
Canonical choice when MySQL 8+ or MariaDB 10.6+ is your backing RDBMS.

### 12. When NOT to Use
Do not use in multi-writer Galera clusters or when transaction rollback must auto-release locks without handle disposal.

---

## `EricksonLopez.DistributedLock.Oracle` (Provider, Options, Transaction Locks & DI)

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.Oracle;

public sealed class OracleLockOptions
{
    public int CommandTimeoutSeconds { get; set; }
    public TimeSpan? KeepaliveCadence { get; set; }
    public TimeSpan RetryInterval { get; set; }
    public bool BackoffJitter { get; set; }
    public void Validate();
}

public sealed class OracleDistributedLockProvider : IDistributedLockProvider
{
    public OracleDistributedLockProvider(IDbTransaction transaction, ILogger<OracleDistributedLockProvider> logger, OracleLockOptions? options = null);
    public OracleDistributedLockProvider(IDbConnection connection, ILogger<OracleDistributedLockProvider> logger, OracleLockOptions? options = null);
    public OracleDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<OracleDistributedLockProvider> logger, OracleLockOptions? options = null);
    public OracleDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<OracleDistributedLockProvider> logger, IOptions<OracleLockOptions> options);
}

public sealed class OracleDistributedLockHandle : IDistributedLockHandle
{
    public OracleDistributedLockHandle(DbConnection connection, string lockHandle, string resourceId, ILogger logger, TimeSpan? keepaliveCadence = null, int commandTimeoutSeconds = 30);
    public CancellationToken HandleLostToken { get; }
    public string ResourceId { get; }
    public long LockId { get; }
    public ValueTask DisposeAsync();
}

public static class OracleTransactionLockExtensions
{
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class OracleDistributedLockExtensions
{
    public static IServiceCollection AddOracleDistributedLock(this IServiceCollection services, Func<DbConnection> connectionFactory, Action<OracleLockOptions>? configure = null);
    public static IServiceCollection AddOracleDistributedLock(this IServiceCollection services, string connectionString, Action<OracleLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `connectionFactory` / `connectionString` | `Func<DbConnection>` / `string` | Dedicated connection factory or Oracle connection string. | Non-null factory / non-whitespace connection string (`ArgumentException`). | None (Required) |
| `transaction` / `connection` | `IDbTransaction` / `DbTransaction` / `IDbConnection` | Active Oracle transaction or ambient session connection. | Must expose an open/usable underlying connection (`InvalidOperationException`). | None (Required) |
| `lockHandle` / `resourceId` | `string` | Allocated `DBMS_LOCK` handle string and caller resource identifier. | Non-null (`ArgumentNullException`). | None (Required) |
| `options` / `configure` | `OracleLockOptions?` / `Action<OracleLockOptions>?` | Options controlling timeouts, keepalive cadence, and retry backoff. | Validated via `OracleLockOptions.Validate()`. | `null` |

### 3. Returns
`IServiceCollection` from DI registration; `Task<Result<IDistributedLockHandle>>` / `Task<Result<IAsyncDisposable>>` from acquisition methods.

### 4. Exceptions & Failure Contracts
- Guard exceptions: `ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`.
- `DBMS_LOCK.REQUEST` status `1` -> `Timeout` / `LockAlreadyHeld`; status `2` or `ORA-00060` -> `DeadlockVictim`.

### 5. Remarks
Uses `DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS` so lock allocation never performs an implicit `COMMIT` on active caller transactions. Keep resource cardinality bounded because Oracle persists allocations in `SYS.DBMS_LOCK_ALLOCATED` (10-day default retention).

### 6. Basic Example
```csharp
using EricksonLopez.DistributedLock.Oracle;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterOracle(IServiceCollection services, string connStr)
{
    services.AddOracleDistributedLock(connStr, opts => opts.CommandTimeoutSeconds = 30);
}
```

### 7. Advanced Example
```csharp
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Oracle;
using Microsoft.Extensions.Logging;

public static async Task AcquireOracleTxAsync(DbTransaction tx, ILogger logger, CancellationToken ct)
{
    var res = await tx.TryAcquireInTransactionAsync("gl:close:2026-09", logger, ct);
    if (res.IsSuccess)
    {
        await using (res.Value)
        {
            await tx.CommitAsync(ct);
        }
    }
}
```

### 8. Best Practices
- Grant `EXECUTE` on `SYS.DBMS_LOCK` to the application database user and prefer low-cardinality resource names.

### 9. Performance Profile
Native `DBMS_LOCK.REQUEST` wait up to `32767`s per chunk; 100% Native AOT compatible.

### 10. Common Errors
- Generating unbounded per-request GUID resource names in Oracle, bloating `SYS.DBMS_LOCK_ALLOCATED` in `SYSTEM` tablespace.

### 11. When to Use
Canonical choice when Oracle Database 19c+/23ai is your primary RDBMS.

### 12. When NOT to Use
Avoid for millions of ephemeral one-off keys unless periodically purging `SYS.DBMS_LOCK_ALLOCATED`.

---

## `EricksonLopez.DistributedLock.Sqlite` (Provider, Options, Handle, Transaction Locks & DI)

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.Sqlite;

public sealed class SqliteLockOptions
{
    public int CommandTimeoutSeconds { get; set; }
    public TimeSpan RetryInterval { get; set; }
    public TimeSpan MaxRetryInterval { get; set; }
    public bool BackoffJitter { get; set; }
    public TimeSpan LockTtl { get; set; }
    public TimeSpan? KeepaliveCadence { get; set; }
    public void Validate();
}

public sealed class SqliteDistributedLockProvider : IDistributedLockProvider, IDisposable
{
    public SqliteDistributedLockProvider(IDbConnection connection, ILogger<SqliteDistributedLockProvider> logger, SqliteLockOptions? options = null);
    public SqliteDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<SqliteDistributedLockProvider> logger, SqliteLockOptions? options = null);
    public SqliteDistributedLockProvider(Func<DbConnection> connectionFactory, ILogger<SqliteDistributedLockProvider> logger, IOptions<SqliteLockOptions> options);
    public void Dispose();
}

public sealed class SqliteDistributedLockHandle : IDistributedLockHandle
{
    public SqliteDistributedLockHandle(DbConnection connection, string resourceId, string ownerId, ILogger logger, int commandTimeoutSeconds = 30, long? fencingToken = null);
    public SqliteDistributedLockHandle(DbConnection connection, string resourceId, string ownerId, ILogger logger, TimeSpan lockTtl, TimeSpan? keepaliveCadence = null, int commandTimeoutSeconds = 30, long? fencingToken = null);
}

public static class SqliteTransactionLockExtensions
{
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this IDbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(this DbTransaction transaction, string resourceId, ILogger logger, CancellationToken cancellationToken = default);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class SqliteDistributedLockExtensions
{
    public static IServiceCollection AddSqliteDistributedLock(this IServiceCollection services, Func<DbConnection> connectionFactory, Action<SqliteLockOptions>? configure = null);
    public static IServiceCollection AddSqliteDistributedLock(this IServiceCollection services, string connectionString, Action<SqliteLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `connectionFactory` / `connectionString` | `Func<DbConnection>` / `string` | Local SQLite database connection factory or connection string. | Must point to local filesystem (never NFS/SMB); non-null/non-whitespace. | None (Required) |
| `transaction` | `IDbTransaction` / `DbTransaction` | Active SQLite transaction used by `SqliteTransactionLockExtensions`. | Allocates leases with a fixed `60.000 seconds` TTL (`SqliteLockOptions` is not accepted on tx helpers). | None (Required) |
| `options` / `configure` | `SqliteLockOptions?` / `Action<SqliteLockOptions>?` | Configuration for `LockTtl`, `KeepaliveCadence`, `RetryInterval`, `MaxRetryInterval`. | `LockTtl >= 1ms` (`60s` default); `KeepaliveCadence < LockTtl` (`20s` default). | `null` |

### 3. Returns
`IServiceCollection` from DI registration; `Task<Result<IDistributedLockHandle>>` (with non-null monotonic `FencingToken`) from acquisition methods.

### 4. Exceptions & Failure Contracts
- Guard exceptions: `ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException` (after `SqliteDistributedLockProvider.Dispose()`).

### 5. Remarks
Maintains `__distributed_locks` and `__distributed_lock_sequence` atomically under `BEGIN IMMEDIATE` and emits strictly monotonic `FencingToken` values. Must reside on a local filesystem (never NFS/SMB/Azure Files). Note that `SqliteTransactionLockExtensions` intentionally hardcodes a `+60.000 seconds` lease expiration because it accepts no `SqliteLockOptions` parameter; still wrap returned handles in `await using`.

### 6. Basic Example
```csharp
using System;
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterSqlite(IServiceCollection services)
{
    services.AddSqliteDistributedLock("Data Source=locks.db;", opts =>
    {
        opts.LockTtl = TimeSpan.FromSeconds(45);
        opts.KeepaliveCadence = TimeSpan.FromSeconds(15);
    });
}
```

### 7. Advanced Example
```csharp
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Extensions.Logging;

public static async Task<long?> AcquireFencedSqliteTxAsync(DbTransaction tx, ILogger logger, CancellationToken ct)
{
    var res = await tx.TryAcquireInTransactionAsync("ledger:account:42", logger, ct);
    if (res.IsFailure) return null;

    await using var handle = res.Value;
    await tx.CommitAsync(ct);
    return handle.FencingToken;
}
```

### 8. Best Practices
- Always dispose `SqliteDistributedLockProvider` when instantiated manually without DI, and place `.db` files on local SSD storage.

### 9. Performance Profile
Fast read-only TTAS pre-check avoids write-lock contention under heavy polling; 100% Native AOT compatible.

### 10. Common Errors
- Storing SQLite lock files on network shares (NFS/SMB), where byte-range file locking is non-coherent.

### 11. When to Use
Canonical choice for single-host cross-process locking, embedded appliances, local development, and deterministic CI suites needing monotonic `FencingToken`.

### 12. When NOT to Use
Do not use for multi-host distributed clusters across separate machines without a shared primary DB/Redis server.

---

## `EricksonLopez.DistributedLock.Redis` (Provider, Options, Handle & DI)

### 1. Signature
```csharp
namespace EricksonLopez.DistributedLock.Redis;

public sealed class RedisLockOptions
{
    public TimeSpan DefaultExpiry { get; set; }
    public string KeyPrefix { get; set; }
    public TimeSpan? KeepaliveCadence { get; set; }
    public TimeSpan RetryInterval { get; set; }
    public TimeSpan MaxRetryInterval { get; set; }
    public bool BackoffJitter { get; set; }
    public void Validate();
}

public sealed class RedisDistributedLockProvider : IDistributedLockProvider
{
    public RedisDistributedLockProvider(IConnectionMultiplexer multiplexer, ILogger<RedisDistributedLockProvider> logger, RedisLockOptions? options = null);
    public RedisDistributedLockProvider(IConnectionMultiplexer multiplexer, ILogger<RedisDistributedLockProvider> logger, IOptions<RedisLockOptions> options);
}

public sealed class RedisDistributedLockHandle : IDistributedLockHandle
{
    public RedisDistributedLockHandle(IDatabase database, RedisKey key, RedisValue lockValue, string resourceId, TimeSpan expiry, ILogger logger, TimeSpan? keepaliveCadence = null, long? fencingToken = null);
}

// Namespace: Microsoft.Extensions.DependencyInjection
public static class RedisDistributedLockExtensions
{
    public static IServiceCollection AddRedisDistributedLock(this IServiceCollection services, IConnectionMultiplexer multiplexer, Action<RedisLockOptions>? configure = null);
    public static IServiceCollection AddRedisDistributedLock(this IServiceCollection services, Action<RedisLockOptions>? configure = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `multiplexer` | `IConnectionMultiplexer` | Shared `StackExchange.Redis` multiplexer instance. | Non-null (`ArgumentNullException`); 1-arg `AddRedisDistributedLock` resolves it from DI. | Resolved from DI *(1-arg overload)* |
| `options` / `configure` | `RedisLockOptions?` / `Action<RedisLockOptions>?` | Lease options (`KeyPrefix`, `DefaultExpiry`, `KeepaliveCadence`, `RetryInterval`). | `KeyPrefix` non-null (`"lock:"`), `DefaultExpiry >= 1ms` (`30s`), `KeepaliveCadence < DefaultExpiry` (`10s`). | `null` |
| `fencingToken` | `long?` | Optional caller-supplied fencing token on `RedisDistributedLockHandle`. | `RedisDistributedLockProvider` always leaves `FencingToken` as `null` by default. | `null` |

### 3. Returns
`IServiceCollection` from DI registration; `Task<Result<IDistributedLockHandle>>` / `Task<Result<IAsyncDisposable>>` from acquisition methods.

### 4. Exceptions & Failure Contracts
- Guard exceptions: `ArgumentNullException`, `ArgumentOutOfRangeException`.
- Expected `Error` failures: `LockAlreadyHeld`, `Timeout`, `Canceled`.

### 5. Remarks
Uses `SET key token NX PX` and atomic Lua compare-and-renew (`PEXPIRE`) / compare-and-delete (`DEL`) pinned to `CommandFlags.DemandMaster`. `RedisDistributedLockProvider` leaves `FencingToken` `null` by default. Partial AOT subject to upstream `StackExchange.Redis`.

### 6. Basic Example
```csharp
using System;
using EricksonLopez.DistributedLock.Redis;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

public static void RegisterRedis(IServiceCollection services, IConnectionMultiplexer multiplexer)
{
    services.AddRedisDistributedLock(multiplexer, opts =>
    {
        opts.KeyPrefix = "prod:locks:";
        opts.DefaultExpiry = TimeSpan.FromSeconds(30);
    });
}
```

### 7. Advanced Example
```csharp
using System;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterRedisFromDi(IServiceCollection services)
{
    // Resolves IConnectionMultiplexer from the service provider
    services.AddRedisDistributedLock(opts =>
    {
        opts.DefaultExpiry = TimeSpan.FromSeconds(45);
        opts.KeepaliveCadence = TimeSpan.FromSeconds(10);
        opts.MaxRetryInterval = TimeSpan.FromMilliseconds(500);
        opts.BackoffJitter = true;
    });
}
```

### 8. Best Practices
- Configure `KeepaliveCadence` strictly below `DefaultExpiry` (for example, 10s vs 30s) and link `HandleLostToken` in workers.

### 9. Performance Profile
Single-roundtrip `SET NX PX` on uncontended acquisition and atomic single-roundtrip Lua `DEL` on release.

### 10. Common Errors
- Setting `KeyPrefix = null` (throws `ArgumentNullException`) or `KeepaliveCadence >= DefaultExpiry` (throws `ArgumentOutOfRangeException`).

### 11. When to Use
Canonical choice for distributed microservices sharing Redis/Valkey without a shared RDBMS.

### 12. When NOT to Use
Do not rely on single-master Redis locks alone for financial invariants if async primary-to-replica failover without fencing tokens is unacceptable; validate fencing tokens in downstream ACID storage.
