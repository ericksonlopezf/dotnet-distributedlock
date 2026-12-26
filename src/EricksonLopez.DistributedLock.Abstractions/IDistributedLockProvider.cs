// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Result;

namespace EricksonLopez.DistributedLock.Abstractions;

/// <summary>
/// Defines a contract for coordinating distributed mutual exclusion across process boundaries.
/// </summary>
/// <remarks>
/// <para>
/// Preconditions: <c>resourceId</c> must be non-empty, non-whitespace, and at most
/// <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes; wait <see cref="TimeSpan"/> values must be
/// non-negative or <see cref="Timeout.InfiniteTimeSpan"/>; and the underlying provider connection/session or transaction must be healthy.
/// </para>
/// <para>
/// Consistency Boundary (ADR-061): Providers enforce pessimistic mutual exclusion scoped to the configured
/// locking engine (database primary, advisory lock namespace, or Redis primary master). Distributed locks do not replace
/// optimistic concurrency control (<c>EricksonLopez.Concurrency</c> CAS / RowVersion checks) on durable business state.
/// </para>
/// <para>
/// Failure Model: Expected contention, timeouts, cancellations, connection drops, and engine deadlocks are surfaced
/// explicitly via <see cref="Result{T}"/> using <see cref="DistributedLockErrors"/> rather than exception-driven control flow.
/// </para>
/// <para>
/// Lease and Time Semantics: Session and transaction locks remain active for the physical session or transaction
/// lifetime (optionally monitored via keepalive probes). Lease-backed providers (Redis, SQLite) enforce bounded TTL leases
/// with periodic keepalive renewal subject to clock drift and stop-the-world pauses.
/// </para>
/// <para>
/// Safety and Liveness: At most one live owner holds a given resource within the backend's consistency model;
/// consumers must honor <see cref="IDistributedLockHandle.HandleLostToken"/> and, where non-null, validate
/// <see cref="IDistributedLockHandle.FencingToken"/> atomically in downstream storage. Multi-resource acquisitions should use
/// <see cref="DistributedLockExtensions.AcquireAllAsync(IDistributedLockProvider, System.Collections.Generic.IEnumerable{string}, TimeSpan, CancellationToken)"/> for deterministic lexicographic ordering to prevent lock-order deadlocks.
/// </para>
/// </remarks>
public interface IDistributedLockProvider
{
    /// <summary>
    /// Attempts to acquire a distributed lock for the specified resource immediately without waiting.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IAsyncDisposable"/> handle if the lock was acquired;
    /// otherwise, a failure with <see cref="DistributedLockErrors.LockAlreadyHeld"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to acquire a distributed lock for the specified resource within a maximum duration.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IAsyncDisposable"/> handle if the lock was acquired;
    /// otherwise, a failure with <see cref="DistributedLockErrors.Timeout"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Acquires a distributed lock for the specified resource, blocking until the lock is granted.
    /// </summary>
    /// <remarks>
    /// The default interface implementation delegates to <see cref="TryAcquireAsync(string, TimeSpan, CancellationToken)"/>
    /// with <see cref="Timeout.InfiniteTimeSpan"/>. Concrete implementations may override this method
    /// to use native engine blocking primitives.
    /// </remarks>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        return TryAcquireAsync(resourceId, Timeout.InfiniteTimeSpan, cancellationToken);
    }

    /// <summary>
    /// Acquires a distributed lock for the specified resource, blocking until granted or timeout expires.
    /// </summary>
    /// <remarks>
    /// The default interface implementation delegates to <see cref="TryAcquireAsync(string, TimeSpan, CancellationToken)"/>.
    /// Concrete implementations may override this method to use provider-specific bounded-wait mechanisms.
    /// </remarks>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        return TryAcquireAsync(resourceId, timeout, cancellationToken);
    }

    /// <summary>
    /// Attempts to acquire a strongly typed distributed lock handle immediately without waiting.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var result = await TryAcquireAsync(resourceId, cancellationToken).ConfigureAwait(false);
        if (result.IsFailure)
        {
            return result.Error;
        }

        if (result.Value is IDistributedLockHandle typedHandle)
        {
            return Result<IDistributedLockHandle>.Success(typedHandle);
        }

        return Result<IDistributedLockHandle>.Success(new AsyncDisposableHandleAdapter(result.Value, resourceId));
    }

    /// <summary>
    /// Attempts to acquire a strongly typed distributed lock handle within a maximum duration.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var result = await TryAcquireAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        if (result.IsFailure)
        {
            return result.Error;
        }

        if (result.Value is IDistributedLockHandle typedHandle)
        {
            return Result<IDistributedLockHandle>.Success(typedHandle);
        }

        return Result<IDistributedLockHandle>.Success(new AsyncDisposableHandleAdapter(result.Value, resourceId));
    }

    /// <summary>
    /// Acquires a strongly typed distributed lock handle, blocking until the lock is granted.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    async Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var result = await AcquireAsync(resourceId, cancellationToken).ConfigureAwait(false);
        if (result.IsFailure)
        {
            return result.Error;
        }

        if (result.Value is IDistributedLockHandle typedHandle)
        {
            return Result<IDistributedLockHandle>.Success(typedHandle);
        }

        return Result<IDistributedLockHandle>.Success(new AsyncDisposableHandleAdapter(result.Value, resourceId));
    }

    /// <summary>
    /// Acquires a strongly typed distributed lock handle, blocking until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    async Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var result = await AcquireAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        if (result.IsFailure)
        {
            return result.Error;
        }

        if (result.Value is IDistributedLockHandle typedHandle)
        {
            return Result<IDistributedLockHandle>.Success(typedHandle);
        }

        return Result<IDistributedLockHandle>.Success(new AsyncDisposableHandleAdapter(result.Value, resourceId));
    }
}
