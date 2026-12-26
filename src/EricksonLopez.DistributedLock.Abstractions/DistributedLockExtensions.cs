// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Result;
using Result = EricksonLopez.Result.Result;

namespace EricksonLopez.DistributedLock.Abstractions;

/// <summary>
/// Provides extension methods and shared validation primitives for <see cref="IDistributedLockProvider"/>.
/// </summary>
public static class DistributedLockExtensions
{
    /// <summary>
    /// Specifies the maximum allowed UTF-8 byte length for a distributed lock resource identifier (16 KiB).
    /// </summary>
    public const int MaxResourceIdByteLength = 16_384;

    /// <summary>
    /// Validates that a resource identifier is non-null, not empty or white-space, and does not exceed <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.
    /// </summary>
    /// <param name="resourceId">The resource identifier to validate.</param>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white-space characters.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static void ValidateResourceId(string resourceId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceId);

        if (Encoding.UTF8.GetByteCount(resourceId) > MaxResourceIdByteLength)
        {
            throw new ArgumentOutOfRangeException(
                nameof(resourceId),
                $"Resource identifier exceeds the maximum allowed UTF-8 byte length of {MaxResourceIdByteLength}.");
        }
    }

    /// <summary>
    /// Validates that a lock acquisition timeout is either non-negative or <see cref="Timeout.InfiniteTimeSpan"/>.
    /// </summary>
    /// <param name="timeout">The timeout duration to validate.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    public static void ValidateTimeout(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeout),
                timeout,
                "Timeout must be non-negative or zero. Use Timeout.InfiniteTimeSpan for infinite waits.");
        }
    }

    /// <summary>
    /// Computes the canonical deterministic 64-bit lock identifier from the UTF-8 representation of <paramref name="resourceId"/>
    /// using the first 8 bytes of SHA-256 in little-endian byte order.
    /// </summary>
    /// <param name="resourceId">The non-null resource identifier string.</param>
    /// <returns>A deterministic 64-bit signed integer derived from <paramref name="resourceId"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    public static long ComputeDeterministicLockId(string resourceId)
    {
        ArgumentNullException.ThrowIfNull(resourceId);

        Span<byte> stackBuffer = stackalloc byte[256];
        byte[]? rented = null;
        var maxBytes = Encoding.UTF8.GetMaxByteCount(resourceId.Length);
        var buffer = maxBytes <= 256
            ? stackBuffer
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));

        try
        {
            var byteCount = Encoding.UTF8.GetBytes(resourceId.AsSpan(), buffer);
            Span<byte> hash = stackalloc byte[32];
            SHA256.HashData(buffer[..byteCount], hash);
            return BinaryPrimitives.ReadInt64LittleEndian(hash);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Executes an asynchronous action within the scope of an acquired distributed lock.
    /// </summary>
    /// <remarks>
    /// The lock handle is disposed upon completion. The delegate receives a token linked to <see cref="IDistributedLockHandle.HandleLostToken"/>.
    /// If <see cref="IDistributedLockHandle.HandleLostToken"/> triggers cancellation during execution, <see cref="DistributedLockErrors.LockLost"/> is returned.
    /// </remarks>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="action">The asynchronous operation to execute within the lock scope.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with <see langword="true"/> if the lock was acquired and the operation executed;
    /// otherwise, the acquisition, cancellation, or lock-loss error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="action"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static async Task<Result<bool>> ExecuteWithLockAsync(
        this IDistributedLockProvider provider,
        string resourceId,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(action);

        var acquireResult = await provider.TryAcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        if (acquireResult.IsFailure)
        {
            return Result<bool>.Failure(acquireResult.Error);
        }

        return await RunGuardedActionAsync(acquireResult.Value, action, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes an asynchronous function returning a value within the scope of an acquired distributed lock.
    /// </summary>
    /// <remarks>
    /// The lock handle is disposed upon completion. The delegate receives a token linked to <see cref="IDistributedLockHandle.HandleLostToken"/>.
    /// If <see cref="IDistributedLockHandle.HandleLostToken"/> triggers cancellation during execution, <see cref="DistributedLockErrors.LockLost"/> is returned.
    /// </remarks>
    /// <typeparam name="T">The type of the result produced by the action.</typeparam>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="action">The asynchronous function returning a value to execute within the lock scope.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with the value produced by the action if acquired; otherwise, the acquisition, cancellation, or lock-loss error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="action"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static async Task<Result<T>> ExecuteWithLockAsync<T>(
        this IDistributedLockProvider provider,
        string resourceId,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(action);

        var acquireResult = await provider.TryAcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        if (acquireResult.IsFailure)
        {
            return Result<T>.Failure(acquireResult.Error);
        }

        return await RunGuardedFuncAsync(acquireResult.Value, action, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes an asynchronous action within the scope of a distributed lock, waiting up to the specified timeout.
    /// </summary>
    /// <remarks>
    /// The lock handle is disposed upon completion. The delegate receives a token linked to <see cref="IDistributedLockHandle.HandleLostToken"/>.
    /// If <see cref="IDistributedLockHandle.HandleLostToken"/> triggers cancellation during execution, <see cref="DistributedLockErrors.LockLost"/> is returned.
    /// </remarks>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for lock acquisition.</param>
    /// <param name="action">The asynchronous operation to execute within the lock scope.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with <see langword="true"/> if the lock was acquired and the operation executed;
    /// otherwise, the acquisition, cancellation, or lock-loss error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="action"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is invalid or <paramref name="resourceId"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static async Task<Result<bool>> ExecuteWithLockAsync(
        this IDistributedLockProvider provider,
        string resourceId,
        TimeSpan timeout,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ValidateResourceId(resourceId);
        ValidateTimeout(timeout);
        ArgumentNullException.ThrowIfNull(action);

        var acquireResult = await provider.TryAcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        if (acquireResult.IsFailure)
        {
            return Result<bool>.Failure(acquireResult.Error);
        }

        return await RunGuardedActionAsync(acquireResult.Value, action, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes an asynchronous function returning a value within the scope of a distributed lock,
    /// waiting up to the specified timeout for acquisition.
    /// </summary>
    /// <remarks>
    /// The lock handle is disposed upon completion. The delegate receives a token linked to <see cref="IDistributedLockHandle.HandleLostToken"/>.
    /// If <see cref="IDistributedLockHandle.HandleLostToken"/> triggers cancellation during execution, <see cref="DistributedLockErrors.LockLost"/> is returned.
    /// </remarks>
    /// <typeparam name="T">The type of the result produced by the action.</typeparam>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for lock acquisition.</param>
    /// <param name="action">The asynchronous function returning a value to execute within the lock scope.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with the value produced by the action if the lock was acquired within the timeout;
    /// otherwise, the acquisition, cancellation, or lock-loss error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="action"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is invalid or <paramref name="resourceId"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static async Task<Result<T>> ExecuteWithLockAsync<T>(
        this IDistributedLockProvider provider,
        string resourceId,
        TimeSpan timeout,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ValidateResourceId(resourceId);
        ValidateTimeout(timeout);
        ArgumentNullException.ThrowIfNull(action);

        var acquireResult = await provider.TryAcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        if (acquireResult.IsFailure)
        {
            return Result<T>.Failure(acquireResult.Error);
        }

        return await RunGuardedFuncAsync(acquireResult.Value, action, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Acquires locks for multiple resources using deterministic canonical ordering (Ordinal) to prevent deadlocks.
    /// </summary>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceIds">The collection of resource identifiers to lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>
    /// A <see cref="Task{TResult}"/> representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with a composite <see cref="IDistributedLockHandle"/> representing all acquired resources, or a failure if any lock could not be acquired.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="resourceIds"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceIds"/> is empty or contains any <see langword="null"/>, empty, or white-space element.</exception>
    /// <exception cref="ArgumentOutOfRangeException">An element of <paramref name="resourceIds"/> exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireAllAsync(
        this IDistributedLockProvider provider,
        IEnumerable<string> resourceIds,
        CancellationToken cancellationToken = default)
    {
        return AcquireAllAsync(provider, resourceIds, Timeout.InfiniteTimeSpan, cancellationToken);
    }

    /// <summary>
    /// Acquires locks for multiple resources within a total maximum timeout budget using deterministic canonical ordering (Ordinal).
    /// </summary>
    /// <param name="provider">The distributed lock provider.</param>
    /// <param name="resourceIds">The collection of resource identifiers to lock.</param>
    /// <param name="timeout">The total maximum duration budget to acquire all requested locks.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>
    /// A <see cref="Task{TResult}"/> representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with a composite <see cref="IDistributedLockHandle"/> representing all acquired resources, or failure if any lock cannot be acquired within the budget.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> or <paramref name="resourceIds"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceIds"/> is empty or contains any <see langword="null"/>, empty, or white-space element.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is invalid or an element exceeds <see cref="MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static async Task<Result<IDistributedLockHandle>> AcquireAllAsync(
        this IDistributedLockProvider provider,
        IEnumerable<string> resourceIds,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(resourceIds);
        ValidateTimeout(timeout);

        var unique = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in resourceIds)
        {
            if (string.IsNullOrWhiteSpace(item))
            {
                throw new ArgumentException("Resource identifiers collection cannot contain null, empty, or white-space elements.", nameof(resourceIds));
            }

            ValidateResourceId(item);
            unique.Add(item);
        }

        if (unique.Count == 0)
        {
            throw new ArgumentException("At least one non-empty resource identifier must be provided.", nameof(resourceIds));
        }

        var canonical = new string[unique.Count];
        unique.CopyTo(canonical);
        Array.Sort(canonical, StringComparer.Ordinal);

        var acquiredHandles = new List<IDistributedLockHandle>(canonical.Length);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            for (var i = 0; i < canonical.Length; i++)
            {
                var resource = canonical[i];
                Result<IDistributedLockHandle> result;

                if (timeout == Timeout.InfiniteTimeSpan)
                {
                    result = await provider.AcquireHandleAsync(resource, cancellationToken).ConfigureAwait(false);
                }
                else if (timeout == TimeSpan.Zero)
                {
                    result = await provider.AcquireHandleAsync(resource, TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    var remaining = timeout - Stopwatch.GetElapsedTime(startTimestamp);
                    if (remaining <= TimeSpan.Zero)
                    {
                        await RollbackHandlesAsync(acquiredHandles).ConfigureAwait(false);
                        return Result<IDistributedLockHandle>.Failure(DistributedLockErrors.Timeout);
                    }

                    result = await provider.AcquireHandleAsync(resource, remaining, cancellationToken).ConfigureAwait(false);
                }

                if (result.IsFailure)
                {
                    await RollbackHandlesAsync(acquiredHandles).ConfigureAwait(false);
                    return Result<IDistributedLockHandle>.Failure(result.Error);
                }

                acquiredHandles.Add(result.Value);
            }

            return Result<IDistributedLockHandle>.Success(new CompositeDistributedLockHandle(canonical, acquiredHandles));
        }
        catch
        {
            await RollbackHandlesAsync(acquiredHandles).ConfigureAwait(false);
            throw;
        }
    }

    private static async Task<Result<bool>> RunGuardedActionAsync(
        IDistributedLockHandle handle,
        Func<CancellationToken, Task> action,
        CancellationToken cancellationToken)
    {
        await using (handle.ConfigureAwait(false))
        {
            try
            {
                if (!handle.HandleLostToken.CanBeCanceled)
                {
                    await action(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, handle.HandleLostToken);
                    await action(linkedCts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (handle.HandleLostToken.IsCancellationRequested || cancellationToken.IsCancellationRequested)
            {
                return handle.HandleLostToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested
                    ? Result<bool>.Failure(DistributedLockErrors.LockLost)
                    : Result<bool>.Failure(DistributedLockErrors.Canceled);
            }
        }

        return Result<bool>.Success(true);
    }

    private static async Task<Result<T>> RunGuardedFuncAsync<T>(
        IDistributedLockHandle handle,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken)
    {
        await using (handle.ConfigureAwait(false))
        {
            try
            {
                if (!handle.HandleLostToken.CanBeCanceled)
                {
                    var directValue = await action(cancellationToken).ConfigureAwait(false);
                    return Result<T>.Success(directValue);
                }
                else
                {
                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, handle.HandleLostToken);
                    var value = await action(linkedCts.Token).ConfigureAwait(false);
                    return Result<T>.Success(value);
                }
            }
            catch (OperationCanceledException) when (handle.HandleLostToken.IsCancellationRequested || cancellationToken.IsCancellationRequested)
            {
                return handle.HandleLostToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested
                    ? Result<T>.Failure(DistributedLockErrors.LockLost)
                    : Result<T>.Failure(DistributedLockErrors.Canceled);
            }
        }
    }

    private static async ValueTask RollbackHandlesAsync(List<IDistributedLockHandle> handles)
    {
        for (var i = handles.Count - 1; i >= 0; i--)
        {
            var handle = handles[i];
            try
            {
                await handle.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Suppress rollback errors so all previously acquired handles still release.
            }
        }
    }
}
