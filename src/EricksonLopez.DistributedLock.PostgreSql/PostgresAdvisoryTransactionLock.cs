// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace EricksonLopez.DistributedLock.PostgreSql;

/// <summary>
/// Provides connection-pool-safe, transaction-scoped PostgreSQL advisory locks (<c>pg_try_advisory_xact_lock</c> and <c>pg_advisory_xact_lock</c>)
/// bound strictly to an existing <see cref="DbConnection"/> and <see cref="DbTransaction"/> without opening secondary connections or leaking session locks.
/// </summary>
/// <remarks>
/// <para>
/// Designed specifically for PgBouncer <c>pool_mode = transaction</c> and Outbox/Inbox persistence transactions where lock lifetime
/// must coincide atomically with the caller's database transaction (<c>COMMIT</c> / <c>ROLLBACK</c>).
/// PostgreSQL advisory locks are isolated to the primary instance and do not produce monotonic fencing tokens (<c>FencingToken</c> is <see langword="null"/>).
/// </para>
/// </remarks>
public static class PostgresAdvisoryTransactionLock
{
    private const string ProviderTag = "postgresql";

    /// <summary>
    /// Computes a deterministic 64-bit signed advisory lock key from <paramref name="resourceKey"/> using the first 8 little-endian bytes of SHA-256,
    /// matching <see cref="PostgresDistributedLockProvider.GenerateLockId(string)"/> bit-for-bit so session and transaction locks exclude one another.
    /// </summary>
    /// <param name="resourceKey">The non-empty logical lock resource key.</param>
    /// <returns>The deterministic 64-bit PostgreSQL advisory lock key.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceKey"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceKey"/> is empty or white-space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceKey"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static long ComputeLockKey(string resourceKey)
    {
        DistributedLockExtensions.ValidateResourceId(resourceKey);
        return DistributedLockExtensions.ComputeDeterministicLockId(resourceKey);
    }

    /// <summary>
    /// Attempts a non-blocking <c>pg_try_advisory_xact_lock(@LockId)</c> on <paramref name="connection"/> inside <paramref name="transaction"/>.
    /// The lock is automatically released by PostgreSQL when <paramref name="transaction"/> commits or rolls back.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Important caller contract: Unlike <see cref="TryAcquireHandleAsync"/> and
    /// <see cref="PostgresTransactionLockExtensions.TryAcquireInTransactionAsync"/>, this low-level method returns
    /// <c>Result&lt;bool&gt;</c> where contention produces <c>IsSuccess == true</c> with <c>Value == false</c>.
    /// Callers must verify <c>result.IsSuccess &amp;&amp; result.Value</c> before entering the critical section,
    /// or prefer <see cref="TryAcquireHandleAsync"/> which returns <see cref="DistributedLockErrors.LockAlreadyHeld"/> as a failure.
    /// </para>
    /// </remarks>
    /// <param name="connection">The open database connection.</param>
    /// <param name="transaction">The mandatory active transaction owning the lock.</param>
    /// <param name="resourceKey">The logical resource key to lock.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns><c>Result.Success(true)</c> when acquired, <c>Result.Success(false)</c> when held by another session/transaction, or an error on deadlock/cancellation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="transaction"/>, or <paramref name="resourceKey"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceKey"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceKey"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has already completed or does not belong to <paramref name="connection"/>.</exception>
    public static async Task<Result<bool>> TryAcquireAsync(
        DbConnection connection,
        DbTransaction transaction,
        string resourceKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceKey);

        if (transaction.Connection is null)
        {
            throw new InvalidOperationException("The provided DbTransaction has already been committed, rolled back, or disposed.");
        }

        if (!ReferenceEquals(transaction.Connection, connection))
        {
            throw new InvalidOperationException("The provided DbTransaction does not belong to the provided DbConnection.");
        }

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceKey, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockId = ComputeLockKey(resourceKey);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            await using var cmd = connection.CreateCommand();
            cmd.Transaction = transaction;
            cmd.CommandText = "SELECT pg_try_advisory_xact_lock(@LockId);";
            var param = cmd.CreateParameter();
            param.ParameterName = "@LockId";
            param.DbType = DbType.Int64;
            param.Value = lockId;
            cmd.Parameters.Add(param);

            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            var acquired = scalar is true;
            var status = acquired ? DistributedLockMetrics.StatusAcquired : DistributedLockMetrics.StatusAlreadyHeld;
            DistributedLockMetrics.RecordAcquisition(resourceKey, DistributedLockMetrics.LockTypeTransaction, status, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceKey, DistributedLockMetrics.LockTypeTransaction, status, Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds, ProviderTag);
            return Result<bool>.Success(acquired);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceKey, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex) when (PostgresDistributedLockProvider.IsDeadlockException(ex))
        {
            DistributedLockMetrics.RecordAcquisition(resourceKey, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
    }

    /// <summary>
    /// Acquires a transaction-bound advisory lock handle delegating to <see cref="PostgresTransactionLockExtensions.TryAcquireInTransactionAsync"/>.
    /// </summary>
    /// <param name="transaction">The active transaction owning the lock.</param>
    /// <param name="resourceKey">The logical resource key to lock.</param>
    /// <param name="logger">Optional diagnostic logger.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-scoped lock handle, or <see cref="DistributedLockErrors.LockAlreadyHeld"/> on contention.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="resourceKey"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceKey"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceKey"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException">The connection associated with <paramref name="transaction"/> is <see langword="null"/>.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        DbTransaction transaction,
        string resourceKey,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        transaction.TryAcquireInTransactionAsync(resourceKey, logger ?? NullLogger.Instance, cancellationToken);
}
