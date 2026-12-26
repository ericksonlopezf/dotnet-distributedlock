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

namespace EricksonLopez.DistributedLock.PostgreSql;

/// <summary>
/// Provides extension methods for acquiring transaction-bound PostgreSQL advisory locks attached to existing database transactions.
/// </summary>
/// <remarks>
/// Safe under PgBouncer <c>pool_mode = transaction</c>: <c>pg_try_advisory_xact_lock</c> binds lock ownership to the
/// ambient PostgreSQL transaction and releases automatically on <c>COMMIT</c> or <c>ROLLBACK</c>.
/// Disposing the returned handle on an active transaction is a safe no-op.
/// </remarks>
public static class PostgresTransactionLockExtensions
{
    private const string ProviderTag = "postgresql";

    /// <summary>
    /// Attempts to acquire a PostgreSQL advisory lock bound directly to an active database transaction.
    /// The lock is automatically released when the transaction is committed or rolled back.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a successful <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an error result containing
    /// <see cref="DistributedLockErrors.LockAlreadyHeld"/> or <see cref="DistributedLockErrors.Canceled"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException">The connection associated with <paramref name="transaction"/> is <see langword="null"/>.</exception>
    public static async Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);

        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction connection is null or closed.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockId = PostgresDistributedLockProvider.GenerateLockId(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            bool acquired;
            if (connection is DbConnection dbConn && transaction is DbTransaction dbTran)
            {
                await using var cmd = dbConn.CreateCommand();
                cmd.Transaction = dbTran;
                cmd.CommandText = "SELECT pg_try_advisory_xact_lock(@LockId);";
                var param = cmd.CreateParameter();
                param.ParameterName = "@LockId";
                param.Value = lockId;
                cmd.Parameters.Add(param);

                var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                acquired = scalar is true;
            }
            else
            {
                using var syncCmd = connection.CreateCommand();
                syncCmd.Transaction = transaction;
                syncCmd.CommandText = "SELECT pg_try_advisory_xact_lock(@LockId);";
                var syncParam = syncCmd.CreateParameter();
                syncParam.ParameterName = "@LockId";
                syncParam.Value = lockId;
                syncCmd.Parameters.Add(syncParam);

                if (syncCmd is DbCommand dbCmd)
                {
                    var scalar = await dbCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                    acquired = scalar is true;
                }
                else
                {
                    var syncScalar = await Task.Run(() => syncCmd.ExecuteScalar(), cancellationToken).ConfigureAwait(false);
                    acquired = syncScalar is true;
                }
            }

            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
            if (acquired)
            {
                logger.LogInformation("Successfully acquired transaction-bound advisory lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(new NoOpAsyncDisposable(resourceId, lockId));
            }

            logger.LogDebug("Transaction-bound advisory lock for resource '{ResourceId}' is currently held by another process.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
            return DistributedLockErrors.LockAlreadyHeld;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex) when (PostgresDistributedLockProvider.IsDeadlockException(ex))
        {
            logger.LogWarning(ex, "PostgreSQL transaction-bound advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
    }

    /// <summary>
    /// Acquires a PostgreSQL advisory lock bound directly to an active database transaction, waiting until the lock is granted.
    /// The lock is automatically released when the transaction is committed or rolled back.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a successful <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an error result containing
    /// <see cref="DistributedLockErrors.Canceled"/> or <see cref="DistributedLockErrors.DeadlockVictim"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException">The connection associated with <paramref name="transaction"/> is <see langword="null"/>.</exception>
    public static async Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);

        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction connection is null or closed.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockId = PostgresDistributedLockProvider.GenerateLockId(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            if (connection is DbConnection dbConn && transaction is DbTransaction dbTran)
            {
                await using var cmd = dbConn.CreateCommand();
                cmd.Transaction = dbTran;
                cmd.CommandText = "SELECT pg_advisory_xact_lock(@LockId);";
                var param = cmd.CreateParameter();
                param.ParameterName = "@LockId";
                param.Value = lockId;
                cmd.Parameters.Add(param);

                await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                using var syncCmd = connection.CreateCommand();
                syncCmd.Transaction = transaction;
                syncCmd.CommandText = "SELECT pg_advisory_xact_lock(@LockId);";
                var syncParam = syncCmd.CreateParameter();
                syncParam.ParameterName = "@LockId";
                syncParam.Value = lockId;
                syncCmd.Parameters.Add(syncParam);

                if (syncCmd is DbCommand dbCmd)
                {
                    await dbCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await Task.Run(() => syncCmd.ExecuteNonQuery(), cancellationToken).ConfigureAwait(false);
                }
            }

            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
            logger.LogInformation("Successfully acquired blocking transaction-bound advisory lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
            return Result<IDistributedLockHandle>.Success(new NoOpAsyncDisposable(resourceId, lockId));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex) when (PostgresDistributedLockProvider.IsDeadlockException(ex))
        {
            logger.LogWarning(ex, "PostgreSQL transaction-bound advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
    }
}
