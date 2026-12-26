// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Oracle;

/// <summary>
/// Provides extension methods for acquiring Oracle <c>DBMS_LOCK</c> locks within active database transactions.
/// </summary>
/// <remarks>
/// Uses <c>DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS</c> so lock handle allocation never executes an implicit <c>COMMIT</c>
/// on the caller's active <see cref="IDbTransaction"/>.
/// </remarks>
public static class OracleTransactionLockExtensions
{
    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock on the specified Oracle transaction immediately.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if the lock was acquired;
    /// otherwise, a failure with <see cref="DistributedLockErrors.LockAlreadyHeld"/>, <see cref="DistributedLockErrors.DeadlockVictim"/>, or <see cref="DistributedLockErrors.Canceled"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or Oracle <c>DBMS_LOCK.REQUEST</c> returned a parameter or handle error.</exception>
    public static async Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);

        var connection = transaction.Connection ?? throw new InvalidOperationException("Transaction connection cannot be null.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, OracleDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockName = OracleDistributedLockProvider.NormalizeLockName(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            var status = await ExecuteTransactionRequestChunkAsync(connection, transaction, lockName, timeoutSeconds: 0, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (OracleDistributedLockProvider.IsAcquiredStatus(status))
            {
                logger.LogInformation("Acquired transaction-scoped Oracle lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, OracleDistributedLockProvider.ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, OracleDistributedLockProvider.ProviderTag);
                return Result<IDistributedLockHandle>.Success(OracleDistributedLockProvider.CreateTransactionLockHandle(resourceId));
            }

            var error = OracleDistributedLockProvider.MapFailureStatus(status, resourceId, isNonBlocking: true, out var metricStatus);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, OracleDistributedLockProvider.ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, elapsedMs, OracleDistributedLockProvider.ProviderTag);
            return error;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, OracleDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }
    }

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock on the specified Oracle transaction, blocking until granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, the acquisition error.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or Oracle <c>DBMS_LOCK.REQUEST</c> returned a parameter or handle error.</exception>
    public static async Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);

        var connection = transaction.Connection ?? throw new InvalidOperationException("Transaction connection cannot be null.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, OracleDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockName = OracleDistributedLockProvider.NormalizeLockName(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            while (true)
            {
                var chunkStart = Stopwatch.GetTimestamp();
                var status = await ExecuteTransactionRequestChunkAsync(connection, transaction, lockName, OracleDistributedLockProvider.MaxWaitSeconds, cancellationToken).ConfigureAwait(false);
                var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
                if (OracleDistributedLockProvider.IsAcquiredStatus(status))
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    logger.LogInformation("Acquired blocking transaction-scoped Oracle lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, OracleDistributedLockProvider.ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, OracleDistributedLockProvider.ProviderTag);
                    return Result<IDistributedLockHandle>.Success(OracleDistributedLockProvider.CreateTransactionLockHandle(resourceId));
                }

                if (status != 1 || chunkElapsed < TimeSpan.FromSeconds(OracleDistributedLockProvider.MaxWaitSeconds * 0.5))
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    var error = OracleDistributedLockProvider.MapFailureStatus(status, resourceId, isNonBlocking: false, out var metricStatus);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, OracleDistributedLockProvider.ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, elapsedMs, OracleDistributedLockProvider.ProviderTag);
                    return error;
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, OracleDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }
    }

    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock on the specified <see cref="DbTransaction"/> immediately.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, cancellationToken);

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock on the specified <see cref="DbTransaction"/>, blocking until granted.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, cancellationToken);

    private static async Task<int> ExecuteTransactionRequestChunkAsync(
        IDbConnection connection,
        IDbTransaction transaction,
        string lockName,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        var cmdTimeout = timeoutSeconds <= 0 ? 30 : timeoutSeconds + 15;

        if (connection is DbConnection dbConn && transaction is DbTransaction dbTran)
        {
            await using var cmd = dbConn.CreateCommand();
            cmd.Transaction = dbTran;
            cmd.CommandTimeout = cmdTimeout;
            if (timeoutSeconds == 0)
            {
                cmd.CommandText = """
                    DECLARE
                        v_handle VARCHAR2(128);
                    BEGIN
                        DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS(:LockName, v_handle);
                        :OutStatus := DBMS_LOCK.REQUEST(v_handle, 6, 0, TRUE);
                    END;
                    """;
            }
            else
            {
                cmd.CommandText = """
                    DECLARE
                        v_handle VARCHAR2(128);
                    BEGIN
                        DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS(:LockName, v_handle);
                        :OutStatus := DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, TRUE);
                    END;
                    """;
                var pTimeout = cmd.CreateParameter();
                pTimeout.ParameterName = "Timeout";
                pTimeout.Value = timeoutSeconds;
                cmd.Parameters.Add(pTimeout);
            }

            var pName = cmd.CreateParameter();
            pName.ParameterName = "LockName";
            pName.Value = lockName;
            cmd.Parameters.Add(pName);

            var pOutStatus = cmd.CreateParameter();
            pOutStatus.ParameterName = "OutStatus";
            pOutStatus.Direction = ParameterDirection.Output;
            pOutStatus.DbType = DbType.Int32;
            cmd.Parameters.Add(pOutStatus);

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return pOutStatus.Value is int s ? s : Convert.ToInt32(pOutStatus.Value, CultureInfo.InvariantCulture);
        }

        using var syncCmd = connection.CreateCommand();
        syncCmd.Transaction = transaction;
        syncCmd.CommandTimeout = cmdTimeout;
        if (timeoutSeconds == 0)
        {
            syncCmd.CommandText = """
                DECLARE
                    v_handle VARCHAR2(128);
                BEGIN
                    DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS(:LockName, v_handle);
                    :OutStatus := DBMS_LOCK.REQUEST(v_handle, 6, 0, TRUE);
                END;
                """;
        }
        else
        {
            syncCmd.CommandText = """
                DECLARE
                    v_handle VARCHAR2(128);
                BEGIN
                    DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS(:LockName, v_handle);
                    :OutStatus := DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, TRUE);
                END;
                """;
            var spTimeout = syncCmd.CreateParameter();
            spTimeout.ParameterName = "Timeout";
            spTimeout.Value = timeoutSeconds;
            syncCmd.Parameters.Add(spTimeout);
        }

        var spName = syncCmd.CreateParameter();
        spName.ParameterName = "LockName";
        spName.Value = lockName;
        syncCmd.Parameters.Add(spName);

        var spOutStatus = syncCmd.CreateParameter();
        spOutStatus.ParameterName = "OutStatus";
        spOutStatus.Direction = ParameterDirection.Output;
        spOutStatus.DbType = DbType.Int32;
        syncCmd.Parameters.Add(spOutStatus);

        syncCmd.ExecuteNonQuery();
        return spOutStatus.Value is int ss ? ss : Convert.ToInt32(spOutStatus.Value, CultureInfo.InvariantCulture);
    }
}
