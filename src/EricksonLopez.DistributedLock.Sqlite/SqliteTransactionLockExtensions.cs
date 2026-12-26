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
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Sqlite;

/// <summary>
/// Provides extension methods for acquiring transaction-bound SQLite locks within active database transactions.
/// </summary>
public static class SqliteTransactionLockExtensions
{
    /// <summary>
    /// Attempts to acquire an exclusive lock bound directly to an active <see cref="IDbTransaction"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a successful <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> (including a monotonic <see cref="IDistributedLockHandle.FencingToken"/>) if acquired;
    /// otherwise, an error result containing <see cref="DistributedLockErrors.LockAlreadyHeld"/> or <see cref="DistributedLockErrors.Canceled"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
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
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqliteDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var startTimestamp = Stopwatch.GetTimestamp();
        var result = await TryAcquireTransactionAttemptAsync(connection, transaction, resourceId, logger, cancellationToken).ConfigureAwait(false);
        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

        if (result.IsSuccess)
        {
            logger.LogInformation("Acquired transaction-scoped SQLite lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, SqliteDistributedLockProvider.ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, SqliteDistributedLockProvider.ProviderTag);
            return result;
        }

        var status = result.Error.Code == DistributedLockErrors.Canceled.Code ? DistributedLockMetrics.StatusCanceled : DistributedLockMetrics.StatusAlreadyHeld;
        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, status, SqliteDistributedLockProvider.ProviderTag);
        if (status != "canceled")
        {
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, status, elapsedMs, SqliteDistributedLockProvider.ProviderTag);
        }

        return result;
    }

    /// <summary>
    /// Acquires an exclusive lock bound directly to an active <see cref="IDbTransaction"/>, waiting until the lock is granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a successful <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired, or <see cref="DistributedLockErrors.Canceled"/> if canceled.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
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
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqliteDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var startTimestamp = Stopwatch.GetTimestamp();
        var currentDelayMs = 25.0;

        while (true)
        {
            if (transaction.Connection is null)
            {
                throw new InvalidOperationException("Transaction connection cannot be null.");
            }

            var attempt = await TryAcquireTransactionAttemptAsync(connection, transaction, resourceId, logger, cancellationToken).ConfigureAwait(false);
            if (attempt.IsSuccess)
            {
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                logger.LogInformation("Acquired blocking transaction-scoped SQLite lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, SqliteDistributedLockProvider.ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, SqliteDistributedLockProvider.ProviderTag);
                return attempt;
            }

            if (attempt.Error.Code == DistributedLockErrors.Canceled.Code)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqliteDistributedLockProvider.ProviderTag);
                return attempt;
            }

            var jitteredDelay = Math.Max(1.0, currentDelayMs * (0.75 + (Random.Shared.NextDouble() * 0.5)));
            currentDelayMs = Math.Min(currentDelayMs * 2.0, 250.0);

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(jitteredDelay), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqliteDistributedLockProvider.ProviderTag);
                return DistributedLockErrors.Canceled;
            }
        }
    }

    /// <summary>
    /// Attempts to acquire an exclusive lock bound directly to an active <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition error.</returns>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, cancellationToken);

    /// <summary>
    /// Acquires an exclusive lock bound directly to an active <see cref="DbTransaction"/>, waiting until the lock is granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition error.</returns>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, cancellationToken);

    private static async Task<Result<IDistributedLockHandle>> TryAcquireTransactionAttemptAsync(
        IDbConnection connection,
        IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var ownerId = Guid.CreateVersion7().ToString("N");

        const string upsertSql = """
            INSERT INTO __distributed_locks (resource_id, owner_id, acquired_at, expires_at, fencing_token)
            VALUES (
                @ResourceId,
                @OwnerId,
                strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec'),
                strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec', '+60.000 seconds'),
                0
            )
            ON CONFLICT(resource_id) DO UPDATE
            SET owner_id = excluded.owner_id,
                acquired_at = excluded.acquired_at,
                expires_at = excluded.expires_at
            WHERE __distributed_locks.expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec');
            """;

        const string sequenceSql =
            "INSERT INTO __distributed_lock_sequence (resource_id, acquired_at) VALUES (@ResourceId, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) RETURNING token;";

        const string updateFencingSql =
            "UPDATE __distributed_locks SET fencing_token = @FencingToken WHERE resource_id = @ResourceId AND owner_id = @OwnerId;";

        try
        {
            await SqliteDistributedLockProvider.ExecuteNonQueryInternalAsync(
                connection,
                transaction,
                SqliteDistributedLockProvider.UnifiedSchemaDdl,
                commandTimeoutSeconds: 30,
                configureParameters: null,
                cancellationToken).ConfigureAwait(false);

            if (connection is SqliteConnection realSqlite && transaction is SqliteTransaction realTx)
            {
                await SqliteDistributedLockProvider.EnsureFencingTokenColumnExistsAsync(realSqlite, realTx, cancellationToken).ConfigureAwait(false);
            }

            var rows = await SqliteDistributedLockProvider.ExecuteNonQueryInternalAsync(
                connection,
                transaction,
                upsertSql,
                commandTimeoutSeconds: 30,
                cmd =>
                {
                    SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", resourceId);
                    SqliteDistributedLockProvider.AddParameter(cmd, "@OwnerId", ownerId);
                },
                cancellationToken).ConfigureAwait(false);

            if (rows <= 0)
            {
                return DistributedLockErrors.LockAlreadyHeld;
            }

            var seqScalar = await SqliteDistributedLockProvider.ExecuteScalarInternalAsync(
                connection,
                transaction,
                sequenceSql,
                commandTimeoutSeconds: 30,
                cmd => SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", resourceId),
                cancellationToken).ConfigureAwait(false);

            var fencingToken = seqScalar is not null && !Convert.IsDBNull(seqScalar)
                ? Convert.ToInt64(seqScalar, CultureInfo.InvariantCulture)
                : 1L;

            await SqliteDistributedLockProvider.ExecuteNonQueryInternalAsync(
                connection,
                transaction,
                updateFencingSql,
                commandTimeoutSeconds: 30,
                cmd =>
                {
                    SqliteDistributedLockProvider.AddParameter(cmd, "@FencingToken", fencingToken);
                    SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", resourceId);
                    SqliteDistributedLockProvider.AddParameter(cmd, "@OwnerId", ownerId);
                },
                cancellationToken).ConfigureAwait(false);

            return Result<IDistributedLockHandle>.Success(
                new SqliteTransactionLockHandle(resourceId, connection, transaction, ownerId, fencingToken, logger));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return DistributedLockErrors.Canceled;
        }
        catch (SqliteException ex) when (ex.SqliteErrorCode is 19 or 5 or 6)
        {
            return DistributedLockErrors.LockAlreadyHeld;
        }
    }

    private sealed class SqliteTransactionLockHandle : IDistributedLockHandle
    {
        private readonly string _resourceId;
        private readonly IDbConnection _connection;
        private readonly IDbTransaction? _transaction;
        private readonly string _ownerId;
        private readonly long _fencingToken;
        private readonly ILogger _logger;
        private readonly long _holdStartTimestamp = Stopwatch.GetTimestamp();
        private int _isDisposed;

        public SqliteTransactionLockHandle(
            string resourceId,
            IDbConnection connection,
            IDbTransaction? transaction,
            string ownerId,
            long fencingToken,
            ILogger logger)
        {
            _resourceId = resourceId;
            LockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
            _connection = connection;
            _transaction = transaction;
            _ownerId = ownerId;
            _fencingToken = fencingToken;
            _logger = logger;
        }

        public string ResourceId => _resourceId;
        public long LockId { get; }
        public CancellationToken HandleLostToken => CancellationToken.None;
        public long? FencingToken => _fencingToken;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            {
                return;
            }

            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    var activeTransaction = _transaction?.Connection is not null ? _transaction : null;
                    await SqliteDistributedLockProvider.ExecuteNonQueryWithBusyRetryAsync(
                        _connection,
                        activeTransaction,
                        "DELETE FROM __distributed_locks WHERE resource_id = @ResourceId AND owner_id = @OwnerId;",
                        commandTimeoutSeconds: 30,
                        cmd =>
                        {
                            SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", _resourceId);
                            SqliteDistributedLockProvider.AddParameter(cmd, "@OwnerId", _ownerId);
                        },
                        CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing SQLite transaction lock for resource '{ResourceId}'.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeTransaction, Stopwatch.GetElapsedTime(_holdStartTimestamp).TotalMilliseconds, SqliteDistributedLockProvider.ProviderTag);
            }
        }
    }
}
