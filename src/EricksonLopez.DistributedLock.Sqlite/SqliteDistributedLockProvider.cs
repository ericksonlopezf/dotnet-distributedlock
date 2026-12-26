// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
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
using Microsoft.Extensions.Options;

namespace EricksonLopez.DistributedLock.Sqlite;

/// <summary>
/// Provides distributed locking capabilities backed by a local SQLite database lock table with atomic monotonic fencing tokens.
/// </summary>
/// <remarks>
/// <para>
/// Consistency Boundary and Monotonic Fencing: Ownership leases are persisted transactionally in the SQLite
/// <c>__distributed_locks</c> table and paired with a strictly monotonic 64-bit <see cref="IDistributedLockHandle.FencingToken"/>
/// generated from <c>__distributed_lock_sequence</c>.
/// </para>
/// <para>
/// Local Filesystem Requirement: SQLite relies on OS-level POSIX <c>fcntl</c> / Windows <c>LockFileEx</c> locking.
/// Never place the SQLite lock database on network filesystems such as NFS, SMB/CIFS, or Azure Files where advisory byte-range
/// locks are non-coherent and can cause <c>SQLITE_CORRUPT</c> or silent split-brain lock acquisition.
/// </para>
/// <para>
/// Wall-Clock Lease Notice and Keepalive: Lease expiration timestamps use UTC ISO-8601 millisecond strings evaluated by SQLite
/// (<c>strftime('%Y-%m-%dT%H:%M:%fZ', 'now')</c>) and are periodically renewed when <see cref="SqliteLockOptions.KeepaliveCadence"/>
/// is configured. Large backward or forward OS wall-clock jumps can extend or shorten active leases; validate
/// <see cref="IDistributedLockHandle.FencingToken"/> atomically in downstream storage and link work to <see cref="IDistributedLockHandle.HandleLostToken"/>.
/// </para>
/// </remarks>
public sealed class SqliteDistributedLockProvider : IDistributedLockProvider, IDisposable
{
    internal const string ProviderTag = "sqlite";

    internal const string UnifiedSchemaDdl = """
        CREATE TABLE IF NOT EXISTS __distributed_locks (
            resource_id TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL,
            expires_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec', '+60.000 seconds')),
            fencing_token INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS __distributed_lock_sequence (
            token INTEGER PRIMARY KEY AUTOINCREMENT,
            resource_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        );
        """;

    private readonly IDbConnection? _connection;
    private readonly Func<DbConnection>? _connectionFactory;
    private readonly ILogger<SqliteDistributedLockProvider> _logger;
    private readonly SqliteLockOptions _options;
    private readonly SemaphoreSlim _initLock = new(1, 1);
    private readonly ConcurrentDictionary<string, byte> _initializedDataSources = new(StringComparer.Ordinal);
    private int _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDistributedLockProvider"/> class using an existing database connection.
    /// </summary>
    /// <param name="connection">The database connection used to manage lock records.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqliteDistributedLockProvider(
        IDbConnection connection,
        ILogger<SqliteDistributedLockProvider> logger,
        SqliteLockOptions? options = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new SqliteLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDistributedLockProvider"/> class using a connection factory delegate.
    /// </summary>
    /// <param name="connectionFactory">The factory delegate that creates new database connections.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqliteDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<SqliteDistributedLockProvider> logger,
        SqliteLockOptions? options = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new SqliteLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDistributedLockProvider"/> class configured via <see cref="IOptions{TOptions}"/>.
    /// </summary>
    /// <param name="connectionFactory">The factory delegate that creates new database connections.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The options accessor containing provider configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqliteDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<SqliteDistributedLockProvider> logger,
        IOptions<SqliteLockOptions> options)
        : this(connectionFactory, logger, options?.Value)
    {
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <summary>
    /// Acquires a distributed lock for the specified resource, waiting until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty, whitespace, or exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        DistributedLockExtensions.ValidateResourceId(resourceId);

        var scopeTag = _connectionFactory is not null ? DistributedLockMetrics.LockTypeSession : DistributedLockMetrics.LockTypeAmbient;
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var ownerId = Guid.CreateVersion7().ToString("N");
        var startTimestamp = Stopwatch.GetTimestamp();

        if (_connectionFactory is not null)
        {
            var connection = _connectionFactory();
            var ownershipTransferred = false;
            try
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                }

                await EnsureTableCreatedAsync(connection, cancellationToken).ConfigureAwait(false);
                var (acquired, fencingToken) = await ExecuteTryInsertLockWithRecoveryAsync(connection, resourceId, ownerId, cancellationToken).ConfigureAwait(false);
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

                if (acquired)
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired SQLite lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(CreateDedicatedHandle(connection, resourceId, ownerId, fencingToken));
                }

                _logger.LogDebug("SQLite lock for resource '{ResourceId}' is currently held.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
                return DistributedLockErrors.LockAlreadyHeld;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring SQLite lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
                throw;
            }
            finally
            {
                if (!ownershipTransferred)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        try
        {
            await EnsureTableCreatedAsync(_connection!, cancellationToken).ConfigureAwait(false);
            var (acquired, fencingToken) = await ExecuteTryInsertLockWithRecoveryAsync(_connection!, resourceId, ownerId, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (acquired)
            {
                _logger.LogInformation("Successfully acquired SQLite ambient lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(
                    new SqliteAmbientLockHandle(
                        resourceId,
                        _connection!,
                        ownerId,
                        _logger,
                        _options.CommandTimeoutSeconds,
                        fencingToken));
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
            return DistributedLockErrors.LockAlreadyHeld;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error acquiring SQLite ambient lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(timeout);

        return PollAcquireAsync(resourceId, timeout, cancellationToken);
    }

    /// <inheritdoc />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        DistributedLockExtensions.ValidateResourceId(resourceId);
        return PollAcquireAsync(resourceId, Timeout.InfiniteTimeSpan, cancellationToken);
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    /// <exception cref="ObjectDisposedException">This provider instance has been disposed.</exception>
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        => TryAcquireHandleAsync(resourceId, timeout, cancellationToken);

    /// <summary>
    /// Releases the internal initialization semaphore and marks this provider instance as disposed.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls do nothing.
    /// Does not dispose externally supplied database connections or transaction contexts.
    /// </remarks>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _initLock.Dispose();
        }
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
    }

    private SqliteDistributedLockHandle CreateDedicatedHandle(DbConnection connection, string resourceId, string ownerId, long? fencingToken)
    {
        var effectiveCadence = _options.KeepaliveCadence;
        if (effectiveCadence.HasValue && effectiveCadence.Value >= _options.LockTtl)
        {
            effectiveCadence = TimeSpan.FromTicks(_options.LockTtl.Ticks / 3);
        }

        return new SqliteDistributedLockHandle(
            connection,
            resourceId,
            ownerId,
            _logger,
            _options.LockTtl,
            effectiveCadence,
            _options.CommandTimeoutSeconds,
            fencingToken);
    }

    private async Task<Result<IDistributedLockHandle>> PollAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        var scopeTag = _connectionFactory is not null ? DistributedLockMetrics.LockTypeSession : DistributedLockMetrics.LockTypeAmbient;
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var isBounded = timeout != Timeout.InfiniteTimeSpan;
        var startTimestamp = Stopwatch.GetTimestamp();
        var currentIntervalMs = _options.RetryInterval > TimeSpan.Zero
            ? _options.RetryInterval.TotalMilliseconds
            : 50.0;
        var maxIntervalMs = Math.Max(currentIntervalMs, _options.MaxRetryInterval.TotalMilliseconds);
        var ownerId = Guid.CreateVersion7().ToString("N");

        using var deadlineCts = isBounded ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken) : null;
        if (isBounded && timeout > TimeSpan.Zero && timeout <= TimeSpan.FromMilliseconds(int.MaxValue))
        {
            deadlineCts!.CancelAfter(timeout);
        }

        var attemptToken = deadlineCts?.Token ?? cancellationToken;

        if (_connectionFactory is not null)
        {
            var connection = _connectionFactory();
            var ownershipTransferred = false;
            try
            {
                do
                {
                    if (connection.State != ConnectionState.Open)
                    {
                        await connection.OpenAsync(attemptToken).ConfigureAwait(false);
                    }

                    await EnsureTableCreatedAsync(connection, attemptToken).ConfigureAwait(false);
                    var (acquired, fencingToken) = await ExecuteTryInsertLockWithRecoveryAsync(connection, resourceId, ownerId, attemptToken).ConfigureAwait(false);

                    if (acquired)
                    {
                        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                        ownershipTransferred = true;
                        _logger.LogInformation("Successfully acquired SQLite lock for resource '{ResourceId}'.", resourceId);
                        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                        return Result<IDistributedLockHandle>.Success(CreateDedicatedHandle(connection, resourceId, ownerId, fencingToken));
                    }

                    var delay = ComputeNextBackoffDelay(ref currentIntervalMs, maxIntervalMs, isBounded ? timeout - Stopwatch.GetElapsedTime(startTimestamp) : Timeout.InfiniteTimeSpan);
                    if (delay <= TimeSpan.Zero)
                    {
                        break;
                    }

                    await Task.Delay(delay, attemptToken).ConfigureAwait(false);
                }
                while (true);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (OperationCanceledException) when (deadlineCts?.IsCancellationRequested == true)
            {
                // Bounded timeout deadline elapsed.
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring SQLite lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
                throw;
            }
            finally
            {
                if (!ownershipTransferred)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds, ProviderTag);
            return DistributedLockErrors.Timeout;
        }

        try
        {
            do
            {
                await EnsureTableCreatedAsync(_connection!, attemptToken).ConfigureAwait(false);
                var (acquired, fencingToken) = await ExecuteTryInsertLockWithRecoveryAsync(_connection!, resourceId, ownerId, attemptToken).ConfigureAwait(false);

                if (acquired)
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    _logger.LogInformation("Successfully acquired SQLite ambient lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new SqliteAmbientLockHandle(
                            resourceId,
                            _connection!,
                            ownerId,
                            _logger,
                            _options.CommandTimeoutSeconds,
                            fencingToken));
                }

                var delay = ComputeNextBackoffDelay(ref currentIntervalMs, maxIntervalMs, isBounded ? timeout - Stopwatch.GetElapsedTime(startTimestamp) : Timeout.InfiniteTimeSpan);
                if (delay <= TimeSpan.Zero)
                {
                    break;
                }

                await Task.Delay(delay, attemptToken).ConfigureAwait(false);
            }
            while (true);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (OperationCanceledException) when (deadlineCts?.IsCancellationRequested == true)
        {
            // Bounded timeout deadline elapsed.
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error acquiring SQLite ambient lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }

        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, ProviderTag);
        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds, ProviderTag);
        return DistributedLockErrors.Timeout;
    }

    private TimeSpan ComputeNextBackoffDelay(ref double currentIntervalMs, double maxIntervalMs, TimeSpan remaining)
    {
        var delayMs = currentIntervalMs;
        if (_options.BackoffJitter)
        {
            delayMs *= 0.75 + (Random.Shared.NextDouble() * 0.5);
        }

        delayMs = Math.Max(1.0, delayMs);
        currentIntervalMs = Math.Min(currentIntervalMs * 2.0, maxIntervalMs);

        if (remaining != Timeout.InfiniteTimeSpan)
        {
            if (remaining <= TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            delayMs = Math.Min(delayMs, remaining.TotalMilliseconds);
        }

        return TimeSpan.FromMilliseconds(delayMs);
    }

    private static string GetDataSourceCacheKey(IDbConnection connection)
        => connection.ConnectionString ?? string.Empty;

    private async Task EnsureTableCreatedAsync(IDbConnection connection, CancellationToken cancellationToken)
    {
        if (connection is SqliteConnection sqliteConn)
        {
            await ConfigureSqliteSessionPragmasAsync(sqliteConn, cancellationToken).ConfigureAwait(false);
        }

        var cacheKey = GetDataSourceCacheKey(connection);
        if (_initializedDataSources.ContainsKey(cacheKey))
        {
            return;
        }

        await _initLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initializedDataSources.ContainsKey(cacheKey))
            {
                return;
            }

            try
            {
                await ExecuteNonQueryInternalAsync(connection, transaction: null, UnifiedSchemaDdl, _options.CommandTimeoutSeconds, configureParameters: null, cancellationToken).ConfigureAwait(false);

                if (connection is SqliteConnection realSqlite)
                {
                    await EnsureFencingTokenColumnExistsAsync(realSqlite, transaction: null, cancellationToken).ConfigureAwait(false);
                }

                _initializedDataSources.TryAdd(cacheKey, 1);
            }
            catch (SqliteException ex) when (ex.SqliteErrorCode is 5 or 6)
            {
                var exists = await ExecuteScalarInternalAsync(
                    connection,
                    transaction: null,
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='__distributed_locks';",
                    _options.CommandTimeoutSeconds,
                    configureParameters: null,
                    cancellationToken).ConfigureAwait(false);

                if (exists is not null)
                {
                    _initializedDataSources.TryAdd(cacheKey, 1);
                }
            }
        }
        finally
        {
            _initLock.Release();
        }
    }

    internal static async Task ConfigureSqliteSessionPragmasAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        await using var pragmaCmd = connection.CreateCommand();
        pragmaCmd.CommandText = "PRAGMA busy_timeout = 1000;";
        await pragmaCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task EnsureFencingTokenColumnExistsAsync(
        SqliteConnection connection,
        SqliteTransaction? transaction,
        CancellationToken cancellationToken)
    {
        await using (var infoCmd = connection.CreateCommand())
        {
            infoCmd.Transaction = transaction;
            infoCmd.CommandText = "PRAGMA table_info(__distributed_locks);";
            await using var reader = await infoCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (string.Equals(reader.GetString(1), "fencing_token", StringComparison.OrdinalIgnoreCase))
                {
                    return;
                }
            }
        }

        await using var alterCmd = connection.CreateCommand();
        alterCmd.Transaction = transaction;
        alterCmd.CommandText = "ALTER TABLE __distributed_locks ADD COLUMN fencing_token INTEGER NOT NULL DEFAULT 0;";
        await alterCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<(bool Acquired, long? FencingToken)> ExecuteTryInsertLockWithRecoveryAsync(
        IDbConnection connection,
        string resourceId,
        string ownerId,
        CancellationToken cancellationToken)
    {
        const int maxBusyAttempts = 5;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await ExecuteTryInsertLockAtomicAsync(connection, resourceId, ownerId, cancellationToken).ConfigureAwait(false);
            }
            catch (SqliteException ex) when (ex.SqliteErrorCode == 1 && ex.Message.Contains("no such table", StringComparison.OrdinalIgnoreCase) && attempt == 1)
            {
                // Underlying database file was recreated at the same path; invalidate DDL cache and re-initialize once.
                _initializedDataSources.TryRemove(GetDataSourceCacheKey(connection), out _);
                await EnsureTableCreatedAsync(connection, cancellationToken).ConfigureAwait(false);
            }
            catch (SqliteException ex) when (ex.SqliteErrorCode is 5 or 6 && attempt < maxBusyAttempts)
            {
                // Transient SQLITE_BUSY / SQLITE_LOCKED on shared database file; retry briefly with jitter before treating as contended.
                var jitterMs = Random.Shared.Next(4, 18);
                await Task.Delay(jitterMs, cancellationToken).ConfigureAwait(false);
            }
            catch (SqliteException ex) when (ex.SqliteErrorCode is 19 or 5 or 6)
            {
                return (false, null);
            }
        }
    }

    private async Task<(bool Acquired, long? FencingToken)> ExecuteTryInsertLockAtomicAsync(
        IDbConnection connection,
        string resourceId,
        string ownerId,
        CancellationToken cancellationToken)
    {
        var ttlSecondsFormatted = Math.Max(0.001, _options.LockTtl.TotalMilliseconds / 1000.0).ToString("F3", CultureInfo.InvariantCulture);

        const string upsertSql = """
            INSERT INTO __distributed_locks (resource_id, owner_id, acquired_at, expires_at, fencing_token)
            VALUES (
                @ResourceId,
                @OwnerId,
                strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec'),
                strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec', '+' || @TtlSeconds || ' seconds'),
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

        // Real Microsoft.Data.Sqlite connection: fast read-only TTAS pre-check avoids futile write-lock contention under heavy polling,
        // followed by atomic BEGIN IMMEDIATE wrapping upsert + monotonic sequence + fencing update + opportunistic GC.
        if (connection is SqliteConnection sqliteConnection)
        {
            var activeHolder = await ExecuteScalarInternalAsync(
                sqliteConnection,
                transaction: null,
                "SELECT 1 FROM __distributed_locks WHERE resource_id = @ResourceId AND expires_at > strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec');",
                _options.CommandTimeoutSeconds,
                cmd => AddParameter(cmd, "@ResourceId", resourceId),
                cancellationToken).ConfigureAwait(false);

            if (activeHolder is not null)
            {
                return (false, null);
            }

            await ExecuteRawSqliteStatementAsync(sqliteConnection, "BEGIN IMMEDIATE;", _options.CommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
            var committed = false;
            try
            {
                var rowsAffected = await ExecuteNonQueryInternalAsync(
                    sqliteConnection,
                    transaction: null,
                    upsertSql,
                    _options.CommandTimeoutSeconds,
                    cmd =>
                    {
                        AddParameter(cmd, "@ResourceId", resourceId);
                        AddParameter(cmd, "@OwnerId", ownerId);
                        AddParameter(cmd, "@TtlSeconds", ttlSecondsFormatted);
                    },
                    cancellationToken).ConfigureAwait(false);

                if (rowsAffected <= 0)
                {
                    await TryRollbackSqliteAsync(sqliteConnection).ConfigureAwait(false);
                    return (false, null);
                }

                var scalarResult = await ExecuteScalarInternalAsync(
                    sqliteConnection,
                    transaction: null,
                    sequenceSql,
                    _options.CommandTimeoutSeconds,
                    cmd => AddParameter(cmd, "@ResourceId", resourceId),
                    cancellationToken).ConfigureAwait(false);

                if (scalarResult is null || Convert.IsDBNull(scalarResult))
                {
                    throw new InvalidOperationException("SQLite sequence table failed to generate a monotonic fencing token.");
                }

                var token = Convert.ToInt64(scalarResult, CultureInfo.InvariantCulture);

                await ExecuteNonQueryInternalAsync(
                    sqliteConnection,
                    transaction: null,
                    updateFencingSql,
                    _options.CommandTimeoutSeconds,
                    cmd =>
                    {
                        AddParameter(cmd, "@FencingToken", token);
                        AddParameter(cmd, "@ResourceId", resourceId);
                        AddParameter(cmd, "@OwnerId", ownerId);
                    },
                    cancellationToken).ConfigureAwait(false);

                if (token % 32 == 0)
                {
                    await ExecuteNonQueryInternalAsync(
                        sqliteConnection,
                        transaction: null,
                        "DELETE FROM __distributed_locks WHERE resource_id != @ResourceId AND expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec');",
                        _options.CommandTimeoutSeconds,
                        cmd => AddParameter(cmd, "@ResourceId", resourceId),
                        cancellationToken).ConfigureAwait(false);
                }

                if (token > 100)
                {
                    await ExecuteNonQueryInternalAsync(
                        sqliteConnection,
                        transaction: null,
                        "DELETE FROM __distributed_lock_sequence WHERE token < @Threshold;",
                        _options.CommandTimeoutSeconds,
                        cmd => AddParameter(cmd, "@Threshold", token - 100),
                        cancellationToken).ConfigureAwait(false);
                }

                await ExecuteRawSqliteStatementAsync(sqliteConnection, "COMMIT;", _options.CommandTimeoutSeconds, CancellationToken.None).ConfigureAwait(false);
                committed = true;
                return (true, token);
            }
            finally
            {
                if (!committed)
                {
                    await TryRollbackSqliteAsync(sqliteConnection).ConfigureAwait(false);
                }
            }
        }

        // Generic DbConnection / IDbConnection test double or decorator path
        using var tx = connection.BeginTransaction();
        var txCommitted = false;
        try
        {
            var rowsAffected = await ExecuteNonQueryInternalAsync(
                connection,
                tx,
                upsertSql,
                _options.CommandTimeoutSeconds,
                cmd =>
                {
                    AddParameter(cmd, "@ResourceId", resourceId);
                    AddParameter(cmd, "@OwnerId", ownerId);
                    AddParameter(cmd, "@TtlSeconds", ttlSecondsFormatted);
                },
                cancellationToken).ConfigureAwait(false);

            if (rowsAffected <= 0)
            {
                tx.Rollback();
                txCommitted = true;
                return (false, null);
            }

            var scalarResult = await ExecuteScalarInternalAsync(
                connection,
                tx,
                sequenceSql,
                _options.CommandTimeoutSeconds,
                cmd => AddParameter(cmd, "@ResourceId", resourceId),
                cancellationToken).ConfigureAwait(false);

            var fencingToken = scalarResult is not null && !Convert.IsDBNull(scalarResult)
                ? Convert.ToInt64(scalarResult, CultureInfo.InvariantCulture)
                : 1L;

            await ExecuteNonQueryInternalAsync(
                connection,
                tx,
                updateFencingSql,
                _options.CommandTimeoutSeconds,
                cmd =>
                {
                    AddParameter(cmd, "@FencingToken", fencingToken);
                    AddParameter(cmd, "@ResourceId", resourceId);
                    AddParameter(cmd, "@OwnerId", ownerId);
                },
                cancellationToken).ConfigureAwait(false);

            if (fencingToken > 100)
            {
                await ExecuteNonQueryInternalAsync(
                    connection,
                    tx,
                    "DELETE FROM __distributed_lock_sequence WHERE token < @Threshold;",
                    _options.CommandTimeoutSeconds,
                    cmd => AddParameter(cmd, "@Threshold", fencingToken - 100),
                    cancellationToken).ConfigureAwait(false);
            }

            tx.Commit();
            txCommitted = true;
            return (true, fencingToken);
        }
        finally
        {
            if (!txCommitted)
            {
                try
                {
                    tx.Rollback();
                }
                catch
                {
                    // Ignore secondary rollback error during fault unwind.
                }
            }
        }
    }

    private static async Task ExecuteRawSqliteStatementAsync(
        SqliteConnection connection,
        string sql,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.CommandTimeout = commandTimeoutSeconds;
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async ValueTask TryRollbackSqliteAsync(SqliteConnection connection)
    {
        try
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "ROLLBACK;";
            await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore rollback errors if transaction already aborted by SQLite engine.
        }
    }

    internal static void AddParameter(IDbCommand command, string name, object value)
    {
        var p = command.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        command.Parameters.Add(p);
    }

    internal static async Task<int> ExecuteNonQueryWithBusyRetryAsync(
        IDbConnection connection,
        IDbTransaction? transaction,
        string sql,
        int commandTimeoutSeconds,
        Action<IDbCommand>? configureParameters,
        CancellationToken cancellationToken)
    {
        const int maxBusyAttempts = 8;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await ExecuteNonQueryInternalAsync(
                    connection,
                    transaction,
                    sql,
                    commandTimeoutSeconds,
                    configureParameters,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (SqliteException ex) when (ex.SqliteErrorCode is 5 or 6 && attempt < maxBusyAttempts)
            {
                await Task.Delay(Random.Shared.Next(2, 14), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    internal static async Task<int> ExecuteNonQueryInternalAsync(
        IDbConnection connection,
        IDbTransaction? transaction,
        string sql,
        int commandTimeoutSeconds,
        Action<IDbCommand>? configureParameters,
        CancellationToken cancellationToken)
    {
        if (connection is DbConnection dbConn && (transaction is null || transaction is DbTransaction))
        {
            await using var cmd = dbConn.CreateCommand();
            if (transaction is DbTransaction dbTx)
            {
                cmd.Transaction = dbTx;
            }

            cmd.CommandText = sql;
            cmd.CommandTimeout = commandTimeoutSeconds;
            configureParameters?.Invoke(cmd);
            return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        using var syncCmd = connection.CreateCommand();
        if (transaction is not null)
        {
            syncCmd.Transaction = transaction;
        }

        syncCmd.CommandText = sql;
        syncCmd.CommandTimeout = commandTimeoutSeconds;
        configureParameters?.Invoke(syncCmd);
        return syncCmd.ExecuteNonQuery();
    }

    internal static async Task<object?> ExecuteScalarInternalAsync(
        IDbConnection connection,
        IDbTransaction? transaction,
        string sql,
        int commandTimeoutSeconds,
        Action<IDbCommand>? configureParameters,
        CancellationToken cancellationToken)
    {
        if (connection is DbConnection dbConn && (transaction is null || transaction is DbTransaction))
        {
            await using var cmd = dbConn.CreateCommand();
            if (transaction is DbTransaction dbTx)
            {
                cmd.Transaction = dbTx;
            }

            cmd.CommandText = sql;
            cmd.CommandTimeout = commandTimeoutSeconds;
            configureParameters?.Invoke(cmd);
            return await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        }

        using var syncCmd = connection.CreateCommand();
        if (transaction is not null)
        {
            syncCmd.Transaction = transaction;
        }

        syncCmd.CommandText = sql;
        syncCmd.CommandTimeout = commandTimeoutSeconds;
        configureParameters?.Invoke(syncCmd);
        return syncCmd.ExecuteScalar();
    }

    private sealed class SqliteAmbientLockHandle : IDistributedLockHandle
    {
        private readonly string _resourceId;
        private readonly IDbConnection _connection;
        private readonly string _ownerId;
        private readonly ILogger _logger;
        private readonly int _commandTimeoutSeconds;
        private readonly long? _fencingToken;
        private readonly long _lockId;
        private readonly long _holdStartTimestamp = Stopwatch.GetTimestamp();
        private int _isDisposed;

        public SqliteAmbientLockHandle(
            string resourceId,
            IDbConnection connection,
            string ownerId,
            ILogger logger,
            int commandTimeoutSeconds = 30,
            long? fencingToken = null)
        {
            _resourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
            _connection = connection ?? throw new ArgumentNullException(nameof(connection));
            _ownerId = ownerId ?? throw new ArgumentNullException(nameof(ownerId));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _commandTimeoutSeconds = commandTimeoutSeconds;
            _fencingToken = fencingToken;
            _lockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
        }

        public string ResourceId => _resourceId;
        public long LockId => _lockId;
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
                    await ExecuteNonQueryWithBusyRetryAsync(
                        _connection,
                        transaction: null,
                        "DELETE FROM __distributed_locks WHERE resource_id = @ResourceId AND owner_id = @OwnerId;",
                        _commandTimeoutSeconds,
                        cmd =>
                        {
                            AddParameter(cmd, "@ResourceId", _resourceId);
                            AddParameter(cmd, "@OwnerId", _ownerId);
                        },
                        CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing SQLite ambient lock for resource '{ResourceId}'.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeAmbient, Stopwatch.GetElapsedTime(_holdStartTimestamp).TotalMilliseconds, ProviderTag);
            }
        }
    }
}
