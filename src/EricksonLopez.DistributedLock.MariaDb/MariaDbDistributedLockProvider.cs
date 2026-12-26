// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;

namespace EricksonLopez.DistributedLock.MariaDb;

/// <summary>
/// Provides distributed locks backed by MariaDB user-level locking functions (<c>GET_LOCK</c> / <c>RELEASE_LOCK</c>).
/// </summary>
/// <remarks>
/// <para>
/// Consistency Boundary and Failure Model: MariaDB user locks are scoped to the connected <c>mariadbd</c> instance
/// and do not emit monotonic fencing tokens (<see cref="IDistributedLockHandle.FencingToken"/> is <see langword="null"/>).
/// </para>
/// <para>
/// MariaDB Single-Lock-Per-Session Constraint: Unlike MySQL 8.0+, MariaDB permits at most one active
/// user lock per physical database connection; executing a second <c>GET_LOCK</c> on the same MariaDB session
/// implicitly releases any previously held lock on that session. When using the connection-factory constructor
/// (<see cref="MariaDbDistributedLockProvider(Func{DbConnection}, ILogger{MariaDbDistributedLockProvider}, MariaDbLockOptions?)"/>),
/// each lock handle opens an isolated physical connection so concurrent multi-lock acquisitions (<c>AcquireAllAsync</c>)
/// are safe. When using a shared ambient <see cref="IDbConnection"/> or <see cref="IDbTransaction"/>, this provider enforces
/// a single active lock per connection and throws <see cref="InvalidOperationException"/> if a second concurrent lock is requested.
/// </para>
/// <para>
/// Galera Cluster Limitation: MariaDB <c>GET_LOCK</c> user locks are local to the connected <c>mariadbd</c> node
/// and are not replicated across MariaDB Galera Cluster nodes. Route all lock requests to a single writer node.
/// </para>
/// <para>
/// Lease and Session Semantics: Locks stay held until <c>RELEASE_LOCK</c> or session termination, with optional
/// keepalive probes (<c>SELECT 1</c>) canceling <see cref="IDistributedLockHandle.HandleLostToken"/> on socket failure.
/// </para>
/// </remarks>
public sealed class MariaDbDistributedLockProvider : IDistributedLockProvider
{
    internal const string ProviderTag = "mariadb";

    private static readonly ConditionalWeakTable<IDbConnection, StrongBox<int>> ActiveSharedConnectionLocks = new();

    private readonly IDbConnection? _connection;
    private readonly Func<DbConnection>? _connectionFactory;
    private readonly ILogger<MariaDbDistributedLockProvider> _logger;
    private readonly MariaDbLockOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="MariaDbDistributedLockProvider"/> class using an existing database connection.
    /// </summary>
    /// <param name="connection">The database connection used for ambient session locks.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public MariaDbDistributedLockProvider(
        IDbConnection connection,
        ILogger<MariaDbDistributedLockProvider> logger,
        MariaDbLockOptions? options = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new MariaDbLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MariaDbDistributedLockProvider"/> class using a connection factory for dedicated sessions.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public MariaDbDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<MariaDbDistributedLockProvider> logger,
        MariaDbLockOptions? options = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new MariaDbLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MariaDbDistributedLockProvider"/> class configured via options snapshot.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public MariaDbDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<MariaDbDistributedLockProvider> logger,
        IOptions<MariaDbLockOptions> options)
        : this(connectionFactory, logger, options?.Value)
    {
    }

    /// <inheritdoc />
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
    /// Acquires a distributed lock for the specified resource, blocking until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.</returns>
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
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        var scopeTag = _connectionFactory is not null ? DistributedLockMetrics.LockTypeSession : DistributedLockMetrics.LockTypeAmbient;

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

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

                var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, connection, _options));
                var acquired = await ExecuteGetLockAsync(connection, lockResource, 0, cancellationToken).ConfigureAwait(false);
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

                if (acquired)
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired MariaDB lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new MariaDbDistributedLockHandle(connection, lockResource, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                }

                _logger.LogDebug("MariaDB lock for resource '{ResourceId}' is currently held.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
                return DistributedLockErrors.LockAlreadyHeld;
            }
            catch (MySqlException ex) when (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "MariaDB lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring MariaDB lock for resource '{ResourceId}'.", resourceId);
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

        AcquireSharedSessionSlot(_connection!, resourceId);
        var slotTransferred = false;
        try
        {
            var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, _connection!, _options));
            var acquired = await ExecuteGetLockAsync(_connection!, lockResource, 0, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (acquired)
            {
                slotTransferred = true;
                _logger.LogInformation("Successfully acquired MariaDB ambient lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(new MariaDbAmbientLockHandle(_connection!, resourceId, lockResource, _logger, _options.CommandTimeoutSeconds));
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
            return DistributedLockErrors.LockAlreadyHeld;
        }
        catch (MySqlException ex) when (IsDeadlockException(ex))
        {
            _logger.LogWarning(ex, "MariaDB ambient lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        finally
        {
            if (!slotTransferred)
            {
                ReleaseSharedSessionSlot(_connection!);
            }
        }
    }

    /// <inheritdoc />
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(timeout);

        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return await AcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        }

        var scopeTag = _connectionFactory is not null ? DistributedLockMetrics.LockTypeSession : DistributedLockMetrics.LockTypeAmbient;
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var timeoutSeconds = timeout.TotalSeconds >= int.MaxValue
            ? int.MaxValue
            : (int)Math.Ceiling(timeout.TotalSeconds);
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

                var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, connection, _options));
                var acquired = await ExecuteGetLockAsync(connection, lockResource, timeoutSeconds, cancellationToken).ConfigureAwait(false);
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

                if (acquired)
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired MariaDB lock for resource '{ResourceId}' with timeout {Timeout}.", resourceId, timeout);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new MariaDbDistributedLockHandle(connection, lockResource, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                }

                _logger.LogDebug("Failed to acquire MariaDB lock for resource '{ResourceId}' within timeout {Timeout}.", resourceId, timeout);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, elapsedMs, ProviderTag);
                return DistributedLockErrors.Timeout;
            }
            catch (MySqlException ex) when (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "MariaDB lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring MariaDB lock with timeout for resource '{ResourceId}'.", resourceId);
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

        AcquireSharedSessionSlot(_connection!, resourceId);
        var slotTransferred = false;
        try
        {
            var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, _connection!, _options));
            var acquired = await ExecuteGetLockAsync(_connection!, lockResource, timeoutSeconds, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (acquired)
            {
                slotTransferred = true;
                _logger.LogInformation("Successfully acquired MariaDB ambient lock for resource '{ResourceId}' with timeout {Timeout}.", resourceId, timeout);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(new MariaDbAmbientLockHandle(_connection!, resourceId, lockResource, _logger, _options.CommandTimeoutSeconds));
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, elapsedMs, ProviderTag);
            return DistributedLockErrors.Timeout;
        }
        catch (MySqlException ex) when (IsDeadlockException(ex))
        {
            _logger.LogWarning(ex, "MariaDB ambient lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        finally
        {
            if (!slotTransferred)
            {
                ReleaseSharedSessionSlot(_connection!);
            }
        }
    }

    /// <inheritdoc />
    public async Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        var scopeTag = _connectionFactory is not null ? DistributedLockMetrics.LockTypeSession : DistributedLockMetrics.LockTypeAmbient;

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var timeoutChunk = Math.Max(1, _options.MaxAcquisitionTimeoutSeconds);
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

                var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, connection, _options));

                while (true)
                {
                    var chunkStart = Stopwatch.GetTimestamp();
                    var acquired = await ExecuteGetLockAsync(connection, lockResource, timeoutChunk, cancellationToken).ConfigureAwait(false);
                    var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
                    if (acquired)
                    {
                        ownershipTransferred = true;
                        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                        _logger.LogInformation("Successfully acquired blocking MariaDB lock for resource '{ResourceId}'.", resourceId);
                        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                        return Result<IDistributedLockHandle>.Success(
                            new MariaDbDistributedLockHandle(connection, lockResource, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                    }

                    if (chunkElapsed < TimeSpan.FromSeconds(timeoutChunk * 0.5))
                    {
                        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, ProviderTag);
                        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, elapsedMs, ProviderTag);
                        return DistributedLockErrors.Timeout;
                    }
                }
            }
            catch (MySqlException ex) when (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "Blocking MariaDB lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring blocking MariaDB lock for resource '{ResourceId}'.", resourceId);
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

        AcquireSharedSessionSlot(_connection!, resourceId);
        var slotTransferred = false;
        try
        {
            var lockResource = NormalizeResourceKey(GetScopedResourceId(resourceId, _connection!, _options));
            while (true)
            {
                var chunkStart = Stopwatch.GetTimestamp();
                var acquired = await ExecuteGetLockAsync(_connection!, lockResource, timeoutChunk, cancellationToken).ConfigureAwait(false);
                var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
                if (acquired)
                {
                    slotTransferred = true;
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    _logger.LogInformation("Successfully acquired blocking MariaDB ambient lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(new MariaDbAmbientLockHandle(_connection!, resourceId, lockResource, _logger, _options.CommandTimeoutSeconds));
                }

                if (chunkElapsed < TimeSpan.FromSeconds(timeoutChunk * 0.5))
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusTimeout, elapsedMs, ProviderTag);
                    return DistributedLockErrors.Timeout;
                }
            }
        }
        catch (MySqlException ex) when (IsDeadlockException(ex))
        {
            _logger.LogWarning(ex, "Blocking MariaDB ambient lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        finally
        {
            if (!slotTransferred)
            {
                ReleaseSharedSessionSlot(_connection!);
            }
        }
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        => TryAcquireHandleAsync(resourceId, timeout, cancellationToken);

    internal static void AcquireSharedSessionSlot(IDbConnection connection, string resourceId)
    {
        var slot = ActiveSharedConnectionLocks.GetOrCreateValue(connection);
        if (Interlocked.CompareExchange(ref slot.Value, 1, 0) != 0)
        {
            throw new InvalidOperationException(
                $"MariaDB permits at most one active GET_LOCK user lock per physical session. " +
                $"Acquiring '{resourceId}' on a connection that already holds an active lock would silently release the existing lock. " +
                $"Use a connectionFactory-backed MariaDbDistributedLockProvider for concurrent multi-resource locking.");
        }
    }

    internal static void ReleaseSharedSessionSlot(IDbConnection connection)
    {
        if (ActiveSharedConnectionLocks.TryGetValue(connection, out var slot))
        {
            Interlocked.Exchange(ref slot.Value, 0);
        }
    }

    internal static bool IsDeadlockException(MySqlException ex) =>
        ex.Number is 3058 or 1213;

    internal static bool InterpretGetLockScalar(object? result, string lockResource)
    {
        if (result is null || Convert.IsDBNull(result))
        {
            throw new InvalidOperationException(
                $"MariaDB GET_LOCK returned NULL for resource '{lockResource}', indicating an internal server error (such as out-of-memory or killed session).");
        }

        return Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    private async Task<bool> ExecuteGetLockAsync(
        IDbConnection connection,
        string lockResource,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var commandTimeout = timeoutSeconds < 0 || timeoutSeconds >= int.MaxValue - 15
            ? 0
            : Math.Max(_options.CommandTimeoutSeconds, timeoutSeconds + 15);

        if (connection is DbConnection dbConnection)
        {
            await using var command = dbConnection.CreateCommand();
            command.CommandText = "SELECT GET_LOCK(@Resource, @Timeout);";
            command.CommandTimeout = commandTimeout;

            var pResource = command.CreateParameter();
            pResource.ParameterName = "@Resource";
            pResource.Value = lockResource;
            command.Parameters.Add(pResource);

            var pTimeout = command.CreateParameter();
            pTimeout.ParameterName = "@Timeout";
            pTimeout.Value = timeoutSeconds;
            command.Parameters.Add(pTimeout);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return InterpretGetLockScalar(result, lockResource);
        }

        using var syncCommand = connection.CreateCommand();
        syncCommand.CommandText = "SELECT GET_LOCK(@Resource, @Timeout);";
        syncCommand.CommandTimeout = commandTimeout;

        var syncPResource = syncCommand.CreateParameter();
        syncPResource.ParameterName = "@Resource";
        syncPResource.Value = lockResource;
        syncCommand.Parameters.Add(syncPResource);

        var syncPTimeout = syncCommand.CreateParameter();
        syncPTimeout.ParameterName = "@Timeout";
        syncPTimeout.Value = timeoutSeconds;
        syncCommand.Parameters.Add(syncPTimeout);

        var syncResult = syncCommand.ExecuteScalar();
        return InterpretGetLockScalar(syncResult, lockResource);
    }

    internal static string GetScopedResourceId(string resourceId, IDbConnection connection, MariaDbLockOptions? options)
    {
        if (options is null)
        {
            return resourceId;
        }

        string? scope = null;
        if (!string.IsNullOrEmpty(options.DatabaseScope))
        {
            scope = options.DatabaseScope;
        }
        else if (options.ScopeToDatabase && !string.IsNullOrWhiteSpace(connection.Database))
        {
            scope = connection.Database;
        }

        if (string.IsNullOrEmpty(scope))
        {
            return resourceId;
        }

        return $"{EscapeScopePrefix(scope)}:{resourceId}";
    }

    private static string EscapeScopePrefix(string scope)
    {
        if (scope.IndexOfAny([':', '\\']) < 0)
        {
            return scope;
        }

        var builder = new StringBuilder(scope.Length + 4);
        for (var i = 0; i < scope.Length; i++)
        {
            var ch = scope[i];
            if (ch is '\\' or ':')
            {
                builder.Append('\\');
            }

            builder.Append(ch);
        }

        return builder.ToString();
    }

    internal static string NormalizeResourceKey(string resourceId)
    {
        if (resourceId.Length <= 64)
        {
            return resourceId;
        }

        // MariaDB GET_LOCK names are case-insensitive; fold case prior to SHA-256 so >64-char keys preserve case-insensitivity.
        var folded = resourceId.ToLowerInvariant();
        var bytes = Encoding.UTF8.GetBytes(folded);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(bytes, hash);
        return Convert.ToHexString(hash);
    }

    private sealed class MariaDbAmbientLockHandle : IDistributedLockHandle
    {
        private readonly IDbConnection _connection;
        private readonly string _lockResource;
        private readonly ILogger _logger;
        private readonly int _commandTimeoutSeconds;
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _isDisposed;

        public MariaDbAmbientLockHandle(
            IDbConnection connection,
            string resourceId,
            string lockResource,
            ILogger logger,
            int commandTimeoutSeconds = 30)
        {
            _connection = connection ?? throw new ArgumentNullException(nameof(connection));
            ResourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
            _lockResource = lockResource;
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _commandTimeoutSeconds = commandTimeoutSeconds;
            LockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => CancellationToken.None;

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
                    object? scalar;
                    if (_connection is DbConnection dbConn)
                    {
                        await using var command = dbConn.CreateCommand();
                        command.CommandText = "SELECT RELEASE_LOCK(@Resource);";
                        command.CommandTimeout = _commandTimeoutSeconds;

                        var p = command.CreateParameter();
                        p.ParameterName = "@Resource";
                        p.Value = _lockResource;
                        command.Parameters.Add(p);

                        scalar = await command.ExecuteScalarAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        using var command = _connection.CreateCommand();
                        command.CommandText = "SELECT RELEASE_LOCK(@Resource);";
                        command.CommandTimeout = _commandTimeoutSeconds;

                        var p = command.CreateParameter();
                        p.ParameterName = "@Resource";
                        p.Value = _lockResource;
                        command.Parameters.Add(p);

                        scalar = command.ExecuteScalar();
                    }

                    if (scalar is not null && !Convert.IsDBNull(scalar) && Convert.ToInt32(scalar, CultureInfo.InvariantCulture) != 1)
                    {
                        _logger.LogWarning("MariaDB ambient RELEASE_LOCK returned {ReleaseResult} for resource '{ResourceId}'.", scalar, ResourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing MariaDB ambient lock for resource '{ResourceId}'.", ResourceId);
            }
            finally
            {
                ReleaseSharedSessionSlot(_connection);
                DistributedLockMetrics.RecordHoldDuration(ResourceId, DistributedLockMetrics.LockTypeAmbient, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);
            }
        }
    }
}
